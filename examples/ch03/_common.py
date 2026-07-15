"""Learning Spark 3e -- Chapter 3 shared harness.

This module is *not* a book example. It provides the pieces every Chapter 3
example script needs so each one can run standalone with a plain
``python example_3_0X_....py``:

* :func:`get_spark` -- a local ``local[*]`` SparkSession. Pass ``delta=True`` for
  the examples that create Delta tables or use Delta-only operations
  (``UPDATE`` / ``DELETE`` / ``MERGE``); Delta support is wired up with
  ``configure_spark_with_delta_pip`` when the ``delta-spark`` package is
  importable. Pass ``packages=[...]`` for examples that need an extra Maven
  artifact (Avro).
* The retail seed data (``orders`` / ``customers``) exactly as the book text
  describes it, plus helpers to materialise it as tables.

The retail schema follows the chapter spec:

    orders    -- order_id BIGINT, customer_id STRING, store_region STRING,
                 order_timestamp TIMESTAMP, order_amount DECIMAL(10,2),
                 order_status STRING
    customers -- customer_id STRING, customer_name STRING, customer_email STRING,
                 membership_tier STRING, signup_date DATE  (C001 .. C006)

Delta / extra Maven artifacts are downloaded from Maven Central the first time a
session is built. If you are offline or behind a proxy that blocks Maven, that
resolution fails; the Delta/Avro examples catch it and print guidance instead of
crashing (see :class:`SessionDependencyError`).
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from datetime import date, datetime
from decimal import Decimal

# --- schema strings, verbatim from the chapter -----------------------------

ORDERS_SCHEMA = (
    "order_id BIGINT, customer_id STRING, store_region STRING, "
    "order_timestamp TIMESTAMP, order_amount DECIMAL(10,2), order_status STRING"
)

CUSTOMERS_SCHEMA = (
    "customer_id STRING, customer_name STRING, customer_email STRING, "
    "membership_tier STRING, signup_date DATE"
)

# --- seed rows -------------------------------------------------------------

# The "DataFrame carried over from Chapter 2" that Example 3-2 appends.
ORDERS_ROWS = [
    (1001, "C001", "west",  datetime(2026, 5,  2,  9, 15), Decimal("1250.00"), "delivered"),
    (1002, "C002", "east",  datetime(2026, 5,  3, 14, 40), Decimal("87.50"),   "delivered"),
    (1003, "C003", "south", datetime(2026, 5, 10, 11,  5), Decimal("432.10"),  "shipped"),
    (1004, "C001", "west",  datetime(2026, 5, 18, 16, 22), Decimal("2110.75"), "shipped"),
    (1005, "C004", "north", datetime(2026, 5, 21,  8, 47), Decimal("15.99"),   "cancelled"),
    (1006, "C005", "east",  datetime(2026, 6,  1, 19, 30), Decimal("640.00"),  "open"),
    (1007, "C002", "east",  datetime(2026, 6,  5, 10, 12), Decimal("1875.25"), "open"),
    (1008, "C006", "south", datetime(2026, 6,  2, 13, 58), Decimal("22.00"),   "cancelled"),
]

# Raw files for the "INSERT INTO ... SELECT * FROM parquet.`path`" form in 3-2.
INCOMING_ROWS = [
    (1009, "C003", "west",  datetime(2026, 6, 20, 12,  0), Decimal("310.40"),  "open"),
    (1010, "C004", "north", datetime(2026, 6, 22,  9, 35), Decimal("1499.00"), "open"),
    (1011, "C005", "south", datetime(2026, 6, 25, 15, 20), Decimal("75.25"),   "shipped"),
    (1012, "C006", "east",  datetime(2026, 7,  1, 11, 45), Decimal("58.75"),   "cancelled"),
]

CUSTOMERS_ROWS = [
    ("C001", "Amara Singh",    "amara@example.com", "gold",   date(2024, 1, 15)),
    ("C002", "Ben Okafor",     "ben@example.com",   "silver", date(2024, 3, 22)),
    ("C003", "Carla Mendes",   "carla@example.com", "bronze", date(2024, 6, 30)),
    ("C004", "Dev Patel",      "dev@example.com",   "gold",   date(2025, 2, 11)),
    ("C005", "Elena Sokolova", "elena@example.com", "silver", date(2025, 5,  4)),
    ("C006", "Farid Haddad",   "farid@example.com", "bronze", date(2025, 9, 18)),
]


class SessionDependencyError(RuntimeError):
    """Raised when a session that needs Delta (or another Maven artifact) cannot
    resolve it -- typically because Maven Central is unreachable."""

    def __init__(self, kind: str, original: BaseException):
        self.kind = kind
        self.original = original
        super().__init__(str(original))


def _spark_version() -> str:
    import pyspark

    return pyspark.__version__


def avro_package() -> str:
    """Maven coordinate for the spark-avro artifact matching this Spark build."""
    return f"org.apache.spark:spark-avro_2.13:{_spark_version()}"


def example_work_dir(name: str) -> str:
    """Per-example scratch directory. Override the base with ``--work-dir`` or the
    ``LS_WORK_DIR`` env var; defaults to ``/tmp/learning-spark/ch03``."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(
        "--work-dir",
        default=os.environ.get("LS_WORK_DIR", "/tmp/learning-spark/ch03"),
    )
    args, _ = parser.parse_known_args()
    path = os.path.join(args.work_dir, name)
    os.makedirs(path, exist_ok=True)
    return path


def get_spark(app_name="learning-spark-ch03", *, delta=False, packages=None,
              work_dir=None):
    """Build a local SparkSession.

    delta    -- enable Delta Lake (extensions + catalog, jars via
                configure_spark_with_delta_pip). Required by the examples that
                create Delta tables or run UPDATE/DELETE/MERGE.
    packages -- extra Maven coordinates (e.g. spark-avro) to put on the classpath.
    work_dir -- if given, point spark.sql.warehouse.dir at <work_dir>/warehouse
                (cleaned first so managed-table runs are reproducible).

    Raises SessionDependencyError if Delta/packages were requested but could not
    be resolved (offline / proxy). Plain sessions (delta=False, no packages) need
    no network and always start.
    """
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name).master("local[*]")

    if work_dir:
        warehouse = os.path.join(work_dir, "warehouse")
        # Fresh warehouse each run: the in-memory catalog forgets tables between
        # runs, so leftover files would collide with CREATE TABLE.
        shutil.rmtree(warehouse, ignore_errors=True)
        builder = builder.config("spark.sql.warehouse.dir", warehouse)

    coords = list(packages or [])
    want_delta = False
    if delta:
        try:
            import delta  # noqa: F401  (delta-spark package)

            want_delta = True
        except ImportError as exc:
            raise SessionDependencyError("delta", exc)

    if want_delta:
        from delta import configure_spark_with_delta_pip

        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        builder = configure_spark_with_delta_pip(builder, extra_packages=coords)
    elif coords:
        builder = builder.config("spark.jars.packages", ",".join(coords))

    try:
        spark = builder.getOrCreate()
    except Exception as exc:  # noqa: BLE001 -- classify for a friendly message
        if want_delta:
            raise SessionDependencyError("delta", exc)
        if coords:
            raise SessionDependencyError("packages", exc)
        raise

    spark.sparkContext.setLogLevel("WARN")
    return spark


def delta_guidance() -> str:
    return (
        "\n"
        "-------------------------------------------------------------------\n"
        "SKIPPED: this example needs the Delta Lake JARs, which are fetched\n"
        "from Maven Central the first time a Delta session starts. That\n"
        "download failed -- you are most likely offline or behind a proxy\n"
        "that blocks Maven Central.\n\n"
        "To run it:\n"
        "  * use the environment from setup/ (pyspark + delta-spark, with\n"
        "    Maven access), or\n"
        "  * pre-provide the jars, e.g.\n"
        "      --packages io.delta:delta-spark_2.13:<version>\n"
        "    or set spark.jars to a local copy.\n\n"
        "The example code itself is unchanged from the version verified\n"
        "end-to-end on Apache Spark 4.\n"
        "-------------------------------------------------------------------"
    )


def avro_guidance() -> str:
    return (
        "\n"
        "-------------------------------------------------------------------\n"
        "SKIPPED: Avro is built into Spark but ships as a separate artifact\n"
        "that a stock `pip install pyspark` does not bundle. The session\n"
        f"requested {avro_package()} from Maven Central and that download\n"
        "failed -- you are most likely offline or behind a proxy.\n\n"
        "To run it, start Spark with Maven access (see setup/) or add the\n"
        "artifact yourself:\n"
        f"  --packages {avro_package()}\n"
        "The other four format examples (Parquet/JSON/CSV) need no extra\n"
        "package and run out of the box.\n"
        "-------------------------------------------------------------------"
    )


def run_example(main, *, needs="delta"):
    """Run ``main()``; on a missing Delta/Avro dependency, print guidance and exit
    cleanly (0) instead of stack-tracing. Any other error propagates normally."""
    try:
        main()
    except SessionDependencyError as exc:
        print(avro_guidance() if needs == "avro" else delta_guidance())
        print(f"(underlying error: {str(exc.original).splitlines()[0][:160]})")
        sys.exit(0)


# --- seed-data helpers ------------------------------------------------------

def orders_df(spark):
    return spark.createDataFrame(ORDERS_ROWS, ORDERS_SCHEMA)


def incoming_df(spark):
    return spark.createDataFrame(INCOMING_ROWS, ORDERS_SCHEMA)


def customers_df(spark):
    return spark.createDataFrame(CUSTOMERS_ROWS, CUSTOMERS_SCHEMA)


def reset_schema(spark, name="retail"):
    """Drop and recreate a schema for a reproducible run."""
    spark.sql(f"DROP SCHEMA IF EXISTS {name} CASCADE")
    spark.sql(f"CREATE SCHEMA {name}")


def seed_orders_table(spark, *, delta=False, populate=True):
    """Create (and optionally populate) retail.orders. USING DELTA when delta=True,
    otherwise the session default provider."""
    using = "USING DELTA" if delta else ""
    spark.sql("CREATE SCHEMA IF NOT EXISTS retail")
    spark.sql(f"DROP TABLE IF EXISTS retail.orders")
    spark.sql(
        f"""
        CREATE TABLE retail.orders (
            order_id        BIGINT NOT NULL,
            customer_id     STRING NOT NULL,
            store_region    STRING,
            order_timestamp TIMESTAMP,
            order_amount    DECIMAL(10,2),
            order_status    STRING
        ) {using}
        """
    )
    if populate:
        orders_df(spark).write.mode("append").saveAsTable("retail.orders")


def seed_customers_table(spark, *, delta=False, rows=None):
    """Create and populate retail.customers."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS retail")
    df = spark.createDataFrame(rows if rows is not None else CUSTOMERS_ROWS,
                               CUSTOMERS_SCHEMA)
    writer = df.write.mode("overwrite")
    if delta:
        writer = writer.format("delta")
    writer.saveAsTable("retail.customers")
