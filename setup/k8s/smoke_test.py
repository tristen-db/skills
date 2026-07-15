"""Smoke test for a local Apache Spark 4.0 setup.

Runs in two tiers so you can tell a working Spark install apart from a
Delta/network issue:

  Tier 1  Plain Spark in local[*] mode: build a session, create a DataFrame,
          round-trip it through Parquet, and read it back. This exercises the
          JVM, PySpark, and local disk I/O. It needs no network access.

  Tier 2  Delta Lake: create a Delta table, append to it, and read it back.
          On first run this downloads the Delta Lake JARs from Maven Central,
          so it requires outbound network access to repo1.maven.org. On a
          restricted network (corporate proxy, air-gapped host) this tier
          will fail to resolve the JARs even though Spark itself is healthy.

Exit code is 0 only if every tier that ran reported PASS. Tier 2 can be
skipped with --skip-delta if you only care about core Spark.

Usage:
    python smoke_test.py
    python smoke_test.py --skip-delta
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
from pathlib import Path


def _print_header(title: str) -> None:
    bar = "=" * 60
    print(f"\n{bar}\n{title}\n{bar}", flush=True)


def tier1_core_spark() -> bool:
    """Plain Spark: createDataFrame + Parquet round-trip. No network needed."""
    _print_header("TIER 1  Core Spark (local[*], Parquet round-trip)")
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("learning-spark-smoke-tier1")
        .master("local[*]")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    tmp = Path(tempfile.mkdtemp(prefix="spark-smoke-"))
    try:
        rows = [(1, "spark"), (2, "delta"), (3, "lakehouse")]
        df = spark.createDataFrame(rows, ["id", "name"])
        parquet_path = str(tmp / "roundtrip.parquet")
        df.write.mode("overwrite").parquet(parquet_path)
        read_back = spark.read.parquet(parquet_path)

        expected = len(rows)
        actual = read_back.count()
        if actual != expected:
            print(f"FAIL  expected {expected} rows, read back {actual}")
            return False

        print(f"      Spark version:  {spark.version}")
        print(f"      Parquet rows:   {actual} written and read back")
        print("PASS  Core Spark is working.")
        return True
    finally:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)


def tier2_delta() -> bool:
    """Delta Lake: create/append/read a Delta table. Needs Maven on first run."""
    _print_header("TIER 2  Delta Lake (create + read a Delta table)")
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("learning-spark-smoke-tier2")
        .master("local[*]")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    tmp = Path(tempfile.mkdtemp(prefix="delta-smoke-"))
    spark = None
    try:
        # configure_spark_with_delta_pip resolves the matching Delta JARs from
        # Maven Central on first run.
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")

        delta_path = str(tmp / "delta_table")
        spark.range(0, 5).write.format("delta").mode("overwrite").save(delta_path)
        spark.range(5, 10).write.format("delta").mode("append").save(delta_path)
        count = spark.read.format("delta").load(delta_path).count()

        if count != 10:
            print(f"FAIL  expected 10 rows in the Delta table, found {count}")
            return False

        print(f"      Delta table rows: {count} (5 written + 5 appended)")
        print("PASS  Delta Lake is working.")
        return True
    except Exception as exc:  # noqa: BLE001 - we want to explain any failure
        print(f"FAIL  {type(exc).__name__}: {exc}")
        print(
            "\n      Tier 2 needs to download the Delta Lake JARs from Maven\n"
            "      Central (repo1.maven.org) the first time it runs. If you are\n"
            "      on a restricted network (corporate proxy, air-gapped host),\n"
            "      that download is blocked and this tier fails even though\n"
            "      Spark itself is healthy (Tier 1 above).\n\n"
            "      On an unrestricted network this tier passes with no extra\n"
            "      setup. To pre-fetch the JARs behind a proxy, set the usual\n"
            "      https_proxy / HTTPS_PROXY environment variables, or point\n"
            "      Spark at an internal Maven mirror via\n"
            "      --conf spark.jars.ivySettings=/path/to/ivysettings.xml."
        )
        return False
    finally:
        if spark is not None:
            spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--skip-delta",
        action="store_true",
        help="Run only Tier 1 (core Spark) and skip the Delta Lake tier.",
    )
    args = parser.parse_args(argv)

    results: dict[str, bool] = {}
    results["Tier 1 (core Spark)"] = tier1_core_spark()

    if args.skip_delta:
        print("\nTier 2 (Delta Lake) skipped via --skip-delta.")
    else:
        results["Tier 2 (Delta Lake)"] = tier2_delta()

    _print_header("SUMMARY")
    for name, ok in results.items():
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")

    all_ok = all(results.values())
    print(
        "\nAll checks passed. Your local Spark environment is ready."
        if all_ok
        else "\nSome checks failed. See the messages above."
    )
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
