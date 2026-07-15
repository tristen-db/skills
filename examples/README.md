# Learning Spark, 3rd Edition — Runnable Chapter Examples

Complete, executable versions of the code examples printed in *Learning Spark,
3rd Edition* (O'Reilly). The book prints slimmed excerpts for readability; the
scripts here are the full, self-contained programs those excerpts come from, so
you can run any example end-to-end and see its output.

Everything uses **open-source Apache Spark** (PySpark, Spark SQL, and the OSS
`delta-spark` package). Each chapter has its own folder; a folder exists only for
chapters that ship runnable examples.

## Layout

```
examples/
├── README.md            <- you are here
└── ch03/                <- Chapter 3: CRUD and Beyond (Examples 3-1 … 3-20)
    ├── README.md        <- per-example index
    ├── _common.py       <- shared harness (SparkSession + retail seed data)
    └── example_3_0X_*.py
```

## Running the examples

The examples target **Apache Spark 4** (`pyspark==4.0.1`, `delta-spark==4.0.0`)
on **Java 17**. The `setup/` directory (added in a companion PR) provides a
ready-made `uv` environment with exactly this stack; from there:

```bash
uv sync                     # install pyspark + delta-spark
export JAVA_HOME=...        # a JDK 17
python examples/ch03/example_3_05_reading_tables.py
```

Or, without `setup/`, any environment with the two packages and a JDK 17 works:

```bash
python -m venv .venv && source .venv/bin/activate
pip install pyspark==4.0.1 delta-spark==4.0.0
python examples/ch03/example_3_13_parquet.py
```

Each script is standalone — it builds its own local `SparkSession`, seeds the
`retail.orders` / `retail.customers` sample tables it needs, runs the example,
and asserts the expected result. Scratch files go under `/tmp/learning-spark/`
by default; override with `--work-dir DIR` or the `LS_WORK_DIR` env var.

### Delta Lake and Avro need Maven access

The Delta jars (and the `spark-avro` artifact) are downloaded from Maven Central
the first time a session that needs them starts. If you are offline or behind a
proxy that blocks Maven Central, those examples **print guidance and skip
cleanly** instead of crashing — the example code itself is unchanged. The
Delta-dependent examples are 3-1, 3-3, 3-8, 3-9, 3-10, 3-11, and 3-12; Avro is
3-16. Everything else runs with a stock `pip install pyspark`.

See [`ch03/README.md`](ch03/README.md) for the full per-example index.
