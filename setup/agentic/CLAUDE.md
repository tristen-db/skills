# Project conventions — local Apache Spark 4.0

Rules for coding agents working in this project. (Claude Code reads
`CLAUDE.md`; other agents read `AGENTS.md` — keep the two identical.)

## Stack

- **Apache Spark 4.0** (`pyspark==4.0.1`) running in **`local[*]` master
  mode** — a single JVM using all cores. No cluster; nothing to start or stop.
- **Delta Lake 4.0** (`delta-spark==4.0.0`) for table storage.
- **Python 3.10–3.12**, managed by **`uv`**. Never `pip install` into the
  system Python; add dependencies with `uv add` and run code with `uv run`.
- **Java 17+** is required by Spark 4. Assume `JAVA_HOME` points at an
  OpenJDK 17 install.

## Conventions

- Build Spark sessions with `.master("local[*]")`. For Delta support, use
  `delta.configure_spark_with_delta_pip(builder)` and set:
  - `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
  - `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`
- Prefer the DataFrame and Spark SQL APIs over the RDD API.
- Keep example code runnable end to end from a clean checkout: `uv sync` then
  `uv run python <script>.py`.
- The recommended interactive UI is **JupyterLab** (`uv run jupyter lab`). The
  Spark UI is at <http://localhost:4040> while a job runs.

## Where things live

- Example code lives in `examples/`, organized by book chapter.
- `smoke_test.py` verifies the environment (core Spark, then Delta).
- Dependencies are pinned in `pyproject.toml` and locked in `uv.lock`.

## Gotchas

- Delta's first run downloads JARs from Maven Central. On a restricted network
  this fails even though Spark itself is healthy — treat a
  `DATA_SOURCE_NOT_FOUND: delta` error as a network issue, not a code bug.
- If Spark complains about the Java version, check `java -version`: Spark 4
  needs 17+.
