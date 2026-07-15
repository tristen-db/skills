# Spark authoring pitfalls

Tested gotchas from the Learning Spark 3e chapter work. Each can silently destroy data or return wrong results. Check the relevant entry before writing the matching operation.

## Plain Parquet `INSERT OVERWRITE` is non-atomic — it can destroy data on failure

On a plain Parquet table, static overwrite mode **deletes the existing files before writing the new ones**. If the write fails midway (runtime error, killed job, cluster loss), the old data is already gone and the new data is incomplete — the table is corrupted with no rollback.

- Dynamic partition overwrite (`spark.sql.sources.partitionOverwriteMode=dynamic` with a partition predicate) stages the new files first and is safer, but still lacks a transaction log.
- **Fix:** use an open table format (Delta Lake / Iceberg). There, `INSERT OVERWRITE` is a single atomic commit — readers never see a half-written state, and a failed write leaves the table untouched.

## You cannot read from a plain Parquet table while overwriting it

`INSERT OVERWRITE t SELECT ... FROM t` (or the same via `mode("overwrite")`) is illegal/unsafe on plain Parquet — the source files are being deleted as the query reads them. Delta Lake **can** overwrite a table from a query over that same table (e.g. "keep only recent rows") because the read is served from a consistent snapshot.

## `INSERT` resolves columns BY POSITION, not by name

`INSERT INTO t VALUES (...)` and `INSERT INTO t SELECT ...` match columns by **ordinal position**, not by column name. A `SELECT` whose columns are in a different order than the table silently loads values into the wrong columns.

- **Fix:** use `INSERT INTO t BY NAME SELECT ...`, or list target columns explicitly `INSERT INTO t (col_a, col_b) ...`, or align the projection order deliberately.

## `saveAsTable(mode="overwrite")` silently replaces a plain Parquet table's schema

On plain Parquet, overwrite-by-`saveAsTable` replaces the stored schema with whatever the new DataFrame has — no schema-enforcement check. A column rename, dropped column, or changed type goes through silently and breaks downstream readers.

- **Fix:** open table formats enforce schema on write (and require explicit opt-in like `mergeSchema`/`overwriteSchema` to change it).

## No `DELETE` / `UPDATE` / `MERGE` on plain Parquet

These statements require a transaction log and only work on Delta Lake or Iceberg. On plain Parquet your only "delete" is file operations or `INSERT OVERWRITE` with the rows filtered out — with all the atomicity hazards above. This is a primary reason to prefer open table formats.

## `df.describe()` is NOT the SQL `DESCRIBE`

- `df.describe()` computes **summary statistics** (count, mean, stddev, min, max) over columns — it runs a job over the data.
- SQL `DESCRIBE table` / `DESCRIBE EXTENDED table` returns **structure** (column names, types, table metadata).
- To see a DataFrame's structure use `df.printSchema()`. Do not reach for `describe()` when you want the schema.

## Avro needs the `spark-avro` package on pip-installed PySpark

`spark.read.format("avro")` fails out of the box on a `pip install pyspark` environment — Avro support ships as a separate package. Install it (`pip install spark-avro`, or add the `spark-avro` Maven coordinate via `--packages`) before reading/writing Avro. Parquet/JSON/CSV are built in and need nothing extra.

## UDFs: register-for-SQL vs. the decorator form are different registrations

- `@udf(returnType=...)` (decorator) or `udf(fn, returnType)` produces a function usable in the **DataFrame DSL** only.
- `spark.udf.register("name", fn, returnType)` makes it callable from **Spark SQL** by that name.

Registering for one does not make it available in the other. If a UDF must work in both SQL and the DSL, register it both ways. Prefer built-in functions or `pandas_udf` over plain Python UDFs for performance (see the spark-performance-tuning skill).

## A lazy view over an overwrite target is not a backup

Creating a view (or an unmaterialized DataFrame) that selects from a table does **not** snapshot the data — the view recomputes against the table's *current* state every time it is read. If you then overwrite that table, the "backup" view returns the new (overwritten) data, not the old rows. To actually preserve data before a destructive write, materialize it: write it to a separate table/path, or on Delta rely on time travel / a real clone.
