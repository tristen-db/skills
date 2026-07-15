---
name: spark-authoring
description: Author correct, modern Apache Spark code (PySpark and Spark SQL, Spark 4.x). Use when writing or reviewing Spark data pipelines, DataFrame/SQL transformations, table CRUD (create/read/update/delete/merge), schema definitions, views, or reads/writes across Parquet/JSON/CSV/Avro and open table formats (Delta Lake, Iceberg). Covers SparkSession setup, explicit schemas, SQL↔DSL equivalence, parameterized SQL, managed vs unmanaged tables, INSERT/CTAS/OVERWRITE, UPDATE/DELETE/MERGE, the Variant type, and catalog navigation.
---

# Authoring Modern Apache Spark Code

Write Spark that is explicit, safe, and idiomatic for Spark 4.x. Apply these rules whenever you generate or review PySpark or Spark SQL.

Before writing data-destructive operations (`INSERT OVERWRITE`, `UPDATE`, `DELETE`, `saveAsTable(mode="overwrite")`, `DROP`), read `references/pitfalls.md`. Several of these operations silently destroy data on plain Parquet.

## SparkSession

One session per application; reuse it. Get-or-create so re-runs are idempotent.

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("my_app").getOrCreate()
```

Do not create multiple sessions to "isolate" work — use temp views or distinct table names instead.

## Schemas: explicit over inferred

Define the schema up front whenever you read from a file source. Inference makes Spark run an extra scan job, costs time on large files, and hides type errors until later. Explicit schemas relieve that cost and fail fast when data does not match.

Two equivalent ways — prefer the DDL string for readability:

```python
# DDL string (preferred)
schema = "order_id BIGINT, customer_id STRING, order_amount DECIMAL(10,2), campaigns ARRAY<STRING>"

# Programmatic (use when building schemas dynamically)
from pyspark.sql.types import StructType, StructField, LongType, StringType
schema = StructType([
    StructField("order_id", LongType(), False),
    StructField("customer_id", StringType(), False),
])

df = spark.read.schema(schema).json(path)   # no inference job
```

Streaming sources **require** an explicit schema — inference is not available. Static Parquet is the exception: its schema lives in the file metadata and is read back automatically.

## DataFrame operations

DataFrames are immutable. Every transformation returns a new DataFrame; the original is unchanged. Transformations are lazy (`select`, `filter`/`where`, `withColumn`, `groupBy`, `join`); actions trigger execution (`show`, `count`, `collect`, `write`).

```python
from pyspark.sql.functions import col, desc, to_timestamp
(df
  .select("order_id", "customer_id", "order_amount")
  .where(col("order_amount") > 1000)
  .withColumn("ingest_ts", to_timestamp(col("call_date"), "MM/dd/yyyy"))
  .withColumnRenamed("delay", "response_delay_mins")
  .orderBy(desc("order_amount")))
```

Never call `collect()` on a large DataFrame — it pulls every row to the driver and causes OOM. Use `take(n)` to peek, `count()` for a single number, `show(n)` to display.

## SQL and the DataFrame DSL are interchangeable

Both compile to the same plan through the Spark SQL engine and produce identical results. Pick whichever is clearer for the task; mixing them freely is normal and correct. Three equivalent ways to read a table:

```python
df1 = spark.sql("SELECT * FROM retail.orders")
df2 = spark.table("retail.orders")
df3 = spark.read.table("retail.orders")
```

Expose a DataFrame to SQL with `createOrReplaceTempView`, then keep writing SQL:

```python
regional.createOrReplaceTempView("staging")
spark.sql("SELECT store_region, total FROM staging ORDER BY total DESC").show()
```

Rule of thumb: SQL for set-oriented filter/aggregate logic; DSL for programmatic/looped column construction and generated queries.

## Parameterize SQL — never f-string user values

Use the `args=` binding, not f-strings. `args=` binds values safely (no quoting bugs, no SQL injection). Reserve f-strings for injecting *identifiers* you control (table names), never external values.

```python
# CORRECT — bound parameter
spark.sql("SELECT * FROM retail.orders WHERE store_region = :region",
          args={"region": region})

# WRONG — value pasted into query text
spark.sql(f"SELECT * FROM retail.orders WHERE store_region = '{region}'")
```

## Tables: managed vs unmanaged

The single deciding factor is whether you specify `LOCATION`. No location → **managed** (catalog owns metadata *and* data; `DROP TABLE` deletes the files). With `LOCATION` → **unmanaged/external** (`DROP TABLE` removes metadata only; data stays).

- Managed: Spark is the system of record for the data.
- Unmanaged: data lives where other systems also read/write it.

```sql
CREATE TABLE IF NOT EXISTS retail.orders (
    order_id BIGINT NOT NULL, customer_id STRING NOT NULL, order_amount DECIMAL(10,2)
) USING DELTA;                                          -- managed

CREATE TABLE IF NOT EXISTS retail.customers (...)
USING DELTA LOCATION 's3://datastore/retail_external.db/customers';   -- unmanaged
```

There is no PySpark API to `CREATE TABLE`/`CREATE SCHEMA` from DDL — use `spark.sql(...)`. To create a table from data, write a DataFrame with `saveAsTable`.

## Views

| Type | Create | Scope | Lifetime | Reference |
|------|--------|-------|----------|-----------|
| Temporary | `createOrReplaceTempView` / `CREATE TEMP VIEW` | one SparkSession | session end | `name` |
| Global temporary | `createOrReplaceGlobalTempView` / `CREATE GLOBAL TEMP VIEW` | all sessions in the app | app terminates | `global_temp.name` |
| Persistent | `CREATE VIEW` | catalog | until dropped | `schema.name` (like a table) |

Views hold no data — they always recompute against the current state of the underlying tables. A view is therefore **not a backup** (see pitfalls).

## Loading data: INSERT, append, CTAS, OVERWRITE

```python
df.write.mode("append").saveAsTable("retail.orders")      # append rows
```
```sql
INSERT INTO retail.orders VALUES (1042, 'C001', 129.99);  -- resolves BY POSITION
INSERT INTO retail.orders SELECT * FROM parquet.`/path/`; -- insert from files directly
CREATE TABLE retail.high_value USING DELTA
  AS SELECT * FROM retail.orders WHERE order_amount > 1000;  -- CTAS
```

`INSERT OVERWRITE` / `mode("overwrite")` replaces **all** data in the target unless scoped by a partition predicate with dynamic partition overwrite. On plain Parquet this is non-atomic and dangerous — read `references/pitfalls.md` first. On Delta/Iceberg it is atomic, and you may overwrite a table from a query that reads that same table.

## UPDATE, DELETE, MERGE — open table formats only

`UPDATE`, `DELETE FROM`, and `MERGE` require an open table format (Delta Lake or Iceberg) with a transaction log. They do **not** work on plain Parquet. Always preview the predicate with a `SELECT COUNT(*) ... WHERE <predicate>` first — a missing `WHERE` rewrites/empties the whole table with no warning.

```sql
DELETE FROM retail.orders WHERE order_status = 'cancelled';
UPDATE retail.orders SET order_status = 'shipped' WHERE order_id = 1042;
```

MERGE (upsert / full-sync) in SQL and the Spark 4.0+ DataFrame API:

```sql
MERGE INTO retail.customers t USING staging_customers s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;   -- add this line to make it a full sync
```
```python
# DataFrame.mergeInto — Spark 4.0+ (replaces DeltaMergeBuilder)
(staging.alias("s")
  .mergeInto("retail.customers", col("s.customer_id") == col("customers.customer_id"))
  .whenMatched().updateAll()
  .whenNotMatched().insertAll()
  .whenNotMatchedBySource().delete()
  .merge())
```

`MATCHED + NOT MATCHED INSERT` = upsert; add `NOT MATCHED BY SOURCE DELETE` = full sync (common for CDC).

## File formats

Parquet is the default and right choice for analytics at rest. Choose others only at boundaries:

| Format | Layout | Schema evolution | Reach for it when |
|--------|--------|------------------|-------------------|
| Parquet | columnar | good (add columns) | default; analytics at rest |
| JSON | row | schema-on-read | interchange, logs, human-readable |
| CSV | row | none (positional) | ingest boundary, spreadsheets/exports |
| Avro | row | excellent | Kafka/streaming interchange, write-heavy rows |

CSV and streaming JSON need an explicit schema (no type info / no inference). Avro needs the `spark-avro` package added on pip-installed PySpark (see pitfalls). Most teams settle on Parquet + an open table format and move on.

## Variant (Spark 4.0+) for semi-structured JSON

For evolving/heterogeneous JSON, use `VARIANT` instead of the old choices (fixed `from_json` schema that breaks on drift, or raw-string reparsed every query). Parse once into compact binary; extract by path per read.

```python
from pyspark.sql.functions import parse_json, variant_get, col
vdf = payloads.select("customer_ref", parse_json(col("payload")).alias("v"))
vdf.select(variant_get(col("v"), "$.address.city", "STRING").alias("city"))
# try_variant_get returns null instead of failing on bad paths/casts
```

On Spark 3.x, `VARIANT` is unavailable — use `from_json(col("payload"), schema)` with a declared schema.

## Catalog navigation

Every SQL exploration command has a `spark.catalog` twin. Set your working catalog/schema to avoid fully-qualifying every name.

```python
print([c.name for c in spark.catalog.listCatalogs()])
print([t.name for t in spark.catalog.listTables("retail")])
spark.catalog.setCurrentCatalog("ls_book")
spark.catalog.setCurrentDatabase("retail")
```
```sql
SHOW CATALOGS; SHOW SCHEMAS; SHOW TABLES IN retail;
SET CATALOG ls_book; USE retail;
```

Use `printSchema()` (structure) — not `df.describe()` (statistics). To inspect a table use `DESCRIBE` / `DESCRIBE EXTENDED` in SQL or `spark.catalog.getTable`/`listColumns`. If SQL returns stale data after an external write, run `REFRESH TABLE <name>` — the file-listing cache is usually the culprit, not the data.

## Reference

- `references/pitfalls.md` — tested gotchas that silently corrupt data or produce wrong results. Read before any overwrite/insert/UDF/backup operation.
