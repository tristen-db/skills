# Chapter 3 — CRUD and Beyond

Runnable versions of Examples 3-1 through 3-20. Every script builds its own local
`SparkSession` via [`_common.py`](_common.py), seeds the `retail` sample tables,
runs the example, and asserts the expected result.

```bash
python example_3_01_creating_tables.py            # one example
python example_3_05_reading_tables.py --work-dir /tmp/ls   # custom scratch dir
```

## The sample data

`_common.py` provides the two tables the chapter uses throughout:

- **`retail.orders`** — `order_id BIGINT, customer_id STRING, store_region STRING,
  order_timestamp TIMESTAMP, order_amount DECIMAL(10,2), order_status STRING`
- **`retail.customers`** — `customer_id STRING, customer_name STRING,
  customer_email STRING, membership_tier STRING, signup_date DATE` (C001–C006)

## Example index

| Example | Book section | File | Delta? |
|---|---|---|---|
| 3-1  | Create — Creating Tables (managed vs. unmanaged) | [`example_3_01_creating_tables.py`](example_3_01_creating_tables.py) | yes |
| 3-2  | Create — Loading Data Into a Table | [`example_3_02_loading_data.py`](example_3_02_loading_data.py) | no |
| 3-3  | Create — CTAS | [`example_3_03_ctas.py`](example_3_03_ctas.py) | yes |
| 3-4  | Create — Creating Views Backed by Queries | [`example_3_04_views.py`](example_3_04_views.py) | no |
| 3-5  | Read — Querying Tables with SQL and DataFrames | [`example_3_05_reading_tables.py`](example_3_05_reading_tables.py) | no |
| 3-6  | Read — Mixing Spark SQL and the DataFrame DSL | [`example_3_06_interpolation.py`](example_3_06_interpolation.py) | no |
| 3-7  | Read — Python scripting vs. SQL scripting | [`example_3_07_scripting.py`](example_3_07_scripting.py) | no |
| 3-8  | Update | [`example_3_08_update.py`](example_3_08_update.py) | yes |
| 3-9  | Delete — Removing Rows from a Table | [`example_3_09_delete.py`](example_3_09_delete.py) | yes |
| 3-10 | Delete — Replacing Table Contents with Overwrite | [`example_3_10_insert_overwrite.py`](example_3_10_insert_overwrite.py) | yes |
| 3-11 | Merge — traditional statements | [`example_3_11_merge_by_hand.py`](example_3_11_merge_by_hand.py) | yes |
| 3-12 | Merge — MERGE / mergeInto | [`example_3_12_merge.py`](example_3_12_merge.py) | yes |
| 3-13 | Data Sources and Formats — Parquet | [`example_3_13_parquet.py`](example_3_13_parquet.py) | no |
| 3-14 | Data Sources and Formats — JSON | [`example_3_14_json.py`](example_3_14_json.py) | no |
| 3-15 | Data Sources and Formats — CSV | [`example_3_15_csv.py`](example_3_15_csv.py) | no |
| 3-16 | Data Sources and Formats — Avro | [`example_3_16_avro.py`](example_3_16_avro.py) | Avro pkg |
| 3-17 | Multimodal Data — Images and Binary | [`example_3_17_images_binary.py`](example_3_17_images_binary.py) | no |
| 3-18 | Multimodal Data — Variant | [`example_3_18_variant.py`](example_3_18_variant.py) | no |
| 3-19 | Beyond CRUD — Catalog navigation | [`example_3_19_catalog_navigation.py`](example_3_19_catalog_navigation.py) | no |
| 3-20 | Beyond CRUD — Setting the working catalog and schema | [`example_3_20_set_catalog_schema.py`](example_3_20_set_catalog_schema.py) | no |

**Delta?** = requires the Delta Lake jars (downloaded from Maven Central on first
run). Those examples use `USING DELTA` tables or Delta-only operations
(`UPDATE` / `DELETE` / `MERGE`); if Maven Central is unreachable they print
guidance and skip. Example 3-16 needs the `spark-avro` artifact the same way.

## Notes on faithfulness to the book

The scripts match the book's code shape and captions. A few small, unavoidable
adaptations for open-source local execution:

- **Example 3-1** uses a local filesystem path for the external (`LOCATION`)
  `customers` table; the book shows an illustrative `s3://…` path.
- **Examples 3-19 / 3-20** navigate the built-in `spark_catalog`; the book uses a
  named catalog (`ls_book`) on a metastore that supports one.
- Read/write format examples write to a local scratch directory rather than a
  cloud volume.
