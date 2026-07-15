---
name: delta-lake-performance-tuning
description: "BONUS skill (not from Learning Spark 3e). Tune Delta Lake table performance and data layout. Use when writing or reviewing code that reads/writes Delta tables and you need to decide partitioning vs. liquid clustering, run OPTIMIZE/compaction, apply Z-ordering, size files, manage data-skipping statistics, add Bloom filter indexes, schedule VACUUM, or diagnose many-small-files, slow scans, or overpartitioned tables. Based on the author's Delta Lake: The Definitive Guide, Chapter 10 (Performance Tuning)."
---

# Delta Lake Performance Tuning (bonus skill)

> **Sourcing.** This is a **bonus** skill — *not* distilled from *Learning Spark, 3rd Edition*. It is based on the author's *Delta Lake: The Definitive Guide* (O'Reilly), **Chapter 10, "Performance Tuning: Optimizing Your Data Pipelines with Delta Lake."** Transaction-log/checkpoint background in `references/internals.md` draws on the same book's "Under the Sediments" chapter. Some features noted below are Databricks-specific implementations of Delta Lake that may not exist in every OSS Delta release — flagged inline. Confirm version-specific defaults against the Delta Lake docs for your runtime.

Delta performance is about **data layout and read pruning**: size files well, lay data out so queries skip files (statistics + clustering), and keep tables maintained (compaction + VACUUM). There is no single "fast" setting — you tune toward an objective and accept trade-offs.

## Start from the objective

Decide whether a table is optimized for **readers (consumers)** or **writers (producers)** — you usually cannot maximize both on one table. Use the medallion architecture to separate concerns: optimize the bronze (ingest) layer for write throughput, the gold layer for consumer reads, with silver as the bridge.

Match layout to the dominant read pattern:
- **Point queries** (single record) — favor smaller files and indexes to find a needle in a haystack.
- **Range queries** (records within bounds) — favor clustering/sorting on the range column so files can be skipped.
- **Aggregations** (group-and-summarize) — like range queries; align partition/cluster keys to the grouping columns.

The through-line: align file size, partitioning, and clustering with how the data is consumed, and schedule maintenance (`OPTIMIZE`, `ANALYZE TABLE`) around your write cadence to avoid conflicts.

## Partitioning: usually don't, prefer liquid clustering

Delta supports Hive-style partitioning (`partition_by` / `PARTITIONED BY`), but it is easy to misuse and hard to undo. Rules of thumb:

- **Do not partition a table under ~1 TB total.**
- If you do partition, keep **each partition ≥ ~1 GB**.
- **Never partition on a high-cardinality column** (user_id, fine-grained timestamps) — it explodes into tiny files and crushes performance with file/directory listing overhead in cloud object stores. The most common sensible partition column is date.
- Changing a partition layout requires rewriting/replacing the table — so get it right or, better, use liquid clustering (below) and skip partitioning.

Overpartitioning is a leading cause of Delta performance problems. When partitioned, `OPTIMIZE`/`ZORDER` only cluster/compact *within* a partition, so a bad partition scheme also caps clustering gains.

## File sizes

- ~1 GB files suit large-scale, high-throughput, append-heavy bronze tables.
- 32–128 MB files help fine-grained reads (point queries) and merge-heavy tables (fewer rewritten rows per file).
- File size is ultimately set by how you run `OPTIMIZE`/`ZORDER` and by autotuning; see `references/tuning-settings.md` for the knobs (`delta.targetFileSize`, autotuning by workload/table size).

## OPTIMIZE (compaction) — fix the small-files problem

`OPTIMIZE` lists active files and combines small ones toward the target size (~1 GB by default). Streaming/microbatch writes and many small commits are the classic cause of small files; not compacting is the most common performance mistake. It is a **heavy I/O operation** (reads many files, writes new ones), so schedule it. Compacted output files are not data-change files, so a downstream streaming source ignores them.

```sql
OPTIMIZE example.orders;
OPTIMIZE example.orders WHERE order_date >= '2024-01-01';   -- scope to recent partitions
```

## Z-Ordering — multidimensional clustering for file skipping

`OPTIMIZE ... ZORDER BY (cols)` reorders data using a space-filling (Z-order) curve so that rows near each other in the chosen columns land in the same files. Per-file min/max statistics then align with the clusters, letting queries skip far more files — a big win for point queries and range queries that filter on **disjoint/uncorrelated** columns (e.g. customer_id + location).

Key behaviors:
- Pick columns you actually filter/join on; more than a few columns dilutes the benefit.
- **Not idempotent, but incremental**: with the *same* Z-order columns, unchanged partitions/tables are skipped on re-run. Changing the columns forces a full re-cluster.
- Clustering can make file sizes less uniform (it prioritizes co-location over strict sizing) — expected.
- When the table is partitioned, Z-order clusters only within each partition, so gains still depend on a good partition scheme.
- Producer cost: it's extra work that slows writes; only apply it if a downstream consumer benefits.

```sql
OPTIMIZE example.orders ZORDER BY (customer_id, order_date);
```

## Liquid clustering (CLUSTER BY) — the modern default

Liquid clustering (Delta Lake 3.0+) replaces Hive-style partitioning and Z-ordering for new tables. It uses a space-filling curve across the **whole table** (no partitions), and is generally the best fit when available.

- **Must be declared at table creation** (`CLUSTER BY`); it **cannot be added later** and is **incompatible with partitioning** (don't define both). Sets the `clusteringColumns` table property.
- You cannot `ZORDER` a liquid-clustered table separately — clustering happens during `OPTIMIZE`/writes.
- **Clustering keys can be changed later** with `ALTER TABLE ... CLUSTER BY (...)` (or `CLUSTER BY NONE` to remove); the change is applied on the next `OPTIMIZE`. This flexibility is the main advantage over partitioning.
- **Row-level concurrency**: `OPTIMIZE` can run during writes; conflicts only occur when two operations modify the same row — so you can largely stop scheduling jobs around each other.
- **Eager clustering**: new data under a threshold (512 GB by default) is best-effort clustered at write time, making it reliably incremental; final file sizes still come from `OPTIMIZE`.
- Requires Delta **writer version 7 / reader version 3** — older consumers may break during migration.
- For a huge initial load (>10 TB, e.g. a one-time CTAS), the first `OPTIMIZE` is slow and clustering quality can suffer — load in batches.

```sql
CREATE TABLE example.wikipages CLUSTER BY (id)
AS SELECT *, date(revisionTimestamp) AS articleDate FROM source_view;

ALTER TABLE example.wikipages CLUSTER BY (articleDate);  -- change keys anytime
OPTIMIZE example.wikipages;                              -- applies the new layout
```

## Statistics and data skipping (the highest-value lever)

Delta records per-file statistics (`numRecords`, `minValues`, `maxValues`, `nullCount`) in the `_delta_log` at write time. Spark uses them to:
- Answer `COUNT(*)`, `MIN`/`MAX` from metadata without reading data files.
- **Skip files** whose min/max range can't match a query predicate — the single most valuable tool for read performance.

Tuning:
- `delta.dataSkippingNumIndexedCols` (default 32) sets how many leading columns get statistics. **Lower it** for write-heavy tables you rarely SELECT (e.g. bronze→silver streams) to cut write overhead; **raise it** only for wide tables with varied query columns.
- Long strings (JSON blobs, article text) waste the stats budget and can skew `ZORDER` tasks. Move them **after** the indexed prefix with `ALTER TABLE ... CHANGE COLUMN <col> AFTER <other>` (or `FIRST` to pull a filter column into the prefix).
- On Databricks (DBR 8.3+), `ANALYZE TABLE` collects extra stats (distinct counts, avg/max length) for further gains.

```sql
ALTER TABLE example.wikipages SET TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'=5);
ALTER TABLE example.wikipages CHANGE articleDate FIRST;
ALTER TABLE example.wikipages CHANGE `text` AFTER revisionTimestamp;
```

Align partition/cluster layout and column order so that the columns you filter on drive file skipping.

## Bloom filter indexes

A Bloom filter index answers "value **probably** in this file, or **definitely not**" — a space-efficient hashmap index stored beside each data file. Works on Parquet or Delta (even with liquid clustering); Spark uses it automatically at read time if present.

- Create it **right after the table definition, before writing data**, so all data is indexed.
- You must know the column's distinct-value count ahead of time (pad it ~25% for growth) — it sets the hash length.
- `fpp` (false positive probability): lower = more accurate but larger/slower index. `maxExpectedFpp` (default 1.0 = off) drops the index if the computed fpp exceeds it.
- Supports numeric, datetime, string, and byte columns; **not** nested columns. Filters: `and`, `or`, `in`, `equals`, `equalsnullsafe`. Nulls are not indexed.

```python
from pyspark.sql.functions import countDistinct
raw = spark.table("example.wikipages").agg(countDistinct("id")).collect()[0][0]
num_items = int(raw * 1.25)
spark.sql(f"""CREATE BLOOMFILTER INDEX ON TABLE example.wikipages
              FOR COLUMNS (id OPTIONS (fpp=0.05, numItems={num_items}))""")
```

## Write-side automation (Databricks-specific; spreading to OSS Delta)

- **Autocompaction** (`delta.autoCompact.enabled`) runs `OPTIMIZE` after a commit within the same job — no separate maintenance job to conflict with a stream. Adds latency; **cannot ZORDER**; skip it under tight SLAs. Tune `spark.databricks.delta.autoCompact.maxFileSize` (default 128 MB) and `minNumFiles` (default 50).
- **Optimized writes** (`delta.optimizeWrites` / `spark.databricks.delta.optimizeWrites.enabled`) add a shuffle *before* writing to coalesce memory partitions into fewer files — especially helpful on partitioned tables. Adds write latency; skip for pure producer-optimized paths.

## VACUUM — always, even append-only

Failed/uncommitted writes leave orphaned file stubs, and `OPTIMIZE`/`DELETE`/`UPDATE` tombstone old files. `VACUUM` physically removes files past the retention window. **Vacuum even append-only tables.** Don't defer it — deferred cleanup has grown to millions of files and taken days to fix, plus it slows every read that lists those partitions. Schedule a daily/weekly job or fold it into the pipeline. Default retention is 7 days; do not shorten it below your longest concurrent reader / time-travel window.

## Quick checklist

1. Pick the objective (read vs. write) per table; use medallion layers to separate them.
2. Prefer **liquid clustering** (`CLUSTER BY`) over partitioning; declare it at create time on your filter/join columns.
3. Don't partition tables < 1 TB; never partition high-cardinality columns; keep partitions ≥ 1 GB.
4. Run **OPTIMIZE** to fix small files; add **ZORDER BY** on filter columns when not using liquid clustering.
5. Protect **data skipping**: keep filter columns in the stats prefix, move long strings out, tune `dataSkippingNumIndexedCols`.
6. Add a **Bloom filter index** for high-selectivity equality/`IN` lookups.
7. Consider **autocompaction / optimized writes** for streaming; mind the latency trade-off and SLAs.
8. **VACUUM** on a schedule (even append-only), never below your longest reader/time-travel window.

## References

- `references/tuning-settings.md` — config keys, defaults, and Databricks autotuning behavior.
- `references/internals.md` — transaction log, MVCC, atomicity, and checkpoints (from "Under the Sediments"): why statistics, tombstones, and VACUUM work the way they do.
