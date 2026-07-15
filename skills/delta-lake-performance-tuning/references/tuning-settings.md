# Delta Lake tuning settings reference

Table properties (`delta.*`, set via `TBLPROPERTIES`) and Spark/Databricks configs (`spark.databricks.delta.*`) referenced by the skill, with defaults and behavior. Sourced from *Delta Lake: The Definitive Guide*, Ch. 10. Items marked **(DBR)** are Databricks-specific implementations that may not exist in every OSS Delta release; confirm against your runtime's docs.

## File sizing

| Setting | Default | Behavior |
|---------|---------|----------|
| `delta.targetFileSize` | ~1 GB (via OPTIMIZE) | Target size OPTIMIZE compacts toward. |
| `delta.tuneFileSizesForRewrites` **(DBR 8.2+)** | off | When true, if ≥9 of the last 10 ops were merges, lowers the target file size to speed merge-heavy writes. |
| Table-size autotuning **(DBR 8.4+)** | on | Sets `delta.targetFileSize` by table size: < ~2.5 TB → 256 MB; > 10 TB → 1 GB; linear scale between. |

Manual file-size guidance: ~1 GB for large append-heavy (bronze) tables; 32–128 MB for point-query / merge-heavy tables.

## Data-skipping statistics

| Setting | Default | Behavior |
|---------|---------|----------|
| `delta.dataSkippingNumIndexedCols` | 32 | Number of leading columns statistics are collected on. Lower for write-heavy tables rarely queried; raise for wide, varied-query tables. |
| `ANALYZE TABLE <t> COMPUTE STATISTICS` **(DBR 8.3+)** | — | Collects extra stats (distinct counts, avg/max length) beyond the per-file min/max/nullCount written automatically. |

Reorder columns so filter columns are in the indexed prefix and long strings are after it:
```sql
ALTER TABLE t SET TBLPROPERTIES ('delta.dataSkippingNumIndexedCols'=5);
ALTER TABLE t CHANGE <filterCol> FIRST;
ALTER TABLE t CHANGE <longTextCol> AFTER <someCol>;
```

## Autocompaction (DBR; expanding to OSS Delta)

| Setting | Default | Behavior |
|---------|---------|----------|
| `delta.autoCompact.enabled` | off | Runs OPTIMIZE after a commit within the same job. Cannot ZORDER. Adds latency — avoid under tight SLAs. |
| `spark.databricks.delta.autoCompact.maxFileSize` | 128 MB | Target output size for autocompaction. |
| `spark.databricks.delta.autoCompact.minNumFiles` | 50 | Minimum file count before autocompaction triggers. |

## Optimized writes (DBR; may expand to OSS Delta)

| Setting | Default | Behavior |
|---------|---------|----------|
| `delta.optimizeWrites` (table) | off | Adds a shuffle before writing to coalesce memory partitions into fewer files. Best on partitioned tables. Adds write latency. |
| `spark.databricks.delta.optimizeWrites.enabled` (session) | off | Applies the above to all newly created tables in the session. |

## Bloom filter index

```sql
CREATE BLOOMFILTER INDEX ON TABLE <t>
FOR COLUMNS (<col> OPTIONS (fpp=0.05, numItems=<distinct_count_padded>));
```
- `fpp` — false positive probability; lower = more accurate but larger/slower index.
- `maxExpectedFpp` — default 1.0 (disabled); if set in [0,1) and the computed fpp exceeds it, the index is not written and reads fall back to normal scanning.
- Columns: numeric, datetime, string, byte (not nested). Filters: `and`, `or`, `in`, `equals`, `equalsnullsafe`. Nulls not indexed.

## Liquid clustering

- `CLUSTER BY (cols)` at `CREATE TABLE` only — cannot be added later; incompatible with partitioning. Sets the `clusteringColumns` table property.
- `ALTER TABLE <t> CLUSTER BY (cols)` / `CLUSTER BY NONE` — change or drop keys later; applied on next `OPTIMIZE`.
- Eager clustering threshold: 512 GB (best-effort clustering of new data at write time below this).
- Protocol requirement: writer version 7, reader version 3.

## VACUUM

- Default retention: 7 days. Never shorten below the longest concurrent reader / time-travel window you rely on. Run on a daily/weekly schedule, even for append-only tables (uncommitted-write stubs still accumulate).
