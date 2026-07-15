# Spark performance config quick-reference

Key properties for tuning, with defaults and purpose. Set runtime-settable ones via `spark.conf.set(...)`; set startup-scoped ones in `spark-defaults.conf` or `spark-submit --conf`.

## Memory

| Property | Default | Purpose |
|----------|---------|---------|
| `spark.executor.memory` | varies | Total heap per executor; split ~60% execution / ~40% storage / 300 MB reserved. |
| `spark.memory.fraction` | 0.6 | Fraction of (heap − reserved) for execution+storage. |
| `spark.executor.memoryOverhead` | ~10% of executor memory | Off-JVM overhead (Python workers, containers). Raise for PySpark-UDF-heavy or K8s jobs. |
| `spark.executor.pyspark.memory` | unset | Caps memory for PySpark worker processes. |
| `spark.memory.offHeap.enabled` | false | Enable off-heap storage to cut GC pressure. Requires the size below. |
| `spark.memory.offHeap.size` | 0 | Bytes of off-heap memory; must be set when off-heap is enabled. |

Startup-scoped: `spark.executor.memory`, `spark.memory.offHeap.*`. Do not let the sum of memory settings exceed the VM's RAM.

## Parallelism and partitions

| Property | Default | Purpose |
|----------|---------|---------|
| `spark.sql.files.maxPartitionBytes` | 128 MB | Target size of an input partition when reading files. |
| `spark.sql.shuffle.partitions` | 200 | Partition count after a shuffle. Size to `ceil(shuffle_size / ~128MB)`, rounded to a multiple of total cores. Runtime-settable. |
| `spark.default.parallelism` | total cores | Default partition count for RDD operations. |

## Adaptive Query Execution

| Property | Default | Purpose |
|----------|---------|---------|
| `spark.sql.adaptive.enabled` | true (3.2+) | Master switch for AQE runtime re-optimization. |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | Collapse over-provisioned shuffle partitions at runtime. |
| `spark.sql.adaptive.skewJoin.enabled` | true | Auto-split skewed partitions in joins. |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5 | A partition is "skewed" at N× the median size. Lower it for large/frequently-skewed data. |
| `spark.sql.adaptive.autoBroadcastJoinThreshold` | 10 MB | AQE-era broadcast threshold; supersedes the non-adaptive one. |

## Joins

| Property | Default | Purpose |
|----------|---------|---------|
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB | Non-adaptive auto-broadcast size limit. `-1` disables auto-broadcast. |

SQL hints: `/*+ BROADCAST(t) */`, `/*+ SHUFFLE_MERGE(t) */`, `/*+ SHUFFLE_HASH(t) */`. PySpark: `broadcast(df)` from `pyspark.sql.functions`.

## Python/Arrow

| Property | Default | Purpose |
|----------|---------|---------|
| `spark.sql.execution.arrow.pyspark.enabled` | false | Arrow-based JVM↔Python transfer; big speedup for `pandas_udf` and `toPandas()`. |

## Storage levels (cache/persist)

`MEMORY_ONLY` (default for `cache()`), `MEMORY_ONLY_SER`, `MEMORY_AND_DISK`, `MEMORY_AND_DISK_SER` (best general choice for data > RAM), `DISK_ONLY`, `OFF_HEAP` (needs off-heap enabled). `_SER` = serialized ≈ compressed; cheaper on memory, costlier on CPU.

## Native accelerators

- Comet: `spark.sql.extensions=org.apache.comet.CometSparkSessionExtensions`, `spark.comet.enabled=true`, `spark.comet.exec.enabled=true` (JAR on classpath).
- Gluten (C++), Photon (Databricks), RAPIDS (GPU) — see each project's docs for enablement and operator coverage.
