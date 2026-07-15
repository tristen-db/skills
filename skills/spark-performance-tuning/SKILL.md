---
name: spark-performance-tuning
description: Tune and optimize Apache Spark application performance (Spark 3.x/4.x). Use when writing or reviewing Spark code for efficiency, diagnosing slow jobs, OOM errors, data skew, or excessive shuffle, or choosing configs for memory, parallelism, partitioning, caching, and joins. Covers SparkConf vs runtime config and precedence, driver/executor memory tuning, shuffle-partition sizing, Adaptive Query Execution (AQE), join strategies and hints, caching/persistence storage levels, native accelerators, and reading the Spark UI.
---

# Optimizing and Tuning Spark Applications

Apply this when authoring performance-sensitive Spark or reviewing code for cost/speed. Modern Spark (3.x+) with AQE removes much of the old manual tuning — enable it first, then tune what remains.

## Configuration: where to set it and what wins

Three ways to set properties, in increasing precedence (later overrides earlier):

1. `conf/spark-defaults.conf` — applies to the whole cluster and every app.
2. `spark-submit --conf key=value` — per submission, command line.
3. `SparkSession` config in the application — per app/session, highest precedence.

```python
spark = (SparkSession.builder
    .appName("app")
    .config("spark.executor.memoryOverhead", "2g")
    .config("spark.sql.execution.arrow.pyspark.enabled", "true")  # fast JVM<->Python
    .getOrCreate())
spark.conf.set("spark.sql.shuffle.partitions", "197")  # runtime-settable
```

**Not everything is runtime-settable.** Some properties must be set before the session/executors start (cluster- or submit-level) and have no effect when set on a live `SparkSession`. On shared clusters prefer session-level config so apps don't fight over global settings. When a config seems ignored, suspect it needs to be set at startup scope.

## Executor memory model

`spark.executor.memory` splits into: execution (~60%, for shuffles/joins/sorts/aggregations), storage (~40%, for cached data), and ~300 MB reserved (OOM safeguard). Execution and storage borrow from each other on demand. A rough heuristic is ~4 GB RAM per core (standard cloud VM), but do not assume "task needs 4 GB, core has 4 GB, therefore fine" — overhead and GC pressure from adjacent tasks make that crash.

Two allocations that sit **outside** this pool and are common OOM causes when forgotten:

- `spark.executor.memoryOverhead` — off-JVM overhead (container tooling, Python interpreters for PySpark UDFs, K8s containers). Increase it when PySpark UDF-heavy or running on Kubernetes.
- Off-heap: enable `spark.memory.offHeap.enabled=true` **and** set `spark.memory.offHeap.size`. Reduces GC pressure for high-memory / high-shuffle apps by moving data outside the JVM.

Never set the memory knobs so their sum exceeds the executor's available RAM — verify combined totals before applying.

## Maximizing parallelism and partition sizing

A partition is the atomic unit of parallelism — one core runs one task on one partition. Aim for **at least as many partitions as total executor cores** so no core sits idle; use a multiple of core count when data is large.

- Input partition size: `spark.sql.files.maxPartitionBytes` (default 128 MB).
- Shuffle partition count: `spark.sql.shuffle.partitions` (default 200).

Size shuffle partitions to the data: `ceil(total_shuffle_size / target_partition_size)`, rounded up to a multiple of core count. Estimating target ~128 MB per partition is a reasonable start.

**Skew ordering rule (memorize):** too many > too few > way too many > way too few. Err slightly small. Way-too-many partitions floods the driver with task overhead and tiny files; way-too-few causes OOM. Partitioning a DataFrame by a key can create skew — prefer a general shuffle-partition count over key partitioning unless the key is well-distributed.

## Adaptive Query Execution — enable it first

AQE (Spark 3.0+) re-optimizes the plan *during* execution using real runtime statistics, eliminating most manual shuffle tuning. Enable it and set a generous shuffle-partition ceiling; AQE coalesces down at runtime.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "1000")   # high ceiling; AQE coalesces
```

Three features to know:

- **Dynamic partition coalescing** — collapses an over-provisioned partition count (e.g. 200 → 40) after a shuffle based on actual data volume. Don't abuse this by setting the ceiling to 100,000 "to be safe": Spark still plans for that many first, then replans, and the cumulative cost adds up. Set a ballpark that fits the largest stage.
- **Skew join handling** — automatically applies a salted-join split to oversized partitions. Tune `spark.sql.adaptive.skewJoin.skewedPartitionFactor` (default 5 = multiples of median partition size) if partitions are large or skew is frequent.
- **Runtime join conversion** — mid-query, Spark can switch a sort-merge join to a broadcast or shuffled-hash join when it discovers one side is small.

## Join strategies and hints

- **Broadcast hash join** — best when one side is small enough to fit in executor memory; the small side is shipped to every executor, avoiding a shuffle of the large side. Auto-triggers under `spark.sql.autoBroadcastJoinThreshold` (default 10 MB); with AQE use `spark.sql.adaptive.autoBroadcastJoinThreshold`.
- **Sort-merge join** — default for two large datasets on a sortable key; sort phase then merge phase.
- **Shuffle hash join** — an alternative AQE may convert to at runtime.

An explicit broadcast hint still helps by skipping the size computation, but misapplied hints (broadcasting something too large) hurt. Hints:

```python
from pyspark.sql.functions import broadcast
df_large.join(broadcast(df_small), "user_id")
```
```sql
SELECT /*+ BROADCAST(t1) */ ...      -- also: SHUFFLE_MERGE(t1), SHUFFLE_HASH(t1)
```

Reducing shuffle is the biggest lever: shuffles back `groupBy`, `join`, `agg`, `sortBy`, `reduceByKey` and force stage boundaries. Filter and aggregate early, broadcast small sides, and keep shuffle partitions right-sized.

## Caching and persistence — and when NOT to

Cache only a DataFrame/table you reference **multiple times**; a single-use dataset gains nothing and wastes memory. Caching is lazy — it populates only when an action touches every record (`count()` fully caches; `take(1)` caches one partition). Partitions cache all-or-nothing per partition; partial fits still recompute the uncached remainder.

```python
from pyspark import StorageLevel
df.cache()                                   # = MEMORY_AND_DISK
df.persist(StorageLevel.MEMORY_AND_DISK_SER) # good default for large data
df.unpersist()                               # free it when done
spark.catalog.clearCache()                   # drop everything
```
```sql
CACHE TABLE orders OPTIONS('storageLevel' 'MEMORY_AND_DISK');
UNCACHE TABLE orders; CLEAR CACHE;
```

Storage levels: `MEMORY_ONLY` (default `cache`, recomputes on overflow), `MEMORY_AND_DISK`, `MEMORY_AND_DISK_SER` (best general choice for data larger than RAM), `DISK_ONLY`, `OFF_HEAP`. Use `_SER` variants when memory-bound (serialized ≈ compressed); avoid serialization when CPU-bound. NVMe SSDs make disk persistence genuinely fast.

**Do not cache Delta/Iceberg tables reflexively.** These formats do heavy data/partition skipping and read as few files as possible; reading just the needed partitions each time can beat caching the whole table. Confirm with the Spark UI / query plan before caching them.

## Native accelerators

Vectorized, non-JVM execution engines can dramatically speed CPU-bound jobs. Add the engine JAR to the classpath, then enable via config; each falls back to Spark for unsupported operators (check coverage).

- **Apache Comet** (Rust/DataFusion), **Gluten** (C++) — open source CPU engines.
- **Photon** — Databricks proprietary; higher unit cost but often lower total cost via faster execution.
- **NVIDIA RAPIDS** — GPU acceleration where GPUs are available.

```python
spark.conf.set("spark.sql.extensions", "org.apache.comet.CometSparkSessionExtensions")
spark.conf.set("spark.comet.enabled", "true")
spark.conf.set("spark.comet.exec.enabled", "true")
```

## Reading the Spark UI

Spark splits work into jobs (per action) → stages (split at each shuffle/wide transformation) → tasks (one per partition per core). Diagnostic tabs:

- **Stages** — task-level shuffle read/write, spill, GC. If a stage's **max task time ≫ median**, you have data skew.
- **Executors** — per-executor memory/disk/GC and shuffle I/O; spot idle or overloaded executors.
- **SQL/DataFrame** — the physical plan DAG with per-operator row counts; AQE actions (coalescing, join switches) appear here when they fire.
- **Storage** — what is cached and how much space it uses.
- **Structured Streaming** — input rate vs. processing rate and batch duration (name your streams so they're identifiable).

For heavier tuning, the **Dataflint** add-on (`--packages io.dataflint:dataflint-spark4_2.13:0.8.8 --conf spark.plugins=io.dataflint.spark.SparkDataflintPlugin`) overlays a waterfall view, heat maps, and straggler/skew alerts on the same data.

## Quick checklist

1. AQE on (`adaptive.enabled`, `coalescePartitions`, `skewJoin`) with a generous shuffle-partition ceiling.
2. Shuffle partitions ≈ multiple of total cores; err small.
3. Broadcast the small side of a join; filter/aggregate before shuffles.
4. Cache only multi-use data; skip caching well-skipped Delta/Iceberg tables.
5. Size executor memory including overhead/off-heap; don't exceed VM RAM.
6. Prefer built-ins / `pandas_udf` + Arrow over plain Python UDFs.
7. Consider a native accelerator (Comet/Gluten/Photon) for CPU-bound jobs.
8. Use the Spark UI Stages tab (max vs. median task time) to find skew.
