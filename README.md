# skills

A collection of Apache Spark skills for use with your everyday coding — companion material for **Learning Spark, 3rd Edition** (O'Reilly; Denny Lee, Tristen Wentling, Scott Haines).

These are [Claude Code](https://docs.claude.com/en/docs/claude-code)–compatible skills that teach coding agents to write correct, modern Spark (PySpark + Spark SQL, Spark 4.x) and to tune it for performance. They distill the book's guidance into concise, imperative instructions an agent can apply while writing or reviewing your Spark code.

## Install

Using the [`skills` CLI](https://github.com/vercel-labs/skills):

```bash
# Install all skills from this repo
npx skills add spark-ignition/skills

# Install a single skill
npx skills add spark-ignition/skills --skill spark-authoring

# See what's available without installing
npx skills add spark-ignition/skills --list
```

### Manual install (plain git / Claude Code)

No CLI required — copy the skill directories into your agent's skills location:

```bash
git clone https://github.com/spark-ignition/skills.git
cp -r skills/skills/spark-authoring ~/.claude/skills/        # project or user skills dir
```

Each skill is a self-contained directory under `skills/` with a `SKILL.md` (and optional `references/`); copy the ones you want.

## Available skills

| Skill | What it does | Source |
|-------|--------------|--------|
| [`spark-authoring`](skills/spark-authoring) | Author correct, modern Spark: SparkSession, explicit schemas, SQL↔DSL equivalence, parameterized SQL, managed vs. unmanaged tables, views, INSERT/CTAS/OVERWRITE, UPDATE/DELETE/MERGE, Variant, catalog navigation — plus a tested-pitfalls reference. | Learning Spark 3e, Ch. 2 & 3 |
| [`spark-performance-tuning`](skills/spark-performance-tuning) | Tune Spark: config precedence, executor memory model, shuffle-partition sizing, AQE, join strategies & hints, caching/storage levels (and when not to cache), native accelerators, reading the Spark UI. | Learning Spark 3e, Ch. 7 |
| [`delta-lake-performance-tuning`](skills/delta-lake-performance-tuning) | **Bonus.** Delta table layout & tuning: read/write objectives, partitioning vs. liquid clustering, OPTIMIZE/compaction, Z-ordering, file sizes, data-skipping statistics, Bloom filter indexes, autocompaction/optimized writes, VACUUM. | Bonus — *Delta Lake: The Definitive Guide*, Ch. 10 (Performance Tuning), **not** Learning Spark 3e |

## Roadmap

- **`spark-advanced-operations`** *(planned, not yet written)* — deeper coverage of advanced Spark operations (window functions, complex/nested-type manipulation, UDFs and `pandas_udf`, higher-order functions, streaming patterns).

More skills from the book's co-authors are on the way. Contributions and issues welcome.

## About

Part of the `spark-ignition` companion resources for *Learning Spark, 3rd Edition*. The `spark-authoring` and `spark-performance-tuning` skills are distilled directly from the book; the `delta-lake-performance-tuning` skill is a clearly-labeled bonus based on the author's *Delta Lake: The Definitive Guide*, Chapter 10 (with transaction-log internals drawn from that book's "Under the Sediments" chapter).
