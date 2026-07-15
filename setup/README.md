# Setup and Install

Three ways to get a local Apache Spark 4.0 environment running, mirroring the
"Setup and Install" chapter of *Learning Spark, 3rd Edition*. **All three run
Spark in `local[*]` master mode** — a single JVM that uses all your cores. No
cluster to provision, nothing to keep running.

Pick whichever fits how you like to work; the resulting environment is the
same.

## Choose your way

| Way | Prerequisites | Best for | Time to first query |
|---|---|---|---|
| **[Agentic](./agentic/)** | A coding agent (e.g. Claude Code) + Node.js | People who already use a coding agent and want it to do the setup | ~5 min |
| **[Pythonic](./python/)** | `uv` + Java 17 | Most people; a clean, reproducible, uv-managed local project | ~5 min |
| **[K8s](./k8s/)** | Docker + kind/minikube (or just Docker) | Container/orchestration workflows; a reproducible, shareable image | ~10 min |

Not sure? Start with the **[Pythonic way](./python/)** — it's the simplest
path to a working Spark, and the other two build on it.

## What you get, in all three

| | |
|---|---|
| Spark | 4.0.1 (`pyspark==4.0.1`), `local[*]` mode |
| Delta Lake | 4.0.0 (`delta-spark==4.0.0`) |
| Python | 3.10–3.12 |
| Java | 17+ (required by Spark 4) |

## Recommended interactive UI: JupyterLab

Across all three ways we recommend **JupyterLab** as the default way to
interact with Spark. It keeps a long-lived Spark session across notebook
cells, renders DataFrames as readable tables, and lets you iterate on
transformations without re-reading data each time — which matches how the
book's examples are meant to be explored.

Two alternatives are always available and documented alongside each way:

- **The `pyspark` shell** — a REPL with a pre-built `spark` session, ideal for
  quick one-liners (`pyspark --master 'local[*]'`).
- **Plain scripts** — `python your_script.py` (or `uv run python ...`), best
  for reproducible, version-controlled jobs.

Whichever UI you use, the **Spark UI** is available at
<http://localhost:4040> while a job is running.

## Verifying your setup

Each way includes a tiered `smoke_test.py`:

- **Tier 1 — core Spark:** builds a `local[*]` session and round-trips a
  DataFrame through Parquet. No network needed. This must pass.
- **Tier 2 — Delta Lake:** creates and reads a Delta table. On first run this
  downloads the Delta JARs from Maven Central, so it needs network access
  (the K8s image pre-fetches them at build time so it works offline).

A Tier 2 failure on a restricted network is an environment limitation, not a
broken Spark install — Tier 1 passing is what tells you the core environment
is good.
