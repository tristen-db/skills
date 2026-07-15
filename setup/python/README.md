# The Pythonic way — local Spark with uv

A `uv`-first local Apache Spark 4.0 environment. One tool manages the Python
version, the virtual environment, and every dependency from a single lockfile,
so the setup is reproducible on macOS and Linux.

Spark runs in `local[*]` master mode — a single JVM that uses all of your
cores. No cluster, no daemons, nothing to start or stop.

| | |
|---|---|
| Spark | 4.0.1 (`pyspark==4.0.1`) |
| Delta Lake | 4.0.0 (`delta-spark==4.0.0`) |
| Python | 3.10–3.12 |
| Java | 17+ (required by Spark 4) |
| Interactive UI | JupyterLab (recommended), plus the `pyspark` shell |

## Prerequisites

- **`uv`** — install from <https://docs.astral.sh/uv/>:
  ```bash
  curl -LsSf https://astral.sh/uv/install.sh | sh
  ```
  `uv` installs a matching Python for you, so you do **not** need a system
  Python.
- **Java 17+** — Spark 4 runs on the JVM.
  - **macOS:** `brew install openjdk@17`, then point Spark at it:
    ```bash
    export JAVA_HOME=/opt/homebrew/opt/openjdk@17   # Apple Silicon
    # export JAVA_HOME=/usr/local/opt/openjdk@17    # Intel macs
    ```
  - **Linux:** `sudo apt-get install openjdk-17-jdk` (Debian/Ubuntu) or
    `sudo dnf install java-17-openjdk-devel` (Fedora/RHEL), then:
    ```bash
    export JAVA_HOME=$(dirname "$(dirname "$(readlink -f "$(which java)")")")
    ```
  Add the `export JAVA_HOME=...` line to your shell profile
  (`~/.zshrc`, `~/.bashrc`) so it persists.

## Quickstart (5 commands)

```bash
# 1. Install uv (skip if you already have it)
curl -LsSf https://astral.sh/uv/install.sh | sh

# 2. Install the pinned dependencies (creates .venv from uv.lock)
uv sync

# 3. Confirm Java 17+ is on PATH and JAVA_HOME is set
java -version                       # should print 17.x or newer

# 4. Verify the environment end to end
uv run python smoke_test.py

# 5. Start the recommended interactive UI
uv run jupyter lab
```

If you have `make`, the same steps are `make setup`, `make test`, `make lab`.

## What the smoke test checks

`smoke_test.py` runs in two tiers so a Delta or network problem never looks
like a broken Spark install:

- **Tier 1 — core Spark.** Builds a `local[*]` session, creates a DataFrame,
  and round-trips it through Parquet. No network access required. This must
  pass for your environment to be usable.
- **Tier 2 — Delta Lake.** Creates, appends to, and reads a Delta table via
  `configure_spark_with_delta_pip`. On first run this **downloads the Delta
  Lake JARs from Maven Central** (`repo1.maven.org`). On a restricted network
  (corporate proxy or air-gapped host) this tier fails to resolve the JARs
  even though Spark itself is healthy — the failure message explains how to
  point Spark at a proxy or internal Maven mirror. On an unrestricted network
  it passes with no extra setup.

Run only the core tier when you are offline or behind a strict proxy:

```bash
uv run python smoke_test.py --skip-delta
```

The script exits `0` only if every tier that ran passed, so it works in CI.

## Using the environment

- **JupyterLab (recommended):** `uv run jupyter lab` — a notebook UI that
  keeps a long-lived Spark session across cells and renders DataFrames as
  tables. While a Spark job is running, the Spark UI is at
  <http://localhost:4040>.
- **PySpark shell:** `uv run pyspark --master 'local[*]'` — a REPL with a
  pre-built `spark` session, good for quick one-liners.
- **Scripts:** `uv run python your_script.py` — build your own
  `SparkSession` (see `smoke_test.py` for the exact Delta configuration).

## Makefile targets

| Target | What it does |
|---|---|
| `make setup` | `uv sync` — install the pinned dependencies |
| `make test` | Run the full tiered smoke test |
| `make test-core` | Run only Tier 1 (skip Delta/Maven) |
| `make lab` | Launch JupyterLab |
| `make shell` | Open the PySpark REPL in `local[*]` mode |
| `make clean` | Remove `.venv` and Python caches |

## Troubleshooting

- **`JAVA_HOME is not set` / `Unable to find java`** — install Java 17 and
  export `JAVA_HOME` as shown above, then re-run.
- **`UnsupportedClassVersionError` or a Java-version complaint** — Spark 4
  needs Java 17+. Check `java -version`; if it is older, install and point
  `JAVA_HOME` at openjdk@17.
- **Tier 2 fails with `DATA_SOURCE_NOT_FOUND: delta`** — the Delta JARs could
  not be downloaded. This is a network/Maven issue, not a Spark problem; see
  the Tier 2 note above. Tier 1 passing means your Spark install is fine.
