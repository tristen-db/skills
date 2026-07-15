# The Agentic way — bootstrap Spark with a coding agent

Let a coding agent do the setup for you. You install an agent, add the
`spark-ignition/skills` skills, and paste one bootstrap prompt. The agent
installs the prerequisites (Java 17, `uv`, `pyspark`, `delta-spark`), creates
the project, and runs a smoke test to prove it works.

This is the fastest way to a working environment if you already live in a
coding agent — and it doubles as a demonstration of the skills in this repo.

| | |
|---|---|
| Spark | 4.0.1 (`local[*]` mode) |
| Delta Lake | 4.0.0 |
| Python | 3.10–3.12 (managed by `uv`) |
| Java | 17+ |
| Interactive UI | JupyterLab (recommended) |

## Step 1 — Install a coding agent

**Claude Code** (primary example):

```bash
npm install -g @anthropic-ai/claude-code
```

Then run `claude` in your terminal. See
<https://docs.claude.com/en/docs/claude-code> for setup and authentication.

**Alternatives.** Any agent that can run shell commands and read skills/rules
files works — for example Cursor, Codex CLI, or GitHub Copilot in agent mode.
The bootstrap prompt below is agent-agnostic; the skills follow the portable
`AGENTS.md` convention so they apply regardless of which agent you use.

## Step 2 — Add the Spark skills

From the directory where you want your Spark project to live:

```bash
npx skills add spark-ignition/skills
```

This makes the repo's Spark skills available to your agent.

## Step 3 — Paste the bootstrap prompt

Paste the following to your agent verbatim:

```
Set up a local Apache Spark 4.0 development environment for me, following the
Learning Spark, 3rd Edition conventions. Do this step by step and stop to tell
me if anything needs my input:

1. Check prerequisites. Confirm Java 17+ is installed and JAVA_HOME is set
   (Spark 4 requires Java 17+). If Java is missing, install OpenJDK 17
   (macOS: `brew install openjdk@17`; Debian/Ubuntu: openjdk-17-jdk;
   Fedora/RHEL: java-17-openjdk-devel) and tell me the JAVA_HOME line to add
   to my shell profile. Confirm `uv` is installed; if not, install it from
   https://astral.sh/uv.

2. Create the project. In the current directory, create a uv project targeting
   Python >=3.10,<3.13 with these pinned dependencies: pyspark==4.0.1,
   delta-spark==4.0.0, jupyterlab>=4.2. Run `uv sync`.

3. Add a CLAUDE.md (and an AGENTS.md with the same content) capturing the
   project conventions: Spark 4.0, local[*] master mode, uv for dependency
   management, JupyterLab as the interactive UI, and where example code lives.

4. Write a tiered smoke test at smoke_test.py:
   - Tier 1 (core Spark, no network): build a local[*] SparkSession, create a
     DataFrame, write it to Parquet, read it back, and assert the row count.
   - Tier 2 (Delta Lake): using delta's configure_spark_with_delta_pip, create
     a Delta table, append to it, and read it back. Note in the code that the
     first run downloads Delta JARs from Maven Central and will fail on a
     restricted network even when Spark itself is healthy.
   Make the script exit non-zero if any tier that ran fails, and support a
   --skip-delta flag.

5. Run `uv run python smoke_test.py` and show me the output. If Tier 1 passes,
   the environment is ready. If Tier 2 fails with a Maven/JAR download error,
   explain that this is a network limitation, not a Spark problem.

6. Tell me the commands to start JupyterLab (`uv run jupyter lab`) and the
   PySpark shell (`uv run pyspark --master 'local[*]'`), and that the Spark UI
   is at http://localhost:4040 while a job runs.
```

## Step 4 — Verify

The agent runs the smoke test for you. You want to see **Tier 1 PASS**; that
means core Spark works. If Tier 2 (Delta) fails with a Maven/JAR download
error, that's a restricted-network limitation, not a broken install — see the
Pythonic way's README for details.

Then start working:

```bash
uv run jupyter lab      # recommended interactive UI
```

## Project rules template

Drop [`AGENTS.md`](./AGENTS.md) into your project root so any agent picks up
the Spark 4 conventions. Claude Code reads `CLAUDE.md`; other agents read
`AGENTS.md`. The two files are identical here — keep one as the source of
truth and symlink or copy the other:

```bash
cp AGENTS.md CLAUDE.md        # or: ln -s AGENTS.md CLAUDE.md
```

## Prefer to do it by hand?

The agentic way just automates the [Pythonic way](../python/). If you'd rather
run the steps yourself, follow that README — the result is the same project.
