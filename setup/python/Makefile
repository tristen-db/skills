# Local Apache Spark 4.0 environment — the Pythonic way.
#
# Targets:
#   make setup   Install the pinned dependencies with uv.
#   make test    Run the tiered smoke test (core Spark + Delta Lake).
#   make lab     Launch JupyterLab (recommended interactive UI).
#   make shell   Open the plain PySpark REPL in local[*] mode.
#
# All targets run through `uv run`, so they use the project's pinned,
# isolated environment — no manual venv activation required.

.PHONY: setup test test-core lab shell clean help
.DEFAULT_GOAL := help

setup: ## Install pinned dependencies into a local uv-managed environment
	uv sync

test: ## Run the full tiered smoke test (Tier 1 core Spark + Tier 2 Delta)
	uv run python smoke_test.py

test-core: ## Run only Tier 1 (core Spark); skip the Delta/Maven tier
	uv run python smoke_test.py --skip-delta

lab: ## Launch JupyterLab (Spark UI available at http://localhost:4040 while a job runs)
	uv run jupyter lab

shell: ## Open the interactive PySpark shell in local[*] mode
	uv run pyspark --master 'local[*]'

clean: ## Remove the uv environment and Python caches
	rm -rf .venv
	find . -type d -name __pycache__ -prune -exec rm -rf {} +

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}'
