# Common commands for the Liquidity Fragility project (see CLAUDE.md).
# Java 17 is found by lf.spark itself (DECISIONS D-007); `make jdk` provides a project-local copy.

.PHONY: setup jdk test lint format ingest silver regimes clean

setup: jdk
	uv sync

jdk:
	@scripts/fetch_jdk17.sh

test:
	uv run pytest

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff check --fix .
	uv run ruff format .

# Phase 2: raw files into data/bronze/ (resumable; reruns fetch only what is missing).
START ?= 2005-01-01
END ?= 2025-12-31
ingest:
	uv run python -m lf.ingest all --start $(START) --end $(END)

# Phase 3: Bronze -> data/silver/ and reports/tables/silver_qa.md (`--sample` for development).
silver:
	uv run python -m lf.silver build --start $(START) --end $(END)

# Phase 7: stress events, train/test splits, gold/regimes, reports/figures/regimes.png.
regimes:
	uv run python -m lf.regimes build

clean:
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
