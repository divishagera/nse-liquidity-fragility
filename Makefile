# Common commands for the Liquidity Fragility project (see CLAUDE.md).
# Java 17 is found by lf.spark itself (DECISIONS D-007); `make jdk` provides a project-local copy.

.PHONY: setup jdk test lint format clean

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

clean:
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
