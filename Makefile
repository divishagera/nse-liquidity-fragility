# Common commands for the Liquidity Fragility project (see CLAUDE.md).
# Java 17 is found by lf.spark itself (DECISIONS D-007); `make jdk` provides a project-local copy.

.PHONY: setup jdk test lint format ingest silver regimes all figures dashboard bench bench-resume cluster-up cluster-down cluster-status clean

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

# Phase 13: the whole pipeline from Bronze, one heavy job at a time (ingest is separate: network).
all:
	uv run python -m lf.silver build --start $(START) --end $(END)
	uv run python -m lf.regimes build
	uv run python -m lf.features build --start $(START) --end $(END)
	uv run python -m lf.features intraday
	uv run python -m lf.score build
	uv run python -m lf.stress calibrate
	uv run python -m lf.stress universe
	uv run python -m lf.stress grid
	uv run python -m lf.stress sensitivity
	uv run python -m lf.stress mc --P 1000
	uv run python -m lf.validate run
	uv run python -m lf.streaming demo
	uv run python -m lf.dashboard build

# Phase 13: every figure in reports/ from Gold and reports/benchmarks/results.jsonl, and the dashboard.
figures:
	uv run python -m lf.regimes build
	uv run python -m lf.validate run
	uv run python -m lf.bench.analyse
	uv run python -m lf.dashboard build

# Phase 13: reports/dashboard/index.html, one offline page from Gold and reports (D-040).
dashboard:
	uv run python -m lf.dashboard build

# Phase 11: E1-E9 as in PLAN.md (D-031, D-036, D-039), 2-3 h on AC power (refused on battery).
# Start it detached, plugged in, with suspend and lid-close suspend blocked:
#   setsid nohup systemd-inhibit --what=idle:sleep:handle-lid-switch make bench > data/meta/bench.log 2>&1 &
# bench starts a fresh results.jsonl (the committed one stays in git); bench-resume continues an
# interrupted run, keeping configurations already finished on AC. Parts, so the copies fit on disk.
bench:
	rm -f reports/benchmarks/results.jsonl data/bench/meta.json
	$(MAKE) bench-resume

bench-resume:
	uv run python -m lf.bench.prepare --only subsets
	uv run python -m lf.bench.run --only E1,E2,E3 --resume
	rm -rf data/bench/subsets
	uv run python -m lf.bench.prepare --only e4
	uv run python -m lf.bench.run --only E4 --resume
	uv run python -m lf.bench.prepare --cleanup
	uv run python -m lf.bench.prepare --only e5
	uv run python -m lf.bench.run --only E5 --resume
	uv run python -m lf.bench.prepare --cleanup
	uv run python -m lf.bench.run --only E6,E7,E8 --resume
	uv run python -m lf.bench.analyse

# Phase 0b: Spark standalone cluster without containers (D-032); workers pinned to E-cores 8-15.
N ?= 2
CORES ?= 2
MEM ?= 2g
cluster-up:
	scripts/cluster.sh up $(N) $(CORES) $(MEM)

cluster-down:
	scripts/cluster.sh down

cluster-status:
	scripts/cluster.sh status

clean:
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
