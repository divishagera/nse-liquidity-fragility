# Liquidity Fragility — distributed NSE liquidity analytics and stress testing

A PySpark pipeline that measures stock liquidity across the whole NSE cash market, builds a Liquidity Fragility Score from pre-stress data, stress-tests liquidation costs (scenario grid and Monte Carlo), validates the score out of sample on past market stress, and benchmarks Spark against pandas, Polars and DuckDB. Big Data Computing course project.

- **Results:** [`reports/SUMMARY.md`](reports/SUMMARY.md)
- **Every design decision:** [`docs/DECISIONS.md`](docs/DECISIONS.md)
- **Data feasibility:** [`docs/FEASIBILITY.md`](docs/FEASIBILITY.md)
- **Phase-by-phase plan:** [`PLAN.md`](PLAN.md)

## Requirements
- Linux or macOS, 8+ cores, 16 GB RAM, about 13 GB free disk for 2005–2025: Bronze 8.0 GB (7.3 GB of it the intraday dataset), Silver 1.4 GB, Gold 1.4 GB, and up to 1.6 GB of temporary benchmark copies.
- [uv](https://docs.astral.sh/uv/). Python 3.11 and every dependency are pinned (`pyproject.toml`, `uv.lock`).
- Java 17 for Spark 3.5. `make setup` downloads Temurin 17 into `.tools/` (no sudo), and `lf.spark` finds it itself (D-007).

## Setup
```
make setup      # Java 17 into .tools/ + uv sync
make test       # pytest (cluster tests skip unless a cluster is running)
make lint       # ruff
```

## Data
1. **NSE and AMFI (automatic, throttled, resumable):** `make ingest START=2005-01-01 END=2025-12-31`. This downloads daily bhavcopy (old format and UDiFF), delivery (MTO), corporate actions, NIFTY 50 / Smallcap 250 / Midcap 150, India VIX, AMFI market-cap lists and NSE reference files into `data/bronze/`, with a SHA-256 manifest in `data/meta/`.
   - At the recommended 3 s spacing this takes about 5–6 h per 10 years (2005–2015: ~5,900 requests).
   - Reruns fetch only what is missing.
   - For long backfills use `uv run python -m lf.ingest all --start … --end … --min-interval 3` (NSE drops connections after long fast bursts, D-035).
   - `uv run python -m lf.ingest coverage` writes `reports/ingest/coverage.md`.
2. **1-minute bars (manual):** download the public Kaggle "stock-market-india" dataset (2017–2020, 150 stocks + 9 indices) and extract it to `data/bronze/intraday_raw/extracted/` (`FullDataCsv/*.csv`, `master.csv`). See `docs/FEASIBILITY.md` §6.

Bronze is read-only after download (CLAUDE.md rule 5).

## Run the pipeline
`make all START=2005-01-01 END=2025-12-31` runs these steps in order:

| Step | Command | Output | Runtime (2005–2025, local[8]) |
|---|---|---|---|
| Silver | `uv run python -m lf.silver build` | `data/silver/` + `reports/tables/silver_qa.md` | ~6 min (daily, intraday, QA) |
| Stress regimes | `uv run python -m lf.regimes build` | `gold/regimes`, `reports/figures/regimes.png` | < 5 s |
| Daily features | `uv run python -m lf.features build` | `gold/features_daily`, `liquidity_beta`, … | 87 s |
| Intraday features | `uv run python -m lf.features intraday` | `gold/features_intraday`, `kyle_lambda_monthly` | 35 s |
| Fragility score | `uv run python -m lf.score build` | `gold/fragility_score` | 26 s |
| Stress test | `uv run python -m lf.stress calibrate`, `universe`, `grid`, `mc --P 1000` | `configs/scenarios.yaml`, `gold/scenarios`, `gold/mc_summary` | 13 s, 8 s, 20 s, 32 s |
| Validation | `uv run python -m lf.validate run` | `reports/tables/validation_*`, figures | 34 s |
| Streaming demo | `uv run python -m lf.streaming demo` | `reports/tables/streaming_demo.md` | 23 s |

The whole `make all` takes about 11 minutes (D-036).

- **Benchmarks:** `make bench` runs E1/E9, E2 and E4, takes about 30 min, and is best started detached. It writes `reports/benchmarks/`. Plug the laptop in: on low battery, power-saver mode slowed an earlier run by 1.6–3× (D-036).
- **Figures:** `make figures` regenerates every figure from Gold and `reports/benchmarks/results.jsonl`.
- **Memory:** run one heavy job at a time on a 16 GB machine. Long jobs are best started with `setsid nohup … &`.

## Local vs cluster
- All Spark sessions come from `lf.spark.get_spark(mode)`, with profiles in `configs/spark.yaml`. Local mode is `local[8]` with a 4 GB driver.
- Standalone cluster without containers (D-032): `make cluster-up N=2 [CORES=2 MEM=2g]` starts a master and N workers through `spark-class`, each pinned to its own E-cores. Check it with `make cluster-status` (UI at http://127.0.0.1:8080) and stop it with `make cluster-down`.
- Run a step on the cluster with `--mode cluster`, e.g. `uv run python -m lf.features build --mode cluster` or `uv run python -m lf.stress mc --P 1000 --mode cluster`.

## Layout
```
configs/          paths, Spark profiles, stress events + splits, scenarios, experiments
src/lf/ingest/    downloaders, manifest, coverage          (Phase 1–2)
src/lf/silver/    parsers, security master, adjustments, QA (Phase 3)
src/lf/baseline/  pandas / Polars / DuckDB features         (Phase 4)
src/lf/features/  Spark daily + intraday features, beta     (Phase 5–6)
src/lf/regimes/   stress events and splits                  (Phase 7)
src/lf/score/     fragility score, deterioration target     (Phase 8)
src/lf/stress/    cost model, scenario grid, Monte Carlo    (Phase 9)
src/lf/validate/  out-of-sample tests                       (Phase 10)
src/lf/bench/     benchmark harness                         (Phase 11)
src/lf/streaming/ replay + Structured Streaming             (Phase 12)
tests/            pytest, with hand-checkable values
reports/          tables, figures, benchmarks, SUMMARY.md
data/             bronze / silver / gold / meta (git-ignored)
```
