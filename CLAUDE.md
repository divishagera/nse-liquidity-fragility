# CLAUDE.md — Liquidity Fragility project (repo: `bdc/`)

## What this is
A Big Data Computing course project: a PySpark pipeline that measures stock liquidity across the whole NSE market, builds a Liquidity Fragility Score, stress-tests liquidation costs, validates the score out of sample on past market crashes, and benchmarks Spark against single-node tools. The full plan, phase by phase, is in `PLAN.md`. Read it before starting any phase.

## Rules
1. Work on **one phase at a time**, as named in the prompt. Don't start the next phase.
2. Use **plan mode** first; wait for approval before writing code.
3. All Spark jobs get their session from `lf.spark.get_spark()`. Never create sessions elsewhere.
4. Formulas must match **PLAN.md Appendix A** exactly. If one needs to change, stop and ask, then record it in `docs/DECISIONS.md`.
5. Never modify files in `data/bronze/`. Bronze is read-only after download.
6. Read column names from real files; don't assume NSE schemas from memory.
7. No look-ahead: scores use training-window data only. Keep the leakage test passing.
8. Develop with `--sample` (few symbols, few months) before full runs.
9. Every new function that computes a number gets a unit test with a hand-checkable value.
10. Throttle all downloads (≥ 1–2 s between requests) and make them resumable.
11. Keep notebooks for exploration only; logic lives in `src/lf/`.
12. Report results honestly, including weak or null results.

## Commands
```
make setup          # install dependencies (runs `make jdk`: project-local Java 17)
make test           # pytest
make lint           # ruff
make cluster-up N=2 # start Spark standalone with N workers
make cluster-down
make bench          # Phase 11 experiments (~2 h on AC; stops on battery)
make bench-resume   # continue a stopped bench, keeping configurations finished on AC
make dashboard      # reports/dashboard/ (index.html + plotly.min.js; no Spark); push → GitHub Pages
make all            # full pipeline
make figures        # regenerate figures
uv run python -m lf.ingest.probe all   # Phase 1 feasibility probe (see docs/FEASIBILITY.md)
make ingest START=2024-01-01 END=2024-12-31  # Phase 2 downloads → Bronze (python -m lf.ingest)
uv run python -m lf.ingest coverage    # coverage report → reports/ingest/coverage.md
uv run python -m lf.ingest verify      # rehash Bronze files against the manifest
uv run python -m lf.silver build --sample  # Phase 3 Silver on May–Aug 2024 (develop here)
make silver START=2019-01-01 END=2020-12-31  # Silver build + QA → reports/tables/silver_qa.md
uv run python -m lf.features build    # Phase 5: Silver → gold/features_daily etc. (2005–2025; --sample)
uv run python -m lf.features intraday # Phase 6: gold/features_intraday, kyle_lambda_monthly
uv run python -m lf.score build       # Phase 8: gold/fragility_score + reports/tables/score_summary.md
uv run python -m lf.stress {calibrate,universe,grid,sensitivity,mc --P 1000}  # Phase 9 (one step at a time)
uv run python -m lf.validate run      # Phase 10: reports/tables/validation_* and figures
uv run python -m lf.streaming demo    # Phase 12: replay + Structured Streaming, checked against batch
make bench                            # Phase 11 (~2 h; run detached with the lid-switch inhibitor, see Makefile); results in reports/benchmarks/
uv run python -m lf.silver qa          # QA report from data/silver/ only
uv run python -m lf.regimes build      # Phase 7: event dates, splits check, gold/regimes, regimes.png
uv run python -m lf.baseline.parity    # Phase 4: pandas vs Polars vs DuckDB on 50 securities × 2019–2020
```

## Key paths
- Data lake: `data/bronze`, `data/silver`, `data/gold` (git-ignored)
- Configs: `configs/*.yaml`
- Bronze manifest: `data/meta/bronze_manifest.sqlite` (outside Bronze; D-014)
- Decisions log: `docs/DECISIONS.md`
- Feasibility findings: `docs/FEASIBILITY.md`

## Status
| Phase | Name | Status | Notes |
|---|---|---|---|
| 0a | Repo and local environment | ✅ | Spark 3.5.10 on project-local Temurin 17; 16 tests pass (D-007–D-009) |
| 0b | Spark standalone cluster | ✅ | spark-class master + N pinned workers, no containers; features 98.5 s, MC P=1,000 95 s on 2 workers (D-032) |
| 1 | Feasibility check | ✅ | intraday GO (148/150); D-013 resolved in Phase 3 (security_master) |
| 2 | Ingestion → Bronze | ✅ | 2005–2025 complete: bhavcopy and delivery 5,208/5,208 days; long backfills at 3 s spacing (D-014–D-017, D-035, D-036) |
| 3 | Silver layer | ✅ | 2005–2025 built: 7.74M rows, 5,208 days, 3,040 equity securities; QA passes (442/7,733,115 ≥ ₹1, 0.0057%) (D-013, D-018–D-024, D-036) |
| 4 | Single-node baseline | ✅ | pandas/Polars/DuckDB agree to 7.4e-12 on 50 securities × 2019–2020; shared spec in lf/features/spec.py (D-025) |
| 5 | Daily features (Spark) | ✅ | 2005–2025 in 77 s (local[8], AC); cluster = local to 1.2e-14; Spark = pandas to 2.5e-13; beta weak (median abs. t-stat 1.13) (D-027, D-036, D-038); calendar join broadcast (D-041) |
| 6 | Intraday features | ✅ | 56.9M bars → RV, zero-volume, first/last 15 min, monthly Kyle's λ in 33 s; λ vs Amihud ρ 0.53 (D-033) |
| 7 | Stress regimes | ✅ | 7 events, S1–S4 non-overlapping; Adani (news) and small/mid 2024 (fall) are not NIFTY-rule events (D-006, D-023) |
| 8 | Fragility score | ✅ | S1–S4: 1,298–1,540 stocks; leakage test passes; supervised R² 0.02–0.16, S4 weights reverse (D-028, D-036) |
| 9 | Cost model + scenarios + Monte Carlo | ✅ | 7 events 2008–2024: k 1.13, s 0.33 (GFC s 0.74); grid 52.4M rows in 16 s; MC P=1,000 in 32 s, P=5,000 (3.59B paths) in 152 s, cluster = local row for row; calibrated = typical stress (COVID 1.52x, GFC 1.39x) (D-029, D-036, D-038) |
| 10 | Validation | ✅ | ρ: S1 −0.15 (COVID reverses), S2–S4 0.19–0.25 ≈ ADV baseline; beyond size: equal nothing, PCA negative, supervised positive; rank target ≈ 0 in S2–S4 (D-030, D-036, D-037) |
| 11 | Benchmarks | ✅ | Full E1–E9 on AC: 7.74M rows DuckDB 11.2 s, Polars 12.9, Spark 19.9, pandas 27.9; Spark level with pandas at ~2M rows, ahead from 3.9M; peaks at 2.7 GB vs 5–6 GB; E2 cluster 3.9–4.9x on 8 cores; E4 Parquet 6.7x CSV; E5 buckets now shuffle-free (broadcast calendar) but E5/E6/E7 times within thermal drift; E8 AQE −9% (D-031, D-036, D-039, D-041) |
| 12 | Streaming replay (stretch) | ✅ | minute-file replayer + 5-min windows/watermark; stream = batch (256/256 windows on 2020-03-23) (D-034) |
| 13 | Report assets | ✅ | make all (~11 min), make figures (figures + dashboard regenerated after deletion), make bench (~2 h, resumable), README, reports/SUMMARY.md, dashboard live on GitHub Pages with What-if, Screener, Validation and Market explorers, maths tested against Python (D-036, D-040, D-042) |
