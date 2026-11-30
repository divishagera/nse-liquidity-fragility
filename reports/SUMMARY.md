# Liquidity Fragility — summary of results

Cut-down scope agreed for a 5-hour finish (DECISIONS D-026): data window **2016–2025**; intraday (Phase 6), streaming (Phase 12) and the container cluster (Phase 0b) dropped; Monte Carlo up to P = 1,000; benchmarks E1, E2, E4, E9 on one host in Spark local mode. Every number below comes from a committed table or log; decisions are in [`docs/DECISIONS.md`](../docs/DECISIONS.md).

## Data (Phases 1–3)

| Item | Value | Source |
|---|---|---|
| Bronze, 2016–2025 | 2,477 of 2,477 trading days of bhavcopy and delivery files (100%); NIFTY 50/Smallcap 250/Midcap 150, India VIX, corporate actions, 33 AMFI lists | [`reports/ingest/coverage.md`](ingest/coverage.md) |
| Silver daily | 4,296,941 security-days, 2,477 days, 3,167 securities (EQ/BE/BZ), 909 corporate-action adjustments | [`reports/tables/silver_qa.md`](tables/silver_qa.md) |
| Silver QA gate | 76 of 4,294,293 returns beyond ±50% at closes ≥ ₹1 (0.0018% < 0.01%); 0 duplicate keys | same |
| Lake size | Bronze 7.8 GB (incl. the 5.8 GB intraday extract), Silver 0.3 GB, Gold 1.1 GB | `du` |
| Intraday feasibility | GO (148/150 stocks ≥ 90% coverage) — not used, Phase 6 cut | [`docs/FEASIBILITY.md`](../docs/FEASIBILITY.md) |

## Features and score (Phases 4, 5, 8)

- Daily liquidity features for the whole market in Spark: **4.3M rows in 54 s** (local[8]); Spark equals the pandas/Polars/DuckDB baselines to a worst relative difference of **2.5e-13** (limit 1e-9) on 50 securities × 2019–2020 (D-025, D-027).
- Liquidity beta (Appendix A) is **mostly noise**: median |t| = 1.06; it scales with a stock's illiquidity level (D-027).
- Fragility score per split from training-window data only, three weightings; **leakage test passes** (data after the window ×10 → identical scores). 1,309–1,528 stocks per split; PC1 explains 55–61%; supervised fits weak (R² 0.03–0.16) and they do not transfer: weights fitted on COVID 2020 reverse the S4 ranking. Detail: [`reports/tables/score_summary.md`](tables/score_summary.md) (D-028).

## Stress test (Phase 9)

- Calibrated from the five 2016–2025 events (median of per-event medians): **k = 1.13, s = 0.33**, σ_s = 0.38, σ_v = 0.76. Traded value fell in every event; volatility rose clearly only in COVID 2020 (k = 2.08). [`reports/tables/stress_calibration.csv`](tables/stress_calibration.csv)
- Deterministic grid: **52,368,816 rows in 19.8 s** (broadcast cross join). At 25% of ADV the median liquidation cost is 1.57% (normal) to 1.95% (combined stress) of position value; 3–4 days at 10% participation.
- Monte Carlo, 500 stocks (98 large / 143 mid / 259 small) × 60 month-ends: **P = 1,000 = 718M paths in 34.9 s**, reproducible row for row. Spreading a large sale over days lowers square-root impact, so the MC cost is 0.64–0.74× the one-shot formula at 25% of ADV (1.05× at 0.5%). (D-029)

## RQ1 — does a pre-stress fragility score predict liquidity deterioration? (Phase 10)

Target: change in log mean Amihud from the 60 days before each test event to the event window. Spearman ρ with 95% bootstrap CI ([`reports/tables/validation_summary.md`](tables/validation_summary.md), figures [`validation_deciles.png`](figures/validation_deciles.png), [`validation_scatter.png`](figures/validation_scatter.png)):

| Split → test event | Equal-weight score | Supervised | ADV-only baseline | Score beyond size + sector (OLS HC3, equal) |
|---|---|---|---|---|
| S1 → COVID 2020 | **−0.16** [−0.22, −0.10] | 0.05 | −0.35 | t = 0.00 |
| S2 → Adani 2023 | 0.24 [0.19, 0.29] | 0.24 | 0.22 | t = 0.73 |
| S3 → Small/mid 2024 | 0.19 [0.14, 0.25] | 0.22 | 0.10 | t = 0.34 |
| S4 → 2022 | 0.25 [0.19, 0.30] | −0.14 | 0.22 | t = 0.80 |

**Answer: weak and inconsistent support.** The score ranks later deterioration in three of four events (top-minus-bottom decile 0.36–0.45 log points), but about as well as ADV alone, except in the small/mid-cap event. In COVID 2020 every pre-event measure, ADV included, has the opposite sign: the most liquid stocks deteriorated most in relative terms. After controlling for market cap and sector, the equal and PCA scores add nothing; only the supervised score keeps a positive conditional effect (t = 4.4 in S1, 2.1 in S4; significant in all four on the sector-classified subset), and its weights are event-specific. Dropping the beta component changes nothing. The scores correlate with the stressed costs of Phase 9 (ρ 0.23–0.56, partly mechanical) but not with spread widening. About 50 tests are reported; isolated p < 0.05 results should not be over-read. (D-030)

## RQ2 — how do processing choices affect runtime and scalability? (Phase 11)

From [`reports/benchmarks/summary.md`](benchmarks/summary.md) (medians; one host, Spark local mode; D-031):

| Experiment | Result |
|---|---|
| **E1/E9** daily features, 57k → 4.3M rows ([figure](benchmarks/e1_runtime_vs_size.png)) | At 4.3M rows: DuckDB **6.9 s**, Polars 10.4 s, pandas 16.7 s, Spark 18.7 s. **Spark is slowest at every size; no crossover measured.** The gap shrinks from ~10× to 2.7× as Spark's fixed overhead is amortised. Extrapolated (not measured), Spark would pass pandas near 9–10M rows and never DuckDB or Polars on one machine. |
| **E1** Monte Carlo, P = 10 → 1,000 | 10.6 → 44.2 s; throughput 0.7M → 16.2M paths/s |
| **E2** strong scaling, 1 → 8 pinned cores ([figure](benchmarks/e2_speedup.png)) | Monte Carlo 6.2× (efficiency 0.77); daily features 3.9× (0.49). Compute-bound work scales; shuffle- and window-heavy work less. |
| **E4** file format, one year from 10 | CSV 3.09 s / 747 MB read; Parquet 0.62 s / 52 MB; Parquet partitioned by year 0.51 s / 5.4 MB (6× faster, 140× fewer bytes than CSV) |

**Answer:** at this project's data size (4.3M security-days, 0.3 GB of Parquet), optimised single-node engines beat Spark, as hypothesis H6 expected for the daily panel. Spark's value shows in parallel scaling of compute-heavy work (the 718M-path Monte Carlo) and in storage choices: columnar, partitioned Parquet cuts bytes read by two orders of magnitude. A multi-node cluster, or data beyond one machine's memory, was not tested (D-026).

## Limitations

- **Scope cuts (D-026):** no 2005–2015 data (the 2008 and 2015 events are out); no intraday measures; no streaming; no container cluster, so scaling is measured on one host.
- **Not validated:** the scenario constants k and s are calibrated on all five events, including the test events (D-029); sector labels are today's and cover only about half of the scored stocks (D-030); the liquidity beta is noisy (D-027).
- **The delivery-% sign is contested** between PCA and the supervised fits (D-028).
- **Many tests:** about 50 tests are reported in Phase 10.
- **Benchmarks:** runs use a warm page cache, and E2 has 2 measured runs, not 3 (D-031).

## Reproduce

`make setup`, then `make ingest START=2016-01-01 END=2025-12-31`, then in order:

1. `make silver START=2016-01-01 END=2025-12-31`
2. `make regimes`
3. `uv run python -m lf.features build`
4. `uv run python -m lf.score build`
5. `uv run python -m lf.stress calibrate`
6. `uv run python -m lf.stress universe`
7. `uv run python -m lf.stress grid`
8. `uv run python -m lf.stress mc --P 1000`
9. `uv run python -m lf.validate run`
10. `make bench`

The full `make all` and `make figures` targets of PLAN Phase 13 were left out of the 5-hour scope.
