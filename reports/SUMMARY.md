# Liquidity Fragility — summary of results

Full plan scope: data **2005–2025**, all phases (0a–13), including intraday measures (Phase 6), streaming replay (Phase 12) and a standalone Spark cluster (Phase 0b). The D-026 cut-down was undone in D-035, and Phase 11's full E1–E9 scope in D-039; this summary reports the full 2005–2025 run (D-036–D-040). An interactive dashboard of all of it is live at <https://divishagera.github.io/nse-liquidity-fragility/> (built by `make dashboard` into [`reports/dashboard/`](dashboard/index.html), which also opens offline; D-040, D-042). Every number below comes from a committed table or log; decisions are in [`docs/DECISIONS.md`](../docs/DECISIONS.md).

## Data (Phases 1–3)

| Item | Value | Source |
|---|---|---|
| Bronze, 2005–2025 | 5,208 of 5,208 NIFTY 50 trading days of bhavcopy (old format + UDiFF) and delivery files (100%); NIFTY 50/Smallcap 250/Midcap 150, India VIX (from Jul 2010), corporate actions, AMFI lists | [`reports/ingest/coverage.md`](ingest/coverage.md) |
| Silver daily | 7,736,155 security-days, 5,208 days, 3,040 equity securities (EQ/BE/BZ) from 5,513 (symbol, ISIN) spells; 443 securities carry more than one ISIN and stay one `security_id` (D-013) | [`reports/tables/silver_qa.md`](tables/silver_qa.md) |
| Silver QA gate | 442 of 7,733,115 returns beyond ±50% at closes ≥ ₹1 (0.0057% < 0.01%); 0 duplicate keys; delivery on 99.98% of EQ rows | same |
| Intraday Silver | 56,880,706 one-minute session bars, 150 stocks + 9 indices, 2017–2020 (Kaggle dataset; FEASIBILITY GO 148/150) | D-033 |
| Lake size | Bronze 8.0 GB (7.3 GB of it the intraday dataset), Silver 1.4 GB, Gold 1.4 GB | `du` |

## Features and score (Phases 4–6, 8)

- **Daily liquidity features** for the whole market in Spark: **7.74M rows in 77 s** (local[8], on AC power; 87 s on battery in D-036). Broadcasting the trading calendar (D-041) removes one full shuffle (49 → 44 stages) with bitwise-identical window features, but no time this laptop can measure. Spark equals the pandas/Polars/DuckDB baselines to a worst relative difference of **2.5e-13** (limit 1e-9) on 50 securities × 2019–2020 (D-025, D-027).
- **Liquidity beta** (Appendix A) is **mostly noise**: median |t| 1.13 over 2005–2025, and its size scales with a stock's illiquidity level (D-027, D-036).
- **Intraday measures** (Phase 6, D-033) from 56.9M one-minute bars in about 29 s:
  - measures: realised volatility, zero-volume share, first/last-15-minute volume shares, and monthly Kyle's λ (7,023 stock-months);
  - Kyle's λ correlates with the daily Amihud measure at ρ = 0.53, so the daily proxy tracks measured price impact.
- **Fragility score** per split from training-window data only, with three weightings:
  - **leakage test passes**: data after the training window ×10 gives identical scores;
  - 1,298–1,540 stocks per split; PC1 explains 55–61%;
  - supervised fits are weak (R² 0.02–0.16) and do not transfer: weights fitted on COVID 2020 reverse the S4 ranking;
  - detail in [`reports/tables/score_summary.md`](tables/score_summary.md) (D-028).

## Stress test (Phase 9)

- **Calibration** from the **seven** events 2008–2024, as the median of per-event medians: **k = 1.13, s = 0.33**, σ_s = 0.40, σ_v = 0.76. ([`reports/tables/stress_calibration.csv`](tables/stress_calibration.csv))
  - GFC 2008 had the largest volume collapse (traded value fell to 26% of pre-event; s = 0.74) with little rise in volatility (k = 1.11).
  - Volatility rose clearly only in COVID 2020 (k = 2.08) and Aug 2015 (1.40).
  - Adding 2008 and 2015 left k, s and σ_v unchanged, because the new events fall on either side of each median (D-036).
- **Deterministic grid:** **52,368,816 rows in 16 s** (broadcast cross join). At 25% of ADV the median liquidation cost is 1.57% (normal) to 1.95% (combined stress) of position value; 3–4 days at 10% participation.
  - **Days to liquidate are the same for every stock.** Appendix A sets the position Q as a share of the stock's own ADV, so days = ⌈size / (p·(1 − s))⌉ depends only on the scenario, the size and the participation rate. The table reports this as a finding; the design is unchanged.
- **The calibrated scenarios are a typical stress, not a severe one** ([`reports/tables/stress_event_sensitivity.md`](tables/stress_event_sensitivity.md), D-038). Each event's own k and s, put through the same Appendix A formula, give a median cost at 25% of ADV of:

  | Event | k | s | Cost vs calibrated combined | Days at 10% participation |
  |---|---|---|---|---|
  | COVID 2020 | 2.08 | 0.27 | **1.52×** (2.97%) | 4 |
  | GFC 2008 | 1.11 | 0.74 | **1.39×** (2.72%) | **10** |
  | Aug 2015 | 1.40 | 0.33 | 1.16× | 4 |
  | IL&FS 2018 | 1.14 | 0.41 | 1.05× | 5 |
  | 2022 drawdown | 0.95 | 0.44 | 0.94× | 5 |
  | Small/mid 2024 | 1.13 | 0.14 | 0.91× | 3 |
  | Adani 2023 | 0.95 | 0.33 | 0.89× | 4 |

  The median-of-events calibration sits in the middle by construction. A COVID-like volatility shock or a GFC-like volume collapse costs 40–50% more, and the GFC case takes 2.5 times as long to sell.
- **Monte Carlo:** 500 stocks (98 large / 143 mid / 259 small) × 60 month-ends.
  - **P = 1,000 = 718M paths in 32 s**, reproducible row for row.
  - **P = 5,000 = 3.59B paths in 152 s** (PLAN task 6). Mean cost agrees with P = 1,000 to within 6.5e-5 (relative), and the p99 is 0.2–0.4% higher. So P = 1,000 is enough for means, and the tails gain a little from more paths.
  - Spreading a large sale over days lowers square-root impact, so the MC cost is 0.64–0.74× the one-shot formula at 25% of ADV (1.05× at 0.5%) (D-029).
- **Cluster checks rerun on 2005–2025** (D-038), 2 workers × 2 cores, 2 GB each:
  - daily features: the same 7,736,155 rows, and every column sum within 1.2e-14 of local (summation order);
  - Monte Carlo P = 1,000: identical to the local run row for row (2,155,032 rows, max difference 0);
  - times: features 179 s and MC 101 s on 4 cores, against 77 s and 32 s in local[8].

## RQ1 — does a pre-stress fragility score predict liquidity deterioration? (Phase 10)

Target: change in log mean Amihud from the 60 days before each test event to the event window. Spearman ρ with 95% bootstrap CI ([`reports/tables/validation_summary.md`](tables/validation_summary.md), figures [`validation_deciles.png`](figures/validation_deciles.png), [`validation_scatter.png`](figures/validation_scatter.png)):

| Split → test event | Equal-weight score | Supervised | ADV-only baseline | Equal score, rank-change target (D-037) |
|---|---|---|---|---|
| S1 → COVID 2020 | **−0.15** [−0.21, −0.09] | 0.10 | −0.34 | 0.09 [0.05, 0.14] |
| S2 → Adani 2023 | 0.23 [0.17, 0.28] | 0.23 | 0.22 | −0.01 [−0.06, 0.04] |
| S3 → Small/mid 2024 | 0.19 [0.14, 0.24] | 0.21 | 0.09 | 0.04 [−0.00, 0.09] |
| S4 → 2022 | 0.25 [0.20, 0.30] | −0.14 | 0.23 | 0.01 [−0.04, 0.06] |

OLS HC3 t-statistic of each standardised score, controlling for log market cap and sector (all scored stocks):

| Split | Equal | PCA | Supervised | ADV-only |
|---|---|---|---|---|
| S1 | −0.15 | **−5.56** | **7.47** | **−12.5** |
| S2 | 0.64 | −1.12 | 1.49 | **−3.99** |
| S3 | −0.36 | **−3.30** | 0.79 | **−11.2** |
| S4 | 0.76 | −0.54 | **2.30** | −1.53 |

**Answer: weak and inconsistent support.**
- **Where the score works:** it ranks later deterioration in three of four events (top-minus-bottom decile 0.32–0.41 log points), but about as well as ADV alone, except in the small/mid-cap event.
- **COVID 2020 reverses:** every pre-event measure, ADV included, has the opposite sign, because the most liquid stocks deteriorated most in relative terms.
- **Beyond size and sector, the scores do not add what they should:**
  - the equal-weight score adds nothing (|t| ≤ 0.76);
  - the **PCA score is significantly negative** in S1 (t = −5.56) and S3 (−3.30), and on the sector-classified subset also in S1 (−4.44) and S4 (−2.11): at a given market cap, stocks it rates more fragile deteriorated *less*;
  - the ADV baseline flips sign the same way (t = −12.5, −4.0, −11.2 in S1–S3). Low turnover at a given size went with less deterioration. Read this with care: −log ADV and log market cap are correlated at ρ = −0.90 to −0.92 in every split, so the two coefficients are hard to separate.
- **The supervised score is the exception:**
  - it keeps a positive conditional effect in S1 (t = 7.5) and S4 (2.3);
  - on the sector-classified subset it is significant in S1, S2 and S4, while S3 has t = 1.8;
  - its weights are event-specific.
- **Rank-change robustness target (D-037):** the change in each stock's cross-sectional Amihud percentile, which does not grow when Amihud starts near zero.
  - The equal score's correlation is about zero in S2–S4 (−0.01 to 0.04) and positive in S1 (0.09; supervised 0.23).
  - So the positive S2–S4 results come from illiquid stocks' Amihud rising more in log terms *without changing their rank*, and the COVID reversal is partly a scale effect of the log ratio.
  - The rank target is bounded, so the least liquid stocks can only fall in rank; the ADV baseline is −0.06 to −0.10 under it for that reason.
  - Neither target gives consistent support.
- **Robustness:** dropping the beta component changes nothing.
- **Other checks:** the equal and PCA scores correlate with the stressed costs of Phase 9 (ρ 0.24–0.57, partly mechanical), but not with spread widening.
- **Caveat:** 120 tests with p-values are reported (4 splits × 6 scores × several tests), so at the 5% level about six would come out significant by chance alone, and isolated p < 0.05 results should not be over-read. Earlier versions said "about 50", which undercounted.

The 2005–2025 rebuild moved most estimates by ≤ 0.03. The main change is the supervised score in S1 (ρ 0.05 → 0.10), now that 2016 has full lookbacks (D-030, D-036). An earlier version of this summary said the PCA score "adds nothing" beyond size and sector; that was wrong, and D-037 corrects it.

## RQ2 — how do processing choices affect runtime and scalability? (Phase 11)

The full E1–E9 suite on 2005–2025 (D-039), with the daily-features experiments rerun after the calendar join was made a broadcast join (D-041): AC power, median of 3 measured runs after a warm-up, each configuration in a fresh process, one host, local[8] unless stated. Tables: [`reports/benchmarks/summary.md`](benchmarks/summary.md). The first 2005–2025 run, in which Spark's workload did more work than the other engines, is archived in [`archive_2005_2025_v1/`](benchmarks/archive_2005_2025_v1/README.md).

| Experiment | Result |
|---|---|
| **E1/E9** daily features, 103k → 7.74M rows ([figure](benchmarks/e1_runtime_vs_size.png)) | At 7.74M rows: DuckDB **11.22 s**, Polars 12.90 s, Spark 19.86 s, pandas 27.86 s (Spark start-up 3.8 s excluded). Spark and pandas are level at 1.9M rows (5.4 vs 5.5 s); Spark is ahead from 3.9M (9.1 vs 11.6 s). Spark stays 1.8× slower than DuckDB and 1.5× slower than Polars. **Peak memory at full size: Spark 2.7 GB, against 5.1–6.4 GB** for the single-node engines. |
| **E1** Monte Carlo, P = 10 → 5,000 | 6.2 / 7.4 / 26.1 / 183 s; 27.5M paths/s at P = 1,000. P = 5,000 slowed with each consecutive run (136 → 191 s, no swap), consistent with thermal or power limits under sustained load. |
| **E2** strong scaling, standalone cluster 1×1 → 4×2 ([figure](benchmarks/e2_speedup.png)) | At 8 cores: Monte Carlo **4.9×** (efficiency 0.61), intraday aggregation 4.1× (0.52), daily features 3.9× (0.49). On the same input the 8-core cluster is slower than local[8] (features 6.9 vs 5.4 s): separate executor JVMs, E-cores only, 1 GB per executor. |
| **E3** weak scaling, P = 100 per core ([figure](benchmarks/e3_weak_scaling.png)) | 53.7, 37.1, 36.5, 36.2 s at 1, 2, 4, 8 cores: flat from 2 to 8 cores while the work quadruples. Efficiency against 1 core is 1.45–1.49, above 1, because the input stage, which does not grow with P, is spread over the cores too. |
| **E4** file format, read one year (2016–2025 copies) | CSV 1.60 s / 747 MB read; Parquet 0.26 s / 52 MB; Parquet partitioned by year 0.24 s / 6.2 MB: **6.7× faster and 120× fewer bytes than CSV** |
| **E5** shuffle partitions × layout ([figure](benchmarks/e5_partitioning.png)) | **With the calendar broadcast (D-041), the year + 16 `security_id` buckets layout runs with no shuffle at all** (0 MB, 9 stages), against about 310 MB and 14 stages for the single-file and by-year layouts (620–660 MB and 18–19 stages before D-041). Run times (12–21 s) do not separate the settings: same-session checks put bucketed and by-year level (15.9/16.3 vs 15.2/16.0 s), and the laptop's thermal drift over the 22-minute sweep (±15–30%) exceeds the differences. D-039's "32 partitions fastest" does not replicate and is withdrawn. |
| **E6** caching, Phase 8 scoring ×3 | 45.5 s without, 45.2 s with the features cached: **no gain**. The cache was used (19.1 GB served from memory per run); the time is in ~400 window and aggregation stages, not in the Parquet read. |
| **E7** join strategy, Phase 9 grid (52.4M rows) | Broadcast hash 2.01 s, sort-merge 2.03 s, broadcast cross join 2.25 s: within run-to-run spread. The small side is 24 cells, so the join is not where the time goes. |
| **E8** adaptive query execution, intraday aggregation | **9% faster with AQE** (25.2 vs 27.8 s) |
| **Standalone cluster** (Phase 0b) | Features and Monte Carlo on 2 workers × 2 cores match local mode (1.2e-14, row for row); slower than local[8] on one host (D-032, D-038) |
| **Streaming** (Phase 12) | Replay of 2020-03-23 into 5-minute windows with a watermark: **256 of 256 windows equal the batch result** (D-034) |

**Answer:**
- At this project's size (7.7M security-days, 0.55 GB of Parquet), **DuckDB and Polars beat Spark on one machine**, as hypothesis H6 expected. Spark beats pandas from about 2–4M rows and needs the least memory on the full panel.
- Compute-heavy work scales best across cores (Monte Carlo 4.9× on 8), the shuffle-heavy features query least (3.9×).
- The processing choices that mattered: **file format** (partitioned Parquet 6.7× faster than CSV) and **AQE** (9%). Storage layout, shuffle partitions, caching and join strategy made no difference this laptop can resolve. Layout and join strategy do change the work: with a broadcast calendar, bucketing removes every shuffle from the features query (D-041).
- A multi-node cluster, or data beyond one machine's memory, was not tested.

## Limitations

- **Calibration uses test events:** the scenario constants k and s are calibrated on all seven events, including the test events (D-029).
- **Other weak inputs:** sector labels are today's and cover only about half of the scored stocks (D-030); the liquidity beta is noisy (D-027); the delivery-% sign is contested between PCA and the supervised fits (D-028).
- **Many tests:** 120 tests with p-values are reported in Phase 10 (D-037).
- **Intraday coverage:** the measures cover only the public dataset (150 stocks, 2017–2020), so they are not part of the score (D-033).
- **Benchmark conditions** (D-039):
  - one host: the standalone cluster's workers share the laptop and its memory;
  - warm OS page cache (dropping it needs root);
  - E4 reads 2016–2025 copies because of disk space;
  - absolute times move between sessions for every engine (DuckDB 6.7, 9.9 and 11.2 s at full size in three runs of the same code), and within a session the laptop's thermal drift (±15–30% over tens of minutes) exceeds the smaller effects; configurations run in a fixed order and CPU temperature is not recorded (D-041). Compare engines within one session only.

## Reproduce

```
make setup
make ingest START=2005-01-01 END=2025-12-31   # ~6 h per 10 years at 3 s spacing; plus the manual intraday download (README)
make all START=2005-01-01 END=2025-12-31      # ~11 min on local[8]
make bench                                    # ~2 h on AC power; make bench-resume continues a stopped run
make figures                                  # regenerates reports/figures, the benchmark figures and the dashboard
```
