# Liquidity Fragility — summary of results

Full plan scope: data **2005–2025**, all phases (0a–13), including intraday measures (Phase 6), streaming replay (Phase 12) and a standalone Spark cluster (Phase 0b). The D-026 cut-down was undone in D-035; this summary reports the full 2005–2025 run (D-036). Every number below comes from a committed table or log; decisions are in [`docs/DECISIONS.md`](../docs/DECISIONS.md).

## Data (Phases 1–3)

| Item | Value | Source |
|---|---|---|
| Bronze, 2005–2025 | 5,208 of 5,208 NIFTY 50 trading days of bhavcopy (old format + UDiFF) and delivery files (100%); NIFTY 50/Smallcap 250/Midcap 150, India VIX (from Jul 2010), corporate actions, AMFI lists | [`reports/ingest/coverage.md`](ingest/coverage.md) |
| Silver daily | 7,736,155 security-days, 5,208 days, 3,040 equity securities (EQ/BE/BZ) from 5,513 (symbol, ISIN) spells; 443 securities carry more than one ISIN and stay one `security_id` (D-013) | [`reports/tables/silver_qa.md`](tables/silver_qa.md) |
| Silver QA gate | 442 of 7,733,115 returns beyond ±50% at closes ≥ ₹1 (0.0057% < 0.01%); 0 duplicate keys; delivery on 99.98% of EQ rows | same |
| Intraday Silver | 56,880,706 one-minute session bars, 150 stocks + 9 indices, 2017–2020 (Kaggle dataset; FEASIBILITY GO 148/150) | D-033 |
| Lake size | Bronze 8.0 GB (7.3 GB of it the intraday dataset), Silver 1.4 GB, Gold 1.4 GB | `du` |

## Features and score (Phases 4–6, 8)

- **Daily liquidity features** for the whole market in Spark: **7.74M rows in 87 s** (local[8]). Spark equals the pandas/Polars/DuckDB baselines to a worst relative difference of **2.5e-13** (limit 1e-9) on 50 securities × 2019–2020 (D-025, D-027).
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
- **Monte Carlo:** 500 stocks (98 large / 143 mid / 259 small) × 60 month-ends.
  - **P = 1,000 = 718M paths in 32 s**, reproducible row for row.
  - Spreading a large sale over days lowers square-root impact, so the MC cost is 0.64–0.74× the one-shot formula at 25% of ADV (1.05× at 0.5%) (D-029).

## RQ1 — does a pre-stress fragility score predict liquidity deterioration? (Phase 10)

Target: change in log mean Amihud from the 60 days before each test event to the event window. Spearman ρ with 95% bootstrap CI ([`reports/tables/validation_summary.md`](tables/validation_summary.md), figures [`validation_deciles.png`](figures/validation_deciles.png), [`validation_scatter.png`](figures/validation_scatter.png)):

| Split → test event | Equal-weight score | Supervised | ADV-only baseline | Score beyond size + sector (OLS HC3, equal) |
|---|---|---|---|---|
| S1 → COVID 2020 | **−0.15** [−0.21, −0.09] | 0.10 | −0.34 | t = −0.15 |
| S2 → Adani 2023 | 0.23 [0.17, 0.28] | 0.23 | 0.22 | t = 0.55 |
| S3 → Small/mid 2024 | 0.19 [0.14, 0.24] | 0.21 | 0.09 | t = −0.34 |
| S4 → 2022 | 0.25 [0.20, 0.30] | −0.14 | 0.23 | t = 0.78 |

**Answer: weak and inconsistent support.**
- **Where the score works:** it ranks later deterioration in three of four events (top-minus-bottom decile 0.32–0.41 log points), but about as well as ADV alone, except in the small/mid-cap event.
- **COVID 2020 reverses:** every pre-event measure, ADV included, has the opposite sign; the most liquid stocks deteriorated most in relative terms.
- **Nothing beyond size and sector:** after controlling for market cap and sector, the equal and PCA scores add nothing.
- **The supervised score is the exception:**
  - it keeps a positive conditional effect in S1 (t = 7.5) and S4 (2.3);
  - on the sector-classified subset it is significant in S1, S2 and S4, while S3 has t = 1.8;
  - its weights are event-specific.
- **Robustness:** dropping the beta component changes nothing.
- **Other checks:** the equal and PCA scores correlate with the stressed costs of Phase 9 (ρ 0.24–0.57, partly mechanical), but not with spread widening.
- **Caveat:** about 50 tests are reported, so isolated p < 0.05 results should not be over-read.

The 2005–2025 rebuild moved most estimates by ≤ 0.03. The main change is the supervised score in S1 (ρ 0.05 → 0.10), now that 2016 has full lookbacks (D-030, D-036).

## RQ2 — how do processing choices affect runtime and scalability? (Phase 11)

From [`reports/benchmarks/summary.md`](benchmarks/summary.md): medians, one host, Spark local mode, on battery in the balanced power profile (D-031, D-036). The earlier 2016–2025 run is archived and not comparable, because it ran in low-battery power-saver mode.

| Experiment | Result |
|---|---|
| **E1/E9** daily features, 103k → 7.74M rows ([figure](benchmarks/e1_runtime_vs_size.png)) | At 7.74M rows: DuckDB **6.7 s**, Polars 12.7 s, Spark 16.4 s, pandas 25.5 s. **Spark overtakes pandas between 1.9M and 3.9M rows** (pandas grows superlinearly), but stays 2.4× slower than DuckDB and 1.3× slower than Polars. Its marginal cost per million rows (1.9 s) is above DuckDB's (0.8 s) and Polars' (1.7 s), so no crossover with them on one machine. |
| **E1** Monte Carlo, P = 10 → 1,000 | 5.9 → 27.3 s; throughput 1.2M → 26.3M paths/s |
| **E2** strong scaling, 1 → 8 pinned E-cores ([figure](benchmarks/e2_speedup.png)) | Daily features 4.6× (efficiency 0.58); Monte Carlo 4.9× (0.61). Both scale well to 4 cores (3.2×, 3.5×) and flatten at 8. |
| **E4** file format, read one year from the 2016–2025 copies | CSV 1.72 s / 747 MB read; Parquet 0.40 s / 52 MB; Parquet partitioned by year 0.36 s / 6.2 MB (4.8× faster, 120× fewer bytes than CSV) |
| **Standalone cluster** (Phase 0b, 2 workers × 2 cores, same host) | Features 98.5 s, MC P = 1,000 95 s on 2016–2025 data, both slower than local[8]; this shows the deployment working, not a speed-up (D-032) |
| **Streaming** (Phase 12) | Replay of 2020-03-23 into 5-minute windows with a watermark: **256 of 256 windows equal the batch result** (D-034) |

**Answer:**
- At this project's size (7.7M security-days, 0.55 GB of Parquet), DuckDB and Polars beat Spark on one machine, as hypothesis H6 expected.
- Spark does overtake pandas once the panel reaches a few million rows.
- Spark's value shows elsewhere: in parallel compute-heavy work (the 718M-path Monte Carlo), in the same code running on a cluster, and in storage choices. Columnar, partitioned Parquet cuts the bytes read by two orders of magnitude.
- A multi-node cluster, or data beyond one machine's memory, was not tested.

## Limitations

- **Calibration uses test events:** the scenario constants k and s are calibrated on all seven events, including the test events (D-029).
- **Other weak inputs:** sector labels are today's and cover only about half of the scored stocks (D-030); the liquidity beta is noisy (D-027); the delivery-% sign is contested between PCA and the supervised fits (D-028).
- **Many tests:** about 50 tests are reported in Phase 10.
- **Intraday coverage:** the measures cover only the public dataset (150 stocks, 2017–2020), so they are not part of the score (D-033).
- **Benchmark conditions:**
  - one host: the standalone cluster's workers share the laptop;
  - warm page cache; E2 has 2 measured runs, not 3;
  - E4 reads 2016–2025 copies because of disk space;
  - the run was on battery power (D-031, D-036).

## Reproduce

```
make setup
make ingest START=2005-01-01 END=2025-12-31   # ~6 h per 10 years at 3 s spacing; plus the manual intraday download (README)
make all START=2005-01-01 END=2025-12-31      # ~11 min on local[8]
make bench                                    # ~30 min
make figures                                  # regenerates reports/figures and the benchmark figures
```
