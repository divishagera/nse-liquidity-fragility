# Distributed Market Liquidity Fragility Analysis & Stress Testing — Build Plan

This plan is written for **Claude Code (CLI)**. It breaks the project into 14 phases (Phase 0 is done in two parts, 0a and 0b). Each phase has a goal, the files to create, tasks, **acceptance criteria** (checks that must pass before moving on) and a **prompt** to paste into Claude Code.

---

## 1. Project description

### 1.1 What we are building
A Spark-based data pipeline and research study that answers two questions:

- **RQ1 (Finance):** Can a multi-dimensional *Liquidity Fragility Score*, computed only from pre-stress data, identify NSE stocks whose liquidity and estimated liquidation costs deteriorate disproportionately during market stress?
- **RQ2 (Big Data systems):** How do distributed processing choices (file format, partitioning, caching, join strategy, cluster size) affect the runtime and scalability of market-wide liquidity analytics, and at what data size does Spark beat single-node tools (Pandas, Polars, DuckDB)?

### 1.2 Data
| Dataset | Source | Coverage | Approx. size |
|---|---|---|---|
| Daily bhavcopy (cash market) | NSE archives | ~2005–2025, all traded equities incl. delisted. **Old format until 5 Jul 2024, UDiFF format from 8 Jul 2024** | ~9M rows |
| Security-wise delivery data | NSE archives | Same as above | ~9M rows |
| Corporate actions | NSE | Splits, bonuses, renames | small |
| 1-minute bars | Public Kaggle dataset (NIFTY 50 + ~100 mid-caps) | 2017–2020 | ~56M rows |
| NIFTY 50 index, India VIX | NSE | Daily | small |
| AMFI market-cap lists | AMFI (half-yearly, from Dec 2017) | All listed companies | small |
| Scenario grid + Monte Carlo | **Generated** | Scale factor P = paths | 7.2M → 3.6B rows |

### 1.3 Architecture
```
Sources ──► BRONZE (raw files, immutable) ──► SILVER (clean, adjusted Parquet) ──► GOLD (features, scores, scenarios) ──► Reports
                                     ▲                         ▲                              ▲
                                     └──────────── Apache Spark (PySpark) ─────────────────────┘
                                                         │
                                                  Benchmark harness (Spark vs Pandas/Polars/DuckDB)
```

### 1.4 Tech stack
- Python 3.11, PySpark 3.5.x, Java 17 (Temurin 17, `JAVA_HOME` set per project; see DECISIONS D-007)
- Pandas, Polars, DuckDB (single-node baselines)
- NumPy, SciPy, statsmodels (statistics)
- Matplotlib / Plotly (figures)
- pytest, ruff (tests and lint)
- Docker or Podman Compose (Spark standalone cluster: 1 master + 1–4 workers), from Phase 0b

### 1.5 Repository layout (target)
```
bdc/
├── CLAUDE.md                  # standing context for Claude Code
├── PLAN.md                    # this file
├── README.md
├── pyproject.toml
├── Makefile
├── configs/
│   ├── paths.yaml             # data lake locations
│   ├── stress_events.yaml     # event windows + train/test splits
│   └── scenarios.yaml         # k, s, p, Y, position sizes, P
├── docker/
│   └── docker-compose.yml     # Spark master + workers
├── src/lf/
│   ├── spark.py               # SparkSession factory (local / cluster)
│   ├── ingest/                # downloaders → Bronze
│   ├── silver/                # parsers, schema mapping, adjustments, QA
│   ├── features/              # daily + intraday liquidity measures
│   ├── regimes/               # stress labels
│   ├── score/                 # fragility score + weighting methods
│   ├── stress/                # cost model, scenario grid, Monte Carlo
│   ├── validate/              # out-of-sample tests, regressions
│   ├── baseline/              # Pandas / Polars / DuckDB versions
│   └── bench/                 # benchmark harness
├── tests/                     # pytest, incl. tiny fixture datasets
├── notebooks/                 # exploration only, never the source of truth
├── reports/
│   ├── figures/
│   └── tables/
└── data/                      # git-ignored
    ├── bronze/
    ├── silver/
    └── gold/
```

---

## 2. How to use this plan with Claude Code

1. Put `PLAN.md` and `CLAUDE.md` in the repo root.
2. Do **one phase per session**. Start each session with the phase prompt, and use plan mode (Shift+Tab) first so Claude proposes a plan before writing code.
3. When a phase's acceptance criteria pass: commit, update the **Status** table in `CLAUDE.md`, then `/clear` before starting the next phase.
4. If a phase uncovers a problem with the data (format differs, coverage gaps), record it in `docs/DECISIONS.md` and adjust later phases. Don't just work around it silently.
5. Always develop on a **small sample** (`--sample` flag: a few months and a few symbols), then run on full data.

---

## 3. Phase overview

| Phase | Name | Week | MVP? | Main output |
|---|---|---|---|---|
| 0a | Repo and local environment | 1 | ✅ | Running local Spark, tests, git |
| 0b | Spark standalone cluster | before 5 | ✅ | `make cluster-up N=2` |
| 1 | Feasibility check | 1 | ✅ | `docs/FEASIBILITY.md` with go/no-go |
| 2 | Ingestion → Bronze | 2 | ✅ | Raw files + manifest |
| 3 | Silver layer | 3–4 | ✅ | Clean, adjusted Parquet |
| 4 | Single-node baseline | 4 | ✅ | Pandas/Polars/DuckDB features |
| 5 | Daily features (Spark) | 5 | ✅ | `gold/features_daily` |
| 6 | Intraday features | 6 | ⭐ stretch-lite | `gold/features_intraday` |
| 7 | Stress regimes | 6 | ✅ | `gold/regimes` |
| 8 | Fragility score | 7 | ✅ | `gold/fragility_score` |
| 9 | Cost model + scenario grid + Monte Carlo | 8 | ✅ (P ≤ 1,000) | `gold/scenarios`, `gold/mc_summary` |
| 10 | Validation | 9 | ✅ | Validation tables + figures |
| 11 | Benchmarks | 10 | ✅ | `reports/benchmarks/` |
| 12 | Streaming replay | 11 | ⭐ stretch | Structured Streaming demo |
| 13 | Report assets and reproducibility | 12 | ✅ | `make all`, final figures |

---

## 4. Phases

Phase 0 is split in two (DECISIONS D-007): containers are not needed until the first full cluster run in Phase 5.

### Phase 0a — Repo and local environment
**Goal:** A reproducible environment where the code runs on local Spark.

**Files:** `pyproject.toml`, `Makefile`, `.gitignore`, `src/lf/spark.py`, `configs/paths.yaml`, `tests/test_spark.py`, `CLAUDE.md`.

**Tasks:**
1. Python package `lf` with pinned dependencies (Python 3.11 via uv).
2. Java 17: Spark 3.5 does not run on Java 25. Install Temurin 17 alongside it (Fedora: `sudo dnf install adoptium-temurin-java-repository && sudo fedora-third-party enable && sudo dnf install temurin-17-jdk`) and set `JAVA_HOME` in the Makefile or a direnv `.envrc`, so it only applies inside `bdc/`. Do not switch to Spark 4 to avoid this.
3. `get_spark(mode="local"|"cluster", app=..., conf_overrides={})` in `spark.py`; all jobs use it. Cluster mode is written now and tested in 0b.
4. Make targets: `setup`, `test`, `lint`.
5. Git-ignore `data/` and `reports/benchmarks/raw/`.

**Acceptance criteria:**
- `make test` passes, including a test that creates a DataFrame, writes Parquet and reads it back.
- The test session reports Spark 3.5.x running on Java 17.

**Prompt:**
> Read PLAN.md and CLAUDE.md. Implement Phase 0a exactly as specified: package skeleton, pinned dependencies (Python 3.11, PySpark 3.5.x), Java 17 via a project-local `JAVA_HOME`, `lf/spark.py` session factory for local and cluster modes, a Makefile, and pytest smoke tests. Use plan mode first. Stop when the acceptance criteria pass and show me the output.

### Phase 0b — Spark standalone cluster *(before Phase 5)*
**Goal:** The same code runs on a standalone cluster with a controlled number of workers, cores and memory.

**Files:** `docker/docker-compose.yml`, `Makefile` (cluster targets), `tests/test_cluster.py` (skipped when no cluster is running).

**Tasks:**
1. Container runtime with compose: Docker Engine + compose plugin, or on Fedora the installed Podman + `podman-compose` (or `docker-compose` against the Podman socket).
2. Compose: one master, `N` workers via `--scale`; each worker has fixed `SPARK_WORKER_CORES` and `SPARK_WORKER_MEMORY`; `data/` mounted read-write at the same path in all containers.
3. Settle CPU pinning and the memory budget for E2 (DECISIONS D-003).
4. Fallback without containers: Spark's `sbin/start-master.sh` and `start-worker.sh` with fixed `--cores` and `--memory`, behind the same Make targets.
5. Make targets: `cluster-up N=2`, `cluster-down`.

**Acceptance criteria:**
- `make cluster-up N=2` starts; the Spark UI shows 2 workers; a test job runs in cluster mode.

**Prompt:**
> Implement Phase 0b from PLAN.md: a compose-based Spark standalone cluster with scalable workers and fixed cores/memory per worker (or the sbin fallback), `make cluster-up N=…` / `cluster-down`, and a cluster-mode smoke test. Settle CPU pinning per DECISIONS D-003. Use plan mode first. Stop when the acceptance criteria pass and show me the output.

---

### Phase 1 — Feasibility check (go/no-go)
**Goal:** Confirm that the data exists in the form we expect *before* building on it.

**Files:** `src/lf/ingest/probe.py`, `docs/FEASIBILITY.md`, `docs/DECISIONS.md`.

**Tasks:**
1. Download **one month of old-format bhavcopy** (e.g. June 2024) and **one month of UDiFF bhavcopy** (e.g. August 2024). Record real column names, types and row counts. Do not assume the column names: read them from the files.
2. Download one month of delivery data and one AMFI market-cap file.
3. Download the 1-minute intraday dataset and report: number of symbols, date range, missing days, bars per day per symbol, and whether March 2020 is fully covered.
4. Check the download behaviour of the NSE archive (headers needed, rate limits, failures).
5. Write `FEASIBILITY.md`: schemas side by side, coverage table, problems found, and a **go/no-go decision for intraday** (go = ≥ 120 symbols with ≥ 90% of trading days covered in 2019–2020).

**Acceptance criteria:**
- `FEASIBILITY.md` contains both bhavcopy schemas, a proposed mapping to one common schema, coverage stats and an explicit GO / NO-GO line.

**Prompt:**
> Implement Phase 1 from PLAN.md. Write a small probe script that downloads sample files (one month of old-format and one month of UDiFF NSE bhavcopy, one month of delivery data, one AMFI market-cap list) with polite throttling and browser-like headers, and profiles the 1-minute intraday dataset I've placed in `data/bronze/intraday_raw/`. Read actual column names from the files. Produce `docs/FEASIBILITY.md` with schemas, a proposed common-schema mapping, coverage statistics, problems found, and a GO/NO-GO decision for intraday using the rule in PLAN.md. Do not build any further pipeline yet.

---

### Phase 2 — Ingestion → Bronze
**Goal:** All raw files downloaded once, stored unchanged, with a manifest so runs are resumable and auditable.

**Files:** `src/lf/ingest/bhavcopy.py`, `delivery.py`, `corporate_actions.py`, `amfi.py`, `indices.py`, `manifest.py`, tests.

**Tasks:**
1. Downloader for each source: date-range input, skip non-trading days and existing files, retries with exponential backoff, throttle (≥ 1–2 s between requests), timeouts.
2. Store as `data/bronze/<source>/<yyyy>/<original_filename>`; never modify files after download.
3. Manifest (Parquet or SQLite): source, date, URL, path, size, SHA-256, status, attempt count, timestamp.
4. CLI: `python -m lf.ingest bhavcopy --start 2005-01-01 --end 2025-12-31`.
5. Summary report: expected vs downloaded trading days per year.

**Acceptance criteria:**
- Re-running a command downloads nothing new (idempotent).
- Manifest shows ≥ 99% of expected trading days for bhavcopy; missing days are listed.
- Unit tests for date ranges, skip logic and manifest updates (network mocked).

**Prompt:**
> Implement Phase 2 from PLAN.md, following the findings in docs/FEASIBILITY.md. Build resumable, throttled downloaders for bhavcopy (both formats, chosen by date), delivery data, corporate actions, AMFI lists and NIFTY/VIX into the Bronze layout, with a SHA-256 manifest and a coverage report. Mock the network in tests. Run it first for 2024 only and show the coverage report before running the full range.

---

### Phase 3 — Silver layer
**Goal:** One clean, typed, adjusted daily table for the whole market, plus clean intraday and reference tables.

**Files:** `src/lf/silver/schema.py`, `parse_bhavcopy.py`, `adjust.py`, `split_detect.py`, `reference.py`, `quality.py`, `build.py`, tests with fixture files.

**Common daily schema (`silver/daily`)** — adapt the names to what Phase 1 found:
| Column | Type | Notes |
|---|---|---|
| date | date | |
| symbol | string | Current symbol after rename mapping |
| isin | string | Primary key with date |
| series | string | Keep `EQ` (decide on `BE` and record it in DECISIONS.md) |
| open, high, low, close, prev_close | double | Raw |
| volume | long | Shares traded |
| traded_value | double | ₹ |
| num_trades | long | |
| deliverable_qty, delivery_pct | long, double | From delivery files |
| adj_factor | double | Cumulative split/bonus factor |
| adj_open, adj_high, adj_low, adj_close | double | Adjusted prices |
| ret | double | Log return from adjusted close |
| source_format | string | `old` / `udiff` |

**Tasks:**
1. Two parsers (old and UDiFF) → common schema, built in Spark and partitioned by `year`.
2. Join delivery data on (date, symbol/isin, series).
3. Corporate-action adjustment from official records.
4. **Split/bonus detection** where records are missing: flag days where `close / prev_close` is close to one of the standard ratios below **and** volume jumps by roughly the inverse ratio:

   | Price ratio | Corporate action |
   |---|---|
   | 1/2 | 1:2 split (face value halved) or 1:1 bonus |
   | 1/3 | 2:1 bonus |
   | 2/3 | 1:2 bonus (1 new share per 2 held) |
   | 1/5 | 1:5 split |
   | 1/10 | 1:10 split |

   Splits and bonuses with the same price ratio need the same adjustment factor, so the detector does not have to tell them apart. Use a tolerance (e.g. ±3%) because the price also moves on the day itself. write flags to `silver/ca_detected` for manual review; apply only confirmed or high-confidence ones.
5. Reference tables: `silver/amfi_mcap` (period, isin, avg_mcap, category), `silver/sector`, `silver/index_daily`, `silver/vix_daily`.
6. Intraday (if GO): `silver/intraday_1m` partitioned by year, with timestamps in IST and only regular session bars (09:15–15:29).
7. Quality report `reports/tables/silver_qa.md`: row counts per year, duplicate keys, negative or zero prices, high < low, extreme returns before and after adjustment.

**Acceptance criteria:**
- No duplicate (date, isin, series) keys.
- Fewer than 0.01% of rows have |ret| > 50% after adjustment, and each remaining one is listed in the QA report.
- Tests: a fixture with a known 1:5 split produces a continuous adjusted series; old-format and UDiFF fixtures produce identical rows for the same data.

**Prompt:**
> Implement Phase 3 from PLAN.md. Map both bhavcopy formats to the common schema in PLAN.md (adapting names to docs/FEASIBILITY.md), join delivery data, apply corporate-action adjustments, implement the split/bonus detector with a review table, build the reference tables and (if FEASIBILITY says GO) the intraday Silver table. Write the QA report. Add fixture-based tests including a known split. Run on 2019–2020 first, show me the QA report, then run everything.

---

### Phase 4 — Single-node baseline
**Goal:** A reference implementation of the core daily features in Pandas, Polars and DuckDB, used both to check correctness and for benchmarks.

**Files:** `src/lf/baseline/features_pandas.py`, `features_polars.py`, `features_duckdb.py`, `tests/test_baseline_parity.py`.

**Tasks:**
1. Implement Amihud (20-day and monthly), the Corwin–Schultz spread, volume CV (60-day) and delivery % with **exactly the formulas in Appendix A**.
2. Same input (Silver Parquet) and same output schema as the Spark version (Phase 5).

**Acceptance criteria:**
- All three engines agree to within 1e-9 relative error on a sample of 50 symbols × 2 years.

**Prompt:**
> Implement Phase 4 from PLAN.md: the core daily liquidity features in Pandas, Polars and DuckDB using exactly the formulas in Appendix A, reading Silver Parquet and producing the same output schema. Add a parity test across the three engines on a sample.

---

### Phase 5 — Daily features in Spark (Gold)
**Goal:** All daily liquidity measures for the full market, computed in Spark.

**Files:** `src/lf/features/daily.py`, `liquidity_beta.py`, `tests/test_features_parity.py`.

**Tasks:**
1. Window functions partitioned by `isin`, ordered by `date`: Amihud (20d, monthly), Corwin–Schultz (daily → 20d mean), volume CV (60d), delivery % (20d mean), ADV (20d traded value), σ (20d return std).
2. Liquidity beta (Appendix A) over a 250-day window, using a value-weighted market illiquidity series. Also output the number of points used and the standard error of each beta.
3. Eligibility filter: at least 15 trading days with volume > 0 in the window.
4. Cross-sectional z-scores per date (winsorise at 1%/99% first).
5. Write `gold/features_daily`, partitioned by year.
6. Save `explain("formatted")` output for the main job to `reports/plans/`.

**Acceptance criteria:**
- Spark output matches the Phase 4 baseline within 1e-9 on the parity sample.
- Full run completes on the Docker cluster; runtime and Spark UI stage summary recorded.

**Prompt:**
> Implement Phase 5 from PLAN.md in PySpark using window functions, following Appendix A exactly, including the liquidity beta, eligibility filter and winsorised cross-sectional z-scores. Add a parity test against the Phase 4 baseline. Save the physical plan. Run on the cluster with 2 workers and report runtime.

---

### Phase 6 — Intraday features *(only if Phase 1 = GO)*
**Goal:** Intraday liquidity measures for ~150 stocks, as a robustness check on the daily measures.

**Files:** `src/lf/features/intraday.py`, tests.

**Tasks:**
1. Per (symbol, date): realised volatility from 1-minute log returns; number of zero-volume minutes; share of volume in the first and last 15 minutes.
2. Kyle's λ proxy: resample to 5-minute bars, signed volume = sign(5-min return) × volume (tick rule), daily OLS slope of return on signed volume (per stock, per month, so there are enough observations).
3. Handle skew: check task duration spread in the Spark UI; if large, salt the heaviest symbols or rely on AQE skew join settings, and record what was done.
4. Output `gold/features_intraday`.

**Acceptance criteria:**
- Realised volatility matches a NumPy reference for 3 hand-picked stock-days.
- Report: correlation between intraday and daily measures (e.g. Kyle's λ vs Amihud) across stocks.

**Prompt:**
> Implement Phase 6 from PLAN.md (FEASIBILITY says GO). Compute the intraday measures per symbol-day and the monthly Kyle's λ proxy with Spark, check for task skew and mitigate it if needed, add a NumPy reference test, and report correlations with the daily measures.

---

### Phase 7 — Stress regimes
**Goal:** Labels marking which days are stressed, in two ways.

**Files:** `configs/stress_events.yaml`, `src/lf/regimes/label.py`, `reports/figures/regimes.png`.

**Tasks:**
1. Event windows in `stress_events.yaml`: 2008 GFC, Aug 2015, Sep 2018 IL&FS, Mar 2020 COVID, Jan 2023 Adani-group episode, early-2024 small/mid-cap stress. **Set exact start/end dates from the NIFTY drawdown data** and record how they were chosen.
2. Rule-based flags: NIFTY drawdown > 10% from its running peak; India VIX above its trailing 80th percentile (only where VIX data exists).
3. Train/test splits (as in proposal section 6.6). Training windows end before the event starts:

   | Split | Score built on | Tested on |
   |---|---|---|
   | S1 | 2016–2019 | March 2020 COVID crash |
   | S2 | 2017–2022 | January 2023 Adani-group episode |
   | S3 | 2021–2023 | Early-2024 small/mid-cap stress |

   **Optional S4:** if the drawdown rule flags a 2022 stress period (NIFTY > 10% below its peak), add it to `stress_events.yaml` with dates taken from the data, plus a split S4 = 2019–2021 → 2022. Do not add it if the rule does not flag it. The event starts on the **first trading day NIFTY closes more than 10% below its running peak** (the same rule as every other event), not at the peak itself, so the training window stays outside it. Check the brief breach that may have occurred in Dec 2021 first (DECISIONS D-006).
4. Plot NIFTY with shaded regimes.

**Acceptance criteria:**
- No training window overlaps its test window (unit test).
- Figure saved.

**Prompt:**
> Implement Phase 7 from PLAN.md: event windows with dates justified from NIFTY drawdowns, rule-based stress flags, the train/test splits as config, a test that train and test never overlap, and a regime plot.

---

### Phase 8 — Liquidity Fragility Score
**Goal:** One score per stock, built only from training-window data, using three weighting methods.

**Files:** `src/lf/score/build.py`, `weights.py`, tests.

**Components (per stock, over the training window):**
1. Level: mean Amihud
2. Variability: volume CV
3. Tail: 95th percentile ÷ median of daily Amihud
4. Liquidity beta
5. Delivery % (sign chosen so higher = more fragile; justify in DECISIONS.md)
6. Mean Corwin–Schultz spread

**Weighting methods:**
- `equal`: mean of z-scores
- `pca`: first principal component (sign fixed so it correlates positively with Amihud)
- `supervised`: weights fitted to predict deterioration on **one** stress event, then applied to a **different** one

**Acceptance criteria:**
- Leakage test: changing any data inside a test window does not change the score for that split.
- Output `gold/fragility_score` with columns (split_id, isin, method, score, rank_pct).

**Prompt:**
> Implement Phase 8 from PLAN.md: compute the six components per stock from training windows only, standardise them, and build scores with equal, PCA and supervised weights (supervised trained on one event, applied to another). Add a test proving no leakage from test windows.

---

### Phase 9 — Cost model, scenario grid and Monte Carlo
**Goal:** Liquidation cost and days-to-liquidate for every stock under each scenario and position size, plus a scalable Monte Carlo workload.

**Files:** `configs/scenarios.yaml`, `src/lf/stress/cost.py`, `grid.py`, `montecarlo.py`, tests.

**Tasks:**
1. Cost function and days-to-liquidate from **Appendix A**.
2. **Universe** (in `scenarios.yaml`, DECISIONS D-002):

   | Grid | Stocks | Dates |
   |---|---|---|
   | Deterministic | Every stock that passes the Phase 5 eligibility filter on that day (about 1,500–2,000) | All trading days, 2020-01-01 to 2024-12-31 (about 1,250) |
   | Monte Carlo | 500 stocks, drawn at random with a fixed seed by AMFI category: 100 large, 150 mid, 250 small, from stocks eligible on ≥ 90% of trading days in 2020–2024 | The 60 month-ends, Jan 2020 to Dec 2024 |

   Save the Monte Carlo stock list to `configs/mc_universe.csv` and read it on every run. Settle the two open points in D-002 (which AMFI list sets the category; what to do when a category has fewer eligible stocks than its quota).
3. **Calibrate k and s**: median ratio of σ and ADV in stress windows vs the preceding 60 days; store in `scenarios.yaml` with the calculation saved.
4. Deterministic grid: cross join of (isin, date) × 4 scenarios × 6 position sizes (0.5%, 1%, 2%, 5%, 10%, 25% of ADV), with a broadcast join for the small scenario table → `gold/scenarios`.
5. Monte Carlo (Appendix A): paths generated inside Spark with **seeded** random numbers (seed from isin, month and path id) using pandas UDFs; output only summaries (mean, median, p95, p99 of cost and days) → `gold/mc_summary`.
6. Scale factor P is a CLI argument (10, 100, 1,000, 5,000).
7. Run Y ∈ {0.5, 0.75, 1.0} as a sensitivity check.

**Acceptance criteria:**
- Unit tests: cost rises with Q, σ and lower ADV; days = ceil(Q/(p·ADV) − 1e-9) in the deterministic case, including a ratio that floating-point division puts just above a whole number (Q = 1.1·ADV, p = 0.1, ADV = 1e8 → 11 days, not 12).
- Same seed → identical Monte Carlo summary on rerun.
- P = 1,000 run completes on the cluster; runtime recorded.

**Prompt:**
> Implement Phase 9 from PLAN.md using Appendix A: calibrate k and s from the data, build the deterministic scenario grid with a broadcast join, implement the seeded Monte Carlo with pandas UDFs that writes only summary statistics, and expose P as a CLI parameter. Add the monotonicity and reproducibility tests. Run P = 10 locally, then P = 1,000 on the cluster.

---

### Phase 10 — Validation
**Goal:** Test whether the score works out of sample and adds information beyond size.

**Files:** `src/lf/validate/oos.py`, `regress.py`, `reports/tables/validation_*.csv`, `reports/figures/validation_*.png`.

**Target ("realised deterioration") for each test event:** change in log mean Amihud (and, separately, mean Corwin–Schultz spread) from the 60 days before the event to the event window.

**Tests per split and method:**
1. Spearman correlation of score vs deterioration, with a bootstrap 95% CI.
2. Decile analysis: mean deterioration by score decile; top-minus-bottom difference with a t-test.
3. Baseline comparison: same tests using ADV only.
4. OLS: deterioration ~ score + log(avg_mcap) + sector dummies, robust (HC3) standard errors. Market cap from AMFI where available, traded value otherwise.
5. Cost check: does the score predict stressed cost from Phase 9 **and** the independent Corwin–Schultz change?
6. Robustness: rerun test 1 with the liquidity beta component removed, and with the 500-day beta.

**Acceptance criteria:**
- One summary table with all splits × methods × tests.
- Decile bar chart and score-vs-deterioration scatter for each split.
- Results are reported whether positive or negative.

**Prompt:**
> Implement Phase 10 from PLAN.md: compute realised deterioration per test event, then Spearman with bootstrap CIs, decile analysis, an ADV-only baseline, OLS with size and sector controls (HC3), and the cost check. Produce one summary table and the figures. Report results honestly, including null results.

---

### Phase 11 — Benchmarks
**Goal:** Measured evidence for RQ2.

**Files:** `src/lf/bench/run.py`, `experiments.yaml`, `analyse.py`, `reports/benchmarks/`.

**Experiments:**
| ID | Experiment | Varies | Workloads |
|---|---|---|---|
| E1 | Data-size sweep | 1%, 10%, 25%, 50%, 100% of stocks×years; MC P = 10→5,000 | Daily features, MC |
| E2 | Strong scaling | 1, 2, 4, 8 total cores = workers × cores per worker (e.g. 1×1, 1×2, 2×2, 4×2), fixed data; see D-003 | Daily features, intraday agg, MC |
| E3 | Weak scaling | Data and workers grow together | MC |
| E4 | File format | CSV vs Parquet vs Parquet + partition pruning | Load + filter one year |
| E5 | Partitioning | Shuffle partitions 8, 32, 64, 200, 400; storage layout: none / by year / by year + 16 ISIN hash buckets (D-004) | Daily features |
| E6 | Caching | cache on/off for repeated scoring | Phase 8 rerun ×3 |
| E7 | Join strategy | broadcast vs sort-merge (forced) | Scenario grid |
| E8 | AQE | on vs off | Intraday aggregation |
| E9 | Engine comparison | Spark vs Pandas vs Polars vs DuckDB | Daily features at E1 sizes |

**Harness rules:**
- Each run: 1 warm-up + 3 measured repetitions; report the median.
- Record wall time, and from the Spark REST API: stage times, shuffle read/write bytes, spill, peak executor memory.
- Write one JSON line per run (config + metrics + git commit hash).
- Clear caches between runs.

**Outputs:** runtime-vs-size plot (with crossover point marked), speed-up and efficiency plots, tables for E4–E8.

**Acceptance criteria:**
- All experiments run from one command: `make bench`.
- Plots regenerate from the JSON results alone.

**Prompt:**
> Implement Phase 11 from PLAN.md: a benchmark harness driven by experiments.yaml that runs E1–E9 with warm-up and 3 repetitions, collects metrics from the Spark REST API, writes JSON lines with the git hash, and an analysis script that produces the plots and tables. Start by running E4 and E5 only, show me the results, then run the rest.

---

### Phase 12 — Streaming replay *(stretch)*
**Goal:** Demonstrate velocity: replay minute bars as a stream and update intraday liquidity measures incrementally.

**Tasks:** a file-source replayer that drops minute files into a folder at a fixed rate; a Structured Streaming job with 5-minute event-time windows and watermarks; output to a Parquet sink; check that results match the batch version for the replayed days.

**Prompt:**
> Implement Phase 12 from PLAN.md: a replayer for 1-minute bars and a Structured Streaming job with event-time windows and watermarks that computes rolling intraday measures, and a test that streaming output matches batch output for the replayed period.

---

### Phase 13 — Report assets and reproducibility
**Goal:** Everything in the final report can be regenerated with one command.

**Tasks:**
1. `make all` runs every phase in order on the configured data range.
2. `make figures` regenerates all figures from Gold tables and benchmark JSON.
3. README: setup, data download, running on local vs cluster, expected runtimes.
4. `reports/SUMMARY.md`: key numbers (data sizes, main validation results, crossover point, best speed-up) with links to tables and figures.

**Prompt:**
> Implement Phase 13 from PLAN.md: `make all` and `make figures`, a complete README, and reports/SUMMARY.md listing the key results with links. Verify by deleting reports/figures and regenerating it.

---

## Appendix A — Reference formulas

Use these exactly; any change must be recorded in `docs/DECISIONS.md`.

**Returns:** `ret_t = ln(adj_close_t / adj_close_{t-1})`

**Amihud illiquidity (daily):** `illiq_t = |ret_t| / (traded_value_t / 1e7)` (traded value in ₹ crore). Only days with `volume > 0`. Window value = mean over the window; require ≥ 15 valid days in 20.

**Corwin–Schultz spread** (H, L = adjusted high, low on days t and t+1):
```
β = [ln(H_t/L_t)]² + [ln(H_{t+1}/L_{t+1})]²
γ = [ln( max(H_t, H_{t+1}) / min(L_t, L_{t+1}) )]²
α = (√(2β) − √β) / (3 − 2√2) − √( γ / (3 − 2√2) )
S = 2(e^α − 1) / (1 + e^α);   if S < 0 set S = 0
```

**Volume variability:** `CV = std(traded_value) / mean(traded_value)` over 60 days.

**ADV:** mean traded value (₹) over 20 days. **σ:** std of daily `ret` over 20 days.

**Market illiquidity:** value-weighted mean of `illiq` across eligible stocks each day (weights = 20-day ADV).

**Liquidity beta:** OLS slope of `Δilliq_i,t` on `Δilliq_mkt,t` over 250 days (Δ = first difference of 20-day Amihud, sampled every 20 days to reduce overlap).

> **Caveat:** this gives only about 12 points per regression, so individual betas will be noisy. Report the standard error with each beta, and run a robustness version with a 500-day window (~25 points). In the write-up, say that liquidity beta is the least precise component, and check in Phase 10 whether dropping it changes the validation results.

**Realised volatility (intraday):** `RV_d = √( Σ r_m² )` over 1-minute log returns within the session.

**Kyle's λ proxy:** monthly OLS slope of 5-minute return on `sign(r) × volume_5min`.

**Liquidation cost (fraction of position value):**
```
cost(Q) = 0.5 × S  +  Y × σ × √( Q / ADV )
```
Q and ADV in ₹; S = Corwin–Schultz spread; Y from `scenarios.yaml`.

**Days to liquidate:** `days = ceil( Q / (p × ADV) − 1e-9 )`, with p = 0.10 (also run 0.20). Partial days count as a full trading day; the 1e-9 tolerance stops floating-point error from adding a day when the ratio is a whole number (D-001).

**Scenarios:**
| Scenario | σ | ADV |
|---|---|---|
| normal | σ₀ | ADV₀ |
| vol_shock | k·σ₀ | ADV₀ |
| volume_shock | σ₀ | (1 − s)·ADV₀ |
| combined | k·σ₀ | (1 − s)·ADV₀ |

**Monte Carlo (one path):**
```
remaining = Q
for day d = 1, 2, ... until remaining = 0 (cap at 250 days):
    m_v ~ LogNormal(ln(1 − s) − ½σ_v², σ_v)     # volume multiplier
    m_σ ~ LogNormal(ln(k) − ½σ_s², σ_s)          # volatility multiplier
    V_d = m_v × ADV₀ ;  σ_d = m_σ × σ₀
    sell_d = min(remaining, p × V_d)
    cost += sell_d × [0.5 × S + Y × σ_d × √(sell_d / V_d)]
    remaining -= sell_d
output: total_cost / Q, days_used
```
σ_v and σ_s are estimated from the dispersion of daily ADV and σ ratios during stress windows. Seed = hash(isin, month, path_id).

---

## Appendix B — Definition of done (every phase)
- [ ] Acceptance criteria pass
- [ ] `make test` and `make lint` pass
- [ ] Runs on a sample locally **and** on the Docker cluster (from Phase 5 on)
- [ ] Any new assumption is written in `docs/DECISIONS.md`
- [ ] Status table in `CLAUDE.md` updated
- [ ] Committed with a clear message (`phase-N: ...`)
