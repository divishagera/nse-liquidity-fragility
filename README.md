<div align="center">

# NSE Liquidity Fragility

**Which Indian stocks become hard to sell when the market panics, can you tell in advance, and when is Spark worth it?**

A PySpark pipeline over 21 years of the whole NSE cash market. It measures stock liquidity, builds a Liquidity Fragility Score from pre-stress data only, stress-tests the cost of selling, validates the score on real market crashes it never saw, and benchmarks Spark against pandas, Polars and DuckDB.

![Python 3.11](https://img.shields.io/badge/python-3.11-3776AB?logo=python&logoColor=white)
![PySpark 3.5](https://img.shields.io/badge/PySpark-3.5.10-E25A1C?logo=apachespark&logoColor=white)
![Java 17](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0-FFF000?logo=duckdb&logoColor=black)
![Polars](https://img.shields.io/badge/Polars-2.2-CD792C?logo=polars&logoColor=white)
![Data](https://img.shields.io/badge/data-NSE%202005%E2%80%932025-257de0)
[![Live dashboard](https://img.shields.io/badge/dashboard-live-00b894)](https://divishagera.github.io/nse-liquidity-fragility/)

[Results](reports/SUMMARY.md) · [Decision log](docs/DECISIONS.md) · [Build plan](PLAN.md) · [**Live dashboard**](https://divishagera.github.io/nse-liquidity-fragility/) · [Quick start](#quick-start)

</div>

![NIFTY 50, its drawdown and India VIX, 2005–2025, with the seven stress events shaded](reports/figures/regimes.png)

---

## At a glance

| | |
|---|---|
| **7,736,155** security-days | 3,040 equity securities over 5,208 trading days, 2005–2025, from NSE bhavcopy and delivery files |
| **56.9M** one-minute bars | 150 stocks + 9 indices, 2017–2020, used for realised volatility and Kyle's λ |
| **7** stress events | GFC 2008, Aug 2015, IL&FS 2018, COVID 2020, 2022, Adani 2023, small/mid-cap 2024 |
| **77 s** | daily liquidity features for the whole market in Spark (`local[8]`) |
| **52.4M** rows in 16 s | deterministic stress grid: every eligible stock-day × 4 scenarios × 6 position sizes |
| **3.59 billion** paths in 152 s | seeded Monte Carlo of a multi-day liquidation (P = 5,000), reproducible row for row |
| **221** tests | hand-checkable values, a no-look-ahead leakage test, parity across four engines |
| **42** logged decisions | every assumption, change and correction, in [`docs/DECISIONS.md`](docs/DECISIONS.md) |

## Two questions

> **RQ1 (finance).** Can a multi-dimensional *Liquidity Fragility Score*, computed only from data before a stress event, pick out the stocks whose liquidity deteriorates most when the event hits?
>
> **RQ2 (systems).** How do file format, partitioning, caching, join strategy and cluster size change the runtime of market-wide liquidity analytics, and at what data size does Spark beat single-node tools?

## What we found

### RQ1: weak and inconsistent support, reported as found

Spearman ρ between the pre-event score and the change in log Amihud illiquidity during the event (95% bootstrap CI). The ADV-only baseline ranks stocks by −log traded value alone.

| Train → test event | Equal-weight score | Supervised | ADV-only baseline | Score beyond size + sector (OLS t) |
|---|---|---|---|---|
| 2016–19 → **COVID 2020** | **−0.15** [−0.21, −0.09] | 0.10 | −0.34 | −0.15 |
| 2017–22 → **Adani 2023** | 0.23 [0.17, 0.28] | 0.23 | 0.22 | 0.64 |
| 2021–23 → **Small/mid 2024** | 0.19 [0.14, 0.24] | 0.21 | 0.09 | −0.36 |
| 2019–21 → **2022** | 0.25 [0.20, 0.30] | −0.14 | 0.23 | 0.76 |

- The score ranks later deterioration in three of four events, **about as well as ADV alone**. Only in the small/mid-cap fall does it beat the baseline.
- **COVID 2020 reverses:** every pre-event measure has the wrong sign, because the most liquid stocks deteriorated most in relative terms.
- **Beyond size and sector:**
  - the equal-weight score adds nothing;
  - the PCA score is significantly *negative* (t = −5.6 in S1, −3.3 in S3);
  - only the supervised score keeps a positive effect, with event-specific weights.
- **Robustness target (cross-sectional rank change):** the equal score's ρ is about 0 in S2–S4. The positive results there come from illiquid stocks rising more in log terms *without changing rank*.

<p align="center"><img src="reports/figures/validation_deciles.png" width="85%" alt="Mean deterioration by pre-event decile, score vs ADV baseline"></p>

### Stress test: the calibrated scenario is a typical stress, not a severe one

Selling a position worth 25% of a stock's daily traded value, with Appendix A's cost model (median over 2.18M stock-days, 2020–2024):

| Conditions | Median cost | vs calibrated "combined" | Days at 10% of volume |
|---|---|---|---|
| Normal | 1.57% | 0.81× | 3 |
| **Calibrated combined** (median of 7 events: k = 1.13, s = 0.33) | **1.95%** | 1.00× | 4 |
| COVID 2020 volatility (k = 2.08) | 2.97% | **1.52×** | 4 |
| GFC 2008 volume collapse (s = 0.74) | 2.72% | **1.39×** | **10** |

Spreading the sale over several days (Monte Carlo, at most 10% of each day's volume) cuts square-root impact on large positions to 0.64–0.74× the one-shot cost.

### RQ2: on one machine, DuckDB and Polars win; Spark wins on memory and beats pandas from a few million rows

The full E1–E9 suite, on AC power, median of 3 runs after a warm-up, 8 cores. Daily features (E1/E9):

| Security-days | DuckDB | Polars | Spark | pandas |
|---|---|---|---|---|
| 103,400 | 0.16 s | **0.12 s** | 1.43 s | 0.18 s |
| 1,946,130 | **1.85 s** | 2.29 s | 5.36 s | 5.53 s |
| 3,910,829 | **5.32 s** | 5.45 s | 9.13 s | 11.58 s |
| 7,736,155 | **11.22 s** | 12.90 s | 19.86 s | 27.86 s |
| Peak memory at 7.7M | 5.1 GB | 6.1 GB | **2.7 GB** | 6.4 GB |

<p align="center"><img src="reports/benchmarks/e1_runtime_vs_size.png" width="75%" alt="Daily-features runtime against data size for DuckDB, Polars, Spark and pandas"></p>

- **DuckDB and Polars win at every size:** this data (0.55 GB of Parquet) fits on one machine. Spark also needs about 3.8 s to start a session, excluded above.
- **Spark and pandas are level at about 2M rows**; Spark is ahead from 3.9M rows, by 21% there and 29% on the full panel, where pandas also starts to swap.
- **Scaling on a standalone cluster (E2):** at 8 cores, Monte Carlo runs 4.9× faster than on 1 core, intraday aggregation 4.1× and daily features 3.9×. Weak scaling (E3) stays flat from 2 to 8 cores.
- **What mattered:** partitioned Parquet reads 120× fewer bytes than CSV and is 6.7× faster (E4); AQE saves 9% (E8).
- **What didn't:** shuffle partitions and storage layout (E5), caching (E6) and join strategy (E7) made no difference this laptop can resolve: its thermal drift over a long sweep (±15–30%) is larger. Broadcasting the trading calendar lets the stock-bucketed layout skip every shuffle (0 MB, against about 310 MB), but the time saved is within that drift (D-041).

All tables: [`reports/benchmarks/summary.md`](reports/benchmarks/summary.md).

**Correctness across engines and modes:**
- Spark equals pandas, Polars and DuckDB to **2.5e-13**.
- The standalone cluster reproduces local mode to **1.2e-14**, and the Monte Carlo is **identical row for row**.
- The streaming replay matches the batch result in **256 of 256** windows.

## How it works

```mermaid
flowchart LR
    subgraph SRC[Sources]
        direction TB
        A1[NSE bhavcopy + delivery<br/>2005–2025]
        A2[Corporate actions<br/>NIFTY indices · India VIX]
        A3[AMFI market-cap lists]
        A4[Kaggle 1-minute bars<br/>2017–2020]
    end
    SRC --> B[(Bronze<br/>raw files, read-only<br/>SHA-256 manifest)]
    B --> C[(Silver<br/>clean, split-adjusted<br/>Parquet)]
    C --> D[(Gold<br/>features · scores<br/>scenarios · Monte Carlo)]
    D --> E[Reports, figures<br/>and dashboard]
    C -.-> F[pandas · Polars · DuckDB<br/>baselines]
    F -.-> G[Benchmark harness<br/>E1–E9]
    D -.-> G
```

Every heavy step is a PySpark job that takes its session from `lf.spark.get_spark()`. The same code runs in `local[8]` or on a standalone cluster (`--mode cluster`).

### The Liquidity Fragility Score

Six components per stock, measured over each split's training window only, then z-scored:

| Component | Definition | Why it signals fragility |
|---|---|---|
| **level** | log mean Amihud illiquidity, \|return\| ÷ traded value | already expensive to trade |
| **variability** | mean 60-day coefficient of variation of traded value | liquidity that comes and goes |
| **tail** | log(p95 ÷ median) of daily Amihud | occasional liquidity holes |
| **beta** | liquidity beta: slope of the stock's Δ Amihud on the market's | dries up when the market does |
| **delivery** | − mean delivery % | trading that is speculative, not investing |
| **spread** | mean Corwin–Schultz high–low spread | wide implicit bid–ask |

The components are combined three ways: **equal** weights, the first **principal component**, and **supervised** weights fitted on an earlier event inside the training window. A leakage test multiplies every value dated after the window by 10 and checks that the scores do not change.

### The cost model (PLAN Appendix A)

$$\text{cost}(Q) = 0.5\,S + Y\,\sigma\,\sqrt{Q/\text{ADV}} \qquad \text{days} = \left\lceil \frac{Q}{p\cdot\text{ADV}} - 10^{-9} \right\rceil$$

- **Scenarios:** volatility is scaled by k and ADV is cut by s (normal, volatility shock, volume shock, combined). Both are calibrated as the median across the seven events.
- **Monte Carlo:** each path draws daily volume and volatility multipliers from lognormals with the dispersion seen in stress windows. It sells at most p × that day's volume, and is seeded by (stock, month, path) so reruns are identical.

## The dashboard

**Live at <https://divishagera.github.io/nse-liquidity-fragility/>.** `make dashboard` builds `reports/dashboard/` (`index.html` and `plotly.min.js`) from Gold and the reports, in about 2 s with no Spark. Pushing it to `main` republishes it through GitHub Pages (`.github/workflows/pages.yml`). The same folder opens offline from disk.

Everything is computed in the browser from data embedded at build time, and every control is kept in the page address, so a view can be shared as a link:

- **What-if:** set the volatility multiplier k, the volume cut s, the position size, the participation rate and Y, or pick an event's own k and s. It prices every stock with the Appendix A formula and shows the distribution, the split by AMFI category, the 20 costliest stocks, and one stock's cost with its arithmetic.
- **Screener:** filter and sort the scored stocks by category, industry and fragility percentile; tick up to four to compare them across the four splits.
- **Validation explorer:** recompute the out-of-sample test for any split, score, target and group of stocks. With all stocks it reproduces the published ρ exactly.
- **Market & events:** zoom through 2005–2025 with the three charts in step; open a card for each stress event and load it into What-if.
- Also the overview, the score, the stress-test tables and figures, all nine benchmarks, and a stock lookup (`#stock?sym=RELIANCE`).

It has light and dark modes and works on a phone. Every chart names its source file, and multi-series charts have a data table. The in-browser maths is tested with node against the Python results (D-042).

<p align="center"><a href="https://divishagera.github.io/nse-liquidity-fragility/#whatif?k=2.0819&s=0.2674&size=0.25"><img src="docs/img/dashboard_whatif.png" width="90%" alt="Dashboard, What-if tab in light mode: COVID 2020's volatility and volume shock applied to every stock"></a></p>

## Quick start

```bash
git clone https://github.com/divishagera/nse-liquidity-fragility.git
cd nse-liquidity-fragility
make setup                                    # project-local Java 17 + uv sync (no sudo)
make test                                     # 221 tests; cluster tests skip without a cluster

make ingest START=2005-01-01 END=2025-12-31   # throttled, resumable NSE/AMFI download (~6 h per 10 years)
# plus the manual 1-minute dataset: see "Data" below
make all START=2005-01-01 END=2025-12-31      # Silver → Gold → reports → dashboard, ~11 min
make bench                                    # Phase 11 benchmarks, ~2 h on AC (stops on battery; make bench-resume continues)
make figures                                  # every figure and the dashboard, from Gold + results.jsonl
```

### Requirements
- Linux or macOS, 8+ cores, 16 GB RAM. You need about 13 GB of free disk for 2005–2025: Bronze 8.0 GB (7.3 GB of it intraday), Silver 1.4 GB, Gold 1.4 GB, plus temporary benchmark copies.
- [uv](https://docs.astral.sh/uv/). Python 3.11 and every dependency are pinned (`pyproject.toml`, `uv.lock`).
- Java 17 for Spark 3.5. `make setup` downloads Temurin 17 into `.tools/`, and `lf.spark` finds it on its own (D-007).

### Data
1. **NSE and AMFI (automatic):** `make ingest START=… END=…`. It downloads daily bhavcopy (old format and UDiFF), delivery (MTO), corporate actions, NIFTY 50 / Smallcap 250 / Midcap 150, India VIX, AMFI market-cap lists and NSE reference files into `data/bronze/`, with a SHA-256 manifest.
   - Requests are spaced 3 s apart, and reruns fetch only what is missing.
   - `uv run python -m lf.ingest coverage` writes a coverage report.
2. **1-minute bars (manual):** download the public Kaggle "stock-market-india" dataset (2017–2020) and extract it to `data/bronze/intraday_raw/extracted/`. See [`docs/FEASIBILITY.md`](docs/FEASIBILITY.md) §6.

Raw data is not redistributed: `data/` is git-ignored, and Bronze is read-only once downloaded. The public dashboard holds derived per-stock measures (scores, liquidity measures, stressed costs) and the daily NIFTY 50 and India VIX closes it plots, not the raw files.

### Pipeline steps

| Step | Command | Output | Runtime (2005–2025) |
|---|---|---|---|
| Silver | `python -m lf.silver build` | `data/silver/`, `reports/tables/silver_qa.md` | ~6 min |
| Stress regimes | `python -m lf.regimes build` | `gold/regimes`, `reports/figures/regimes.png` | < 5 s |
| Daily features | `python -m lf.features build` | `gold/features_daily`, `liquidity_beta`, … | 77 s |
| Intraday features | `python -m lf.features intraday` | `gold/features_intraday`, `kyle_lambda_monthly` | 35 s |
| Fragility score | `python -m lf.score build` | `gold/fragility_score` | 26 s |
| Stress test | `python -m lf.stress {calibrate, universe, grid, sensitivity, mc --P 1000}` | `gold/scenarios`, `gold/mc_summary`, tables | ~80 s |
| Validation | `python -m lf.validate run` | `reports/tables/validation_*`, figures | 34 s |
| Streaming demo | `python -m lf.streaming demo` | `reports/tables/streaming_demo.md` | 23 s |
| Dashboard | `python -m lf.dashboard build` | `reports/dashboard/index.html` | 2 s |

Prefix each command with `uv run`. Run one heavy job at a time on a 16 GB machine.

### Local vs cluster
- Local mode is `local[8]` with a 4 GB driver. Profiles are in `configs/spark.yaml`.
- **Standalone cluster, no containers (D-032):**
  - start: `make cluster-up N=2 [CORES=2 MEM=2g]` starts a master and N workers, each pinned to its own E-cores;
  - check: `make cluster-status` (UI at http://127.0.0.1:8080);
  - stop: `make cluster-down`.
- Any step runs on the cluster with `--mode cluster`, for example `uv run python -m lf.stress mc --P 1000 --mode cluster`.

## Built to be checked

- **No look-ahead.** Scores use training-window data only, enforced by a leakage test.
- **Hand-checkable tests.** Every function that computes a number has a unit test with a value you can verify by hand. For example, `days(Q = 1.1·ADV, p = 0.1) = 11`, not 12.
- **Four-engine parity.** The pandas, Polars, DuckDB and Spark feature code shares one spec (`lf/features/spec.py`) and agrees to 2.5e-13.
- **Immutable raw data.** Bronze is read-only, hashed into a manifest, and verifiable with `python -m lf.ingest verify`.
- **Honest reporting.** Weak and null results are reported as found, and corrections are logged rather than rewritten. For example, D-037 corrects an earlier claim about the PCA score.

## Limitations

- **Calibration uses all seven events, including the test events,** so the stress constants are not out of sample (D-029).
- **Sector labels:** today's labels, covering only about half of the scored stocks (D-030).
- **Liquidity beta is noisy** (median |t| 1.13), and the sign of delivery % differs between the PCA and supervised fits (D-027, D-028).
- **120 hypothesis tests** are reported in the validation, so isolated p < 0.05 results should not be over-read.
- **Intraday measures** cover 150 stocks in 2017–2020 only, so they are not part of the score (D-033).
- **One machine.** The standalone cluster's workers share the laptop, the OS page cache is warm, and data beyond one machine's memory was not tested.

## Repository layout

```
configs/            paths, Spark profiles, stress events + splits, scenarios, experiments
src/lf/ingest/      downloaders, manifest, coverage                 Phase 1–2
src/lf/silver/      parsers, security master, adjustments, QA       Phase 3
src/lf/baseline/    pandas / Polars / DuckDB features                Phase 4
src/lf/features/    Spark daily + intraday features, liquidity beta  Phase 5–6
src/lf/regimes/     stress events and train/test splits              Phase 7
src/lf/score/       fragility score, deterioration targets           Phase 8
src/lf/stress/      cost model, scenario grid, sensitivity, MC       Phase 9
src/lf/validate/    out-of-sample tests                              Phase 10
src/lf/bench/       benchmark harness and analysis                   Phase 11
src/lf/streaming/   minute-file replay + Structured Streaming        Phase 12
src/lf/dashboard/   the dashboard: data, page, in-browser maths      Phase 13
tests/              pytest, with hand-checkable values
reports/            SUMMARY.md, tables, figures, benchmarks, dashboard
docs/               decision log, feasibility study, images
data/               bronze / silver / gold / meta (git-ignored)
```

## Documentation

- [`reports/SUMMARY.md`](reports/SUMMARY.md): every result, with its source table.
- [`docs/DECISIONS.md`](docs/DECISIONS.md): every design decision, assumption and correction (D-001 onwards).
- [`docs/FEASIBILITY.md`](docs/FEASIBILITY.md): what data exists and how it was checked.
- [`PLAN.md`](PLAN.md): the phase-by-phase build plan, with the reference formulas in Appendix A.

<sub>Big Data Computing course project. Market data © NSE and AMFI, used for research; the raw files are not redistributed, and the dashboard holds derived measures only. Intraday bars from the public Kaggle "stock-market-india" dataset.</sub>
