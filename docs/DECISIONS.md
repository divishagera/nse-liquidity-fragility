# Decisions log

Every change to PLAN.md Appendix A, and every assumption the plan leaves open, is recorded here.
Status: **Decided** = agreed and applied to PLAN.md; **Open** = must be settled in the phase named.

---

## D-001 · Days to liquidate uses a floating-point tolerance
- **Date:** 2026-11-29 · **Phase:** 9 · **Status:** Decided · **Changes Appendix A**
- **Decision:** Days to liquidate uses ceil(Q/(p·ADV) − 1e-9): partial days count as a full trading day; the 1e-9 tolerance stops floating-point error from adding a day when Q/(p·ADV) is a whole number. The Phase 9 test checks this value.
- **Why:** division can land just *above* a whole number, e.g. `(1.1 * 1e8) / (0.1 * 1e8)` = `11.000000000000002`, so plain `ceil` gives 12 days instead of 11. (Results that land just below, such as `0.3/0.1` = `2.9999999999999996`, are already handled correctly by `ceil`.) Rounding error at the 250-day cap is about 1e-13, far below the tolerance.
- **Applied to:** Appendix A (days to liquidate), Phase 9 acceptance criteria.

## D-002 · Stocks and dates covered by the scenario runs
- **Date:** 2026-11-29 · **Phase:** 9 · **Status:** Decided (two sub-points open)
- **Decision:**

  | Grid | Stocks | Dates |
  |---|---|---|
  | Deterministic | Every stock that passes the Phase 5 eligibility filter on that day (about 1,500–2,000) | All trading days, 2020-01-01 to 2024-12-31 (about 1,250) |
  | Monte Carlo | 500 stocks, drawn at random with a fixed seed by AMFI category: 100 large, 150 mid, 250 small, from stocks eligible on ≥ 90% of trading days in 2020–2024 | The 60 month-ends, Jan 2020 to Dec 2024 |

  Both are defined in `configs/scenarios.yaml`. The Monte Carlo list is saved to `configs/mc_universe.csv` (isin, symbol, category) and every run reads it, so all runs use the same stocks.
- **Why:** taking the top 500 by traded volume would leave out the small caps, which are where fragility actually shows up. Splitting the sample by category keeps them in.
- **Open (settle in Phase 9):**
  1. *Which AMFI list sets the category?* Categories change every six months. Suggested: the list in force on 2020-01-01 (the Dec 2019 list), so the category is fixed at the start of the period.
  2. *A category may have fewer eligible stocks than its quota.* Large caps are the likely case: mergers (e.g. HDFC Ltd into HDFC Bank, 2023) and listings after 2020 fail the ≥ 90% rule, so fewer than 100 of the large caps may qualify. Suggested: take every eligible stock in that category, move the shortfall to the next category down, and report the actual counts.
- **Known limitation:** the ≥ 90% eligibility rule keeps only stocks that survived the whole of 2020–2024, so the Monte Carlo sample has a survivorship tilt. The deterministic grid, which Phase 10 uses, does not. Say so in the write-up.

## D-003 · Strong scaling is counted in total cores
- **Date:** 2026-11-29 · **Phase:** 11 (E2), set up in 0b · **Status:** Decided (pinning open)
- **Decision:** E2 uses 1, 2, 4, 8 total cores = workers × cores per worker (e.g. 1×1, 1×2, 2×2, 4×2). The proposal (§9) and PLAN.md now use the same numbers.
- **Why 8 is the maximum:** this machine (Intel Core Ultra 5 125H) has 14 physical cores and 18 threads. Keeping 2 cores free leaves 12, and 8 is the largest power of two below that.
- **Open (settle in Phase 0b):** the CPU is hybrid. CPUs 0–7 are 4 hyper-threaded P-cores and CPUs 8–17 are 10 E-cores, 2 of which are low-power. Without pinning, the larger core counts spread across a mix of fast and slow cores, so a flattening speed-up could come from the hardware rather than Spark. Suggested: pin the workers to 8 regular E-cores (compose `cpuset`), which gives 1→8 cores on identical hardware, and leave the P-cores to the driver and the OS. Also fix the CPU power profile during benchmark runs, and budget worker memory against the machine's 15 GB of RAM.

## D-004 · E5 also varies the storage partition layout
- **Date:** 2026-11-29 · **Phase:** 11 (E5) · **Status:** Decided
- **Decision:** add the partition column to E5 instead of removing it from the proposal. Compare no partitioning, partitioned by year, and partitioned by year plus a hash of the ISIN into 16 buckets, alongside the shuffle-partition sweep (8, 32, 64, 200, 400).
- **Why:** it costs little, and the proposal (§9) already lists the partition column.

## D-005 · Week 1 sample size
- **Date:** 2026-11-29 · **Phase:** 1 · **Status:** Decided
- **Decision:** Phase 1 downloads one month of each bhavcopy format, which is enough to check the columns. The first Phase 2 run then downloads all of 2024. The proposal now reads "one month of each format, then the full year 2024" (`docs/BDC_Liquidity_Fragility_Project_Proposal_v5.docx`).

## D-006 · Start date of the 2022 event (S4)
- **Date:** 2026-11-29 · **Phase:** 7 · **Status:** Decided (check done in Phase 7, see D-023)
- **Decision:** the event starts on the first trading day NIFTY closes more than 10% below its running peak, the same rule as every other event, not at the October 2021 peak itself. That keeps 2019–2021 as the S4 training window. The alternative, ending training at the peak date (e.g. 2019-01 to 2021-09), was not chosen.
- **Open (check in Phase 7):** from memory, NIFTY may already have closed about 10% below its 18 Oct 2021 peak on 20 Dec 2021 (≈ 16,614 against a threshold of ≈ 16,629), before the sustained 2022 drawdown from about Feb 2022. If the data confirm this, the first-day rule puts the event start inside the 2019–2021 training window, and the overlap test will fail. Phase 7 then needs a minimum-length rule for drawdown episodes (applied to every event), or must fall back to ending S4 training the day before the event starts.
- **Checked (Phase 7):** confirmed. NIFTY closed at 16,614.20 on 2021-12-20, 10.08% below the 18,477.05 peak of 2021-10-18, for that single day. The minimum-length episode rule of D-023 (≥ 10 breach days) drops it, and the 2022 event starts on **2022-05-06** (trough 2022-06-17), so S4 training (2019–2021) stays clear of it. The rule flags 2022, so S4 is added.

## D-007 · Phase 0 split, Java 17, cluster runtime
- **Date:** 2026-11-29 · **Phase:** 0 · **Status:** Decided
- **Decision:**
  - **0a (now):** local Spark, tests, Makefile, git. **0b (before Phase 5):** the Spark standalone cluster, since containers are not needed until the first full cluster run.
  - **Java:** stay on PySpark 3.5.x and run it on Java 17. This machine (Fedora 44) has only Java 25, and Fedora no longer packages OpenJDK 17, so install Temurin 17 from the Adoptium third-party repo: `sudo dnf install adoptium-temurin-java-repository && sudo fedora-third-party enable && sudo dnf install temurin-17-jdk`. Set `JAVA_HOME` in the Makefile (or a direnv `.envrc`) so it only applies inside `bdc/`. Do not switch to Spark 4 to get around this; Spark 4 supports Java 17 and 21, not 25.
  - **As built (Phase 0a, 2026-11-29):** Java 17 comes from the project-local route: `make jdk` (`scripts/fetch_jdk17.sh`) downloads Temurin 17 from the Adoptium API into `.tools/jdk-17` (git-ignored) and checks its SHA-256. `lf.spark.find_java17()` resolves `JAVA_HOME` itself, in this order: `$JAVA_HOME` if it is Java 17 → `/usr/lib/jvm/temurin-17-jdk` → `.tools/jdk-17`. That way tests, scripts and notebooks all get Java 17 without any system change, and the Makefile does not need to export `JAVA_HOME`.
  - **Cluster runtime (0b):** Docker Engine with the compose plugin; or, on Fedora, the Podman that is already installed plus `podman-compose`, or `docker-compose` pointed at the Podman socket. Fallback without containers: Spark's own `sbin/start-master.sh` and `start-worker.sh` with fixed `--cores` and `--memory`, behind the same `make cluster-up` / `cluster-down` targets.

## D-008 · Spark session time zone is Asia/Kolkata
- **Date:** 2026-11-29 · **Phase:** 0a · **Status:** Decided
- **Decision:** `spark.sql.session.timeZone = Asia/Kolkata` for every session (`configs/spark.yaml`, `common`).
- **Why:** NSE dates and the 1-minute bars are in IST. With the session in IST, timestamps without a zone are read as IST and session times such as 09:15–15:29 (Phase 3) mean what they say. India has no daylight saving time, so there are no gaps or repeated hours.

## D-009 · Dependency versions are capped by PySpark 3.5
- **Date:** 2026-11-29 · **Phase:** 0a · **Status:** Decided
- **Decision:** PySpark 3.5.10's `sql` extra requires **numpy < 2**. That forces **pandas < 3** and **pyarrow < 26**: pyarrow 26 raises "pyarrow requires NumPy 2.0 or newer" on import, although its package metadata does not say so. Direct dependencies are pinned with `==` in `pyproject.toml`, and the full tree is in `uv.lock`: pyspark 3.5.10, numpy 1.26.4, pandas 2.3.3, pyarrow 25.0.1, polars 2.2.0, duckdb 2.0.1, scipy 1.17.1, statsmodels 0.15.0. `tests/test_environment.py` and the pandas-UDF test guard the combination.
- **Arrow is on for every session** (`configs/spark.yaml`, added in Phase 3): without it, `toPandas()` of a timestamp column fails in PySpark 3.5's own conversion code with pandas 2.3 (`'NoneType' object has no attribute 'total_seconds'`). The Arrow path returns IST wall time correctly.
- **Note for later phases:** DuckDB 2.x and Polars 2.x have changed APIs. For example, DuckDB relations no longer have `fetchone()`; use `fetchall()` or `limit(1)`. Check the installed library's API rather than relying on 1.x examples.

## D-010 · Probe downloads stay outside Bronze; GET only; holiday 404s are cached
- **Date:** 2026-11-29 · **Phase:** 1 · **Status:** Decided
- **Decision:** the Phase 1 samples go to `data/probe/<source>/` (git-ignored), not `data/bronze/`. Phase 2 owns Bronze and its manifest, so Bronze only ever holds files that the manifested downloader fetched. All downloads use GET: NSE answers HEAD with 503 on the old-format bhavcopy path, which GET serves normally. URLs that returned 404 (holidays) are cached in `data/probe/_not_found.json`, so a rerun does not request them again.
- **Reusable for Phase 2:** `lf.ingest.http.PoliteSession` (min. 2 s spacing plus up to 0.5 s jitter, exponential backoff on 429/5xx/timeouts, no retry on 404, `.part` then rename, skips existing files) and `lf.ingest.sources` (URL builders, AMFI link scraper).

## D-011 · How the intraday GO rule is measured
- **Date:** 2026-11-29 · **Phase:** 1 · **Status:** Decided
- **Calendar 2019–2020:** dates on which the NIFTY 50 index file has priced bars between 09:15 and 15:29. Muhurat sessions (evening, about 60 bars) are not regular sessions and are excluded. Every weekday missing from the calendar is checked against NSE: it must have no bhavcopy (404).
- **Covered day:** at least one *priced* regular-session bar. The files contain empty rows (all fields null), so a row with no price does not count. Strict variant: ≥ 338 priced bars (90% of 375).
- **Universe:** the 150 stocks only; the 9 index files are excluded. GO if ≥ 120 stocks reach ≥ 90% under the main definition; the strict variant is reported alongside.
- **End date:** the last date with priced bars, per file.

## D-012 · Raw-file parsing rules (from the Phase 1 schemas)
- **Date:** 2026-11-29 · **Phase:** 1 (applies from Phase 2/3) · **Status:** Decided
- **Decision:**
  - Bhavcopy files, in both formats, are read **by column name** using the mapping in FEASIBILITY.md §3. Old-format lines end with a comma, and the UDiFF header changed on 2024-06-21.
  - The format is chosen by date: old format up to 2024-07-05, UDiFF from 2024-07-08.
  - MTO files are read **by position**: the header names 6 columns, but each row has 7 (the series is unnamed).
  - Text columns are read as plain strings with **no NA sentinels**. `NA` is a real NSE series code; in AMFI, an ISIN of `NA` means missing.
  - AMFI category values are trimmed (one is `" Mid Cap"`), and AMFI is joined on ISIN, because its NSE symbol is sometimes blank.
- **Why:** each rule fixes a concrete case found in the real files (FEASIBILITY.md §8, P3–P5, P8).

## D-013 · ISIN is not a stable security key
- **Date:** 2026-11-29 · **Phase:** 3 · **Status:** Decided (Phase 3, see the end of this entry)
- **Finding:** KAMOPAINTS changed ISIN in June 2024 (`INE0BTI01029` → `INE0BTI01037`; UDiFF from 2024-06-14, old format from 2024-06-18). Old-format files before 2010–2015 carry no ISIN at all.
- **Issue:** PLAN.md uses `(date, isin)` as the Silver key and partitions rolling windows by `isin`. A single company would then appear as two securities, breaking its windows at the change.
- **To decide in Phase 3:** introduce a stable `security_id` that links ISIN and symbol changes (from NSE's symbol-change and corporate-action files), and partition by it, keeping `isin` as an attribute. Measure how often ISINs change across the full Bronze data before choosing.
- **Measured (2024 Bronze):** most face-value splits issue a new ISIN (NESTLEIND, CANBK, PERSISTENT, HEG, …): 81 symbols had more than one ISIN in 2024, and 43 ISINs had more than one symbol. Keying by ISIN would cut a stock's history at every split.
- **Decision (Phase 3):** Silver rows are keyed by (date, `security_id`); `isin` stays as reported (null in pre-ISIN files). Spells, one per (symbol, ISIN) with first and last trading day, are linked when (1) they share an ISIN, (2) the same symbol continues into its next spell within 5 trading days without overlap (a new ISIN at a split, or the first rows with an ISIN), or (3) NSE's `symbolchange.csv` lists old → new on a date where the old spell ends and the new one starts, each within 5 trading days. `security_id` is the group's first ISIN, or `NOISIN:<symbol>` for a group that never reaches a row with an ISIN; `symbol` is the last symbol traded, `symbol_raw` the one traded that day. Code: `lf/silver/security.py`. The QA report counts securities with several ISINs and the link rules used.

- **Checked on 2016–2025 Silver (2026-11-30):** 3,167 securities, of which **388 have more than one ISIN** (up to 6 spells). *Correction (D-036): these two counts cover every instrument in `security_master`, ETF and other non-equity units included. Silver daily keeps equity shares only: 2,648 securities, 336 with more than one ISIN (2005–2025: 3,040 and 443).* KAMOPAINTS (`INE0BTI01029` → `INE0BTI01037`, 2024-06-18) and HDFCBANK (`INE040A01026` → `INE040A01034`, 2019-09-20) each remain one `security_id`.

## D-014 · Bronze manifest, read-only files and content checks
- **Date:** 2026-11-29 · **Phase:** 2 · **Status:** Decided
- **Decision:**
  - The manifest is SQLite at `data/meta/bronze_manifest.sqlite`, **outside** `data/bronze/`: it changes on every run, while Bronze files never change after download (rule 5). The `files` table has one row per URL with its latest state (source, date, URL, path relative to Bronze, bytes, SHA-256, status, HTTP status, cumulative attempts, first and last attempt time, error). The `requests` table is an append-only log of every fetch.
  - **Statuses:** `downloaded`, `not_found` (404, e.g. a holiday), `empty` (a valid response with no rows), `invalid` (a 200 whose content failed its check) and `failed` (retries exhausted). A rerun skips `downloaded` (if the file is on disk) and also `not_found`/`empty` unless `--retry-missing`; `failed` and `invalid` are retried. Reruns do not rehash files; `python -m lf.ingest verify` does.
  - **Checks before saving:** zip/xlsx must be a zip archive, a PDF must start with `%PDF`, MTO and reference CSVs must not be HTML, API responses must be JSON with a row list. An HTML block page served with status 200 therefore never enters Bronze.
  - Saved files are made read-only (mode 0444). A run stops after 10 failed or invalid fetches in a row.
  - Daily files for today or later, and API months that are not over yet, are not requested, so a partial month is never frozen into Bronze.
- **Why:** reruns have to be idempotent and auditable (PLAN Phase 2), and Bronze has to stay immutable.

## D-015 · NIFTY 50 and India VIX come from NSE's JSON API; NIFTY dates are the trading calendar
- **Date:** 2026-11-29 · **Phase:** 2 · **Status:** Decided
- **Source:** `www.nseindia.com/api/historicalOR/indicesHistory?indexType=NIFTY%2050&from=DD-MM-YYYY&to=DD-MM-YYYY` and `.../historicalOR/vixhistory?from=…&to=…`. No cookies are needed (the site's home page itself answers 403). The older `/api/historical/…` paths return 503. The daily `ind_close_all_DDMMYYYY.csv` archive starts only in 2013 (VIX in it from mid-2014), too late for 2008, so it is not used.
- **One calendar month per request:** each call returns at most 70 rows (a full year returns only its first 70 sessions), and a month has at most 23 sessions. Responses are stored byte for byte as `<source>/<yyyy>/<source>_YYYY-MM.json`.
- **India VIX** returns no rows before 2011 (2008–2010 probes return `[]`); those months are recorded as `empty`. Phase 7 uses VIX "only where VIX data exists" (PLAN Phase 7), so S1–S3 are unaffected.
- **Trading calendar:** the NIFTY 50 dates are the expected trading days for the coverage gate (an independent source), and their weekend dates are added to the bhavcopy and MTO requests (Budget Saturdays, Muhurat Sundays; e.g. 2020-02-01, 2019-10-27, 2024-01-20 are in the API).
- **Known limitation:** the API is inconsistent about weekend DR (disaster-recovery) sessions. It **omits 2024-03-02**, although NSE has a bhavcopy and an MTO file for that day, but includes 2024-05-18 (both checked in the stored 2024 data). Weekend sessions missing from the index API are neither requested nor expected. They are short test sessions with little trading, so Silver loses nothing it needs; if one is wanted later, request it explicitly.

## D-016 · Corporate actions and NSE reference lists
- **Date:** 2026-11-29 · **Phase:** 2 · **Status:** Decided
- **Corporate actions:** `www.nseindia.com/api/corporates-corporateActions?index=equities&from_date=…&to_date=…`, one month per request, stored as `corporate_actions/<yyyy>/corporate_actions_YYYY-MM.json`. Records include subjects such as `Bonus 3:1` and `Face Value Split (Sub-Division) - From Rs10/- Per Share To Rs 5/- Per Share`. **Early years are sparse:** 2005 has 829 records, but only 15 with an ex-date in January–April. The Phase 3 split/bonus detector has to cover the gaps.
- **Slow first request:** in the 2024 run, the first corporate-actions request after a long run of archive downloads took 130–190 s (two read timeouts at 30 s, then success); the rest took about 2 s. The CLI therefore uses a 90 s timeout. The 12 monthly files for 2024 hold 2,692 distinct records; a yearly probe earlier the same day returned 2,693 (the difference is one September record). A re-check was cut off by a network drop and is repeated after the full download.
- **Reference lists:** `nsearchives.nseindia.com/content/equities/{symbolchange,namechange,EQUITY_L}.csv` (symbol changes, company name changes, currently listed equities with ISIN and face value). They feed the old-symbol → ISIN mapping (D-013, FEASIBILITY P2, P12). They describe the current state, so each download is a dated snapshot, `nse_reference/<YYYY-MM-DD>/<name>`, a deliberate exception to the `<yyyy>` folder rule. A rerun reuses the latest snapshot; `--refresh` takes a new one.

## D-017 · AMFI: every linked list is downloaded; the year comes from the file name
- **Date:** 2026-11-29 · **Phase:** 2 · **Status:** Decided
- **Decision:** every `.xlsx`, `.xls` and `.pdf` market-cap list linked from the AMFI categorisation page is downloaded to `amfi/<yyyy>/<original name>`, where `<yyyy>` is the last stand-alone `20xx` in the decoded file name (`unknown` if there is none). This includes the PDF-only Jul–Dec 2017 list; Phase 3 decides whether to parse it or start AMFI in 2018 (FEASIBILITY P8). `--start/--end` filter on that year. The scraped links are cached in `data/meta/amfi_links.txt`, so a rerun makes no request; `--refresh` scrapes the page again.
- **Why:** file names follow no pattern across years and hosts, and the PDFs are small. Keeping every list in Bronze leaves the choice of format to Phase 3.

## D-018 · Silver keeps EQ, BE and BZ equity shares as one history per stock
- **Date:** 2026-11-29 · **Phase:** 3 · **Status:** Decided (user)
- **Decision:** `silver/daily` keeps series EQ, BE and BZ, with `series` as a column, as one continuous history per `security_id`. It keeps only ISINs `INE…` with security-type code `01` (equity shares; characters 8–9). Dropped: ETFs and MF units (`INF…`), rights entitlements (type `20`, `*-RE` symbols), partly paid shares (`IN9…`), SME series (SM, ST), debt and other series. The QA report counts the dropped spells and rows. Delivery is null on BE/BZ days, because MTO publishes none (FEASIBILITY P6).
- **Why:** in 2024, 687 of 2,475 ISINs moved between EQ, BE and BZ (no ISIN was in two series on one day), so keeping EQ only would break more than a quarter of the histories, and stocks moved into trade-for-trade segments under surveillance are often the fragile ones. Phase 5 decides whether features use BE/BZ days.

## D-019 · Corporate-action adjustment from official records
- **Date:** 2026-11-29 · **Phase:** 3 · **Status:** Decided (rights included by user)
- **Ratios** (price after / before) from the subject text of `corporate_actions/*.json`: face-value split or consolidation "From Rs X … To Rs Y" → Y/X; bonus a:b (a new for b held) → b/(a+b); rights a:b @ premium p → `(b·P + a·(FV+p)) / ((a+b)·P)` with P the last close before the ex-date, only when FV+p < P. Checked against 2024 prices: Bonus 3:1 → 0.274 observed (0.25 expected), NESTLEIND 10→1 → 0.098, GRASIM rights 6:179 → 0.996. NSE's `PREVCLOSE` is *not* adjusted on ex-dates (it equals the raw previous close), so it cannot be used instead.
- **Application:** an action maps to a security by ISIN (falling back to the symbol on the ex-date) and applies at its first row on or after the ex-date, within 5 trading days. Same-day actions multiply (CGCL 2024: split 2→1 and bonus 1:1 → 0.25). A split, bonus or consolidation is applied only if it brings that day's raw return closer to zero, |r − ln ratio| < |r|; otherwise it is flagged "record without price move". Rights are applied without this check (small factors). Demergers, capital reductions and other actions are recorded in `silver/corporate_actions` but not adjusted; their price drops stay in `ret` (in 2024 all 5 remaining returns with |ret| > 0.5 are demerger days).
- **Backward factors:** `adj_factor(t) = Π ratio` of the events applied after t; `adj_* = raw × adj_factor`; `ret = ln(adj_close_t / adj_close_prev)` over the security's previous row (Appendix A), with `gap_days` (market trading days since that row). The factors only rescale earlier prices, so returns, Amihud, Corwin–Schultz, σ and ADV carry no information from after t (rule 7).

## D-020 · Split/bonus detector: auto-apply only with an ISIN change
- **Date:** 2026-11-29 · **Phase:** 3 · **Status:** Decided
- **Candidates:** close/previous close within **±5%** of 1/2, 1/3, 2/3, 1/5, 1/10 (PLAN) **or 1/4** (Bonus 3:1, frequent in 2024). PLAN suggests ±3%; HEG's unrecorded 1:5 split on 2024-10-18 is 3.4% off, and NSE price bands (≤ 20%) make one-day falls of a third or more rare without a corporate action.
- **Applied only when the ISIN changed that day and no official record of any kind falls on that day.** In May–Aug 2024 every official split changed ISIN, bonuses did not, and volume did not separate bonuses (0.9–5× after/before) from demergers (0.03–1.7×). Volume is reported (medium = rise ≥ half of the implied increase), not used to apply. **Why so strict:** ZEEL fell 33% on 2024-01-23 (the Sony merger was called off), a 2/3 match with 2.8× volume; adjusting it would erase exactly the stress signal the project measures.
- **Review:** every candidate goes to `silver/ca_detected`; `configs/ca_overrides.csv` (security_id, date, ratio, apply|reject) records manual decisions and the build applies them. Unrecorded bonuses (no ISIN change) remain as large returns and show up in the QA list.

## D-021 · AMFI periods, the 2017 PDF, and the sector source
- **Date:** 2026-11-29 · **Phase:** 3 · **Status:** Decided (sector source: user)
- **AMFI:** every .xlsx list is parsed; the header row is the one holding `ISIN`, and columns are matched by prefix (`Company`, `ISIN`, `NSE Symbol`, `Average of All`, `Categori`). The period comes from the file name (Dec → H2, Jun → H1; e.g. `…Jul-Dec 2019` → 2019H2, `…30Jun2024…` → 2024H1). Where two hosts carry one period, the lists must agree; otherwise the longer is kept and the QA notes say so. **The PDF-only Jul–Dec 2017 list is not parsed**, so AMFI starts with Jan–Jun 2018 (D-002 uses the Dec 2019 list).
- **Sector:** NSE index constituent lists (`ind_niftytotalmarket_list.csv`, `ind_niftymicrocap250_list.csv`, `ind_nifty500list.csv`, with an Industry column) are added to the reference snapshots and fetched after the full download. `silver/sector` maps ISIN → industry for about 1,000 stocks; Phase 10 treats the rest as `Unknown`. **Limitation:** this is the current classification of current constituents (survivorship tilt); say so in the write-up.

## D-022 · Intraday timestamps are stored as IST wall time without a zone
- **Date:** 2026-11-29 · **Phase:** 3 · **Status:** Decided
- **Decision:** `silver/intraday_1m.ts` is `TIMESTAMP_NTZ` holding IST wall time (the first 19 characters of the vendor timestamp; the `+05:30` offset is kept in `utc_offset` for QA).
- **Why:** a zoned Spark `TIMESTAMP` is stored in Parquet as UTC. Spark (session zone Asia/Kolkata, D-008) shows it correctly, but pandas, Polars and DuckDB, which Phases 4 and 11 use, read a 09:15 bar as 03:45. A test checks that pandas reads 09:15.

## D-023 · How stress events are dated
- **Date:** 2026-11-29 · **Phase:** 7 · **Status:** Decided
- **Episodes:** the daily NIFTY 50 breaches of the −10% rule are choppy (1- to 5-day blips in 2005, May–June 2015, Dec 2021, Feb 2022), so an *episode* is a run of breach days in which consecutive breaches are at most **10** trading days apart, and it counts as stress only with at least **10** breach days (`configs/stress_events.yaml`, `rules`).
- **Event window:** start = the first breach day of the episode whose first breach falls in the event's search window (the D-006 rule, the same for every event); end = the episode's lowest close (the trough). The window is the falling phase, in which liquidity deterioration is measured.
- **Result (NIFTY 50):** GFC 2008-01-21 → 2008-10-27; Aug 2015 2015-08-24 → 2015-09-07; IL&FS 2018-10-05 → 2018-10-26; COVID 2020-03-06 → 2020-03-23; 2022 2022-05-06 → 2022-06-17.
- **Events the NIFTY 50 rule does not flag** (NIFTY's deepest point was −9.93% in early 2023 and −5.9% in the first half of 2024). NIFTY Smallcap 250 and Midcap 150 histories were added to Bronze for them; NSE's API serves both only from 2016, which covers every split.
  - **Early-2024 small/mid-cap stress — method `fall`:** Smallcap 250 fell 12.5% from its 2024-02-07 peak to 2024-03-13, but spent only 3 days beyond −10%, so it forms no episode. The window is the fall itself: **2024-02-08 → 2024-03-13**, from the session after the running peak to the trough, and the fall must exceed 10%.
  - **January 2023 Adani-group episode — method `news`:** no index rule fits. Smallcap 250 was already 11.2% below its peak on 2023-01-24, before the report, and its episode starts on 2022-12-22, inside S2's training window; Midcap 150 never qualifies. The window runs from the first session after Hindenburg Research's report of 24 January 2023 to NIFTY's lowest close by the end of February: **2023-01-25 → 2023-02-28** (−8.0%). It deliberately stops before the March 2023 global banking stress. This is a judgement call, stated as such in the write-up.
- **Splits:** S1 2016–2019 → COVID 2020; S2 2017–2022 → Adani 2023; S3 2021–2023 → small/mid 2024; S4 2019–2021 → 2022. Every training window ends before its test event starts.
- **Sensitivity:** with a 5-day minimum the named windows are unchanged except 2022, which would start on 2022-02-24 (still after S4 training); a 5-day merge gap changes no named window. Unnamed qualifying episodes (2006, 2007, 2011–12, 2013, Oct 2015–May 2016, Aug–Sep 2019, Jan–Apr 2025) count as rule-based stress days and are listed in `reports/tables/stress_regimes.md`.
- **VIX flag:** India VIX above the 80th percentile of the previous 250 sessions (today excluded, at least 120 sessions), so it exists from early 2011; VIX history starts 2010-07-19.
- **Build check:** `python -m lf.regimes build` re-derives every event date from Silver and fails if the YAML disagrees, and checks that every training window ends before its test event starts.

## D-024 · Silver QA: sub-rupee tick moves are counted apart; a two-digit year in one file
- **Date:** 2026-11-29 · **Phase:** 3 · **Status:** Decided
- **Sub-rupee prices:** the first 2019–2020 build failed the |ret| > 0.5 gate (354 of 796,496 returns, 0.044%). 337 of them are one-tick moves of stocks quoted below ₹1: the tick is ₹0.05, so a price alternating between 0.05 and 0.10 moves ±69% (VISESHINFO 126 times, UVSL 78, RAJRAYON 54; 10 securities). They are real prices, not adjustment errors, and stay in Silver. **The gate is evaluated on returns where both closes are at least ₹1**; the report states the all-price figure and lists every sub-rupee row by security. 2019–2020 then passes: 17 returns (0.0021%), all demergers, schemes, special payouts or real crashes (YESBANK 2020-03-06, JETAIRWAYS June 2019).
- **For Phase 5:** liquidity measures are meaningless at one-tick prices (Amihud and Corwin–Schultz are dominated by the tick). Consider excluding closes below ₹1 (or a higher floor) in the eligibility filter, and record the choice.
- **Two-digit year:** the 2020-07-13 old-format bhavcopy, alone among 1,211 files, writes `TIMESTAMP` as `13-Jul-20`. It was parsed as the year 20, which silently dropped the day and broke the ISIN links of every security that split after it (HDFCBANK, GUJGASLTD, APCOTEXIND). `parse_nse_date` now reads two-digit years as 20yy, and the build fails unless the dates inside the files equal the manifest's trading days.

## D-025 · Daily feature details that Appendix A leaves open
- **Date:** 2026-11-29 · **Phase:** 4 (applies to Phase 5) · **Status:** Decided
- The formulas are Appendix A's, unchanged; these choices fill in what it does not say. They live in `src/lf/features/spec.py`, which every engine (pandas, Polars, DuckDB, and Spark in Phase 5) follows.
  - **Windows count market trading days**, the dates in Silver, not a security's own rows, so "≥ 15 valid days in 20" means what it says: a stock that missed 6 of the last 20 sessions has no 20-day value. Spark: `rangeBetween(-19, 0)` over the trading-day number.
  - **The same 75% minimum for every window:** Amihud and Corwin–Schultz 15 of 20 (Appendix A states it for Amihud), delivery % 15 of 20, volume CV 45 of 60, monthly Amihud 15 valid days in the month.
  - **A valid Amihud day** has volume > 0, a return and traded value > 0. The return may span a gap (`gap_days` > 1); Phase 5 can filter on `gap_days`.
  - **Corwin–Schultz** uses the pair (t−1, t) and is stored on day t, so a value never uses a later price (rule 7). It needs t−1 to be the previous market trading day. Negative estimates are set to 0, per Appendix A.
  - **CV** uses the sample standard deviation (ddof = 1; the Spark and DuckDB default).
  - **Monthly Amihud** is its own table (security, month); attaching it to every day of the month would leak the rest of the month into earlier days.
  - **`n_days_20`**, days with volume > 0 in the last 20 sessions, is output for the Phase 5 eligibility filter (≥ 15).
- **Parity tolerance:** PLAN's 1e-9 relative error, as in `numpy.isclose`, with an absolute floor of 1e-12. Where a Corwin–Schultz estimate is exactly 0 (high = low), one engine returns 0.0 and another 2.2e-16, which is infinite relative error but only round-off. Result on 50 securities × 2019–2020: worst relative difference 7.4e-12 (Polars' incremental rolling sums); pandas and DuckDB agree to 1.3e-14.

## D-026 · Cut-down scope to finish end to end in about 5 hours
- **Date:** 2026-11-30 · **Phases:** all remaining · **Status:** Decided (approved by the user: 5-hour plan pasted in the main conversation, "start with the next step")
- **Why:** the full plan needs about 20–35 hours. This cut keeps the whole chain (Silver → features → score → stress test → validation → benchmarks → summary) and drops depth, not steps.
- **Cuts:**
  - **Data window 2016–2025.** Silver and Gold are built for 2016-01-01 → 2025-12-31 only. The 2005–2015 download stopped at 2007-08-06 when the machine restarted on 2026-11-30; it is resumable and can finish later, unattended, but nothing below needs it.
  - **Phase 6 (intraday) and Phase 12 (streaming) are dropped.** Both are stretch goals in the proposal. Silver is rebuilt with `--tables daily,reference`; the existing `silver/intraday_1m` (built 2026-11-29) is left as it is.
  - **Phase 0b (Docker/Podman cluster) is dropped.** Cluster acceptance checks in Phases 5 and 9 run instead in local mode or on Spark's own standalone scripts (`sbin/start-master.sh`, `start-worker.sh`), chosen in Phase 11.
  - **Monte Carlo up to P = 1,000** (P = 100 if time is short); no P = 5,000.
  - **Benchmarks: E1 (data size), E2 (cores), E4 (file format), E9 (engines) only.** E3 and E5–E8 are dropped, including D-004's partition-layout comparison.
  - **Phase 13 is a `reports/SUMMARY.md`** with the key numbers and figures; the full README comes later.
- **Consequences (to state in the write-up):**
  - The proposal's minimum viable project says "benchmarks on a Docker cluster". Without containers, scaling is measured on one host in local or standalone mode, which already carried the single-host caveat in proposal §15.
  - **Lookback at the start of 2016:** 20- and 60-day features exist from about February–March 2016. The 250-day liquidity beta exists only from about early 2017, and the 500-day robustness beta from about early 2018. So S1 (training 2016–2019) estimates its beta from 2017–2019 at most.
  - The 2008 GFC and August 2015 events are outside the data. They are not test events for any split (S1–S4 all train from 2016), but they can no longer serve in the k/s and σ_v/σ_s calibration of Phase 9. Calibration uses the 2016–2025 events (IL&FS 2018, COVID 2020, 2022, Adani 2023, small/mid 2024).
  - The scenario grid and Monte Carlo universe (D-002, 2020–2024) are unaffected.
- **Working rules for the timebox:** one heavy Spark job at a time on this 15 GB machine (the 2026-11-30 restart happened with a Silver build and the download running together); long jobs are started detached (`setsid nohup …`, logs in `data/meta/logs/`); each phase still gets a short plan (CLAUDE.md rule 2) and a short recheck.

## D-027 · Spark daily features: what Appendix A leaves open, and first results
- **Date:** 2026-11-30 · **Phase:** 5 · **Status:** Decided
- **Code:** `src/lf/features/daily.py` (a Spark SQL port of the DuckDB baseline), `liquidity_beta.py`, CLI `python -m lf.features build`.
- **Extra measures:** `adv_20d` = mean traded value (₹) and `sigma_20d` = sample std of `ret`, both over the last 20 market trading days and both needing ≥ 15 values (the D-025 75% rule).
- **Eligibility:** `n_days_20 ≥ 15` (PLAN) **and close ≥ ₹1**. Below ₹1, one tick (₹0.05) is ≥ 5% of the price and dominates Amihud and Corwin–Schultz (D-024). 91–99% of rows are eligible per year (1,553 stocks in 2016, 2,233 in 2025).
- **Cross-sectional z-scores** (`z_amihud_20d`, `z_cs_20d`, `z_cv_60d`, `z_delivery_pct_20d`, `z_adv_20d`, `z_sigma_20d`): per date, among eligible rows only, winsorised at the exact 1st and 99th percentiles (linear interpolation), then (x − mean) / sample std. Ineligible rows and missing values stay null.
- **Market illiquidity:** each day's mean `illiq` over eligible stocks, weighted by that day's `adv_20d`. Its 20-day mean `amihud_mkt_20d` needs ≥ 15 days.
- **Liquidity beta:**
  - Changes Δ are taken on one sampling grid shared by every stock (trading-day number pos ≡ 19 mod 20), between consecutive grid dates. A stock needs a row on both dates, and a stock with no row on a grid date breaks the chain.
  - The OLS slope, standard error and n come from window sums over the last 250 and 500 trading days. Those windows hold up to **13** and **25** points (not 12 and 24), so the 75% minimum is **10** and **19** points.
  - `gold/illiq_deltas` keeps the Δ series so Phase 8 can fit a beta on exactly its training window.
- **Results (2016–2025, local[8]):**
  - Runtime 54 s (`reports/plans/features_daily_run.json`); plan in `reports/plans/features_daily.txt`.
  - Spark vs pandas on 50 securities × 2019–2020: worst relative difference 2.5e-13 (daily) and 5.7e-16 (monthly), with 0 failures.
  - The 250-day beta exists from 2016-12-21 and the 500-day beta from 2017-09-12.
  - **The beta is weak:** median 0.70, interquartile range 0.01 to 9.2, median SE 2.07, median |t| 1.06, so most betas are not distinguishable from 0. Appendix A regresses raw changes in Amihud, so the slope scales with a stock's illiquidity level, and illiquid stocks get large betas mechanically. Phase 8 should standardise the component and check how strongly it correlates with mean Amihud, and Phase 10 already reruns validation without it.

## D-028 · Fragility score: components, weightings, deterioration target
- **Date:** 2026-11-30 · **Phase:** 8 (the target is shared with Phase 10) · **Status:** Decided
- **Code:** `src/lf/score/` (`components.py`, `weights.py`, `target.py`, `build.py`), CLI `python -m lf.score build`. Outputs: `gold/fragility_score` (split_id, security_id, isin, symbol, method, score, rank_pct), `gold/fragility_components`, `reports/tables/score_weights.csv`, `reports/tables/score_summary.md`.
- **Components**, per stock over the training window, using eligible days only:
  - level = log mean `illiq`
  - variability = mean `cv_60d`
  - tail = log(p95 / median) of `illiq` on days with `illiq` > 0
  - beta = OLS of `d_illiq` on `d_mkt` over the window's `illiq_deltas`, needing ≥ 75% of the window's grid points
  - delivery = **−** mean `delivery_pct_20d`
  - spread = mean `cs_spread`
  - A stock is included if it is eligible on ≥ 75% of the window's last 250 trading days and has all six components. Components are winsorised at the 1st/99th percentiles across stocks, then z-scored per split.
- **Delivery sign:** assumed fragile when *low* (intraday and speculative trading withdraws in stress). The data split on this, and both sides are reported:
  - The supervised fits give −delivery a positive weight in all four splits, which agrees with the assumption.
  - PCA loads it negatively in every split: in the cross-section, illiquid stocks have *higher* delivery %.
- **Weightings:**
  - equal = mean of the six z-scores.
  - pca = first principal component, signed to correlate positively with level.
  - supervised = OLS of the deterioration in the latest event that lies inside the training window and starts ≥ 250 trading days after it opens: S1 ← IL&FS 2018, S2 ← 2022, S3 ← Adani 2023, S4 ← COVID 2020. Its components come from the training start to 61 trading days before that event, so they precede the target's pre-event window. The coefficients (without the intercept) score the split's z-scores.
- **Deterioration** (`lf.score.target.deterioration`): log mean `illiq` over the event window minus log mean over the 60 trading days before it. It uses all rows (not only eligible ones), and needs ≥ 5 event days and ≥ 30 pre-event days.
- **Leakage test:** multiplying every feature after the training window by 10, and shifting its deltas, leaves the components, all three scores and the weights identical (`tests/test_score.py`).
- **Results:**
  - Stocks per split: S1 1,309, S2 1,338, S3 1,528, S4 1,422.
  - PC1 explains 55–61% of the variance, with loadings on level, spread, tail and variability (+), delivery (−), and beta (~0.1).
  - **Supervised fits are weak:** R² 0.027 (S1), 0.040 (S2), 0.036 (S3), 0.159 (S4).
  - **Weights do not transfer across events:** S4's supervised score (fitted on COVID 2020) weights level negatively and ranks stocks almost opposite to PCA (Spearman −0.83). For S1–S3 the three scores agree (Spearman 0.56–0.97).
  - Beta vs level (Spearman) ranges from −0.12 to 0.56 across splits, so beta adds little and is unstable (D-027).
  - Face validity: S1's least fragile stocks are HDFC, ITC, INFY, HINDUNILVR and HCLTECH.

## D-029 · Cost model calibration, scenario grid and Monte Carlo
- **Date:** 2026-11-30 · **Phase:** 9 · **Status:** Decided
- **Code:** `src/lf/stress/` (`cost`, `calibrate`, `universe`, `grid`, `montecarlo`), CLI `python -m lf.stress {calibrate,universe,grid,mc}`, settings in `configs/scenarios.yaml`.
- **Calibration** (`reports/tables/stress_calibration.csv`):
  - Per event, over stocks eligible on the last pre-event day: the median ratio of std(`ret`) and of mean traded value between the event window and the 60 trading days before it, and the across-stock std of the log ratios.
  - **The calibrated value is the median over the five 2016–2025 events, so each event counts once: k = 1.1306, s = 0.3346, σ_s = 0.3832, σ_v = 0.7591.**
  - Traded value fell in every event (median ratio 0.56–0.86; 59–82% of stocks traded less), so s > 0. Volatility rose clearly only in COVID 2020 (k = 2.08); in 2022 and Adani 2023 the median stock's volatility fell slightly (0.95).
  - σ_v and σ_s are the dispersion of *window* ratios across stocks, used as the daily multiplier dispersion. Daily noise would be larger, so the Monte Carlo tails are, if anything, conservative.
  - These are global constants calibrated on all events, including the test events. That is acceptable for a scenario tool, but Phase 10's cost check must say so.
- **Monte Carlo universe** (`configs/mc_universe.csv`, D-002): 1,364 candidates were eligible on ≥ 90% of 2020–2024 trading days and are in the Jul–Dec 2019 AMFI list (`2019H2`). Only 98 large caps and 143 mid caps qualify, so the shortfall passes down and the draw is **98 large, 143 mid, 259 small** (seed 20261130).
- **Grid** (`gold/scenarios`):
  - Eligible stock-days in 2020–2024 with S = `cs_20d`, σ₀ = `sigma_20d` and ADV₀ = `adv_20d`, cross-joined with the broadcast 4 × 6 scenario-size table: **52,368,816 rows in 19.8 s, 419 MB**.
  - Compact storage because only 3.6 GB of disk was free: `impact` and `cost` (base Y = 0.75) as float32, days as int16. Any Y gives `cost_Y = 0.5·cs_20d + Y·impact`.
  - Because Q is a share of ADV₀, deterministic days depend only on scenario and size (3 days normally and 4 under a volume shock at 25% and p = 0.10).
  - 0 rows violate the scenario ordering. At 25% of ADV the median cost is 1.57% (normal) to 1.95% (combined) of position value.
- **Monte Carlo** (`gold/mc_summary/P=<P>`):
  - Run with `mapInPandas` over 29,931 (stock, month-end) rows.
  - Seeding: `SeedSequence([crc32(security_id), year·12 + month, 20261130])`, with path = draw order. Common random numbers across scenarios and sizes.
  - Positions not sold within 250 days count only their sold part (no path reached the cap).
  - Runtime on local[8]: P = 10 in 12.3 s, P = 100 in 14.4 s, **P = 1,000 (718,344,000 paths) in 34.9 s**.
  - Reproducibility: a rerun is identical row for row, the result is the same across 1 vs 4 partitions (test), and the mean cost at P = 100 is within 1.2% of P = 1,000.
- **Monte Carlo vs deterministic cost:** at 25% of ADV the Monte Carlo mean is 64–74% of the deterministic cost. Appendix A's deterministic cost prices the whole position against one day's ADV (σ√(Q/ADV)), while the Monte Carlo sells ≤ p·V a day, and square-root impact is lower in slices. At 0.5% of ADV (one-day sales) the Monte Carlo is 1.05–1.06× deterministic, because volume is random. Both behave as their formulas imply, and the write-up should explain the gap.

## D-030 · Validation design and results (RQ1)
- **Date:** 2026-11-30 · **Phase:** 10 · **Status:** Decided; results reported as found (rule 12)
- **Code:** `src/lf/validate/` (`stats`, `regress`, `oos`), CLI `python -m lf.validate run`. Outputs: `reports/tables/validation_summary.{csv,md}`, `validation_deciles.csv`, `reports/figures/validation_deciles.png` and `validation_scatter.png`.
- **Design:**
  - Targets per test event (D-028 definitions, shared code): Δ log mean Amihud, and separately Δ mean Corwin–Schultz (a difference), event window vs the 60 trading days before.
  - Scores: equal, PCA, supervised (Phase 8). The **ADV baseline** is −log mean `adv_20d` over the last 60 training days.
  - Tests: Spearman with a 1,000-resample bootstrap CI (seed 20261130); top-minus-bottom decile with Welch's t; OLS of the target on z(score) + log AMFI market cap (the list in force at the training end) + sector dummies, with HC3 errors. Sectors with < 10 stocks are pooled into "Other"; stocks without a sector are "Unclassified" (only 721 securities have one, from current index lists). A second OLS runs on the classified subset only.
  - Cost check: Spearman with the Phase 9 combined-scenario cost at 10% of ADV, averaged over the event, and with the CS target.
  - Robustness: the equal score without beta, and with the 500-day beta in its place.
- **Results** (n = 1,284–1,515 per split):
  - **Rank correlation with Amihud deterioration, equal score:** S1 COVID 2020 **−0.16** [−0.22, −0.10]; S2 Adani 2023 0.24 [0.19, 0.29]; S3 small/mid 2024 0.19 [0.14, 0.25]; S4 2022 0.25 [0.19, 0.30].
  - **ADV baseline:** −0.35, 0.22, 0.10, 0.22. The score clearly beats ADV only in S3; elsewhere the intervals overlap.
  - **COVID reverses the relation for every measure:** the most liquid stocks had the largest *relative* rise in Amihud.
  - Top-minus-bottom decile (equal): −0.56 (S1), +0.45, +0.38, +0.36 log points (|t| 4.3–7.1).
  - **Beyond size and sector, the equal and PCA scores add nothing** (equal: t = 0.00, 0.73, 0.34, 0.80). The **supervised** score keeps a positive conditional effect: t = 4.45 (S1), 1.60 (S2), 0.46 (S3), 2.06 (S4); on the classified subset t = 3.5, 2.1, 2.6, 2.5. Its *unconditional* ρ is weak (S1) or negative (S4: −0.14, from the COVID-fitted weights).
  - Beta does not matter: without it, or with the 500-day beta, ρ moves by ≤ 0.01.
  - **Cost check:** ρ with stressed cost 0.23–0.56 (partly mechanical, since cost uses the same spread and volatility inputs); ρ with the CS change −0.13 to +0.01. The scores do not predict spread widening.
- **Reading for RQ1:** a pre-event fragility score ranks stocks by later Amihud deterioration in 3 of 4 events, about as well as ADV alone, and fails in COVID. It does not add information beyond size and sector, except in the supervised form, whose effect is conditional and event-dependent. H2 and H3 are therefore **weakly and inconsistently supported**. About 50 tests are reported across 4 splits × 4 scores, so isolated p < 0.05 results should not be over-read.

## D-031 · Benchmarks E1, E2, E4, E9: design and results (RQ2)
- **Date:** 2026-11-30 · **Phase:** 11 · **Status:** Decided; results reported as found
- **Code:** `src/lf/bench/` and `configs/experiments.yaml`; run with `make bench`. Results are in `reports/benchmarks/results.jsonl` (128 runs, git df70a66), and `summary.md`, `e1_runtime_vs_size.png` and `e2_speedup.png` are rebuilt from it alone.
- **Design:**
  - Each configuration runs in a fresh process: 1 warm-up, then 3 measured runs (E2: 2, to fit the time box), and the median is reported.
  - Spark writes to the `noop` sink, and its stage metrics come from the REST API. Single-node engines return in-memory DataFrames.
  - Spark runs in local mode on one host (D-026). E2 is pinned with `taskset -c 8-15` to 8 identical E-cores (D-003).
  - The OS page cache stays warm, because dropping it needs sudo.
  - E1/E9 subsets are nested crc32 samples of securities over all 10 years.
- **E1/E9 results (daily features + monthly Amihud, seconds):**
  - At 1% of the data (57k rows): DuckDB 0.22, pandas 0.21, Polars 0.16, **Spark 1.68**.
  - At 100% (4.30M rows): DuckDB **6.90**, Polars 10.44, pandas 16.70, Spark 18.72.
  - **Spark is slowest at every size, and no crossover is measured.** Its gap shrinks from ~10× (1%) to 2.7× DuckDB and 1.12× pandas (100%) as its fixed overhead is amortised.
  - Incremental cost per million rows between 50% and 100%: DuckDB 1.6 s, Polars 2.2 s, Spark 3.7 s, pandas 4.1 s.
  - A linear extrapolation (not measured) would put Spark ahead of pandas at about 9–10M rows. Against DuckDB or Polars it would never cross on this host. Spark's advantage would need data beyond one machine's memory, or a real cluster, neither of which was tested.
- **E1 Monte Carlo (Spark, local[8]):** P = 10, 100, 1,000 take 10.6, 14.0, 44.2 s, so throughput rises from 0.7M to 16.2M paths/s as fixed overhead is amortised. The Phase 9 single run of P = 1,000 took 34.9 s; the medians here are 26% higher. This was unexplained at the time; D-036 found the cause: the whole run was on battery in GNOME's low-battery power-saver mode. The 2005–2025 run supersedes these timings.
- **E2 strong scaling (pinned E-cores):** speed-up at 2/4/8 cores is 1.88/3.04/3.90 for daily features (efficiency 0.49 at 8) and 1.98/3.71/6.16 for the Monte Carlo (efficiency 0.77 at 8). The compute-bound Monte Carlo scales nearly linearly; the shuffle- and window-heavy features scale less (H7 supported).
- **E4 file format (load 2020, aggregate, Spark):** CSV takes 3.09 s and reads 747 MB. Parquet takes 0.62 s and reads 52 MB, thanks to column pruning. Parquet partitioned by year takes 0.51 s and reads 5.4 MB, thanks to partition pruning. So: 6× faster and 140× fewer bytes than CSV (H5 supported).
- **Process notes:** the run took 91 minutes against an estimate of 35–40, mostly the single-core E2 runs. The completion watcher matched its own command line, so the finish (19:02) was only noticed at 19:41. The E4 copies (0.75 GB) were deleted afterwards (`--cleanup`) because disk was 96% full.

## D-032 · Phase 0b: standalone cluster without containers
- **Date:** 2026-11-30 · **Phase:** 0b (restored from the D-026 cut) · **Status:** Decided
- **Decision:** pip PySpark has `bin/spark-class` but no `sbin/` scripts and no compose runtime is installed, so `scripts/cluster.sh` (`make cluster-up N=2 [CORES=2 MEM=2g]`, `cluster-down`, `cluster-status`) starts `org.apache.spark.deploy.master.Master` (127.0.0.1:7077, UI 8080) and N `Worker` processes directly. No sudo or download is needed.
  - Worker *i* is pinned with `taskset` to E-cores `8+i·CORES …`, so N × CORES ≤ 8 (D-003).
  - Java 17 comes from `lf.spark.find_java17()`; logs and work dirs go to `data/meta/spark-cluster/`.
  - The cluster profile in `configs/spark.yaml` sets executor memory 1500m (plus 384m overhead fits a 2g worker), 2 cores, and driver host and bind address 127.0.0.1.
  - The memory budget on this 15 GB machine is 2 workers × 2g plus a 2g driver.
- **Acceptance:** `make cluster-up N=2` reports master ALIVE with 2 workers alive, 4 cores and 4096 MB. `tests/test_cluster.py` (skipped when no cluster runs) checks the master JSON and runs a job in a subprocess (a test process already holds a local session) with master `spark://127.0.0.1:7077`, ≥ 2 executors, Java 17 and a partitioned Parquet round trip.
- **PLAN Phase 5/9 cluster checks (2016–2025 data, 2 workers × 2 cores):**
  - `lf.features build --mode cluster` took **98.5 s** (local[8]: 54 s); same rows, same eligible count and same sums (`reports/plans/features_daily_run_cluster.json`).
  - `lf.stress mc --P 1000 --mode cluster` took **95.0 s** (local[8]: 34.9 s), with output **identical row for row** to the local run.
  - Half the cores, plus executor processes and their serialisation, make the cluster slower here; it demonstrates the deployment, not a speed-up.

## D-033 · Phase 6 intraday measures and Kyle's λ
- **Date:** 2026-11-30 · **Phase:** 6 (restored from the D-026 cut) · **Status:** Decided
- **Silver:** `silver/intraday_1m` was the stale 3-file `--sample` build of 2026-11-29. That build came before Silver covered the dataset's years, so every `security_id` was null, and its timestamps were zoned. It was rebuilt in full (`lf.silver build --tables intraday`): **56,880,706 session bars**, exactly the raw session count, with IST wall time as TIMESTAMP_NTZ (D-022), all 150 stocks with a security_id, and indices without. 823 MB; 114 s.
- **Definitions** (`src/lf/features/intraday.py`; `python -m lf.features intraday`):
  - RV = √Σr² over 1-minute log returns **between consecutive priced minutes only**, so no return spans an empty minute or a halt.
  - Zero-volume share is computed over priced minutes.
  - First- and last-15-minute volume shares cover 09:15–09:29 and 15:15–15:29. The last share is null on 2019-09-23 (`last15_unreliable`, FEASIBILITY P10).
  - Kyle's λ: 5-minute bars (last priced close, summed volume), r₅ between consecutive buckets within a day, signed volume = sign(r₅) × volume in **millions of shares**. OLS per stock and month with SE and n, needing ≥ 100 points.
- **Outputs:** `gold/features_intraday` (144,489 stock-days, 374 priced bars a day on average) and `gold/kyle_lambda_monthly` (7,173 stock-months, 7,023 with λ; median λ 0.028 per million shares; median t ≈ 30). Runtime 13.6 s + 12.9 s on local[8].
- **Skew:** the largest stage's tasks run at median 1.6 s and max 2.9 s (max/median 1.87 < 3). Every stock has similar bars per day, so no salting or extra AQE settings were needed.
- **Acceptance:** RV equals a NumPy reference on 3 real stock-days to 12 digits: RELIANCE 2020-03-23 (halt day, 317/375 priced minutes, 315 returns), INFY 2019-06-03 and SANOFI 2018-05-02. Unit tests cover hand-built days, including an empty minute, and an exact λ = 2.
- **Intraday vs daily** (Spearman across 150 stocks, 2019–2020 means; `reports/tables/intraday_summary.md`):
  - Kyle's λ vs Amihud **0.53**: the daily Amihud proxy tracks measured price impact.
  - λ vs Corwin–Schultz 0.11 (not significant).
  - RV vs σ₂₀ 0.74; zero-volume share vs Amihud 0.91 and vs traded value −0.92.

## D-034 · Phase 12 streaming replay
- **Date:** 2026-11-30 · **Phase:** 12 (restored from the D-026 cut) · **Status:** Decided
- **Design** (`src/lf/streaming/`; `python -m lf.streaming demo`):
  - The replayer writes one Parquet file per minute (all replayed stocks' priced bars) through a staging name and a rename, so the file source never reads a partial file. Each file carries the 1-minute log return precomputed by the Phase 6 rule (`intraday.with_returns`), since a stream cannot look back a row.
  - The query: `readStream` with a fixed schema → `withWatermark("ts", "10 minutes")` → `groupBy(window(ts, "5 minutes"), security_id)` → volume, bars, priced bars, zero-volume minutes, Σr², RV → Parquet sink in append mode with a checkpoint.
  - `job.aggregate` is shared by the stream and the batch check.
- **Pitfalls found and fixed:**
  1. pandas writes nanosecond Parquet timestamps, which Spark 3.5 cannot read, so the replayer writes microseconds.
  2. The file source needs its folder to exist when the query starts.
  3. **A filter that does not touch the event-time column is pushed below `withWatermark` by the optimizer.** Filtering the end-of-replay sentinel inside the query therefore hid it from the watermark, and the last three windows per stock were never emitted (39 of 48 in the test). The checkpoint showed the watermark stuck at the last real bar minus 10 minutes. The sentinel's window now goes to the sink and `job.read_output` drops it. With that, a single `Trigger.AvailableNow` run emits every window, because Spark runs the no-data batch.
- **Acceptance:**
  - `tests/test_streaming.py`: 2 days × 3 stocks × 40 minutes with an empty minute; the stream equals the batch aggregate of the same files exactly (48 windows).
  - Demo on real data: 2020-03-23 (COVID halt day), RELIANCE, INFY, SANOFI and HDFCBANK. 1,268 bars in 318 minute files were dropped at 0.02 s per file (7.9 s) while the query ran with a 1-second processing-time trigger: 7 micro-batches, median 1.7 s. **256 of 256 windows equal batch** (`reports/tables/streaming_demo.md`).

## D-035 · Scope restored to the full plan; 2005–2015 download throttled to 3 s
- **Date:** 2026-11-30 · **Status:** Decided (user: "finish everything")
- **Decision:** the D-026 cuts are undone. Phases 0b (D-032), 6 (D-033) and 12 (D-034) are built, the data window returns to 2005–2025 (`lf.features` default range, `make all`), and Phase 13 gets `make all`, `make figures` and a README.
- **Download incident:** the resumed 2005–2015 run (2 s spacing) aborted at 20:26 after 10 consecutive `SSLError: UNEXPECTED_EOF_WHILE_READING` failures (late January–February 2009). That is the downloader's abort-after-10 rule working as intended. A single request half an hour later succeeded. `python -m lf.ingest` gained `--min-interval` (≥ 1 s), and the run resumed at **3 s** spacing, retrying the failed files successfully. NSE appears to drop TLS connections after a long burst of requests; 3 s is the setting for long backfills.

## D-036 · Full 2005–2025 run: data, rebuild, benchmarks and what changed
- **Date:** 2026-12-01 · **Phases:** 2–13 (full range, after D-035) · **Status:** Done; results reported as found
- **How it ran:** `scripts/full_run.sh`, unattended. It waits for the download, then runs the coverage gate, `make all`, tests and lint, a commit (0378bbf), the benchmarks and a figure regeneration check. Each step stops the chain if it fails.
- **Download (2005–2015):**
  - **Bhavcopy and delivery: 5,208 of 5,208 NIFTY 50 trading days for 2005–2025.** The 153 weekday 404s in 2005–2015 are exchange holidays.
  - India VIX starts in July 2010 (earlier months are `empty`).
  - Corporate actions: 132 monthly calls.
- **Download incidents:**
  - The laptop suspended four times: lid closed 00:21–13:37 and 14:41–14:51, and idle auto-suspend on battery (15 min) 14:32–14:37 and 15:06–16:16. Suspend froze the processes, and nothing was lost; it only cost time.
  - One delivery file (2015-10-28) failed: the DNS lookup ran just as the machine woke. A retry at 18:03 succeeded, and `make all` was rerun (ffc529f). Results changed only in the last digits.
  - Later long runs hold `systemd-inhibit --what=idle:sleep` until they exit. Lid-close suspend is left alone.
- **Silver** (`reports/tables/silver_qa.md`):
  - **7,736,155 security-days over 5,208 days, 3,040 equity securities from 5,513 (symbol, ISIN) spells.** 443 securities carry more than one ISIN; 234 spells never have an ISIN (`NOISIN:<symbol>`, early old-format files).
  - QA gate: 442 of 7,733,115 returns beyond ±50% at closes ≥ ₹1 (0.0057% < 0.01%: PASS); 0 duplicate keys; delivery on 99.98% of EQ rows.
  - **Correction:** "3,167 securities" (CLAUDE.md, SUMMARY and the D-013 check) counted every instrument in `security_master`. The 2016–2025 equity count was 2,648.
- **Stress calibration** (`reports/tables/stress_calibration.csv`):
  - GFC 2008 and Aug 2015 now enter the calibration, so it uses 7 events.
  - GFC 2008 had by far the largest volume drop (median traded value 26% of pre-event, s = 0.74), with a vol ratio of only 1.11. That is a 9-month window measured against the 60 days before it. Aug 2015: k = 1.40, s = 0.33.
  - The medians over the 7 events give **k = 1.1306, s = 0.3346 and σ_v = 0.7591, unchanged from the five-event values**, because the two new events fall on either side of each median. σ_s rises from 0.3832 to 0.3982.
  - Grid and Monte Carlo headline numbers are therefore unchanged:
    - At 25% of ADV the median cost is 1.57% (normal) to 1.95% (combined).
    - Monte Carlo mean / deterministic cost is 0.64–0.74 at 25% of ADV and 1.05–1.06 at 0.5%.
    - 0 unfinished paths.
- **Features, score, validation:**
  - Features: 7.74M rows in 87.4 s (local[8]). The beta is still weak: median |t| 1.13 over 2005–2025, 1.04 since 2016.
  - The S1–S4 splits are unchanged (PLAN Phase 7). The extra history gives the 2016 rows full 250/500-day lookbacks.
  - Most validation numbers move by ≤ 0.01–0.03. The equal-weight Spearman ρ is S1 −0.15, S2 0.23, S3 0.19, S4 0.25; the ADV baseline is −0.34, 0.22, 0.09, 0.23.
  - **The supervised score changed in S1:** ρ 0.05 → 0.10, with the CI now excluding 0, and the OLS-beyond-size t 4.4 → 7.5.
  - In S3 the supervised score's t on the sector-classified subset fell from 2.6 to 1.8. **The earlier claim "significant in all four splits on the classified subset" no longer holds (three of four).**
- **Benchmarks** (`reports/benchmarks/`, results.jsonl git 0378bbf-dirty; the 2016–2025 run is in `archive_2016_2025/`):
  - **Disk:** the run was split in two (E1/E9 + E2 subsets, deleted, then E4), and E4 copies only 2016–2025 (`configs/experiments.yaml` e4 window). With 2.2 GB free, CSV copies of all 21 years would not have fit.
  - **The 2016–2025 timings are not comparable:**
    - That run (30 Nov, 17:31–19:02) was on battery. The charge fell from 22% to 3%, and at 17:32 GNOME's `power-saver-profile-on-low-battery` (on) switched to power-saver.
    - The identical Monte Carlo workload (29,931 rows, P = 1,000) took 44.2 s there and 27.3 s now; on one core, 171 s against 55 s.
    - This also explains D-031's unexplained 26% gap.
    - This run was on battery too (72% → 52%), in the balanced profile.
  - **E1/E9 (daily features, seconds):**
    - At 7.74M rows: DuckDB **6.71**, Polars 12.73, Spark 16.41, pandas 25.5.
    - **Spark now beats pandas from somewhere between 1.9M and 3.9M rows** (25%: pandas 3.72, Spark 5.12; 50%: 14.87 against 9.18). pandas grows superlinearly from 25% to 50% (×4.0 time for ×2.0 rows; not investigated).
    - Spark stays 2.4× slower than DuckDB and 1.3× slower than Polars.
    - Marginal cost per million rows (50% → 100%): DuckDB 0.83 s, Polars 1.68 s, Spark 1.89 s, pandas 2.78 s. Spark would not catch DuckDB or Polars on this host.
  - **E1 Monte Carlo:** P = 10/100/1,000 take 5.9/7.8/27.3 s, that is 1.2M → 26.3M paths/s.
  - **E2 (pinned E-cores 8–15):**
    - Features at 25% (1.95M rows): speed-up 2.02/3.15/4.63 at 2/4/8 cores (efficiency 0.58).
    - Monte Carlo P = 100: 1.92/3.51/4.86 (efficiency 0.61).
    - Monte Carlo efficiency at 8 cores is lower than the earlier 0.77, which had come from a power-saver single-core baseline. Shared L2 per 4-core E-cluster and clock limits are likely; not investigated.
  - **E4 (2016–2025 copies, read 2020):** CSV 1.72 s and 747 MB read; Parquet 0.40 s and 52 MB; Parquet partitioned by year 0.36 s and 6.2 MB. That is 4.8× faster and 120× fewer bytes than CSV.
- **Runtimes, 2005–2025 on local[8]:** `make all` took 11 min (rerun 18:04–18:15):
  - Silver (daily + intraday + QA): ~6 min.
  - Features: 87 s. Intraday: 35 s. Score: 26 s.
  - Stress: calibrate 13 s, universe 8 s, grid 20 s, MC P = 1,000 32 s.
  - Validation: 34 s. Streaming demo: 23 s.
  - Benchmarks took 27 min.
  - `make figures` regenerated all 5 figures (deleted beforehand) in 41 s.
- **Unchanged by the full range:**
  - The Phase 4/5 parity check (50 securities × 2019–2020, by design) and the D-032 cluster checks (recorded on 2016–2025) were not rerun.
  - The intraday measures were rerun, but the dataset only covers 2017–2020, so they are the same.

## D-037 · Validation: rank-change robustness target, collinearity, size fallback, corrected claims
- **Date:** 2026-12-03 · **Phase:** 10 · **Status:** Decided; results reported as found
- **Why:** a review of the finished project (2026-12-03) found that SUMMARY said the equal and PCA scores "add nothing" beyond size and sector. The PCA score in fact has a significant *negative* conditional effect. It also found that the log-ratio target might drive the COVID reversal.
- **Rank-change robustness target** (`lf.score.target.rank_change`, test `spearman_amihud_rank`):
  - Definition: event-window minus pre-event-window cross-sectional percentile rank of mean `illiq`, among the split's scored stocks that have both values.
  - Unlike the log change, it does not grow when a stock's Amihud starts near zero. The PLAN target (Δ log mean Amihud) stays the main one.
  - The rank is bounded: stocks at the top can only fall, which biases it against the least liquid stocks.
  - **Results (equal score):** S1 0.09 [0.05, 0.14], S2 −0.01, S3 0.04, S4 0.01. Supervised: S1 0.23. ADV baseline: −0.06 to −0.10 in every split.
  - The positive log-change results in S2–S4 therefore come from illiquid stocks' Amihud rising more in log terms without changing rank. The S1 reversal is partly a scale effect of the log ratio.
- **Collinearity** (`collinearity_adv_mcap`): Spearman(−log ADV, log market cap) = −0.92, −0.91, −0.90, −0.91 (S1–S4). The ADV baseline's conditional coefficient, given market cap, is therefore poorly identified. Its sign flip (t = −12.5, −4.0, −11.2, −1.5) is reported with that caveat.
- **Size fallback** (PLAN Phase 10 test 4, `oos.size_control`):
  - Log AMFI market cap is used where available. Otherwise the gap is filled with a + b·log mean traded value, fitted by OLS among the split's stocks that have both.
  - A first version filled in raw log traded value (log ₹ ≈ 17–20 against log ₹ crore ≈ 5–12). That made one stock an extreme leverage point and moved S2's ADV t from −4.0 to −2.8, so the fallback maps onto the market-cap scale.
  - Fallbacks: 0 (S1), 1 (S2), 1 (S3), 1 (S4).
- **Corrected claims** (SUMMARY RQ1):
  - Equal adds nothing beyond size and sector (|t| ≤ 0.76).
  - PCA is significantly negative in S1 (t = −5.56) and S3 (−3.30); on the classified subset in S1 (−4.44) and S4 (−2.11).
  - The validation table holds **120 tests with p-values**, not "about 50" as D-030 and SUMMARY said.
- **Dashboard input:** `lf.validate run` also writes `gold/validation_frame` (one row per split and scored stock: scores, targets, size, sector, stressed cost).

## D-038 · Stress: per-event sensitivity, P = 5,000, cluster checks on 2005–2025
- **Date:** 2026-12-03 · **Phase:** 9 · **Status:** Decided; Appendix A unchanged
- **Why:** a review found three gaps. The calibrated scenarios (median of seven events) were never described as a typical rather than a severe stress. PLAN Phase 9 task 6 (P = 5,000) had not been run. D-036 did not rerun the D-032 cluster checks on the full range. The user chose to keep the four scenarios and add a sensitivity table (2026-12-03).
- **Per-event sensitivity** (`python -m lf.stress sensitivity`, `lf.stress.sensitivity`):
  - For each calibration event, its own k_e and s_e from `stress_calibration.csv` go through Appendix A's formula unchanged: 0.5·S + Y·k_e·σ₀·√(size/(1 − s_e)).
  - The table covers the 2,182,034 eligible stock-days of the grid window, alongside the four calibrated scenarios. It reports median and p90 cost, days at p = 10% and 20%, and the ratio to the calibrated combined scenario.
  - Output: `reports/tables/stress_event_sensitivity.{csv,md}`, computed in 4.9 s.
  - **Results:** at 25% of ADV, COVID 2020 costs 1.52× the combined scenario and GFC 2008 1.39× (10 days at 10% participation instead of 4). Aug 2015 costs 1.16×; the other four events cost 0.89–1.05×.
  - A unit test checks the formula by hand: `event_cost(0.01, 0.02, 0.25, 2, 0.75, 1) = 0.045`.
- **Days are the same for every stock.** Appendix A sets Q as a share of ADV₀, so days = ⌈size/(p(1 − s))⌉. This is now stated in SUMMARY and the sensitivity table; the design is unchanged.
- **P = 5,000:** 3,591,720,000 paths in 151.9 s (local[8]).
  - Mean cost agrees with P = 1,000 to within 6.5e-5 (relative) in every scenario × size, and the p99 is 0.2–0.4% higher. No path is left unfinished.
  - `gold/mc_summary/P=5000` is kept, and the dashboard uses the largest P present.
- **Cluster checks rerun on 2005–2025** (2 workers × 2 cores, 2 GB each):
  - `lf.features build --mode cluster`: the same 7,736,155 rows and 7,522,859 eligible. Every column sum is within 1.2e-14 (relative) of local, and liquidity beta's 373,271 rows likewise. 179.3 s.
  - `lf.stress mc --P 1000 --mode cluster`: identical to the local output row for row (2,155,032 rows, max difference 0). 101.0 s.
  - `tests/test_cluster.py` passes with the cluster up.
  - Gold was then rebuilt locally (features 77.1 s on AC, against 87.4 s on battery in D-036). The deterministic grid was rerun with the refactored `stress.grid` (stock-day, pricing and join steps split out for E7, D-039): the same 52,368,816 rows and day counts, and the cost sum equal to 7e-16.

## D-039 · Phase 11 at full scope: a fair Spark workload, E1–E9 on 2005–2025
- **Date:** 2026-12-04 · **Phase:** 11 · **Status:** Done; results reported as found
- **Correction to D-035.** D-035 said the D-026 cuts were undone. For Phase 11 that was not true: E3 and E5–E8 had never run, E2 ran on `local[n]` rather than on the standalone cluster D-003 specifies, and Monte Carlo P = 5,000 (PLAN Phase 9 task 6, E1) was missing. D-035 is left as written; this entry records the gap and closes it.
- **Why the first 2005–2025 run is superseded** (archived in `reports/benchmarks/archive_2005_2025_v1/`, with a README):
  - The Spark features workload did more work than the single-node engines: it computed the window query twice (the daily table was not persisted before the monthly table read it) and two extra measures (`adv_20d`, `sigma_20d`).
  - E2 used `local[n]` and 2 measured runs, not the cluster and 3.
  - No memory, swap or power state was recorded, so pandas' superlinear step could not be explained.
- **Harness changes** (`src/lf/bench/`, `configs/experiments.yaml`):
  - **Fair E1/E9:** Spark selects `spec.DAILY_COLUMNS` (so the optimiser prunes the two extra windows), persists the daily table once and writes the daily and monthly tables from it, the same work as pandas, Polars and DuckDB. Spark's session start-up is measured once per process and reported separately.
  - **Per run:** Python peak RSS, the driver JVM's peak RSS (VmHWM, which in local mode includes the executors), system-wide swap in and out from `/proc/vmstat`, and the power state.
  - **E2/E3 on the standalone cluster:** `run.py` brings `scripts/cluster.sh` up and down per shape (workers × cores 1×1, 1×2, 2×2, 4×2; 4 GB in total, split evenly; driver on P-cores 0–7, workers on E-cores 8–15).
  - **E5:** single file / by year (`silver/daily`) / by year + 16 `security_id` buckets, with AQE partition coalescing off so the setting takes effect. The bucketed copy is a Spark table re-registered in each session with its schema, `RECOVER PARTITIONS` and `ANALYZE TABLE … NOSCAN` (without the size statistics a partitioned catalog table counts as `spark.sql.defaultSizeInBytes`). The catalog lives in `data/bench/warehouse` (tests use a temporary one). A test shows the buckets feeding the `security_id` windows without a shuffle, but see the E5 result: that holds only on small data.
  - **E6:** Phase 8 scoring of all four splits run 3 times in one session (PLAN: "Phase 8 rerun ×3"), with the features cached or re-read.
  - **E7:** the scenario grid as an equi-join on a replicated key (stock-days carry `pmod(hash(security_id), 64)`, cells are copied over the 64 keys), with a `broadcast` or `merge` hint, against the production broadcast cross join. A test checks the keyed join equals the cross join.
  - **E8:** the intraday aggregation with AQE on and off.
  - **Runs:** the driver refuses battery power and stops (exit 3) as soon as the power drops to battery. `--resume` keeps configurations already finished on AC and sets aside the lines of unfinished ones (`data/meta/bench_discarded.jsonl`). `make bench` runs in parts (subsets → E1–E3 → delete; E4 copies → E4 → delete; E5 copies → E5 → delete; E6–E8; analyse) so the copies fit on disk.
- **Run incidents:**
  - The first attempt (3 Dec, runs from 15:17) **suspended when the lid was closed, 15:40–21:13, and woke on battery.** `systemd-inhibit --what=idle:sleep` does not cover the lid switch (logind ignores those inhibitors for it). E1 had finished on AC and is kept (git dea1a4d). The battery runs (one P = 5,000 repetition and the first E2 runs) were set aside in `data/meta/bench_discarded_battery.jsonl`.
  - The resumed run holds `--what=idle:sleep:handle-lid-switch` (git 41a07fb). The charger was disconnected twice (23:51 and 01:45); each time the guard stopped the run after the configuration in progress, and `make bench-resume` continued on AC (01:38, 02:02). The lines of the unfinished configurations, 6 battery runs and 5 AC runs, are in `data/meta/bench_discarded.jsonl`.
  - **Every one of the 260 kept records ran on AC; none failed.** The two git hashes differ only in the runner's resume code, the analysis header, the Makefile and docs; the workload code is the same. The whole suite took about 2 hours of AC time.
- **Results** (`reports/benchmarks/summary.md`; AC power, median of 3 measured runs after 1 warm-up, each configuration in a fresh process, local[8] unless stated):
  - **E1/E9, daily features at 7.74M rows: DuckDB 9.85 s, Polars 12.98 s, Spark 17.50 s, pandas 29.48 s.** Spark start-up (3.8 s) is excluded.
    - Spark is 1.8× slower than DuckDB and 1.35× slower than Polars, and 1.7× faster than pandas.
    - Spark passes pandas between 785k and 1.95M rows, **narrowly**: 4.86 against 5.23 s at 1.95M rows (where pandas had 447 MB of swap traffic) and 9.39 against 10.42 s at 3.9M. It is clearly ahead only on the full panel, where pandas pushes the 16 GB machine into swap (4.7 GB of swap traffic over its three measured runs).
    - Marginal cost per million rows (50% → 100%): DuckDB 1.50 s, Polars 2.10 s, Spark 2.12 s, pandas 4.98 s. Spark's marginal cost matches Polars'; the gap is fixed overhead.
    - **Peak memory at full size: Spark 2.7 GB** (Python driver + driver JVM) against DuckDB 5.1, Polars 6.1 and pandas 6.3 GB.
    - Absolute times are higher than in the archived run for every engine, including DuckDB (6.7 → 9.9 s) whose code did not change. The cause is not established (the host had swap traffic for every engine at full size); compare engines within one run only.
  - **E1, Monte Carlo:** P = 10/100/1,000/5,000 in 6.2/7.4/26.1/183.0 s; 27.5M paths/s at P = 1,000. P = 5,000 slowed with every consecutive run (warm-up 136 s, then 158, 183, 191 s) with no swap traffic. That is consistent with thermal or power limits under 11 minutes of continuous full load (CPU clocks were not recorded). Phase 9's single run took 151.9 s (D-038).
  - **E2, strong scaling on the standalone cluster** (1×1 → 4×2 workers × cores, E-cores only, 4 GB in total): speed-up at 8 cores **3.5× for daily features (25% panel, efficiency 0.44), 4.1× for the intraday aggregation (0.52) and 4.9× for Monte Carlo P = 100 (0.61)**. Efficiency falls at every step. At 8 cores the cluster is slower than local[8] on the same input (features 6.7 against 4.9 s): separate executor JVMs, E-cores only, and 1 GB per executor.
  - **E3, weak scaling** (Monte Carlo, P = 100 per core): 53.7, 37.1, 36.5 and 36.2 s at 1, 2, 4 and 8 cores. From 2 to 8 cores the time is flat while the paths quadruple, which is ideal weak scaling over that range. Efficiency against 1 core is 1.45–1.49, above 1, because the part of the job that does not grow with P (reading `gold/features_daily` and building the 29,931 inputs) is spread over the cores as well. The figure plots seconds against the 1-core line.
  - **E4, file format** (2016–2025 copies, read 2020, aggregate): CSV 1.60 s and 747 MB read; Parquet 0.26 s and 52 MB; Parquet partitioned by year 0.24 s and 6.2 MB. **6.7× faster and 120× fewer bytes than CSV.**
  - **E5, shuffle partitions × layout** (daily features, full panel):
    - **The partition count matters more than the layout.** 32 partitions is fastest for every layout (18.0, 19.9 and 19.4 s); 400 is slowest (22.9–23.8 s, 18–28% slower than 32); Spark's default of 200 gives 20.3–22.0 s.
    - The three layouts are within about 2 s of each other at every setting, with no consistent order.
    - **The buckets are not used at full size.** Checked on the real copy after the run: the plan has no bucketed scan (no `SelectedBucketsCount`) and still shuffles by `security_id`. The first step joins each row to the trading calendar on `date`; the calendar is derived from the 0.5 GB table, so its size estimate is far above the broadcast threshold and the join is a sort-merge join that reshuffles the rows by date. Spark then switches the bucketed scan off as unnecessary (`spark.sql.sources.bucketing.autoBucketedScan`, on by default). The unit test passes because on its tiny data the calendar join is a broadcast join. The phase-11 commit message's "the bucketed table drops the window shuffle" is therefore wrong for the full panel; the docstrings now say so. A broadcast hint on the calendar would let the buckets work; it was not tried, because it changes the Phase 5 query and every Spark timing.
    - E1's Spark run on the same layout with Spark's defaults (200 partitions, AQE coalescing on) took 17.5 s, faster than any fixed setting here. It ran 11 hours earlier, so read this as indicative.
  - **E6, caching** (Phase 8 scoring of all four splits, 3 times per run): 45.5 s without and 45.2 s with the features cached. **No gain.** The cache was used (19.1 GB served from memory per run, against 2.3 GB read from Parquet without it) and raised the driver JVM's peak from 4.9 to 5.1 GB. The column-pruned Parquet read from a warm page cache is cheap; the time is in the ~400 window and aggregation stages per run, which caching does not remove.
  - **E7, join strategy** (Phase 9 grid, 52.4M rows, written to noop): broadcast hash 2.01 s, sort-merge 2.03 s (51 MB shuffled), broadcast cross join 2.25 s. The differences are within the run-to-run spread. The small side is 24 cells (1,536 rows once replicated over 64 keys), so the join is not where the time goes; the production step's 16 s is mostly the Parquet write.
  - **E8, AQE** (intraday aggregation, 56.9M bars): 25.2 s on, 27.8 s off (**9% faster with AQE**), with 2% less shuffle written.
- **RQ2 answer:**
  - At this size (7.7M security-days, 0.55 GB of Parquet), DuckDB and Polars beat Spark on one machine, as H6 expected. Spark beats pandas from about 2M rows and uses the least memory on the full panel.
  - Compute-heavy work scales best (Monte Carlo 4.9× on 8 cores); the shuffle-heavy features query scales least (3.5×).
  - The settings that mattered: file format (CSV → partitioned Parquet, 6.7×), shuffle partitions (up to 28%) and AQE (9%). Layout, caching and join strategy made no measurable difference at this size.

## D-040 · Phase 13 dashboard: one offline HTML page
- **Date:** 2026-12-04 · **Phase:** 13 · **Status:** Done (user: "a working dashboard"; in-repo HTML chosen over a hosted app)
- **Design** (`src/lf/dashboard/`; `python -m lf.dashboard build`, `make dashboard`, also run by `make all` and `make figures`):
  - `collect.py` reads Gold and the report tables with **DuckDB and pandas, no Spark**. The 52M-row scenario grid and the Monte Carlo summary are aggregated where they lie, so the build takes about 2 s. A collector whose inputs are missing returns nothing, and the page says that part has not been built.
  - `page.py` inlines plotly.js (from the pinned `plotly` package) and the data as JSON into `template.html`, so `reports/dashboard/index.html` is one file that opens offline with no server. The template is split on each marker once, so text inside plotly.js or the data is never substituted; `</` in the data and `</script` in the library are escaped.
  - Seven tabs: overview, market and regimes, fragility score (split and method pickers, weights, most and least fragile stocks), validation (ρ with CIs, deciles, per-stock scatter from `gold/validation_frame`, OLS table), stress test (grid, per-event sensitivity, Monte Carlo by AMFI category and against the deterministic cost), benchmarks, and a stock lookup. `#tab` and `#stock=SYMBOL` links open a tab or a stock directly.
- **Charts** follow the dataviz method: fixed categorical order (light #257de0, #f47230, #00b894, #f2a600; dark #338ced, #e76624, #00a888, #d28e05), both validated against their surface. The light palette passes the colorblind checks but warns on contrast, so every multi-series chart has a legend and a data table. One axis per chart; drawdowns are drawn below zero; the NIFTY axis has explicit log ticks. Light and dark modes follow the system setting and can be switched.
- **Tests** (`tests/test_dashboard.py`): JSON safety (NaN and inf become null), marker-safe assembly, every tab present, the page script parses (`node --check`), the benchmark summary from synthetic results, and a build on the real lake under a 4 MB data cap (plotly.js stubbed).
- **Size:** 5.6 MB, of which plotly.js is 4.6 MB; built in 1.5 s. The file is committed so the results can be read without building the lake.

## D-041 · The trading calendar is broadcast in the features query; E1/E9, E2 features and E5 rerun
- **Date:** 2026-12-04 · **Phases:** 5, 11 · **Status:** Done (user: "yes", to the follow-up offered after D-039); Appendix A unchanged; results reported as found
- **Why:** D-039 found that E5's `security_id` buckets went unused on the full panel. The first join in `lf.features.daily.SQL` (every row × the trading calendar, on `date`) was planned as a sort-merge join, because the calendar is derived from the 0.5 GB table and its size estimate is far above the broadcast threshold. The join shuffled all 7.7M rows by date before the windows shuffled them again by `security_id`.
- **Change:** `/*+ BROADCAST(c) */` on that join (the calendar has one row per trading day, at most 5,208).
  - Test: with `autoBroadcastJoinThreshold = -1`, which plans tiny data the way the full panel is planned, the query uses a broadcast hash join; the same SQL without the hint uses a sort-merge join.
  - `git_hash` in `lf.bench.run` no longer counts the committed `results.jsonl`, which the runs append to, as a dirty tree.
- **Correctness** (full rebuild, `lf.features build`):
  - The window features are **bitwise identical** to before (per-column XOR of row hashes over 7,736,155 rows).
  - Aggregates across rows differ only by summation order, which Spark does not fix: z-scores by at most 2e-14 (absolute), market illiquidity and monthly Amihud by at most 5e-15, liquidity beta by at most 1e-10 (relative).
  - Downstream (score, stress, validation rerun): `score_weights.csv`, `validation_summary.csv` and `validation_deciles.csv` change by at most 1.3e-12 (relative), with identical text and missing values; every stress table is byte-identical. The rerun's stress timings, taken on a hot machine, were not kept (`stress_run.json` still holds the D-038 run).
- **What changed in the plans:**
  - Production build: 44 stages instead of 49, shuffle write 2,414 MB instead of 2,792 MB.
  - E5, daily features: the single-file and by-year layouts shuffle about 310 MB in 14 stages, against 640–660 MB in 19 before. **The bucketed layout shuffles nothing (0 MB, 9 stages)**, against 623 MB in 18 before.
- **What changed in run time: nothing measurable on this laptop.**
  - The query alone, alternating plain and hinted in one session: 18.5 → 17.6 s (by year), 17.4 → 16.5 s (bucketed), about 5%.
  - The whole features build, in one session: 98.6 s without the hint, 89.5 and 98.3 s with it. The CPU was at 84–90 °C, and every step ran 25–50% slower than earlier the same night (features 77 s in D-038).
  - **E5 rerun:** bucketed 12.0–13.0 s at 64, 200 and 400 partitions against 18.4–21.1 s for the other layouts, but 18.4 and 19.3 s at 8 and 32 partitions. Two same-session checks show this is the machine, not the settings: bucketed at 64 and 32 partitions took 14.0 and 14.4 s; alternating by-year and bucketed at 200 partitions took 15.2/16.0 s and 15.9/16.3 s, with the same CPU time (the CPU reached 100 °C). The E5 sweep runs its 15 configurations one after another over about 22 minutes, so the laptop's thermal drift (±15–30%) shows up as differences between configurations.
  - **Withdrawn:** D-039's E5 reading that "32 partitions is fastest for every layout and 400 is 18–28% slower" does not replicate (rerun: single file 18.4 → 21.1 s rising in run order; by year without a trend). E5 is reported by its plan metrics (shuffle bytes, stages), which do not drift.
- **Rerun results** (git 2494c8d; 156 records; AC; the pre-hint records are in `reports/benchmarks/archive_pre_hint/`):
  - **E1/E9 at 7.74M rows: DuckDB 11.22 s, Polars 12.90 s, Spark 19.86 s, pandas 27.86 s.** Before: 9.85, 12.98, 17.50 and 29.48 s. DuckDB moved as much as Spark (+14%, +13%) with no code change, so the session differs; Spark/DuckDB is 1.77 (1.78 before).
  - Spark and pandas are level at 1.95M rows (5.36 against 5.53 s); Spark is ahead from 3.9M rows (9.13 against 11.58 s). Peak memory at full size: Spark 2.7 GB, DuckDB 5.1, Polars 6.1, pandas 6.4 GB. pandas had 641 MB of swap traffic at full size (4.7 GB before).
  - **E2 features on the cluster:** 27.1, 13.8, 11.0 and 6.9 s on 1, 2, 4 and 8 cores: 3.9× (efficiency 0.49), against 3.5× before.
- **Results now span three commits:** dea1a4d (E1 Monte Carlo P ≤ 1,000), 41a07fb (E1 P = 5,000, E2/E3 intraday and Monte Carlo, E4, E6–E8) and 2494c8d (E1/E9 features, E2 features, E5). The code those experiments run is the same in all three, apart from this query.
- **Limitation, not fixed:** the harness runs each configuration's repetitions back to back and the configurations in a fixed order, and it does not record CPU temperature or clocks. On a laptop under sustained load, differences below about 30% between configurations run minutes apart are not resolvable. Interleaving the configurations and recording temperatures would address it.

## D-042 · The dashboard goes live on GitHub Pages, with four interactive explorers
- **Date:** 2026-12-04 · **Phase:** 13 · **Status:** Done (user: "can we make a live dashboard, with interactive features"; chose GitHub Pages, public, over a private claude.ai page or a local server, and all four features offered)
- **Hosting:** `.github/workflows/pages.yml` deploys `reports/dashboard/` as committed, on every push to `main` that changes it (actions checkout v7, configure-pages v6, upload-pages-artifact v5, deploy-pages v5). The page is still built locally with `make dashboard`, because it needs the data lake; the workflow only publishes the folder. Live at https://divishagera.github.io/nse-liquidity-fragility/.
- **What the public page publishes:** derived per-stock measures (fragility scores and percentiles, Δ log Amihud, stressed costs, and each What-if stock's 20-day spread, volatility and traded value on two reference days), daily NIFTY 50 and India VIX closes, and the aggregate tables of the reports. No raw NSE or AMFI file is published. The README and the page footer say so.
- **Two files instead of one (corrects D-040's "one self-contained file"):** plotly.js (4.8 MB, the same at every build) is written beside `index.html` and loaded with `<script src>`. The page itself is now 1.4 MB (data, `calc.js` and the application). The folder still opens offline from disk, and git stores the library once instead of in every rebuild. The header shows the build time and the git commit it was built from (`-dirty` if tracked files other than the dashboard differ).
- **New data** (`collect.py`, DuckDB, no Spark):
  - `whatif_frame` selects the stock-days with the filter of `lf.stress.grid.stock_days`: 2,182,034 stock-days of 2,245 stocks, exactly those of `gold/scenarios` (tested). Per stock it keeps the medians of S (`cs_20d`), σ₀ (`sigma_20d`) and ADV₀ (`adv_20d`) and their values on the last grid day, 2024-12-31 (2,019 stocks priced that day).
  - The securities list now also covers What-if stocks that are not scored (2,253 in all). It carries the NSE industry from `silver/sector` (NIFTY 500 and Microcap 250 lists: 662 of them), the same column as `gold/validation_frame`.
  - Validation-frame precision (`FRAME_DIGITS`): the page recomputes ρ, so rounding must not create ties. At 4 significant digits, `amihud_rank` values that differ only by float noise merged and ρ moved by up to 3.7e-4. `amihud_rank` is now kept whole and the scores to 9 digits.
- **Calculations in the browser** (`src/lf/dashboard/calc.js`, inlined; tested with node):
  - The Appendix A cost and days are written as in `lf.stress`. They equal `sensitivity.event_cost` on 200 random cases to 1e-12, and the grid's `days_p10` and `days_p20` in all 24 scenario-size cells.
  - Spearman ρ uses average ranks. Deciles are a qcut of first-ranks. The percentile bootstrap uses 1,000 resamples from a seeded generator (mulberry32), so a shared link shows the same interval. Each resample is ranked in O(n) from multiplicity counts, which a test checks against resampling the slow way.
  - With every stock, the page reproduces all 64 published Spearman ρ in `validation_summary.csv` to 1e-16, the decile counts exactly and the decile means to 4e-10. Bootstrap intervals differ by at most 0.007 because the random generator differs, and the page says so.
- **Features:**
  - **What-if:** sliders for k, s, position (0.5–100% of ADV₀), participation p and Y. Presets: normal, calibrated, and each event's own k and s. Choice of reference day (2024-12-31, or each stock's 2020–24 median) and AMFI universe. It shows the median and p90 cost, days to sell and the ratio to the calibrated scenario, a histogram with both medians, a box plot by category, and the 20 costliest stocks. For one stock it shows its inputs, its cost and the arithmetic behind it.
  - **Screener:** every scored stock of a split, sortable, 50 per page. Filters for AMFI category, industry, fragility percentile and symbol. Ticked stocks (up to four) are compared by percentile in each split, Δ log Amihud and What-if cost. Colours follow the stock, not its position.
  - **Validation explorer:** split × score × target × group of stocks gives n, ρ, the bootstrap interval, the ADV baseline's ρ on the same stocks, deciles and a scatter. With all stocks the published value is shown beside it; groups are labelled exploratory (D-037).
  - **Market & events:** zooming moves the three charts together, each y-axis fitted to the visible range, with a range slider under the index. Each event has a chip, or can be opened by clicking in its band. The event card shows the NIFTY change and deepest drawdown, the VIX peak, k, s, the cost of selling 25% of ADV₀ with days to sell, and a button that loads the event into What-if.
  - Every control is kept in the URL hash (`#whatif?k=2.0819&s=0.2674&size=0.25`). Old `#stock=SYMBOL` links still work. A tab is drawn when it is first shown. A script error appears in a banner at the top, which the headless test reads.
- **Fixed while checking:** the benchmark count columns (rows, P, …) came back from the medians as floats when some configurations lack them, and were rounded to 5 significant digits. The RQ2 card said 7,736,200 security-days and the E1 table showed 1,946,100 rows; they now read 7,736,155 and 1,946,130 (tested).
- **Tests** (`tests/test_dashboard.py`, 13 tests, 5 before):
  - calc.js by hand and against Python;
  - the published validation reproduced;
  - the What-if filter by hand and against `gold/scenarios`;
  - the grid's days;
  - assembly, with markers inside the data left alone and every inline script parsing;
  - plotly written beside the page;
  - all nine tabs and five deep links loaded in headless Chrome, with no script error and the expected content.
- **Example the page shows:** with COVID 2020's k = 2.08 and s = 27%, selling 25% of ADV₀ on 2024-12-31 costs the median stock 2.47%. That is 1.51× the calibrated scenario, close to Phase 9's 1.52× over every stock-day of 2020–2024.
