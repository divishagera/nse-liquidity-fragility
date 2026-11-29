# Feasibility check (Phase 1)

Probe run 2026-11-29 with `python -m lf.ingest.probe {intraday,download,schemas,overlap}` (`src/lf/ingest/probe.py`). Machine-readable outputs are in [`reports/feasibility/`](../reports/feasibility/): `intraday_summary.json`, `intraday_symbols.csv` (one row per file), `schemas.json`, `format_overlap.json`, `format_overlap_mismatches.csv` and `probe_log.csv` (every request). Raw samples are in `data/probe/` (git-ignored, outside Bronze; DECISIONS D-010).

## 1. Summary

**INTRADAY: GO.** 148 of the 150 stocks have priced regular-session bars on ≥ 90% of the 495 NSE trading days in 2019–2020; the rule needs 120. Under a strict definition (≥ 338 of 375 priced bars on the day) the count is 144, still a GO. The dataset ends on **2021-01-01 for every file**; it does **not** stop around 23 March 2020. March 2020 is complete: all 21 trading days for all 150 stocks.

| Check | Result |
|---|---|
| Old-format and UDiFF bhavcopy schemas | Read from real files; both have two header variants (§2) |
| Common-schema mapping | Proposed (§3) and checked on 19 June-2024 days held in both formats: identical row sets, and 100% agreement on OHLC, prev close, volume, traded value and number of trades |
| Delivery (MTO) | Joins to 100% of `EQ` rows in both formats; quantities agree exactly; layout unchanged 2005–2024 (§4) |
| AMFI market-cap list | Jul–Dec 2019 .xlsx read; 4,992 companies, 100 large / 150 mid / 4,742 small (§5) |
| NSE/AMFI downloads | 166 throttled requests, 0 retries, no rate limiting seen; GET works, HEAD does not (§7) |
| Archive depth | Old-format bhavcopy and MTO exist back to 2005; UDiFF and `sec_bhavdata_full` do not (§7) |

Problems that later phases must handle are listed in §8. The most important: **ISINs change during a stock's life**, the **pre-2015 old-format files have no ISIN column**, series code **`NA` is a real value**, and the intraday files contain **empty rows** (trading halts and data gaps).

## 2. Bhavcopy schemas (read from the files)

Samples: old format, all of June 2024 (19 trading days) plus one January day in 2005, 2010, 2015 and 2020. UDiFF: all of June and August 2024 (40 trading days). Rows per day: 816 in Jan 2005, about 2,700–2,880 in 2024.

| Old format (`cm03JUN2024bhav.csv`) | Type | Example | UDiFF (`BhavCopy_NSE_CM_0_0_0_20240603_F_0000.csv`) | Type | Example |
|---|---|---|---|---|---|
| `SYMBOL` | text | `3MINDIA` | `TckrSymb` | text | `TCLCONS` |
| `SERIES` | text | `EQ` | `SctySrs` | text | `EQ` |
| `OPEN` | float | `584` | `OpnPric` | float | `39.70` |
| `HIGH` | float | `585` | `HghPric` | float | `39.70` |
| `LOW` | float | `580` | `LwPric` | float | `36.50` |
| `CLOSE` | float | `581.1` | `ClsPric` | float | `37.15` |
| `LAST` | float | `581` | `LastPric` | float | `37.00` |
| `PREVCLOSE` | float | `575.55` | `PrvsClsgPric` | float | `38.20` |
| `TOTTRDQTY` | int | `1387` | `TtlTradgVol` | int | `95767` |
| `TOTTRDVAL` (₹) | float | `808306.35` | `TtlTrfVal` (₹) | float | `3588754.65` |
| `TIMESTAMP` | text `D-MON-YYYY` | `3-JAN-2005` | `TradDt`, `BizDt` | text `YYYY-MM-DD` | `2024-06-03` |
| `TOTALTRADES` | int | (2015+) | `TtlNbOfTxsExctd` | int | `881` |
| `ISIN` | text | (2015+) | `ISIN` | text | `INE388G01026` |
| — | | | `FinInstrmId` (NSE token), `FinInstrmNm` (name), `Sgmt` (`CM`), `Src` (`NSE`), `FinInstrmTp` (`STK`), `SttlmPric`, `SsnId` (`F1`), `NewBrdLotQty` | | |
| — | | | Always empty in the cash market: `XpryDt`, `FininstrmActlXpryDt`, `StrkPric`, `OptnTp`, `UndrlygPric`, `OpnIntrst`, `ChngInOpnIntrst`, `Rmks`, `Rsvd*` | | |

**Header variants**
- Old format: the **2005 and 2010 files have 11 named columns, with no `TOTALTRADES` and no `ISIN`**. The 2015, 2020 and 2024 files have 13. The switch happened between January 2010 and January 2015; Phase 2 downloads every day and will pin the exact date. Every old-format line ends with a comma, which produces an empty 12th/14th column.
- UDiFF: up to 2024-06-20 the header ends `…,Rmks,Rsvd01,Rsvd02,Rsvd03,Rsvd04,` (trailing comma). From 2024-06-21 it ends `…,Rmks,Rsvd1,Rsvd2,Rsvd3,Rsvd4` (no trailing comma).
- Both formats must therefore be read **by column name**, never by position.

**Series codes** include `EQ`, `BE`, `BZ`, `BL`, `SM`, `ST`, `GB`, `GS`, `TB`, `N1`–`N6` and **`NA`** (seven debt instruments on 2024-06-03, e.g. `76NHAI31`). Pandas' default CSV reader turns `NA` into null, so parsers must read text columns as plain strings.

## 3. Proposed common-schema mapping (PLAN §4 Phase 3 Silver schema)

| Silver column | Old format | UDiFF | Checked on the June 2024 overlap |
|---|---|---|---|
| `date` | `TIMESTAMP` (`%d-%b-%Y`) | `TradDt` (`%Y-%m-%d`) | key |
| `symbol` | `SYMBOL` | `TckrSymb` | key |
| `series` | `SERIES` | `SctySrs` | key |
| `isin` | `ISIN` (2015+ files only) | `ISIN` | 52,633 / 52,634 equal (see §8, P1) |
| `open`, `high`, `low`, `close` | `OPEN`, `HIGH`, `LOW`, `CLOSE` | `OpnPric`, `HghPric`, `LwPric`, `ClsPric` | 100% |
| `prev_close` | `PREVCLOSE` | `PrvsClsgPric` | 100% |
| `volume` | `TOTTRDQTY` | `TtlTradgVol` | 100% |
| `traded_value` (₹) | `TOTTRDVAL` | `TtlTrfVal` | 100% |
| `num_trades` | `TOTALTRADES` (2015+) | `TtlNbOfTxsExctd` | 100% |
| `deliverable_qty`, `delivery_pct` | MTO fields 6 and 7 (§4) | same | 100% of `EQ` rows |
| `source_format` | `old` | `udiff` | — |
| *(not in Silver; optional)* `last` | `LAST` | `LastPric` | 34 rows differ: debt instruments with no trades show `0.0` in the old format and empty in UDiFF |

**Check:** 19 trading days in June 2024 are available in both formats. Joined on (date, symbol, series), the old files have 52,634 rows and the UDiFF files have 52,634. All rows match; none appear on one side only; no duplicate keys exist on either side. Mismatching rows are listed in `format_overlap_mismatches.csv`.

**Which format to read:** old format up to 2024-07-05, UDiFF from 2024-07-08 (`lf.ingest.sources`). UDiFF files also exist for June 2024 but not for January 2020, so the overlap window is short.

## 4. Delivery data (MTO)

`MTO_DDMMYYYY.DAT`. Layout (identical in all 44 files probed, 2005–2024):
```
Security Wise Delivery Position - Compulsory Rolling Settlement
10,MTO,03012005,208721272,0000752
Trade Date <03-JAN-2005>,Settlement Type <N>,Settlement No <2005001>,Settlement Date <05-JAN-2005>
Record Type,Sr No,Name of Security,Quantity Traded,Deliverable Quantity(gross across client level),% of Deliverable Quantity to Traded Quantity
20,1,3MINDIA,EQ,1387,971,70.01
```
The header line names **6** columns, but every data row has **7** fields: the series (`EQ`) is unnamed. Parse **by position**: record type (always `20`), serial number, symbol, series, quantity traded, deliverable quantity, delivery %. MTO has **no ISIN**, so the join key is (date, symbol, series).

| Join (date, symbol, series) | Days | Bhavcopy rows | `EQ` rows with delivery | All rows with delivery | MTO rows matched | Volume = MTO quantity | Delivery % consistent |
|---|---|---|---|---|---|---|---|
| Old format, June 2024 | 19 | 52,634 | 100% | 90.5% | 100% | 100% | 100% |
| UDiFF, June 2024 | 19 | 52,634 | 100% | 90.5% | 100% | 100% | 100% |
| UDiFF, August 2024 | 21 | 59,153 | 100% | 88.9% | 100% | 100% | 100% |

The unmatched rows are all series `BE`, `BZ` and `BL`, for which MTO publishes nothing (August: `BE` 6,111, `BZ` 435, `BL` 41).

## 5. AMFI market-cap list

The lists are linked from `https://www.amfiindia.com/otherdata/categorisation-of-stocks`. The site was rebuilt, the old URLs return 404, and file names follow no pattern (e.g. `Avg.%20Market%20Capitalization%20of%20listed%20companies%20during%20Jul-Dec%202019.xlsx`, `AverageMarketCapitalization30Jun2025.xlsx`) across three hosts or paths. The downloader therefore scrapes the page (`sources.amfi_list_links`, links saved in `data/probe/amfi/links.txt`). **The first list (Jul–Dec 2017) is published only as a PDF.**

Sample: Jul–Dec 2019 .xlsx, sheet `Data`. Row 1 is a title; **the header is on row 2**. 4,992 companies. Columns: `Sr. No.`, `Company name`, `ISIN`, `BSE Symbol`, `BSE 6 month Avg Total Market Cap in (Rs. Crs.)`, `NSE Symbol`, `NSE 6 month Avg Total Market Cap (Rs. Crs.)`, `MSE Symbol`, `MSEI 6 month Avg Total Market Cap in (Rs Crs.)`, `Average of All Exchanges (Rs. Cr.)`, `Categorization as per SEBI Circular dated Oct 6, 2017`.

- Categories: 100 `Large Cap`, 149 `Mid Cap` plus 1 written `" Mid Cap"` (leading space), 4,742 `Small Cap`. Values must be trimmed.
- `ISIN` is the literal text `NA` for 62 companies (unlisted or suspended), so treat it as missing.
- `NSE Symbol` is blank for 3,361 rows, including some NSE-listed companies (e.g. Nestlé India, ISIN `INE239A01016`). **Join on ISIN, not on NSE symbol.**
- Against the 150 intraday stocks (by NSE symbol): 146 found, of which 51 are Large Cap, 90 Mid Cap and 5 Small Cap. Not found: `NESTLEIND` (blank NSE symbol) and three stocks renamed after 2019 (`COFORGE`, formerly NIIT Technologies; `DHANI`, formerly Indiabulls Ventures; `NAM-INDIA`, formerly Reliance Nippon Life AMC; to be confirmed with NSE's symbol-change file). The "~100 mid-caps" of PLAN §1.2 were therefore mostly, but not all, mid-caps in Dec 2019.

## 6. Intraday dataset (`data/bronze/intraday_raw/`)

**Contents.** `stock-market-india.zip` (1.6 GB), extracted to `extracted/FullDataCsv/` with 159 CSVs and `master.csv`. The CSVs are 150 stocks (the NIFTY 50 plus 100 others) and 9 index series (NIFTY 50, 100, 500, Auto, Bank, Commodities, Fin Service, Energy, Midcap 100). There are 56,917,962 rows: 54,187,066 for stocks and 2,730,896 for indices. Each file has the header `timestamp,open,high,low,close,volume` and timestamps like `2017-01-02 09:15:00+05:30`. Also present but **not used**: `FullData.h5` (2.85 GB, the same data in HDF5) and `StockMarketHelper/__init__.py` (pandas read helpers; never executed). File names replace `&` and `-` with `_` (`M&M` → `M_M__EQ__NSE__NSE__MINUTE`), so the real symbol must be taken from `master.csv`.

**Checksum.** The zip matches the hash line in `SHA256SUMS` (`1bfa3975…0bfe`). The file also contains 9 non-hash lines (PackageKit installer prompts captured when it was created), so `sha256sum -c` will warn about them (§8, P9). The file was left unchanged.

**Date range and true end date.** First bar 2017-01-02 09:15; **last bar 2021-01-01 15:29 for all 150 stocks and all indices**. No file's last priced bar falls between 16 and 31 March 2020, so the "stops around 23 March 2020" flag is **not triggered**. Three stocks start after 2019-01-01: DALBHARAT (2019-01-22), POLYCAB (2019-04-16) and IRCTC (2019-10-14).

**Trading calendar 2019–2020** (DECISIONS D-011): 495 days with priced regular-session bars in the NIFTY 50 index file. All 29 weekdays missing from it returned 404 for the NSE bhavcopy, confirming they are holidays (e.g. 2019-03-04, 2020-03-10, 2020-11-30). The calendar includes one weekend regular session, Budget Saturday 2020-02-01, and NSE has a bhavcopy for that day. Muhurat (Diwali evening) sessions of about 60 bars (2017-10-19, 2018-11-07, 2019-10-27, 2020-11-14) fall outside 09:15–15:29 and are excluded. No file has priced bars on a date that is missing from the index.

**Coverage and GO/NO-GO** (150 stocks, 495 days):

| Definition of a covered day | Stocks ≥ 90% | Decision |
|---|---|---|
| ≥ 1 priced regular-session bar (main) | **148** | **GO** |
| ≥ 338 of 375 priced bars (strict) | 144 | GO |
| Main, 2019 only / 2020 only | 148 / 150 | GO / GO |

- Below 90% (main): IRCTC 61.4% and POLYCAB 85.3%, both listed during 2019. The median coverage is 100%, and so is the 5th percentile.
- Below 90% only under the strict definition: APLLTD 84.7%, NAVINFLUOR 84.0%, SANOFI 88.9% and DALBHARAT 87.7%, caused by empty rows (below).

**March 2020** (21 trading days): every stock has all 21 days. The fewest priced bars on a stock-day is 271 (DHANI), on the halt days.

**Bar quality** (stocks):

| Check | Result |
|---|---|
| UTC offset other than `+05:30` | 0 rows |
| Duplicate timestamps | 0 |
| `high < low`, or open/close outside [low, high] | 0 |
| Non-positive prices | 0 |
| Bars outside 09:15–15:29 | 35,456: the four Muhurat sessions, plus 66 bars at 15:30 on 2020-04-27 |
| Stock-days with all 375 priced bars (2019–2020) | 88.7%; 1.1% have fewer than 338; minimum 45 |
| **Empty rows** (timestamp present, all five fields null) | 2019–2020: 103,643 rows on 8,344 of 73,971 stock-days (11.3%). All years: 105,995 rows on 8,563 of 145,079 stock-days (5.9%). Median 141 per stock, max 7,622 (APLLTD) |
| **Zero-volume bars** | median 0.33% of a stock's minutes; 90th percentile 11.3%; max 35.6% (SANOFI); 20 stocks above 10%. These bars are flat (open = high = low = close), i.e. the vendor filled minutes with no trades |
| Index files | volume is 0 in 99.98% of bars (indices have no volume) |

**Where the empty rows come from.** On **2020-03-13**, at least 140 stocks are empty for every minute from **09:22 to 10:20** (59 minutes). On **2020-03-23**, the same holds from **09:59 to 10:56** (58 minutes). Both match the market-wide circuit-breaker halts (45-minute halt plus 15-minute pre-open). On 2019-09-23, 149 stocks *and* the indices are empty from 15:15 to 15:28, which looks like a vendor gap. The remaining empty rows are scattered by stock, e.g. 2019-05-06 (121 stocks) and January 2019.

## 7. NSE download behaviour

- **Hosts:** `nsearchives.nseindia.com` serves all four sources. `archives.nseindia.com` serves the same old-format files (identical size). `www1.nseindia.com` no longer responds.
- **URL patterns (verified):**
  - Old format: `/content/historical/EQUITIES/{YYYY}/{MON}/cm{DD}{MON}{YYYY}bhav.csv.zip`
  - UDiFF: `/content/cm/BhavCopy_NSE_CM_0_0_0_{YYYYMMDD}_F_0000.csv.zip`
  - MTO: `/archives/equities/mto/MTO_{DDMMYYYY}.DAT`
  - Combined prices and delivery: `/products/content/sec_bhavdata_full_{DDMMYYYY}.csv` (header has leading spaces, e.g. `' SERIES'`; it includes `DELIV_QTY` and `DELIV_PER`)
- **Headers:** a browser User-Agent and `Referer: https://www.nseindia.com/` were enough. No cookies or session warm-up were needed.
- **HEAD returns 503** (282-byte HTML) on the old-format path, while GET on the same URL returns the zip. The downloader uses GET only (D-010).
- **Holidays** return 404 (3,425-byte HTML page), never an empty 200.
- **Rate limiting:** 166 requests spaced about 2.25 s apart (2 s plus jitter): 165 file requests in `probe_log.csv` (run `2026-11-29T07:04:23+00:00`) plus one fetch of the AMFI page, which the first run did not log (since fixed). There were 0 retries and only 200 and 404 responses; no 429 or 503 appeared. A second run downloaded nothing: existing files were skipped, cached 404s were not requested again, and only the AMFI page was re-fetched.

**Archive depth** (first trading day on or after 3 January):

| Source | 2005 | 2010 | 2015 | 2020 | 2024 |
|---|---|---|---|---|---|
| Old-format bhavcopy | ✓ | ✓ | ✓ | ✓ | ✓ (Jun) |
| UDiFF bhavcopy | ✗ | ✗ | ✗ | ✗ | ✓ (Jun, Aug) |
| MTO delivery | ✓ | ✓ | ✓ | ✓ | ✓ |
| `sec_bhavdata_full` | ✗ | ✗ | ✗ | ✓ | — |

So PLAN's ~2005–2025 range is feasible: old format plus MTO until 2024-07-05, then UDiFF plus MTO.

## 8. Problems found and impact

| # | Problem | Impact / proposed handling | Phase |
|---|---|---|---|
| P1 | **ISINs change during a stock's life.** KAMOPAINTS moved from `INE0BTI01029` to `INE0BTI01037` in June 2024, and the formats disagree on the date: UDiFF has the new ISIN from 2024-06-14, the old format from 2024-06-18. | `(date, isin)` is unique per day but **not a stable security key over time**. Rolling windows partitioned by ISIN would break at such changes. Phase 3 needs a security master that links old and new ISINs (DECISIONS D-013, open). | 3 |
| P2 | Old-format files before 2010–2015 have **no ISIN and no TOTALTRADES**. | Early years need a symbol-to-ISIN mapping (from later files plus NSE's symbol-change list); `num_trades` stays null there. Phase 2 will find the exact switch date. | 2–3 |
| P3 | Series code **`NA`** is real (debt instruments). AMFI uses the text `NA` for a missing ISIN. | Read text columns as strings with no NA sentinels. Treat AMFI `NA` as missing (D-012). | 3 |
| P4 | Old format ends every line with a comma, and the UDiFF header changed on 2024-06-21. | Select columns by name (D-012). | 3 |
| P5 | The MTO header names 6 columns but rows have 7. | Parse MTO by position (D-012). | 3 |
| P6 | No delivery data for series `BE`/`BZ`/`BL`. | Phase 3 decides whether to keep `BE` (PLAN already requires a decision) and how its `delivery_pct` is defined. | 3 |
| P7 | `last` is `0.0` in the old format and empty in UDiFF for untraded debt rows. | Not in the Silver schema; if kept, store it as null when there are no trades. | 3 |
| P8 | AMFI: irregular file names across hosts; 2017 list PDF only; header on row 2; category values need trimming; NSE symbol blank for some NSE stocks. | Scrape links; parse the 2017 PDF separately or start AMFI at Jan–Jun 2018; detect the header row; join on ISIN. | 2–3 |
| P9 | `SHA256SUMS` contains 9 installer-prompt lines besides the hash. | The zip hash is correct. Recommend regenerating the file (`sha256sum stock-market-india.zip > SHA256SUMS`) so `sha256sum -c` passes cleanly; left untouched per rule 5. | user |
| P10 | **Empty intraday rows**: halts (2020-03-13 and 2020-03-23, about 59 minutes), a gap on 2019-09-23 15:15–15:28, and scattered stock gaps (11.3% of stock-days in 2019–2020). | Phase 3 keeps them as missing (no forward fill). Phase 6 computes RV and Kyle's λ on priced bars only. Last-15-minute volume shares on 2019-09-23 are unreliable and should be flagged or dropped. | 3, 6 |
| P11 | **Filled zero-volume bars** (flat OHLC), up to 36% of minutes for illiquid names. | Bars per day says nothing about liquidity (always ≈ 375); count zero-volume minutes instead (already a Phase 6 measure). Flat bars add zero returns to RV. | 6 |
| P12 | Intraday symbols are 2021 names (COFORGE, DHANI, NAM-INDIA, …), and file keys mangle `&`/`-`. | Map through `master.csv` and NSE's symbol-change list before joining to bhavcopy. | 3 |
| P13 | Bars outside the session: Muhurat evenings and one 15:30 bar. | Phase 3 already keeps only 09:15–15:29 bars. | 3 |
| P14 | IRCTC and POLYCAB listed during 2019. | They do not meet 90% coverage for S1 (2016–2019 training); Phase 6 should require coverage per split. | 6 |
