# Feature timings before the broadcast calendar (D-039 → D-041)

These 156 records are the E1/E9 daily-features runs (all four engines), the E2 daily-features runs and E5, all from the full E1–E9 run of 3–4 Dec 2026 (git dea1a4d and 41a07fb, AC power). That run is described in D-039.

At the time, `lf.features.daily.SQL` joined every row to the trading calendar with a sort-merge join on `date`. That shuffled all 7.7M rows by date, and E5's `security_id` buckets went unused. D-041 broadcasts the calendar. These configurations were rerun with it, and the rerun replaced them in `reports/benchmarks/results.jsonl`. The other experiments do not run this query and were kept.

Medians of 3 measured runs, in seconds:

**E1/E9, daily features**

| rows | DuckDB | Polars | Spark | pandas |
|---|---|---|---|---|
| 103,400 | 0.17 | 0.11 | 1.56 | 0.25 |
| 785,077 | 0.69 | 0.83 | 2.55 | 1.66 |
| 1,946,130 | 1.52 | 2.19 | 4.86 | 5.23 |
| 3,910,829 | 4.13 | 4.93 | 9.39 | 10.42 |
| 7,736,155 | 9.85 | 12.98 | 17.50 | 29.48 |

**E2, daily features at 25% on the standalone cluster**

| cores | seconds | speed-up | efficiency |
|---|---|---|---|
| 1 | 23.79 | 1.00 | 1.00 |
| 2 | 15.02 | 1.58 | 0.79 |
| 4 | 9.64 | 2.47 | 0.62 |
| 8 | 6.74 | 3.53 | 0.44 |

**E5, shuffle partitions × layout** (AQE coalescing off)

| partitions | single file | by year | by year + 16 buckets |
|---|---|---|---|
| 8 | 20.19 | 22.56 | 20.05 |
| 32 | 18.02 | 19.91 | 19.43 |
| 64 | 19.27 | 20.79 | 19.73 |
| 200 | 20.85 | 20.27 | 21.99 |
| 400 | 23.02 | 23.80 | 22.94 |

The full tables can be rebuilt with `python -m lf.bench.analyse --results reports/benchmarks/archive_pre_hint/results.jsonl --out <dir>`.
