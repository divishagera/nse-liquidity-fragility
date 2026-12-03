# Benchmarks (Phase 11)

From `reports/benchmarks/results.jsonl` (git 41a07fb, dea1a4d); median of the measured runs after one warm-up, each configuration in a fresh process. One host; OS page cache warm (dropping it needs root). Power during the runs: ac.

## E1/E9: daily features, seconds by engine and size

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 103,400 | 0.17 | 0.25 | 0.11 | 1.56 |
| 0.1 | 785,077 | 0.69 | 1.66 | 0.83 | 2.55 |
| 0.25 | 1,946,130 | 1.52 | 5.23 | 2.19 | 4.86 |
| 0.5 | 3,910,829 | 4.13 | 10.42 | 4.93 | 9.39 |
| 1.0 | 7,736,155 | 9.85 | 29.48 | 12.98 | 17.5 |

- Spark is slower than duckdb at every size.
- Spark overtakes pandas between 785,077 and 1,946,130 rows.
- Spark is slower than polars at every size.
- Spark session start-up (JVM, executors, first job), excluded from the times above: median 3.8 s per process.

Peak resident memory, MB: the worker process for pandas, Polars and DuckDB; for Spark the Python driver plus the driver JVM, which runs the executors in local mode (sum of the two peaks, an upper bound):

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 103,400 | 442.0 | 406.0 | 425.0 | 2202.0 |
| 0.1 | 785,077 | 973.0 | 1139.0 | 1085.0 | 2600.0 |
| 0.25 | 1,946,130 | 1659.0 | 2170.0 | 1969.0 | 2924.0 |
| 0.5 | 3,910,829 | 2808.0 | 3691.0 | 3446.0 | 3196.0 |
| 1.0 | 7,736,155 | 5139.0 | 6299.0 | 6059.0 | 2698.0 |

Swap traffic, summed over the measured runs (in + out, MB, system-wide):

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 103,400 | 0.0 | 0.0 | 0.0 | 0.1 |
| 0.1 | 785,077 | 0.0 | 11.2 | 0.0 | 17.1 |
| 0.25 | 1,946,130 | 0.8 | 447.0 | 3.6 | 222.2 |
| 0.5 | 3,910,829 | 10.4 | 32.4 | 0.8 | 11.4 |
| 1.0 | 7,736,155 | 134.2 | 4745.2 | 458.4 | 53.2 |

## E1: Monte Carlo (Spark, local[8])

| P | input_rows | seconds | runs | paths | paths_per_s |
|---|---|---|---|---|---|
| 10 | 29,931 | 6.17 | 3 | 7,183,440 | 1,164,253 |
| 100 | 29,931 | 7.41 | 3 | 71,834,400 | 9,690,328 |
| 1,000 | 29,931 | 26.11 | 3 | 718,344,000 | 27,512,218 |
| 5,000 | 29,931 | 182.96 | 3 | 3,591,720,000 | 19,630,854 |

## E2: strong scaling (standalone cluster, workers x cores per worker, 4 GB in total)

| workload | workers | cores_per_worker | cores | seconds | runs | speedup | efficiency |
|---|---|---|---|---|---|---|---|
| features | 1 | 1 | 1 | 23.786 | 3 | 1.0 | 1.0 |
| features | 1 | 2 | 2 | 15.019 | 3 | 1.584 | 0.792 |
| features | 2 | 2 | 4 | 9.637 | 3 | 2.468 | 0.617 |
| features | 4 | 2 | 8 | 6.739 | 3 | 3.53 | 0.441 |
| intraday | 1 | 1 | 1 | 104.252 | 3 | 1.0 | 1.0 |
| intraday | 1 | 2 | 2 | 60.503 | 3 | 1.723 | 0.862 |
| intraday | 2 | 2 | 4 | 38.501 | 3 | 2.708 | 0.677 |
| intraday | 4 | 2 | 8 | 25.243 | 3 | 4.13 | 0.516 |
| mc | 1 | 1 | 1 | 51.177 | 3 | 1.0 | 1.0 |
| mc | 1 | 2 | 2 | 27.676 | 3 | 1.849 | 0.925 |
| mc | 2 | 2 | 4 | 18.124 | 3 | 2.824 | 0.706 |
| mc | 4 | 2 | 8 | 10.537 | 3 | 4.857 | 0.607 |

## E3: weak scaling (Monte Carlo, P = 100 per core, cluster)

| workers | cores_per_worker | cores | P | seconds | runs | efficiency |
|---|---|---|---|---|---|---|
| 1 | 1 | 1 | 100 | 53.718 | 3 | 1.0 |
| 1 | 2 | 2 | 200 | 37.096 | 3 | 1.448 |
| 2 | 2 | 4 | 400 | 36.547 | 3 | 1.47 |
| 4 | 2 | 8 | 800 | 36.153 | 3 | 1.486 |

Efficiency is T(1) / T(n). Above 1 means the part of the job that does not grow with P (reading and filtering the inputs) is spread over the cores too, so it shrinks while the per-core path work stays the same.

## E4: file format (load, filter 2020, aggregate)

| fmt | size_mb | seconds | runs | input_mb |
|---|---|---|---|---|
| csv | 746.8 | 1.6 | 3 | 747.4 |
| parquet | 305.4 | 0.26 | 3 | 52.3 |
| parquet_partitioned | 546.6 | 0.24 | 3 | 6.2 |

## E5: shuffle partitions x storage layout (daily features, seconds)

| shuffle_partitions | none | year | year_bucket |
|---|---|---|---|
| 8 | 20.19 | 22.56 | 20.05 |
| 32 | 18.02 | 19.91 | 19.43 |
| 64 | 19.27 | 20.79 | 19.73 |
| 200 | 20.85 | 20.27 | 21.99 |
| 400 | 23.02 | 23.8 | 22.94 |

Median shuffle write and stage count per layout (all partition settings):

| layout | shuffle_write_mb | stages |
|---|---|---|
| none | 642.0 | 19.0 |
| year | 664.0 | 19.0 |
| year_bucket | 623.0 | 18.0 |

## E6: caching (Phase 8 scoring of all four splits)

| cache | seconds | runs | shuffle_write_mb | vs_first |
|---|---|---|---|---|
| False | 45.47 | 3 | 385.2 | 1.0 |
| True | 45.16 | 3 | 385.2 | 0.99 |

## E7: join strategy (Phase 9 scenario grid)

| strategy | seconds | runs | shuffle_write_mb | vs_first |
|---|---|---|---|---|
| broadcast_hash | 2.01 | 3 | 0.0 | 1.0 |
| cross_broadcast | 2.25 | 3 | 0.0 | 1.12 |
| sort_merge | 2.03 | 3 | 50.9 | 1.01 |

## E8: adaptive query execution (intraday aggregation)

| aqe | seconds | runs | shuffle_write_mb | vs_first |
|---|---|---|---|---|
| False | 27.75 | 3 | 1935.3 | 1.0 |
| True | 25.23 | 3 | 1895.9 | 0.91 |

