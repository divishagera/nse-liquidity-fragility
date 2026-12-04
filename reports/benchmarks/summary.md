# Benchmarks (Phase 11)

From `reports/benchmarks/results.jsonl` (git 2494c8d, 41a07fb, dea1a4d); median of the measured runs after one warm-up, each configuration in a fresh process. One host; OS page cache warm (dropping it needs root). Power during the runs: ac.

## E1/E9: daily features, seconds by engine and size

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 103,400 | 0.16 | 0.18 | 0.12 | 1.43 |
| 0.1 | 785,077 | 0.7 | 1.44 | 0.88 | 2.75 |
| 0.25 | 1,946,130 | 1.85 | 5.53 | 2.29 | 5.36 |
| 0.5 | 3,910,829 | 5.32 | 11.58 | 5.45 | 9.13 |
| 1.0 | 7,736,155 | 11.22 | 27.86 | 12.9 | 19.86 |

- Spark is slower than duckdb at every size.
- Spark overtakes pandas between 785,077 and 1,946,130 rows.
- Spark is slower than polars at every size.
- Spark session start-up (JVM, executors, first job), excluded from the times above: median 3.8 s per process.

Peak resident memory, MB: the worker process for pandas, Polars and DuckDB; for Spark the Python driver plus the driver JVM, which runs the executors in local mode (sum of the two peaks, an upper bound):

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 103,400 | 444.0 | 448.0 | 406.0 | 2276.0 |
| 0.1 | 785,077 | 980.0 | 1179.0 | 1089.0 | 2368.0 |
| 0.25 | 1,946,130 | 1677.0 | 2144.0 | 2009.0 | 2972.0 |
| 0.5 | 3,910,829 | 2778.0 | 3646.0 | 3220.0 | 2435.0 |
| 1.0 | 7,736,155 | 5082.0 | 6375.0 | 6050.0 | 2731.0 |

Swap traffic, summed over the measured runs (in + out, MB, system-wide):

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 103,400 | 0.3 | 0.0 | 0.0 | 0.2 |
| 0.1 | 785,077 | 0.0 | 5.2 | 0.0 | 0.1 |
| 0.25 | 1,946,130 | 0.2 | 19.2 | 0.4 | 0.2 |
| 0.5 | 3,910,829 | 0.0 | 60.4 | 0.6 | 0.0 |
| 1.0 | 7,736,155 | 63.4 | 641.3 | 8.3 | 77.3 |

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
| features | 1 | 1 | 1 | 27.065 | 3 | 1.0 | 1.0 |
| features | 1 | 2 | 2 | 13.767 | 3 | 1.966 | 0.983 |
| features | 2 | 2 | 4 | 11.02 | 3 | 2.456 | 0.614 |
| features | 4 | 2 | 8 | 6.871 | 3 | 3.939 | 0.492 |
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
| 8 | 18.37 | 19.24 | 18.37 |
| 32 | 19.17 | 18.64 | 19.29 |
| 64 | 20.1 | 20.47 | 12.46 |
| 200 | 21.11 | 18.37 | 12.05 |
| 400 | 20.56 | 20.5 | 12.98 |

Configurations run one after another in a fixed order; on this laptop, differences below about 30% are within thermal drift (D-041).

Median shuffle write and stage count per layout (all partition settings):

| layout | shuffle_write_mb | stages |
|---|---|---|
| none | 290.0 | 14.0 |
| year | 314.0 | 14.0 |
| year_bucket | 0.0 | 9.0 |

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

