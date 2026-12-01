# Benchmarks (Phase 11)

From `reports/benchmarks/results.jsonl` (git 0378bbf-dirty); median of the measured runs (3; E2: 2) after one warm-up, each configuration in a fresh process. Local mode on one host (D-026, D-031); OS page cache warm.

## E1/E9: daily features, seconds by engine and size

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 103400.0 | 0.29 | 0.21 | 0.2 | 1.73 |
| 0.1 | 785077.0 | 1.01 | 1.57 | 1.3 | 2.47 |
| 0.25 | 1946130.0 | 2.04 | 3.72 | 3.12 | 5.12 |
| 0.5 | 3910829.0 | 3.54 | 14.87 | 6.31 | 9.18 |
| 1.0 | 7736155.0 | 6.71 | 25.5 | 12.73 | 16.41 |

## E1: Monte Carlo (Spark, local[8])

| P | input_rows | seconds | runs | paths | paths_per_s |
|---|---|---|---|---|---|
| 10.0 | 29931.0 | 5.94 | 3 | 7183440.0 | 1210148.0 |
| 100.0 | 29931.0 | 7.84 | 3 | 71834400.0 | 9162551.0 |
| 1000.0 | 29931.0 | 27.33 | 3 | 718344000.0 | 26286007.0 |

## E2: strong scaling (taskset 8-15, local[n])

| workload | cores | seconds | runs | speedup | efficiency |
|---|---|---|---|---|---|
| features | 1 | 27.752 | 2 | 1.0 | 1.0 |
| features | 2 | 13.72 | 2 | 2.023 | 1.011 |
| features | 4 | 8.805 | 2 | 3.152 | 0.788 |
| features | 8 | 5.99 | 2 | 4.634 | 0.579 |
| mc | 1 | 55.074 | 2 | 1.0 | 1.0 |
| mc | 2 | 28.739 | 2 | 1.916 | 0.958 |
| mc | 4 | 15.709 | 2 | 3.506 | 0.876 |
| mc | 8 | 11.339 | 2 | 4.857 | 0.607 |

## E4: file format (load, filter 2020, aggregate)

| fmt | size_mb | seconds | runs | input_mb |
|---|---|---|---|---|
| csv | 746.8 | 1.72 | 3 | 747.4 |
| parquet | 305.4 | 0.4 | 3 | 52.3 |
| parquet_partitioned | 546.6 | 0.36 | 3 | 6.2 |

