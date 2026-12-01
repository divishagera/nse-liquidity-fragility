# Benchmarks (Phase 11)

From `reports/benchmarks/results.jsonl` (git df70a66); median of the measured runs (3; E2: 2) after one warm-up, each configuration in a fresh process. Local mode on one host (D-026, D-031); OS page cache warm.

## E1/E9: daily features, seconds by engine and size

| fraction | rows | duckdb | pandas | polars | spark |
|---|---|---|---|---|---|
| 0.01 | 57178.0 | 0.22 | 0.21 | 0.16 | 1.68 |
| 0.1 | 457864.0 | 0.67 | 0.93 | 0.81 | 2.3 |
| 0.25 | 1115191.0 | 1.95 | 4.13 | 2.63 | 6.57 |
| 0.5 | 2183311.0 | 3.56 | 8.11 | 5.75 | 10.94 |
| 1.0 | 4296941.0 | 6.9 | 16.7 | 10.44 | 18.72 |

## E1: Monte Carlo (Spark, local[8])

| P | input_rows | seconds | runs | paths | paths_per_s |
|---|---|---|---|---|---|
| 10.0 | 29931.0 | 10.55 | 3 | 7183440.0 | 680830.0 |
| 100.0 | 29931.0 | 13.96 | 3 | 71834400.0 | 5144994.0 |
| 1000.0 | 29931.0 | 44.24 | 3 | 718344000.0 | 16238533.0 |

## E2: strong scaling (taskset 8-15, local[n])

| workload | cores | seconds | runs | speedup | efficiency |
|---|---|---|---|---|---|
| features | 1 | 41.406 | 2 | 1.0 | 1.0 |
| features | 2 | 21.994 | 2 | 1.883 | 0.941 |
| features | 4 | 13.614 | 2 | 3.041 | 0.76 |
| features | 8 | 10.62 | 2 | 3.899 | 0.487 |
| mc | 1 | 171.246 | 2 | 1.0 | 1.0 |
| mc | 2 | 86.536 | 2 | 1.979 | 0.989 |
| mc | 4 | 46.17 | 2 | 3.709 | 0.927 |
| mc | 8 | 27.78 | 2 | 6.164 | 0.771 |

## E4: file format (load, filter 2020, aggregate)

| fmt | size_mb | seconds | runs | input_mb |
|---|---|---|---|---|
| csv | 746.8 | 3.09 | 3 | 747.4 |
| parquet | 305.4 | 0.62 | 3 | 52.3 |
| parquet_partitioned | 299.3 | 0.51 | 3 | 5.4 |

