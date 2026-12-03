# Archived benchmark run: 2005–2025, E1/E9, E2, E4 (D-036)

The first benchmark run on the full 2005–2025 data (git 0378bbf, 1 Dec 2026, on battery in the balanced power profile). It is superseded by the full E1–E9 run of D-039, which changed the measurement:

- **The Spark features workload did more work than the other engines.** It computed the window query twice, because `d` was not cached before the monthly table read it. It also computed two extra measures (`adv_20d`, `sigma_20d`).
- **E2 ran on `local[n]`,** not on the standalone cluster (workers × cores) that D-003 specifies, and with 2 measured runs instead of 3.
- **No memory, swap or power state was recorded,** so the superlinear pandas step (25% to 50%) could not be explained.

The tables and figures here are rebuilt from `results.jsonl` with `python -m lf.bench.analyse --results reports/benchmarks/archive_2005_2025_v1/results.jsonl --out reports/benchmarks/archive_2005_2025_v1`.
