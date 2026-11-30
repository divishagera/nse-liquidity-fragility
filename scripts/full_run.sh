#!/usr/bin/env bash
# Finish the full 2005-2025 run unattended (DECISIONS D-035, D-036):
# wait for the 2005-2015 backfill -> coverage gate -> make all -> tests + commit -> benchmarks
# (in two parts, for disk) -> delete and regenerate every figure with `make figures`.
# Stops at the first failure; progress in data/meta/logs/full_run.log.
set -euo pipefail
cd "$(dirname "$0")/.."

LOG=data/meta/logs/full_run.log
MEM=data/meta/logs/full_run.mem
step() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }

(while true; do echo "$(date +%T) $(free -m | awk 'NR==2{print $7}')"; sleep 30; done) >"$MEM" &
SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null || true' EXIT

PID=$(cat data/meta/logs/ingest_2005_2015.pid)
step "waiting for the download (pid $PID)"
while kill -0 "$PID" 2>/dev/null; do sleep 60; done

step "coverage 2005-2025"
uv run python -m lf.ingest coverage --start 2005-01-01 --end 2025-12-31 >>"$LOG" 2>&1
if ! grep -q 'gate ≥ 99%: PASS' reports/ingest/coverage.md; then
    step "STOP: bhavcopy coverage gate failed, see reports/ingest/coverage.md"
    exit 1
fi

step "make all (2005-2025)"
make all START=2005-01-01 END=2025-12-31 >>"$LOG" 2>&1

step "tests, then commit the rebuild outputs (so benchmarks record a clean git hash)"
make test >>"$LOG" 2>&1
make lint >>"$LOG" 2>&1
git add -A
git commit -q -m "full-run: 2005-2025 rebuild outputs (automated, scripts/full_run.sh)

Coverage, Silver QA, regimes, features, intraday, score, stress calibration,
scenario grid, Monte Carlo, validation and the streaming demo for 2005-2025.

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01TmoWtmMbNfU6v1cTA1XJ35" || step "nothing to commit"

step "benchmarks: archive the 2016-2025 results"
ARCH=reports/benchmarks/archive_2016_2025
mkdir -p "$ARCH"
for f in results.jsonl summary.md e1_runtime_vs_size.png e2_speedup.png; do
    [[ -e "reports/benchmarks/$f" ]] && mv "reports/benchmarks/$f" "$ARCH/$f"
done
rm -f data/bench/meta.json

step "benchmarks part 1: subsets, E1/E9 and E2"
uv run python -m lf.bench.prepare --only subsets >>"$LOG" 2>&1
uv run python -m lf.bench.run --only E1,E2 >>"$LOG" 2>&1
rm -rf data/bench/subsets

step "benchmarks part 2: E4"
uv run python -m lf.bench.prepare --only e4 >>"$LOG" 2>&1
uv run python -m lf.bench.run --only E4 >>"$LOG" 2>&1
uv run python -m lf.bench.prepare --cleanup >>"$LOG" 2>&1

step "figures: delete, then regenerate with make figures"
rm -rf reports/figures reports/benchmarks/*.png
make figures >>"$LOG" 2>&1
ls -l reports/figures reports/benchmarks/*.png >>"$LOG" 2>&1
step "DONE"
