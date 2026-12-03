#!/usr/bin/env bash
# Spark standalone cluster without containers (Phase 0b; DECISIONS D-032).
# pip PySpark ships bin/spark-class but no sbin/, so the master and workers are started directly.
#   scripts/cluster.sh up [N=2] [CORES=2] [MEM=2g]   # worker i pinned to E-cores 8+i*CORES.. (D-003)
#   scripts/cluster.sh down | status
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=data/meta/spark-cluster
MASTER=spark://127.0.0.1:7077
UI=http://127.0.0.1:8080/json/
mkdir -p "$RUN"

py() { .venv/bin/python -c "$1"; }
export SPARK_HOME="$(py 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')"
export JAVA_HOME="$(py 'from lf.spark import find_java17; print(find_java17())')"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
CLASS="$SPARK_HOME/bin/spark-class"

status() {
    curl -fs "$UI" | .venv/bin/python -c '
import json, sys
d = json.load(sys.stdin)
alive = sum(w["state"] == "ALIVE" for w in d["workers"])
print("master %s: %d workers alive, %d cores, %d MB" % (d["status"], alive, d["cores"], d["memory"]))' \
        || { echo "no master at $UI"; return 1; }
}

up() {
    local n=${1:-2} cores=${2:-2} mem=${3:-2g}
    if ((n * cores > 8)); then
        echo "N x CORES must be <= 8 (workers are pinned to E-cores 8-15, D-003)" >&2
        exit 1
    fi
    nohup "$CLASS" org.apache.spark.deploy.master.Master \
        --host 127.0.0.1 --port 7077 --webui-port 8080 >"$RUN/master.log" 2>&1 &
    echo $! >"$RUN/master.pid"
    for _ in $(seq 30); do
        (exec 3<>/dev/tcp/127.0.0.1/7077) 2>/dev/null && break
        sleep 1
    done
    for i in $(seq 0 $((n - 1))); do
        local lo=$((8 + i * cores)) hi=$((8 + (i + 1) * cores - 1))
        mkdir -p "$RUN/work-$i"
        nohup taskset -c "$lo-$hi" "$CLASS" org.apache.spark.deploy.worker.Worker "$MASTER" \
            --cores "$cores" --memory "$mem" --webui-port $((8081 + i)) \
            --work-dir "$RUN/work-$i" >"$RUN/worker-$i.log" 2>&1 &
        echo $! >"$RUN/worker-$i.pid"
    done
    for _ in $(seq 30); do
        [[ "$(status 2>/dev/null)" == *" $n workers alive"* ]] && break
        sleep 1
    done
    status
}

down() {
    local pids=()
    for f in "$RUN"/worker-*.pid "$RUN"/master.pid; do
        [[ -e "$f" ]] || continue
        pids+=("$(cat "$f")")
        kill "${pids[-1]}" 2>/dev/null || true
        rm -f "$f"
    done
    # wait until every process has exited, so ports are free for the next `up` (bench, D-039)
    for _ in $(seq 30); do
        local alive=0
        for p in "${pids[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
        ((alive)) || break
        sleep 1
    done
    echo "cluster stopped"
}

case "${1:-status}" in
    up) shift; up "$@" ;;
    down) down ;;
    status) status ;;
    *) echo "usage: $0 up [N] [CORES] [MEM] | down | status" >&2; exit 1 ;;
esac
