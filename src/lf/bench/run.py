"""Benchmark driver: every configuration in configs/experiments.yaml, each in its own worker
process; results appended to reports/benchmarks/results.jsonl (one line per run).

    python -m lf.bench.run [--only E1,E4] [--allow-battery]

E2 and E3 run on the standalone cluster (scripts/cluster.sh), started once per shape
(workers x cores per worker) with the same total memory, and stopped afterwards (D-039). Runs on
battery are refused unless --allow-battery: power saving slowed earlier runs 1.6-3x (D-036).
If the power goes to battery during a run, the driver stops after that configuration (exit 3).

--resume keeps every configuration that already finished on AC power, moves the records of
unfinished ones (interrupted, failed or partly on battery) to data/meta/bench_discarded.jsonl,
and runs only what is left.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, datetime

from lf.bench.prepare import BENCH, subset_dir
from lf.bench.workloads import power_state
from lf.config import load_yaml, paths, repo_root

RESULTS = paths()["reports"] / "benchmarks" / "results.jsonl"
DISCARDED = paths()["meta"] / "bench_discarded.jsonl"
# config keys that describe the input copy rather than the experiment: they may differ when a
# copy is prepared again, so they are left out when matching a configuration on --resume
COPY_KEYS = ("path", "size_mb")
CLUSTER = repo_root() / "scripts" / "cluster.sh"


def shape(cfg: dict, workers: int, cores_per_worker: int) -> dict:
    """Cluster keys of a configuration: total memory split evenly across the workers."""
    return {"mode": "cluster", "workers": workers, "cores_per_worker": cores_per_worker,
            "cores": workers * cores_per_worker,
            "worker_mem_mb": cfg["cluster"]["total_memory_mb"] // workers}  # fmt: skip


def configs(cfg: dict, meta: dict) -> list[dict]:
    reps = cfg["reps"]
    span = {"start": str(cfg["start"]), "end": str(cfg["end"])}
    out = []
    subsets = meta.get("subsets", {})
    for f in cfg["e1"]["fractions"] if subsets else []:
        sub = subsets[str(f)]
        for eng in cfg["e1"]["engines"]:
            out.append({"exp": "E1", "workload": "features", "engine": eng, "fraction": f,
                        "rows": sub["rows"], "path": str(subset_dir(f)),
                        "cores": cfg["e1"]["cores"], **span, **reps})  # fmt: skip
    stress = json.loads((paths()["reports"] / "plans" / "stress_run.json").read_text())
    mc_rows = stress["mc_P10"]["input_rows"]  # (security, month-end) rows of the Phase 9 run
    for P in cfg["mc"]["P"]:
        out.append({"exp": "E1", "workload": "mc", "engine": "spark", "P": P,
                    "input_rows": mc_rows, "cores": cfg["mc"]["cores"], **reps})  # fmt: skip

    # E2 and E3, grouped by cluster shape so the cluster starts once per shape
    e2, e3 = cfg["e2"], cfg["e3"]
    for workers, cpw in cfg["cluster"]["shapes"]:
        sh = shape(cfg, workers, cpw)
        base = {"engine": "spark", **sh, **reps}
        for wl in e2["workloads"]:
            if wl == "features" and subsets:
                f2 = e2["fraction"]
                out.append({"exp": "E2", "workload": "features", **base, "fraction": f2,
                            "rows": subsets[str(f2)]["rows"], "path": str(subset_dir(f2)),
                            **span})  # fmt: skip
            elif wl == "mc":
                out.append({"exp": "E2", "workload": "mc", **base, "P": e2["P"],
                            "input_rows": mc_rows})  # fmt: skip
            elif wl == "intraday":
                out.append({"exp": "E2", "workload": "intraday", **base})
        P3 = e3["P_per_core"] * sh["cores"]
        out.append({"exp": "E3", "workload": "mc", **base, "P": P3, "input_rows": mc_rows})

    for fmt in cfg["e4"]["formats"] if "e4" in meta else []:
        e4 = meta["e4"][fmt]
        out.append({"exp": "E4", "workload": "e4", "engine": "spark", "fmt": fmt,
                    "path": e4["path"], "size_mb": e4["mb"], "year": cfg["e4"]["year"],
                    "cores": cfg["e4"]["cores"], **reps})  # fmt: skip
    e5 = cfg["e5"]
    for layout in e5["layouts"] if "e5" in meta else []:
        for n in e5["shuffle_partitions"]:
            out.append({"exp": "E5", "workload": "e5", "engine": "spark", "layout": layout,
                        "shuffle_partitions": n, "path": meta["e5"][layout]["path"],
                        "size_mb": meta["e5"][layout]["mb"], "buckets": e5["buckets"],
                        "cores": e5["cores"],
                        "conf": {**e5["conf"], "spark.sql.shuffle.partitions": n},
                        **reps})  # fmt: skip
    for cache in cfg["e6"]["cache"]:
        out.append({"exp": "E6", "workload": "score", "engine": "spark", "cache": cache,
                    "repeat": cfg["e6"]["repeat"], "cores": cfg["e6"]["cores"],
                    **reps})  # fmt: skip
    for strategy in cfg["e7"]["strategies"]:
        out.append({"exp": "E7", "workload": "grid", "engine": "spark", "strategy": strategy,
                    "buckets": cfg["e7"]["buckets"], "cores": cfg["e7"]["cores"],
                    **reps})  # fmt: skip
    for aqe in cfg["e8"]["aqe"]:
        out.append({"exp": "E8", "workload": "intraday", "engine": "spark", "aqe": aqe,
                    "cores": cfg["e8"]["cores"], "conf": {"spark.sql.adaptive.enabled": aqe},
                    **reps})  # fmt: skip
    return out


def config_key(c: dict) -> str:
    return json.dumps({k: v for k, v in c.items() if k not in COPY_KEYS}, sort_keys=True)


def finished(records: list[dict]) -> tuple[set[str], list[dict]]:
    """Split earlier result lines into configurations that are done (no failure, every run on
    AC power, at least the configured warm-up and measured runs) and the lines of the rest."""
    by: dict[str, list[dict]] = {}
    for r in records:
        by.setdefault(config_key(r["config"]), []).append(r)
    done = set()
    for key, rs in by.items():
        c = rs[0]["config"]
        ok = not any(r.get("failed") for r in rs) and all(r.get("power") == "ac" for r in rs)
        warm = sum(bool(r.get("warmup")) for r in rs)
        measured = sum(not r.get("warmup") for r in rs)
        if ok and warm >= c.get("warmup", 1) and measured >= c.get("measured", 3):
            done.add(key)
    rest = [r for r in records if config_key(r["config"]) not in done]
    return done, rest


def resume_state() -> set[str]:
    """Keep the finished configurations in RESULTS, move the other lines to DISCARDED."""
    if not RESULTS.exists():
        return set()
    records = [json.loads(x) for x in RESULTS.read_text().splitlines() if x.strip()]
    done, rest = finished(records)
    if rest:
        with DISCARDED.open("a") as fh:
            fh.writelines(json.dumps(r) + "\n" for r in rest)
        keep = [r for r in records if config_key(r["config"]) in done]
        RESULTS.write_text("".join(json.dumps(r) + "\n" for r in keep))
    print(f"resume: {len(done)} configurations done, {len(rest)} lines set aside", flush=True)
    return done


def git_hash() -> str:
    """HEAD, with -dirty if tracked files differ from it. The results file itself is left out:
    it is committed, and the runs append to it."""
    r = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                       cwd=repo_root())  # fmt: skip
    own = RESULTS.relative_to(repo_root()).as_posix()
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no", "--", ".",
                            f":(exclude){own}"], capture_output=True, text=True,
                           cwd=repo_root()).stdout.strip()  # fmt: skip
    return r.stdout.strip() + ("-dirty" if dirty else "")


def cluster(action: str, c: dict | None = None) -> str:
    """Start (action 'up', for configuration c's shape) or stop the standalone cluster."""
    args = [str(CLUSTER), action]
    if action == "up":
        args += [str(c["workers"]), str(c["cores_per_worker"]), f"{c['worker_mem_mb']}m"]
    p = subprocess.run(args, capture_output=True, text=True, cwd=repo_root())
    return (p.stdout + p.stderr).strip()


def shape_key(c: dict) -> tuple | None:
    return (c["workers"], c["cores_per_worker"]) if c.get("mode") == "cluster" else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lf.bench.run")
    parser.add_argument("--only", default="", help="comma list of experiment ids, e.g. E1,E4")
    parser.add_argument("--resume", action="store_true",
                        help="skip configurations already finished on AC power")  # fmt: skip
    parser.add_argument(
        "--allow-battery",
        action="store_true",
        help="run even when the machine is on battery (results not comparable)",
    )
    args = parser.parse_args(argv)
    if power_state() == "battery" and not args.allow_battery:
        print("on battery: plug in, or pass --allow-battery (D-036, D-039)", file=sys.stderr)
        return 2
    only = {x.strip() for x in args.only.split(",") if x.strip()}
    cfg = load_yaml("experiments.yaml")
    meta = json.loads((BENCH / "meta.json").read_text())
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    host = {"nproc": os.cpu_count(), "git": git_hash()}
    done = resume_state() if args.resume else set()
    todo = [c for c in configs(cfg, meta)
            if (not only or c["exp"] in only) and config_key(c) not in done]  # fmt: skip
    running = None  # shape of the cluster that is up
    try:
        for k, c in enumerate(todo, 1):
            if power_state() == "battery" and not args.allow_battery:
                print("power went to battery: stopping; rerun with --resume on AC", flush=True)
                return 3
            want = shape_key(c)
            if want != running:
                if running:
                    print(cluster("down"), flush=True)
                if want:
                    print(f"cluster up {want}: {cluster('up', c)}", flush=True)
                running = want
            cmd = [sys.executable, "-m", "lf.bench.worker", json.dumps(c)]
            cpus = cfg["cluster"]["driver_cpus"] if want else c.get("cpus")
            if cpus:
                cmd = ["taskset", "-c", cpus, *cmd]
            started = datetime.now(UTC).isoformat(timespec="seconds")
            p = subprocess.run(cmd, capture_output=True, text=True, cwd=repo_root())
            runs = [json.loads(ln[7:]) for ln in p.stdout.splitlines() if ln.startswith("RESULT ")]
            with RESULTS.open("a") as fh:
                if p.returncode != 0 or not runs:
                    fh.write(json.dumps({"config": c, **host, "started": started, "failed": True,
                                         "stderr_tail": p.stderr[-2000:]}) + "\n")  # fmt: skip
                for r in runs:
                    fh.write(json.dumps({"config": c, **host, "started": started, **r}) + "\n")
            med = sorted(r["seconds"] for r in runs if not r["warmup"])
            keys = ("exp", "workload", "engine", "fraction", "P", "cores", "fmt", "layout",
                    "shuffle_partitions", "cache", "strategy", "aqe")  # fmt: skip
            label = {k2: c[k2] for k2 in keys if k2 in c}
            print(f"[{k}/{len(todo)}] {label} -> {med} rc={p.returncode}", flush=True)
            if any(r.get("power") == "battery" for r in runs) and not args.allow_battery:
                print("a run was on battery: stopping; rerun with --resume on AC", flush=True)
                return 3
    finally:
        if running:
            print(cluster("down"), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
