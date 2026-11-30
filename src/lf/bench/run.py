"""Benchmark driver: every configuration in configs/experiments.yaml, each in its own worker
process; results appended to reports/benchmarks/results.jsonl (one line per run).

    python -m lf.bench.run [--only E1,E4]
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, datetime

from lf.bench.prepare import BENCH, subset_dir
from lf.config import load_yaml, paths, repo_root

RESULTS = paths()["reports"] / "benchmarks" / "results.jsonl"


def configs(cfg: dict, meta: dict) -> list[dict]:
    reps = cfg["reps"]
    span = {"start": str(cfg["start"]), "end": str(cfg["end"])}
    out = []
    for f in cfg["e1"]["fractions"] if "subsets" in meta else []:
        sub = meta["subsets"][str(f)]
        for eng in cfg["e1"]["engines"]:
            out.append({"exp": "E1", "workload": "features", "engine": eng, "fraction": f,
                        "rows": sub["rows"], "path": str(subset_dir(f)),
                        "cores": cfg["e1"]["cores"],
                        **span, **reps})  # fmt: skip
    stress = json.loads((paths()["reports"] / "plans" / "stress_run.json").read_text())
    mc_rows = stress["mc_P10"]["input_rows"]  # (security, month-end) rows of the Phase 9 run
    for P in cfg["mc"]["P"]:
        out.append({"exp": "E1", "workload": "mc", "engine": "spark", "P": P,
                    "input_rows": mc_rows, "cores": cfg["mc"]["cores"], **reps})  # fmt: skip
    e2 = cfg["e2"]
    f2 = e2["fraction"]
    for n in e2["cores"]:
        base = {"exp": "E2", "engine": "spark", "cores": n, "cpus": e2["cpus"],
                "warmup": reps["warmup"], "measured": e2["measured"]}  # fmt: skip
        if "subsets" in meta:
            out.append({**base, "workload": "features", "fraction": f2,
                        "rows": meta["subsets"][str(f2)]["rows"], "path": str(subset_dir(f2)),
                        **span})  # fmt: skip
        out.append({**base, "workload": "mc", "P": e2["P"], "input_rows": mc_rows})
    for fmt in cfg["e4"]["formats"] if "e4" in meta else []:
        e4 = meta["e4"][fmt]
        out.append({"exp": "E4", "workload": "e4", "engine": "spark", "fmt": fmt,
                    "path": e4["path"], "size_mb": e4["mb"], "year": cfg["e4"]["year"],
                    "cores": cfg["e4"]["cores"], **reps})  # fmt: skip
    return out


def git_hash() -> str:
    r = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                       cwd=repo_root())  # fmt: skip
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"],
                           capture_output=True, text=True,
                           cwd=repo_root()).stdout.strip()  # fmt: skip
    return r.stdout.strip() + ("-dirty" if dirty else "")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lf.bench.run")
    parser.add_argument("--only", default="", help="comma list of experiment ids, e.g. E1,E4")
    args = parser.parse_args(argv)
    only = {x.strip() for x in args.only.split(",") if x.strip()}
    cfg = load_yaml("experiments.yaml")
    meta = json.loads((BENCH / "meta.json").read_text())
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    host = {"nproc": os.cpu_count(), "git": git_hash()}
    todo = [c for c in configs(cfg, meta) if not only or c["exp"] in only]
    for k, c in enumerate(todo, 1):
        cmd = [sys.executable, "-m", "lf.bench.worker", json.dumps(c)]
        if c.get("cpus"):
            cmd = ["taskset", "-c", c["cpus"], *cmd]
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
        label = {k2: c[k2] for k2 in ("exp", "workload", "engine", "fraction", "P", "cores", "fmt")
                 if k2 in c}  # fmt: skip
        print(f"[{k}/{len(todo)}] {label} -> {med} rc={p.returncode}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
