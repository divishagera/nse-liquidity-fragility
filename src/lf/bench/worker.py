"""One benchmark configuration in a fresh process: warm-up + measured runs, one JSON per run.

python -m lf.bench.worker '{"exp": "E1", "workload": "features", "engine": "spark", ...}'
"""

from __future__ import annotations

import json
import sys
import time

from lf.bench import workloads as w


def main(argv: list[str] | None = None) -> int:
    cfg = json.loads((argv or sys.argv[1:])[0])
    reps = [True] * cfg.get("warmup", 1) + [False] * cfg.get("measured", 3)
    spark = None
    if cfg["engine"] == "spark":
        from lf.spark import get_spark

        spark = get_spark("local", app=f"bench-{cfg['exp']}",
                          conf_overrides={"spark.master": f"local[{cfg['cores']}]"})  # fmt: skip

    def run():
        wl, eng = cfg["workload"], cfg["engine"]
        if wl == "features" and eng == "spark":
            return w.spark_features(spark, cfg["path"])
        if wl == "features":
            return w.single_node(eng, cfg["path"], cfg["start"], cfg["end"])
        if wl == "mc":
            return w.spark_mc(spark, cfg["P"])
        return w.spark_e4(spark, cfg["fmt"], cfg["path"], cfg["year"])

    for i, warm in enumerate(reps):
        before = max((s["stageId"] for s in w.spark_stages(spark)), default=-1) if spark else -1
        if spark:
            spark.catalog.clearCache()
        secs = w.timed(run)
        rec = {"rep": i, "warmup": warm, "seconds": round(secs, 3)}
        if spark:
            time.sleep(1.0)  # let the listener publish the finished stages to the REST API
            rec["spark"] = w.stage_totals(w.spark_stages(spark), before)
        print("RESULT " + json.dumps(rec), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
