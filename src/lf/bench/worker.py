"""One benchmark configuration in a fresh process: warm-up + measured runs, one JSON per run.

python -m lf.bench.worker '{"exp": "E1", "workload": "features", "engine": "spark", ...}'

Every record carries the run time, the host state (power, swap in/out during the run, peak RSS
of this process) and, for Spark, the session start-up time (measured once, before the runs)
and stage metrics from the REST API (D-039).
"""

from __future__ import annotations

import json
import sys
import time

from lf.bench import workloads as w


def spark_conf(cfg: dict) -> dict:
    """Spark settings for a configuration: local[cores], or the standalone cluster with one
    executor per worker sized by the shape; plus any per-run `conf` (E5, E8)."""
    if cfg.get("mode") == "cluster":
        conf = {"spark.executor.cores": cfg["cores_per_worker"],
                "spark.executor.memory": f"{cfg['worker_mem_mb']}m",
                "spark.cores.max": cfg["cores"]}  # fmt: skip
    else:
        conf = {"spark.master": f"local[{cfg['cores']}]"}
    if cfg.get("layout") == "year_bucket":
        conf |= w.WAREHOUSE
    return {**conf, **cfg.get("conf", {})}


def run_workload(cfg: dict, spark) -> None:
    wl, eng = cfg["workload"], cfg["engine"]
    if wl == "features" and eng != "spark":
        w.single_node(eng, cfg["path"], cfg["start"], cfg["end"])
    elif wl == "features":
        w.spark_features(spark, cfg["path"])
    elif wl == "mc":
        w.spark_mc(spark, cfg["P"])
    elif wl == "intraday":
        w.spark_intraday(spark)
    elif wl == "e4":
        w.spark_e4(spark, cfg["fmt"], cfg["path"], cfg["year"])
    elif wl == "e5":
        w.spark_e5(spark, cfg["layout"], cfg["path"])
    elif wl == "score":
        w.spark_score(spark, cfg["cache"], cfg.get("repeat", 3))
    elif wl == "grid":
        w.spark_grid(spark, cfg["strategy"], cfg["buckets"])
    else:
        raise ValueError(f"unknown workload {wl!r}")


def main(argv: list[str] | None = None) -> int:
    cfg = json.loads((argv or sys.argv[1:])[0])
    reps = [True] * cfg.get("warmup", 1) + [False] * cfg.get("measured", 3)
    spark, startup = None, None
    if cfg["engine"] == "spark":
        from lf.spark import get_spark

        t = time.perf_counter()
        spark = get_spark(cfg.get("mode", "local"), app=f"bench-{cfg['exp']}",
                          conf_overrides=spark_conf(cfg))  # fmt: skip
        spark.range(1).count()  # executors up and first job done: the cold-start cost
        startup = round(time.perf_counter() - t, 3)
        if cfg.get("layout") == "year_bucket":
            w.register_bucketed(spark, cfg["path"], cfg["buckets"])

    for i, warm in enumerate(reps):
        before = max((s["stageId"] for s in w.spark_stages(spark)), default=-1) if spark else -1
        if spark:
            spark.catalog.clearCache()
        swap0 = w.swap_pages()
        secs = w.timed(lambda: run_workload(cfg, spark))
        rec = {"rep": i, "warmup": warm, "seconds": round(secs, 3),
               **w.swap_mb(swap0, w.swap_pages()), "peak_rss_mb": w.peak_rss_mb(),
               "power": w.power_state()}  # fmt: skip
        if spark:
            rec["startup_s"] = startup
            rec["jvm_peak_rss_mb"] = w.jvm_peak_rss_mb(spark)
            time.sleep(1.0)  # let the listener publish the finished stages to the REST API
            rec["spark"] = w.stage_totals(w.spark_stages(spark), before)
        print("RESULT " + json.dumps(rec), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
