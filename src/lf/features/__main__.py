"""Phase 5 CLI: daily features in Spark, Silver -> Gold.

    python -m lf.features build --sample                    # 2024-05-01 to 2024-08-31
    python -m lf.features build --start 2016-01-01 --end 2025-12-31

Writes gold/features_daily (by year), features_monthly, market_illiq, illiq_deltas and
liquidity_beta; the physical plan to reports/plans/features_daily.txt and the runtime and
per-stage summary (Spark REST API) to reports/plans/features_daily_run.json.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import time
from datetime import date

import requests
from pyspark.sql import functions as F

from lf.config import paths
from lf.features import daily, liquidity_beta
from lf.spark import get_spark

FULL_RANGE = (date(2016, 1, 1), date(2025, 12, 31))  # D-026
SAMPLE_RANGE = (date(2024, 5, 1), date(2024, 8, 31))


def stage_summary(spark) -> dict:
    """Stage count, total executor run time and the five slowest stages, from the REST API."""
    sc = spark.sparkContext
    if not sc.uiWebUrl:
        return {"note": "Spark UI disabled"}
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
    stages = requests.get(url, timeout=30).json()
    keep = ["stageId", "name", "numTasks", "executorRunTime", "shuffleReadBytes",
            "shuffleWriteBytes", "memoryBytesSpilled", "diskBytesSpilled"]  # fmt: skip
    slow = sorted(stages, key=lambda s: s.get("executorRunTime", 0), reverse=True)[:5]
    return {
        "stages": len(stages),
        "executor_run_time_s": round(sum(s.get("executorRunTime", 0) for s in stages) / 1000, 1),
        "shuffle_write_mb": round(sum(s.get("shuffleWriteBytes", 0) for s in stages) / 2**20, 1),
        "spill_mb": round(sum(s.get("diskBytesSpilled", 0) for s in stages) / 2**20, 1),
        "slowest": [{k: s.get(k) for k in keep} for s in slow],
    }


def build(start: date, end: date, mode: str = "local") -> dict:
    p = paths()
    silver, gold = p["silver"] / "daily", p["gold"]
    plans = p["reports"] / "plans"
    plans.mkdir(parents=True, exist_ok=True)
    spark = get_spark(mode, app="lf-features")
    timings: dict[str, float] = {}

    def timed(name, fn):
        t = time.perf_counter()
        out = fn()
        timings[name] = round(time.perf_counter() - t, 1)
        print(f"{name}: {timings[name]} s", flush=True)
        return out

    rows = (
        spark.read.parquet(str(silver))
        .where(F.col("date").between(start, end))
        .select(*daily.INPUT_COLUMNS)
    )
    feats = daily.zscores(daily.with_eligibility(daily.features(spark, rows, rows)))
    feats = feats.withColumn("year", F.year("date"))
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        feats.explain("formatted")
    (plans / "features_daily.txt").write_text(buf.getvalue())

    timed("features_daily", lambda: feats.write.mode("overwrite").partitionBy("year")
          .parquet(str(gold / "features_daily")))  # fmt: skip
    fd = spark.read.parquet(str(gold / "features_daily"))
    timed("features_monthly", lambda: daily.monthly(fd).write.mode("overwrite")
          .parquet(str(gold / "features_monthly")))  # fmt: skip
    timed("market_illiq", lambda: liquidity_beta.market_illiq(fd).write.mode("overwrite")
          .parquet(str(gold / "market_illiq")))  # fmt: skip
    market = spark.read.parquet(str(gold / "market_illiq"))
    timed("illiq_deltas", lambda: liquidity_beta.deltas(fd, market).write.mode("overwrite")
          .parquet(str(gold / "illiq_deltas")))  # fmt: skip
    d = spark.read.parquet(str(gold / "illiq_deltas"))
    timed("liquidity_beta", lambda: liquidity_beta.rolling_beta(d).write.mode("overwrite")
          .parquet(str(gold / "liquidity_beta")))  # fmt: skip

    run = {
        "range": [str(start), str(end)],
        "master": spark.sparkContext.master,
        "timings_s": timings,
        "total_s": round(sum(timings.values()), 1),
        "rows_features_daily": fd.count(),
        "spark": stage_summary(spark),
    }
    name = "features_daily_run.json" if mode == "local" else f"features_daily_run_{mode}.json"
    (plans / name).write_text(json.dumps(run, indent=2) + "\n")
    return run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lf.features", description=__doc__.split("\n")[0]
    )
    parser.add_argument("command", choices=["build"])
    parser.add_argument("--start", type=date.fromisoformat, default=FULL_RANGE[0])
    parser.add_argument("--end", type=date.fromisoformat, default=FULL_RANGE[1])
    parser.add_argument("--sample", action="store_true", help="May-Aug 2024")
    parser.add_argument("--mode", choices=["local", "cluster"], default="local")
    args = parser.parse_args(argv)
    start, end = SAMPLE_RANGE if args.sample else (args.start, args.end)
    run = build(start, end, args.mode)
    print(json.dumps({k: run[k] for k in ("range", "total_s", "rows_features_daily")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
