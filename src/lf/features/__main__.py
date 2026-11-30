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
from lf.features import daily, intraday, liquidity_beta
from lf.spark import get_spark

FULL_RANGE = (date(2005, 1, 1), date(2025, 12, 31))  # full plan range (D-035 supersedes D-026)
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


def task_skew(spark) -> dict:
    """Task run-time spread of the stage with the most tasks (REST API task summary)."""
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
    stages = requests.get(base, timeout=30).json()
    big = max(stages, key=lambda s: s.get("numTasks", 0))
    q = requests.get(f"{base}/{big['stageId']}/{big['attemptId']}/taskSummary",
                     params={"quantiles": "0.5,0.95,1.0"}, timeout=30).json()  # fmt: skip
    med, p95, mx = q["executorRunTime"]
    return {"stage": big["stageId"], "name": big["name"][:60], "tasks": big["numTasks"],
            "median_ms": med, "p95_ms": p95, "max_ms": mx,
            "max_over_median": round(mx / med, 2) if med else None}  # fmt: skip


def build_intraday(mode: str = "local") -> dict:
    """gold/features_intraday and gold/kyle_lambda_monthly, the skew check, and the
    cross-stock comparison with the daily measures (reports/tables/intraday_summary.md)."""
    p = paths()
    gold = p["gold"]
    spark = get_spark(mode, app="lf-intraday")
    bars = spark.read.parquet(str(p["silver"] / "intraday_1m")).where(F.col("segment") == "NSE")
    t0 = time.perf_counter()
    intraday.daily_measures(bars).write.mode("overwrite").partitionBy("year").parquet(
        str(gold / "features_intraday"))  # fmt: skip
    t1 = time.perf_counter()
    skew = task_skew(spark)
    intraday.kyle_lambda(intraday.five_minute_returns(bars)).write.mode("overwrite").parquet(
        str(gold / "kyle_lambda_monthly"))  # fmt: skip
    t2 = time.perf_counter()
    corr = compare_daily(spark)
    out = {"seconds_daily_measures": round(t1 - t0, 1), "seconds_kyle_lambda": round(t2 - t1, 1),
           "skew": skew, **corr}  # fmt: skip
    (p["reports"] / "tables" / "intraday_summary.md").write_text(intraday_md(out))
    return out


def compare_daily(spark) -> dict:
    """Cross-stock Spearman (2019-2020 means) between intraday and daily liquidity measures."""
    import pandas as pd
    from scipy import stats

    gold = paths()["gold"]
    lo, hi = date(2019, 1, 1), date(2020, 12, 31)

    def means(table: str, when: str, **aggs) -> pd.DataFrame:
        df = spark.read.parquet(str(gold / table)).where(F.col(when).between(lo, hi))
        return (
            df.groupBy("security_id")
            .agg(*[F.avg(c).alias(n) for n, c in aggs.items()], F.count("*").alias(f"n_{table}"))
            .toPandas()
        )

    i = means("features_intraday", "date", rv="rv", zero_volume_share="zero_volume_share")
    i = i.rename(columns={"n_features_intraday": "days"})
    k = means("kyle_lambda_monthly", "month", kyle_lambda="kyle_lambda")
    d = means("features_daily", "date", amihud="illiq", sigma="sigma_20d", cs="cs_spread",
              traded_value="traded_value")  # fmt: skip
    m = i.merge(k, on="security_id").merge(d, on="security_id")
    pairs = [("kyle_lambda", "amihud"), ("kyle_lambda", "cs"), ("rv", "sigma"),
             ("zero_volume_share", "amihud"), ("zero_volume_share", "traded_value")]  # fmt: skip
    rows = []
    for a, b in pairs:
        r = stats.spearmanr(m[a], m[b], nan_policy="omit")
        rows.append({"intraday": a, "daily": b, "spearman": round(float(r.statistic), 3),
                     "p": float(r.pvalue), "n": int(m[[a, b]].dropna().shape[0])})  # fmt: skip
    return {"stocks_compared": len(m), "correlations": pd.DataFrame(rows).to_dict("records"),
            "median_days_per_stock": float(i["days"].median())}  # fmt: skip


def intraday_md(o: dict) -> str:
    import pandas as pd

    from lf.silver.quality import _md as md_table

    s = o["skew"]
    lines = ["# Intraday features (Phase 6)", "",
             "Generated by `python -m lf.features intraday` (D-033) from silver/intraday_1m "
             "(Kaggle 1-minute bars, 150 stocks, 2017-01-02 to 2021-01-01).", "",
             f"Runtime: daily measures {o['seconds_daily_measures']} s, Kyle's lambda "
             f"{o['seconds_kyle_lambda']} s.", "",
             "## Task skew (largest stage)", "",
             f"Stage {s['stage']} ({s['tasks']} tasks): median {s['median_ms']} ms, p95 "
             f"{s['p95_ms']} ms, max {s['max_ms']} ms, max/median {s['max_over_median']}.", "",
             f"## Intraday vs daily measures (Spearman across {o['stocks_compared']} stocks, "
             "2019-2020 means)", "", md_table(pd.DataFrame(o["correlations"])), ""]  # fmt: skip
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lf.features", description=__doc__.split("\n")[0]
    )
    parser.add_argument("command", choices=["build", "intraday"])
    parser.add_argument("--start", type=date.fromisoformat, default=FULL_RANGE[0])
    parser.add_argument("--end", type=date.fromisoformat, default=FULL_RANGE[1])
    parser.add_argument("--sample", action="store_true", help="May-Aug 2024")
    parser.add_argument("--mode", choices=["local", "cluster"], default="local")
    args = parser.parse_args(argv)
    if args.command == "intraday":
        print(json.dumps(build_intraday(args.mode), default=str))
        return 0
    start, end = SAMPLE_RANGE if args.sample else (args.start, args.end)
    run = build(start, end, args.mode)
    print(json.dumps({k: run[k] for k in ("range", "total_s", "rows_features_daily")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
