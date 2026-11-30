"""Benchmark workloads, one function per (workload, engine), and Spark stage metrics."""

from __future__ import annotations

import time
from datetime import date

import pandas as pd
import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lf.config import load_yaml, paths, repo_root
from lf.features import daily
from lf.stress import montecarlo

STAGE_SUMS = ["executorRunTime", "inputBytes", "shuffleReadBytes", "shuffleWriteBytes",
              "memoryBytesSpilled", "diskBytesSpilled"]  # fmt: skip


def stage_totals(stages: list[dict], after_id: int) -> dict:
    """Sums over stages with stageId > after_id, plus the largest peakExecutionMemory."""
    new = [s for s in stages if s.get("stageId", -1) > after_id]
    out = {k: int(sum(s.get(k, 0) or 0 for s in new)) for k in STAGE_SUMS}
    out["peakExecutionMemory"] = int(max((s.get("peakExecutionMemory", 0) or 0 for s in new),
                                         default=0))  # fmt: skip
    out["stages"] = len(new)
    return out


def spark_stages(spark: SparkSession) -> list[dict]:
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
    return requests.get(url, timeout=30).json()


def spark_features(spark: SparkSession, path: str) -> None:
    rows = spark.read.parquet(path).select(*daily.INPUT_COLUMNS)
    d = daily.features(spark, rows, rows)
    d.write.format("noop").mode("overwrite").save()
    daily.monthly(d).write.format("noop").mode("overwrite").save()


def spark_mc(spark: SparkSession, P: int) -> None:
    cfg = load_yaml("scenarios.yaml")
    u = cfg["montecarlo"]["universe"]
    ids = pd.read_csv(repo_root() / "configs" / "mc_universe.csv")["security_id"].tolist()
    feats = spark.read.parquet(str(paths()["gold"] / "features_daily"))
    rows = montecarlo.inputs(feats, ids, u["start"], u["end"])
    out = rows.mapInPandas(montecarlo.make_mapper(cfg, cfg["calibrated"], P), montecarlo.OUT_SCHEMA)
    out.write.format("noop").mode("overwrite").save()


def spark_e4(spark: SparkSession, fmt: str, path: str, year: int) -> None:
    """Load, keep one year, aggregate per series. Only the partitioned layout can prune:
    the other two filter on year(date), which the reader cannot push down."""
    if fmt == "csv":
        schema = spark.read.parquet(str(paths()["silver"] / "daily")).drop("year").schema
        df = spark.read.csv(path, header=True, schema=schema).where(F.year("date") == year)
    elif fmt == "parquet":
        df = spark.read.parquet(path).where(F.year("date") == year)
    else:
        df = spark.read.parquet(path).where(F.col("year") == year)
    df.groupBy("series").agg(F.count("*"), F.avg("close"), F.sum("traded_value")).collect()


def single_node(engine: str, path: str, start, end) -> int:
    """Daily features + monthly Amihud with a Phase 4 engine; returns daily rows."""
    from lf.baseline import features_duckdb, features_pandas, features_polars

    mod = {"pandas": features_pandas, "polars": features_polars, "duckdb": features_duckdb}[engine]
    start, end = (date.fromisoformat(x) if isinstance(x, str) else x for x in (start, end))
    d, _ = mod.run(path, start, end)
    return len(d)


def timed(fn) -> float:
    t = time.perf_counter()
    fn()
    return time.perf_counter() - t
