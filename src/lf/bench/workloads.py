"""Benchmark workloads, one function per (workload, engine), Spark stage metrics and host
measurements (memory, swap, power) for every run (PLAN Phase 11; D-031, D-039)."""

from __future__ import annotations

import resource
import time
from datetime import date
from pathlib import Path

import pandas as pd
import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lf.config import load_yaml, paths, repo_root
from lf.features import daily, intraday, spec
from lf.score import build as score_build
from lf.stress import grid, montecarlo

STAGE_SUMS = ["executorRunTime", "inputBytes", "shuffleReadBytes", "shuffleWriteBytes",
              "memoryBytesSpilled", "diskBytesSpilled"]  # fmt: skip
BUCKETED_TABLE = "lf_e5_bucketed"
# catalog directory for the E5 table, outside the repo root (the table itself is external)
WAREHOUSE = {"spark.sql.warehouse.dir": str(repo_root() / "data" / "bench" / "warehouse")}
PAGE_MB = 4096 / 2**20  # /proc/vmstat counts swap in 4 KiB pages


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


# ------------------------------------------------------------------ host measurements


def swap_pages(vmstat: Path = Path("/proc/vmstat")) -> dict:
    """System-wide pages swapped in and out since boot ({} where /proc/vmstat is missing)."""
    try:
        lines = vmstat.read_text().splitlines()
    except OSError:
        return {}
    kv = dict(ln.split() for ln in lines if ln.startswith(("pswpin ", "pswpout ")))
    return {k: int(v) for k, v in kv.items()}


def swap_mb(before: dict, after: dict) -> dict:
    """MB swapped in and out between two swap_pages() readings."""
    return {f"swap_{d}_mb": round((after.get(f"pswp{d}", 0) - before.get(f"pswp{d}", 0))
                                  * PAGE_MB, 1)
            for d in ("in", "out")}  # fmt: skip


def peak_rss_mb() -> float:
    """Peak resident memory of this Python process so far (Linux reports KiB). For Spark this
    is the Python driver only: see jvm_peak_rss_mb."""
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def vm_hwm_mb(status: str) -> float | None:
    """Peak resident memory (VmHWM, KiB) from a /proc/<pid>/status text, in MB."""
    for line in status.splitlines():
        if line.startswith("VmHWM:"):
            return round(int(line.split()[1]) / 1024, 1)
    return None


def jvm_peak_rss_mb(spark: SparkSession) -> float | None:
    """Peak resident memory of the Spark driver JVM so far. In local mode it also runs the
    executors; on the cluster the executors are separate worker processes (not counted)."""
    try:
        pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
        return vm_hwm_mb(Path(f"/proc/{pid}/status").read_text())
    except (OSError, AttributeError):
        return None


def power_state(root: Path = Path("/sys/class/power_supply")) -> str:
    """'ac' if any mains adapter is online, 'battery' if there is a battery but no adapter
    online, 'unknown' otherwise."""
    supplies = [p for p in root.glob("*") if (p / "type").exists()]
    mains = [p for p in supplies if (p / "type").read_text().strip() == "Mains"]
    if any((p / "online").read_text().strip() == "1" for p in mains if (p / "online").exists()):
        return "ac"
    if any((p / "type").read_text().strip() == "Battery" for p in supplies):
        return "battery"
    return "unknown"


def timed(fn) -> float:
    t = time.perf_counter()
    fn()
    return time.perf_counter() - t


# ------------------------------------------------------------------ daily features (E1/E9, E2, E5)


def spark_features(spark: SparkSession, path: str | None = None, rows: DataFrame | None = None):
    """The same work as the single-node engines: the spec.DAILY_COLUMNS table and monthly
    Amihud, from one computation of the window query (persisted, then both written to noop).
    Selecting DAILY_COLUMNS lets Spark prune the adv_20d and sigma_20d windows (D-039)."""
    if rows is None:
        rows = spark.read.parquet(path)
    rows = rows.select(*daily.INPUT_COLUMNS)
    d = daily.features(spark, rows, rows).select(*spec.DAILY_COLUMNS).persist()
    try:
        d.write.format("noop").mode("overwrite").save()
        daily.monthly(d).write.format("noop").mode("overwrite").save()
    finally:
        d.unpersist()


def single_node(engine: str, path: str, start, end) -> int:
    """Daily features + monthly Amihud with a Phase 4 engine; returns daily rows."""
    from lf.baseline import features_duckdb, features_pandas, features_polars

    mod = {"pandas": features_pandas, "polars": features_polars, "duckdb": features_duckdb}[engine]
    start, end = (date.fromisoformat(x) if isinstance(x, str) else x for x in (start, end))
    d, _ = mod.run(path, start, end)
    return len(d)


def register_bucketed(spark: SparkSession, path: str, buckets: int) -> None:
    """Point the session's catalog at the E5 bucketed copy (written by lf.bench.prepare). Spark
    accepts bucketing only with an explicit schema, so it is read from the files first. Size
    statistics (NOSCAN: file sizes only) give the table the same size estimate as a path read;
    without them a partitioned catalog table counts as spark.sql.defaultSizeInBytes. The
    buckets feed the security_id windows without a shuffle because the features query
    broadcasts the trading calendar (D-041); before that, on the full panel, the calendar join
    was a sort-merge join on date that reshuffled the rows and the buckets went unused (D-039)."""
    schema = spark.read.parquet(path).schema
    cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in schema.fields)
    spark.sql(f"DROP TABLE IF EXISTS {BUCKETED_TABLE}")
    spark.sql(f"CREATE TABLE {BUCKETED_TABLE} ({cols}) USING parquet PARTITIONED BY (year) "
              f"CLUSTERED BY (security_id) INTO {buckets} BUCKETS LOCATION '{path}'")  # fmt: skip
    spark.sql(f"ALTER TABLE {BUCKETED_TABLE} RECOVER PARTITIONS")
    spark.sql(f"ANALYZE TABLE {BUCKETED_TABLE} COMPUTE STATISTICS NOSCAN")


def spark_e5(spark: SparkSession, layout: str, path: str) -> None:
    """E5: the E1 features workload on one storage layout (shuffle partitions set per run)."""
    if layout == "year_bucket":
        spark_features(spark, rows=spark.table(BUCKETED_TABLE))
    else:
        spark_features(spark, path)


# ------------------------------------------------------------------ Monte Carlo (E1, E2, E3)


def spark_mc(spark: SparkSession, P: int) -> None:
    cfg = load_yaml("scenarios.yaml")
    u = cfg["montecarlo"]["universe"]
    ids = pd.read_csv(repo_root() / "configs" / "mc_universe.csv")["security_id"].tolist()
    feats = spark.read.parquet(str(paths()["gold"] / "features_daily"))
    rows = montecarlo.inputs(feats, ids, u["start"], u["end"])
    out = rows.mapInPandas(montecarlo.make_mapper(cfg, cfg["calibrated"], P), montecarlo.OUT_SCHEMA)
    out.write.format("noop").mode("overwrite").save()


# ------------------------------------------------------------------ intraday aggregation (E2, E8)


def spark_intraday(spark: SparkSession) -> None:
    """Phase 6: per stock-day measures and monthly Kyle's lambda from silver/intraday_1m."""
    bars = spark.read.parquet(str(paths()["silver"] / "intraday_1m")).where(
        F.col("segment") == "NSE"
    )
    intraday.daily_measures(bars).write.format("noop").mode("overwrite").save()
    lam = intraday.kyle_lambda(intraday.five_minute_returns(bars))
    lam.write.format("noop").mode("overwrite").save()


# ------------------------------------------------------------------ file format (E4)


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


# ------------------------------------------------------------------ caching (E6)


def spark_score(spark: SparkSession, cache: bool, repeat: int = 3) -> None:
    """E6: Phase 8 scoring of every split, `repeat` times in one session (PLAN: "Phase 8 rerun
    x3"), with the features cached once or read from Parquet every time."""
    gold = paths()["gold"]
    cfg = load_yaml("stress_events.yaml")
    feats = spark.read.parquet(str(gold / "features_daily")).select(*score_build.FEATURE_COLUMNS)
    if cache:
        feats = feats.cache()
    deltas = spark.read.parquet(str(gold / "illiq_deltas"))
    calendar = sorted(r.date for r in feats.select("date").distinct().collect())
    try:
        for _ in range(repeat):
            score_build.score_all(feats, deltas, calendar, cfg)
    finally:
        if cache:
            feats.unpersist()


# ------------------------------------------------------------------ join strategy (E7)


def spark_grid(spark: SparkSession, strategy: str, buckets: int) -> None:
    """E7: the Phase 9 scenario grid with a given join strategy, written to noop.
    cross_broadcast = the production broadcast cross join; broadcast_hash and sort_merge =
    the same grid as an equi-join on a replicated key (grid.build_keyed)."""
    cfg = load_yaml("scenarios.yaml")
    cal = cfg["calibrated"]
    feats = spark.read.parquet(str(paths()["gold"] / "features_daily"))
    cells = grid.cells(spark, cfg, cal["k"], cal["s"])
    if strategy == "cross_broadcast":
        g = grid.build(feats, cells, cfg)
    else:
        hint = {"broadcast_hash": "broadcast", "sort_merge": "merge"}[strategy]
        g = grid.build_keyed(feats, cells, cfg, hint, buckets)
    g.write.format("noop").mode("overwrite").save()
