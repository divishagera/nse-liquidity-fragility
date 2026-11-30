"""Replay 1-minute bars as a stream of small Parquet files, one per minute (Phase 12; D-034).

Each file holds every replayed stock's bar for one minute, with its 1-minute log return
precomputed by the batch rule (lf.features.intraday.with_returns): a stream cannot look back
at the previous minute. Only priced bars are replayed (empty rows carry no price or volume).
Files are written to a staging name and renamed into the input folder, so the file source
never sees a half-written file. A sentinel bar one day after the last minute moves the
watermark past every real window; Spark then emits those windows in a no-data batch (also under
Trigger.AvailableNow). The sentinel's own window reaches the sink and is dropped on reading
(job.read_output).
"""

from __future__ import annotations

import time
from datetime import timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lf.features.intraday import with_returns

SENTINEL = "__sentinel__"
COLUMNS = ["ts", "security_id", "close", "volume", "r"]


def replay_rows(bars: DataFrame) -> pd.DataFrame:
    """Bars of the replayed days as pandas, with r; ts as a zoned IST timestamp."""
    rows = with_returns(bars).select(*COLUMNS).orderBy("ts", "security_id").toPandas()
    rows["ts"] = pd.to_datetime(rows["ts"]).dt.tz_localize("Asia/Kolkata")
    return rows


def write_minute_files(rows: pd.DataFrame, in_dir: Path, rate_s: float = 0.0) -> int:
    """One Parquet file per minute into in_dir, rate_s seconds apart, then the sentinel."""
    in_dir.mkdir(parents=True, exist_ok=True)
    staging = in_dir.parent / f".{in_dir.name}_staging"
    staging.mkdir(parents=True, exist_ok=True)
    n = 0
    last = rows["ts"].max() + timedelta(days=1)
    sentinel = pd.DataFrame({"ts": [last], "security_id": [SENTINEL], "close": [None],
                             "volume": [0], "r": [None]})  # fmt: skip
    groups = [g for _, g in rows.groupby("ts", sort=True)] + [sentinel]
    for g in groups:
        _write(g, in_dir, staging, n)
        n += 1
        if rate_s:
            time.sleep(rate_s)
    staging.rmdir()
    return n


def _write(g: pd.DataFrame, in_dir: Path, staging: Path, n: int) -> None:
    name = f"{g['ts'].iloc[0]:%Y%m%d_%H%M}_{n:06d}.parquet"
    tmp = staging / name
    # microsecond timestamps: Spark 3.5 cannot read pandas' default nanoseconds
    g[COLUMNS].astype({"close": "float64", "volume": "int64", "r": "float64"}).to_parquet(
        tmp, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)  # fmt: skip
    tmp.rename(in_dir / name)


def source_bars(spark, silver: Path, days: list[str], symbols: list[str]) -> DataFrame:
    """The replayed stocks' bars on the replayed days from silver/intraday_1m."""
    return spark.read.parquet(str(silver / "intraday_1m")).where(
        F.col("date").cast("string").isin(days) & F.col("tradingsymbol").isin(symbols)
    )
