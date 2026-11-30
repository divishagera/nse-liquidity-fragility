"""Phase 12: the streaming replay produces exactly the batch result for the replayed days."""

import math
from datetime import date, datetime, timedelta

import pandas as pd
from pyspark.sql import functions as F

from lf.streaming import job, replay

SCHEMA = (
    "ts timestamp_ntz, date date, security_id string, segment string, close double, volume long"
)


def bars(days, sids=("A", "B", "C"), minutes=40):
    rows = []
    for d in days:
        for i, sid in enumerate(sids):
            price = 100.0 + 10 * i
            for k in range(minutes):
                ts = datetime(d.year, d.month, d.day, 9, 15) + timedelta(minutes=k)
                price *= math.exp(0.001 * ((k * (i + 2)) % 7 - 3))
                empty = k == 17 and sid == "B"  # an empty minute: no price, no return around it
                rows.append((ts, d, sid, "NSE", None if empty else price,
                             None if empty else (0 if k % 9 == 0 else 100 * (k + 1))))  # fmt: skip
    return rows


def test_stream_equals_batch(spark, tmp_path):
    src = spark.createDataFrame(bars([date(2020, 3, 2), date(2020, 3, 3)]), SCHEMA)
    rows = replay.replay_rows(src)
    n_files = replay.write_minute_files(rows, tmp_path / "in")
    assert n_files == 2 * 40 + 1  # one file per minute + the sentinel

    q = job.start(spark, tmp_path / "in", tmp_path / "out", tmp_path / "ckpt", availableNow=True)
    q.awaitTermination(300)
    streamed = job.read_output(spark, tmp_path / "out").toPandas()

    static = spark.read.schema(job.SCHEMA).parquet(str(tmp_path / "in"))
    batch = job.aggregate(static.where(F.col("security_id") != replay.SENTINEL)).toPandas()

    keys = ["security_id", "window_start"]
    s = streamed.sort_values(keys).reset_index(drop=True)
    b = batch.sort_values(keys).reset_index(drop=True)
    assert len(b) == 2 * 3 * 8  # 40 minutes = 8 five-minute windows per stock-day
    pd.testing.assert_frame_equal(s[b.columns], b, check_dtype=False)
    # only priced bars are replayed: B's empty 09:32 leaves 4 bars in its 09:30 window
    assert (b["bars"] == b["priced_bars"]).all()
    gap = b[(b.security_id == "B") & (b.window_start.dt.strftime("%H:%M") == "09:30")]
    assert gap["bars"].tolist() == [4, 4]
