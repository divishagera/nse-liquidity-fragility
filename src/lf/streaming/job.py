"""Structured Streaming job: 5-minute event-time windows with a watermark (Phase 12; D-034).

`aggregate` is shared by the stream and by the batch check, so both compute the same
measures: volume, bars, priced bars, zero-volume minutes, sum of squared 1-minute returns
and the window's realised volatility.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lf.streaming.replay import SENTINEL

SCHEMA = "ts timestamp, security_id string, close double, volume long, r double"
WINDOW, WATERMARK = "5 minutes", "10 minutes"


def aggregate(df: DataFrame) -> DataFrame:
    priced = F.col("close").isNotNull()
    return (
        df.groupBy(F.window("ts", WINDOW).alias("w"), "security_id")
        .agg(
            F.sum("volume").alias("volume"),
            F.count("*").alias("bars"),
            F.sum(priced.cast("int")).alias("priced_bars"),
            F.sum((priced & (F.col("volume") == 0)).cast("int")).alias("zero_volume_minutes"),
            F.sum(F.col("r") * F.col("r")).alias("sum_r2"),
        )
        .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                "security_id", "volume", "bars", "priced_bars", "zero_volume_minutes", "sum_r2",
                F.sqrt("sum_r2").alias("rv"))
    )  # fmt: skip


def start(spark: SparkSession, in_dir: Path, out_dir: Path, checkpoint: Path, **trigger):
    """Start the stream: file source -> watermark -> windowed aggregate -> Parquet sink."""
    # No maxFilesPerTrigger: files are ordered by modification time, and files written within
    # the same millisecond could put the sentinel before real bars (which would then be late).
    src = spark.readStream.schema(SCHEMA).parquet(str(in_dir))
    agg = aggregate(src.withWatermark("ts", WATERMARK))
    # The sentinel is *not* filtered here: a filter that does not touch the event time is
    # pushed below the watermark, which would then never see the sentinel (D-034).
    return (
        agg.writeStream.outputMode("append")
        .format("parquet")
        .option("path", str(out_dir))
        .option("checkpointLocation", str(checkpoint))
        .trigger(**trigger)
        .start()
    )


def read_output(spark: SparkSession, out_dir: Path) -> DataFrame:
    """The sink without the sentinel's window."""
    return spark.read.parquet(str(out_dir)).where(F.col("security_id") != SENTINEL)
