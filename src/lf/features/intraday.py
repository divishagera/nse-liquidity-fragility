"""Intraday liquidity measures from silver/intraday_1m (PLAN Phase 6; Appendix A; D-033).

Per stock and day, on priced regular-session bars (empty rows are missing, never filled):
    rv                  sqrt(sum r^2) over 1-minute log returns between consecutive priced
                        minutes (a return across an empty minute is not formed)
    zero_volume_share   priced minutes with volume 0 / priced minutes
    first15_share       share of the day's volume traded 09:15-09:29
    last15_share        share traded 15:15-15:29; null on 2019-09-23, whose last 14 minutes
                        are empty for every stock (FEASIBILITY P10)
Kyle's lambda per stock and month: OLS slope of the 5-minute log return on
sign(r5) * volume_5min (in millions of shares), over consecutive 5-minute bars within a day.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

LAST15_UNRELIABLE = [date(2019, 9, 23)]
SESSION_START_MIN = 9 * 60 + 15  # 09:15 as minutes after midnight
VOLUME_UNIT = 1e6  # signed volume in millions of shares
MIN_LAMBDA_POINTS = 100


def _minute(ts):
    return F.hour(ts) * 60 + F.minute(ts)


def with_returns(bars: DataFrame) -> DataFrame:
    """Priced stock bars with m (minute of day) and r, the 1-minute log return from the
    previous priced minute of the same day when it is exactly one minute earlier."""
    b = bars.where(F.col("security_id").isNotNull() & F.col("close").isNotNull())
    day = Window.partitionBy("security_id", "date").orderBy("ts")
    m = _minute(F.col("ts"))
    b = b.withColumns(
        {"m": m, "prev_m": F.lag(m).over(day), "prev_close": F.lag("close").over(day)}
    )
    consecutive = (
        (F.col("m") - F.col("prev_m") == 1) & (F.col("prev_close") > 0) & (F.col("close") > 0)
    )
    return b.withColumn("r", F.when(consecutive, F.log(F.col("close") / F.col("prev_close"))))


def daily_measures(bars: DataFrame) -> DataFrame:
    """One row per (security_id, date) from priced bars of stocks."""
    b = with_returns(bars)
    first = F.col("m") < SESSION_START_MIN + 15
    last = F.col("m") >= 15 * 60 + 15
    vol = F.col("volume")
    out = b.groupBy("security_id", "date").agg(
        F.count("*").alias("priced_bars"),
        F.count("r").alias("n_returns"),
        F.sqrt(F.sum(F.col("r") * F.col("r"))).alias("rv"),
        F.sum((vol == 0).cast("int")).alias("zero_volume_minutes"),
        F.sum(vol).alias("volume"),
        F.sum(F.when(first, vol).otherwise(0)).alias("v_first15"),
        F.sum(F.when(last, vol).otherwise(0)).alias("v_last15"),
    )
    unreliable = F.col("date").isin(LAST15_UNRELIABLE)
    return out.select(
        "security_id", "date", F.year("date").alias("year"), "priced_bars", "n_returns", "rv",
        "zero_volume_minutes",
        (F.col("zero_volume_minutes") / F.col("priced_bars")).alias("zero_volume_share"),
        "volume",
        F.when(F.col("volume") > 0, F.col("v_first15") / F.col("volume")).alias("first15_share"),
        F.when((F.col("volume") > 0) & ~unreliable, F.col("v_last15") / F.col("volume"))
        .alias("last15_share"),
        unreliable.alias("last15_unreliable"),
    )  # fmt: skip


def five_minute_returns(bars: DataFrame) -> DataFrame:
    """Per (security, date, 5-minute bucket): r5 (log change of the last priced close from the
    previous bucket, consecutive buckets only) and signed volume sign(r5) * volume / 1e6."""
    b = bars.where(F.col("security_id").isNotNull())
    b = b.withColumn("bucket", ((_minute(F.col("ts")) - SESSION_START_MIN) / 5).cast("int"))
    k = b.groupBy("security_id", "date", "bucket").agg(
        F.max_by(F.when(F.col("close").isNotNull(), F.col("close")),
                 F.when(F.col("close").isNotNull(), F.col("ts"))).alias("close5"),
        F.sum("volume").alias("vol5"),
    )  # fmt: skip
    day = Window.partitionBy("security_id", "date").orderBy("bucket")
    k = k.withColumns({"prev_bucket": F.lag("bucket").over(day),
                       "prev_close5": F.lag("close5").over(day)})  # fmt: skip
    ok = (
        (F.col("bucket") - F.col("prev_bucket") == 1)
        & (F.col("prev_close5") > 0)
        & (F.col("close5") > 0)
    )
    r5 = F.when(ok, F.log(F.col("close5") / F.col("prev_close5")))
    return (
        k.withColumn("r5", r5)
        .where(F.col("r5").isNotNull() & F.col("vol5").isNotNull())
        .select("security_id", "date", "bucket", "r5",
                (F.signum("r5") * F.col("vol5") / VOLUME_UNIT).alias("signed_vol"))
    )  # fmt: skip


def kyle_lambda(r5: DataFrame, min_points: int = MIN_LAMBDA_POINTS) -> DataFrame:
    """Per (security, month): OLS slope of r5 on signed volume, its standard error, n."""
    x, y = F.col("signed_vol"), F.col("r5")
    g = r5.groupBy("security_id", F.trunc("date", "month").alias("month")).agg(
        F.count("*").alias("n"), F.sum(x).alias("sx"), F.sum(y).alias("sy"),
        F.sum(x * x).alias("sxx"), F.sum(x * y).alias("sxy"), F.sum(y * y).alias("syy"),
    )  # fmt: skip
    n = F.col("n")
    Sxx = F.col("sxx") - F.col("sx") * F.col("sx") / n
    Sxy = F.col("sxy") - F.col("sx") * F.col("sy") / n
    Syy = F.col("syy") - F.col("sy") * F.col("sy") / n
    b = Sxy / Sxx
    sse = F.greatest(Syy - b * Sxy, F.lit(0.0))
    valid = (n >= min_points) & (Sxx > 0)
    return g.select(
        "security_id", "month", "n",
        F.when(valid, b).alias("kyle_lambda"),
        F.when(valid, F.sqrt(sse / (n - 2) / Sxx)).alias("kyle_lambda_se"),
    )  # fmt: skip
