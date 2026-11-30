"""Market illiquidity and liquidity beta (PLAN Appendix A; D-027).

Market illiquidity: the ADV-weighted mean of illiq across eligible stocks each day (weights =
the same day's 20-day ADV), and its 20-day mean amihud_mkt_20d (>= 15 days).

Liquidity beta: OLS slope of the change in a stock's 20-day Amihud on the change in the
market's, over the last 250 (and, for robustness, 500) trading days. Changes are taken between
sample dates 20 trading days apart, on one grid shared by every stock (pos % 20 == 19, the
first day a 20-day value can exist), so the points do not overlap. Slope, standard error and
the number of points are computed from window sums.
"""

from __future__ import annotations

import math

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lf.features import spec

STEP = 20
BETA_WINDOWS = (250, 500)


def max_points(window: int, step: int = STEP) -> int:
    """Sample dates that fit in a window: offsets 0, step, ... below window (13 for 250)."""
    return (window - 1) // step + 1


def min_points(window: int, step: int = STEP) -> int:
    """The D-025 75% rule applied to the points a window can hold (10 of 13, 19 of 25)."""
    return math.ceil(0.75 * max_points(window, step))


def market_illiq(daily: DataFrame) -> DataFrame:
    """Per trading day (date, pos): illiq_mkt, n_stocks and amihud_mkt_20d."""
    ok = daily.where("eligible and illiq is not null and adv_20d is not null and adv_20d > 0")
    m = ok.groupBy("date", "pos").agg(
        (F.sum(F.col("illiq") * F.col("adv_20d")) / F.sum("adv_20d")).alias("illiq_mkt"),
        F.count("*").alias("n_stocks"),
    )
    w = Window.orderBy("pos").rangeBetween(-(spec.WINDOW_20 - 1), 0)
    return m.withColumn(
        "amihud_mkt_20d",
        F.when(F.count("illiq_mkt").over(w) >= spec.MIN_20, F.avg("illiq_mkt").over(w)),
    )


def deltas(daily: DataFrame, market: DataFrame, step: int = STEP) -> DataFrame:
    """Per security and sample date: d_illiq and d_mkt, the changes in the 20-day Amihud since
    the previous sample date (exactly `step` trading days earlier). Rows need both values."""
    on_grid = F.col("pos") % step == step - 1
    s = daily.where(on_grid).select("security_id", "date", "pos", "amihud_20d")
    mk = market.where(on_grid).select("pos", "amihud_mkt_20d")
    by_sec = Window.partitionBy("security_id").orderBy("pos")
    s = s.join(mk, "pos", "left").withColumns(
        {
            "prev_pos": F.lag("pos").over(by_sec),
            "prev_a": F.lag("amihud_20d").over(by_sec),
            "prev_m": F.lag("amihud_mkt_20d").over(by_sec),
        }
    )
    consecutive = F.col("pos") - F.col("prev_pos") == step
    return (
        s.where(consecutive)
        .select(
            "security_id",
            "date",
            "pos",
            (F.col("amihud_20d") - F.col("prev_a")).alias("d_illiq"),
            (F.col("amihud_mkt_20d") - F.col("prev_m")).alias("d_mkt"),
        )
        .where("d_illiq is not null and d_mkt is not null")
    )


def rolling_beta(d: DataFrame, windows: tuple[int, ...] = BETA_WINDOWS) -> DataFrame:
    """Per security and sample date: beta_W, se_W and n_W for each window W (trading days)."""
    out = d
    x, y = F.col("d_mkt"), F.col("d_illiq")
    for W in windows:
        w = Window.partitionBy("security_id").orderBy("pos").rangeBetween(-(W - 1), 0)
        n = F.count(y).over(w)
        sx, sy = F.sum(x).over(w), F.sum(y).over(w)
        sxx, sxy, syy = F.sum(x * x).over(w), F.sum(x * y).over(w), F.sum(y * y).over(w)
        out = out.withColumns(
            {
                f"n_{W}": n,
                f"_sxx_{W}": sxx - sx * sx / n,
                f"_sxy_{W}": sxy - sx * sy / n,
                f"_syy_{W}": syy - sy * sy / n,
            }
        )
        Sxx, Sxy, Syy = F.col(f"_sxx_{W}"), F.col(f"_sxy_{W}"), F.col(f"_syy_{W}")
        valid = (F.col(f"n_{W}") >= min_points(W)) & (Sxx > 0)
        b = Sxy / Sxx
        sse = F.greatest(Syy - b * Sxy, F.lit(0.0))
        out = out.withColumns(
            {
                f"beta_{W}": F.when(valid, b),
                f"se_{W}": F.when(valid, F.sqrt(sse / (F.col(f"n_{W}") - 2) / Sxx)),
            }
        ).drop(f"_sxx_{W}", f"_sxy_{W}", f"_syy_{W}")
    cols = [c for W in windows for c in (f"beta_{W}", f"se_{W}", f"n_{W}")]
    return out.select("security_id", "date", "pos", *cols)
