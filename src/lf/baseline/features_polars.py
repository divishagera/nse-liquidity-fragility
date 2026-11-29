"""Daily liquidity features in Polars (definitions: lf.features.spec, PLAN Appendix A).

Windows use `rolling(index_column="pos", period="<w>i", group_by="security_id")`: pos is the
market-trading-day number, so a 20-day window is (pos-20, pos] whether or not the security
traded on every day in it.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import polars as pl

from lf.features import spec


def _cs(h0: pl.Expr, l0: pl.Expr, h1: pl.Expr, l1: pl.Expr) -> pl.Expr:
    beta = (h0 / l0).log().pow(2) + (h1 / l1).log().pow(2)
    gamma = (pl.max_horizontal(h0, h1) / pl.min_horizontal(l0, l1)).log().pow(2)
    alpha = ((2 * beta).sqrt() - beta.sqrt()) / spec.CS_K - (gamma / spec.CS_K).sqrt()
    s = 2 * (alpha.exp() - 1) / (1 + alpha.exp())
    return pl.when(s < 0).then(0.0).otherwise(s)


def _gated(expr: pl.Expr, count: pl.Expr, minimum: int) -> pl.Expr:
    return pl.when(count >= minimum).then(expr)


def compute(
    df: pl.DataFrame, calendar: pl.Series | None = None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(daily, monthly) features, returned as pandas frames for comparison with the others."""
    cal = (calendar if calendar is not None else df["date"]).unique().sort()
    cal_df = (
        pl.DataFrame({"date": cal}).with_row_index("pos").with_columns(pl.col("pos").cast(pl.Int64))
    )
    d = (
        df.select(spec.INPUT_COLUMNS)
        .join(cal_df, on="date")
        .sort(["security_id", "date"])
        .with_columns(
            illiq=pl.when(
                (pl.col("volume") > 0) & pl.col("ret").is_not_null() & (pl.col("traded_value") > 0)
            ).then(pl.col("ret").abs() / (pl.col("traded_value") / spec.TV_UNIT)),
            traded=pl.when(pl.col("volume") > 0).then(1.0),
        )  # fmt: skip
        .with_columns(
            cs_spread=pl.when(pl.col("pos") - pl.col("pos").shift().over("security_id") == 1).then(
                _cs(
                    pl.col("adj_high").shift().over("security_id"),
                    pl.col("adj_low").shift().over("security_id"),
                    pl.col("adj_high"),
                    pl.col("adj_low"),
                )
            )
        )  # fmt: skip
    )
    w20 = d.rolling(index_column="pos", period=f"{spec.WINDOW_20}i", group_by="security_id").agg(
        pl.col("illiq").mean().alias("a"), pl.col("illiq").count().alias("na"),
        pl.col("cs_spread").mean().alias("c"), pl.col("cs_spread").count().alias("nc"),
        pl.col("delivery_pct").mean().alias("dp"), pl.col("delivery_pct").count().alias("nd"),
        pl.col("traded").count().alias("n_days_20"),
    )  # fmt: skip
    w60 = d.rolling(index_column="pos", period=f"{spec.WINDOW_60}i", group_by="security_id").agg(
        (pl.col("traded_value").std(ddof=1) / pl.col("traded_value").mean()).alias("cv"),
        pl.col("traded_value").count().alias("nv"),
    )
    daily = (
        d.join(w20, on=["security_id", "pos"]).join(w60, on=["security_id", "pos"])
        .with_columns(
            amihud_20d=_gated(pl.col("a"), pl.col("na"), spec.MIN_20),
            cs_20d=_gated(pl.col("c"), pl.col("nc"), spec.MIN_20),
            delivery_pct_20d=_gated(pl.col("dp"), pl.col("nd"), spec.MIN_20),
            cv_60d=_gated(pl.col("cv"), pl.col("nv"), spec.MIN_60),
            n_days_20=pl.col("n_days_20").cast(pl.Int64),
        )
        .select(spec.DAILY_COLUMNS)
        .sort(["security_id", "date"])
    )  # fmt: skip
    monthly = (
        d.with_columns(month=pl.col("date").dt.truncate("1mo"))
        .group_by(["security_id", "month"])
        .agg(
            pl.col("illiq").mean().alias("mean"),
            pl.col("illiq").count().cast(pl.Int64).alias("n_days"),
        )
        .with_columns(amihud_month=_gated(pl.col("mean"), pl.col("n_days"), spec.MIN_MONTH))
        .select(spec.MONTHLY_COLUMNS)
        .sort(["security_id", "month"])
    )
    return spec.standardize(daily.to_pandas(), monthly.to_pandas())


def run(silver_daily: Path, start, end, securities: list[str] | None = None):
    lf = pl.scan_parquet(f"{silver_daily}/**/*.parquet", hive_partitioning=True).filter(
        pl.col("date").is_between(start, end)
    )
    calendar = lf.select("date").unique().collect()["date"]
    if securities is not None:
        lf = lf.filter(pl.col("security_id").is_in(securities))
    return compute(lf.select(spec.INPUT_COLUMNS).collect(), calendar)
