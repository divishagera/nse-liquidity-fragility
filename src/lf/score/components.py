"""The six fragility components per stock over one window (PLAN Phase 8; D-028).

Aggregation runs in Spark over gold/features_daily and gold/illiq_deltas; the result is one
small pandas row per stock. Only rows dated inside [start, end] are read (rule 7).
"""

from __future__ import annotations

import math
from datetime import date

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

COMPONENTS = ["level", "variability", "tail", "beta", "delivery", "spread"]
RECENT_DAYS = 250  # inclusion: eligible on >= 75% of the window's last 250 trading days
MIN_SHARE = 0.75


def window_components(
    feats: DataFrame, deltas: DataFrame, calendar: list[date], start: date, end: date
) -> pd.DataFrame:
    """One row per included stock: the six components, plus beta_n and recent_eligible."""
    days = [d for d in calendar if start <= d <= end]
    recent_first = days[-RECENT_DAYS:][0]
    n_recent = len(days[-RECENT_DAYS:])
    w = feats.where(F.col("date").between(start, end))

    recent = (
        w.where(F.col("date") >= recent_first)
        .groupBy("security_id")
        .agg((F.sum(F.col("eligible").cast("int")) / F.lit(n_recent)).alias("recent_eligible"))
    )
    pos_illiq = F.when(F.col("illiq") > 0, F.col("illiq"))
    agg = (
        w.where("eligible")
        .groupBy("security_id")
        .agg(
            F.avg("illiq").alias("mean_illiq"),
            F.avg("cv_60d").alias("variability"),
            F.percentile(pos_illiq, F.lit(0.5)).alias("med_pos"),
            F.percentile(pos_illiq, F.lit(0.95)).alias("p95_pos"),
            F.avg("delivery_pct_20d").alias("mean_delivery"),
            F.avg("cs_spread").alias("spread"),
        )
    )
    dw = deltas.where(F.col("date").between(start, end))
    grid_points = dw.select("date").distinct().count()
    x, y = F.col("d_mkt"), F.col("d_illiq")
    sums = dw.groupBy("security_id").agg(
        F.count(y).alias("beta_n"), F.sum(x).alias("sx"), F.sum(y).alias("sy"),
        F.sum(x * x).alias("sxx"), F.sum(x * y).alias("sxy"),
    )  # fmt: skip
    pdf = recent.join(agg, "security_id", "left").join(sums, "security_id", "left").toPandas()

    n = pdf["beta_n"]
    sxx = pdf["sxx"] - pdf["sx"] ** 2 / n
    sxy = pdf["sxy"] - pdf["sx"] * pdf["sy"] / n
    min_points = math.ceil(MIN_SHARE * grid_points) if grid_points else np.inf
    pdf["beta"] = np.where((n >= min_points) & (sxx > 0), sxy / sxx, np.nan)
    pdf["level"] = np.log(pdf["mean_illiq"].where(pdf["mean_illiq"] > 0))
    pdf["tail"] = np.log(pdf["p95_pos"] / pdf["med_pos"])
    pdf["delivery"] = -pdf["mean_delivery"]  # low delivery = more fragile (D-028)
    ok = (pdf["recent_eligible"] >= MIN_SHARE) & pdf[COMPONENTS].notna().all(axis=1)
    out = pdf.loc[ok, ["security_id", *COMPONENTS, "beta_n", "recent_eligible"]]
    return out.sort_values("security_id").reset_index(drop=True)
