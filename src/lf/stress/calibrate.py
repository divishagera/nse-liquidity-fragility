"""Calibrate k, s, sigma_s and sigma_v from the stress events (PLAN Phase 9; D-029).

Per event and per stock eligible on the last pre-event day: sigma ratio = std(ret) in the
event window / std(ret) over the 60 trading days before; ADV ratio = mean traded value, same
windows. Per event: medians and the across-stock std of the log ratios. The calibrated value
of each parameter is the median over events, so every event counts once.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lf.score.target import MIN_EVENT_DAYS, MIN_PRE_DAYS, PRE_DAYS


def event_ratios(silver: DataFrame, eligible: DataFrame, calendar: list[date], ev: dict) -> dict:
    before = [d for d in calendar if d < ev["start"]]
    if len(before) < PRE_DAYS:
        return {}
    pre = before[-PRE_DAYS:]

    def window(first, last, tag):
        return (
            silver.where(F.col("date").between(first, last))
            .groupBy("security_id")
            .agg(
                F.stddev_samp("ret").alias(f"sd_{tag}"),
                F.avg("traded_value").alias(f"adv_{tag}"),
                F.count("ret").alias(f"n_{tag}"),
            )  # fmt: skip
        )

    el = eligible.where((F.col("date") == pre[-1]) & F.col("eligible")).select("security_id")
    j = window(pre[0], pre[-1], "pre").join(window(ev["start"], ev["end"], "ev"), "security_id")
    j = j.join(el, "security_id").where(
        (F.col("n_pre") >= MIN_PRE_DAYS) & (F.col("n_ev") >= MIN_EVENT_DAYS)
        & (F.col("sd_pre") > 0) & (F.col("sd_ev") > 0)
        & (F.col("adv_pre") > 0) & (F.col("adv_ev") > 0)
    )  # fmt: skip
    j = j.select(
        (F.col("sd_ev") / F.col("sd_pre")).alias("kr"),
        (F.col("adv_ev") / F.col("adv_pre")).alias("ar"),
    )
    r = j.agg(
        F.count("*").alias("stocks"), F.percentile("kr", F.lit(0.5)).alias("k"),
        F.percentile("ar", F.lit(0.5)).alias("adv_ratio"),
        F.stddev_samp(F.log("kr")).alias("sd_log_sigma_ratio"),
        F.stddev_samp(F.log("ar")).alias("sd_log_adv_ratio"),
        F.avg((F.col("ar") < 1).cast("double")).alias("share_adv_down"),
    ).first().asDict()  # fmt: skip
    r["s"] = 1 - r["adv_ratio"]
    return r


def calibrate(silver: DataFrame, eligible: DataFrame, calendar: list[date], events: dict):
    """(per-event table, calibrated dict). Events need 60 trading days of data before them."""
    rows = []
    for name, ev in events.items():
        r = event_ratios(silver, eligible, calendar, ev)
        if r:
            rows.append({"event": name, "start": ev["start"], "end": ev["end"], **r})
    table = pd.DataFrame(rows)
    cal = {
        "k": float(table["k"].median()),
        "s": float(table["s"].median()),
        "sigma_s": float(table["sd_log_sigma_ratio"].median()),
        "sigma_v": float(table["sd_log_adv_ratio"].median()),
        "events": table["event"].tolist(),
    }
    return table, cal
