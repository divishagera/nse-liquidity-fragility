"""Realised liquidity deterioration around a stress event (PLAN Phase 10 target; D-028).

deterioration = log(mean over the event window) - log(mean over the 60 trading days before the
event starts), per security, on all rows where the measure exists: a stock that turns
ineligible in the stress is exactly what should be measured, so eligibility is not required.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

PRE_DAYS = 60
MIN_EVENT_DAYS = 5
MIN_PRE_DAYS = 30


def pre_window(calendar: list[date], start: date, n: int = PRE_DAYS) -> tuple[date, date]:
    """First and last of the n trading days before `start` (calendar sorted ascending)."""
    before = [d for d in calendar if d < start]
    if len(before) < n:
        raise ValueError(f"only {len(before)} trading days before {start}, need {n}")
    days = before[-n:]
    return days[0], days[-1]


def deterioration(
    features: DataFrame,
    calendar: list[date],
    start: date,
    end: date,
    column: str = "illiq",
    log: bool = True,
) -> DataFrame:
    """Per security: pre_mean, event_mean, their day counts, and `deterioration` (the change in
    log mean, or in the mean if log=False). Needs >= 5 event days and >= 30 pre-event days."""
    pre_first, pre_last = pre_window(calendar, start)
    f = features.where(F.col(column).isNotNull())

    def window_mean(first, last, name):
        return (
            f.where(F.col("date").between(first, last))
            .groupBy("security_id")
            .agg(F.avg(column).alias(f"{name}_mean"), F.count(column).alias(f"{name}_days"))
        )

    j = window_mean(pre_first, pre_last, "pre").join(
        window_mean(start, end, "event"), "security_id"
    )
    j = j.where((F.col("pre_days") >= MIN_PRE_DAYS) & (F.col("event_days") >= MIN_EVENT_DAYS))
    if log:
        j = j.where((F.col("pre_mean") > 0) & (F.col("event_mean") > 0))
        change = F.log("event_mean") - F.log("pre_mean")
    else:
        change = F.col("event_mean") - F.col("pre_mean")
    return j.withColumn("deterioration", change)


def rank_change(pre: pd.Series, event: pd.Series) -> pd.Series:
    """Robustness target (D-037): the change in a stock's cross-sectional percentile rank of the
    measure, event window minus pre-event window, among the rows that have both values. Ranks
    run from 1/n to 1 (1 = most illiquid), so the change lies in (-1, 1). Unlike the log
    change, it does not grow when a measure starts near zero."""
    ok = pre.notna() & event.notna()
    out = pd.Series(np.nan, index=pre.index, dtype=float)
    out[ok] = event[ok].rank(pct=True) - pre[ok].rank(pct=True)
    return out
