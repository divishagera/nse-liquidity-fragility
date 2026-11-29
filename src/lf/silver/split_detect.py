"""Split/bonus detector for corporate actions missing from the official records (D-020).

A day is a candidate when close / previous close is within TOLERANCE of a standard ratio
(PLAN Phase 3: 1/2, 1/3, 2/3, 1/5, 1/10, plus 1/4 for the frequent Bonus 3:1). Splits and
bonuses with the same ratio need the same factor, so the detector does not tell them apart.

Confidence:
- high: the price matches and the ISIN changed that day. NSE issues a new ISIN at face-value
  changes: every official split in May-Aug 2024 changed ISIN, and HEG 2024-10-18 (a 1:5 split
  with no official record) did too.
- medium: the price matches and share volume (5 days after vs 20 days before) rose by at least
  VOLUME_SHARE of the increase a split implies: vol_ratio - 1 >= 0.5 * (1/ratio - 1), i.e. 1.5x
  at 1/2 and 3x at 1/5. Informational only: in 2024 bonuses (0.9-5x) and demergers (0.03-1.7x)
  overlap, so volume cannot tell them apart.
- low: the price matches only.
Only high-confidence days are applied, and only when no official record of any kind (a demerger,
say) falls on that day for the security: the official record decides there. Applying a "split"
to a genuine crash would erase the stress signal the project measures, so the rule is strict.
Every candidate is written to silver/ca_detected for review; configs/ca_overrides.csv records
review decisions.
"""

from __future__ import annotations

import math

import pandas as pd
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

STANDARD_RATIOS = {"1/2": 1 / 2, "1/3": 1 / 3, "2/3": 2 / 3, "1/4": 1 / 4, "1/5": 1 / 5,
                   "1/10": 1 / 10}  # fmt: skip
TOLERANCE = 0.05  # |price ratio / standard ratio - 1|
VOLUME_SHARE = 0.5
VOLUME_BEFORE, VOLUME_AFTER = 20, 5  # trading rows


def nearest_ratio(price_ratio: float) -> tuple[str, float, float] | None:
    """(label, ratio, deviation) of the standard ratio closest to price_ratio, if within
    TOLERANCE: nearest_ratio(0.193) -> ('1/5', 0.2, -0.035)."""
    label, ratio = min(STANDARD_RATIOS.items(), key=lambda kv: abs(math.log(price_ratio / kv[1])))
    dev = price_ratio / ratio - 1
    return (label, ratio, dev) if abs(dev) <= TOLERANCE else None


def _near_any(price_ratio: Column) -> Column:
    cond = F.lit(False)
    for ratio in STANDARD_RATIOS.values():
        cond = cond | (F.abs(price_ratio / F.lit(ratio) - 1) <= TOLERANCE)
    return cond


def candidates(rows: DataFrame) -> DataFrame:
    """Candidate days from rows with security_id, date, isin, close and volume (one row per
    security and day): raw price ratio, ISIN change and volume after vs before."""
    w = Window.partitionBy("security_id").orderBy("date")
    before = w.rowsBetween(-VOLUME_BEFORE, -1)
    after = w.rowsBetween(0, VOLUME_AFTER - 1)
    return (
        rows.select("security_id", "symbol_raw", "date", "isin", "close", "volume")
        .withColumn("prev_close_row", F.lag("close").over(w))
        .withColumn("prev_isin", F.lag("isin").over(w))
        .withColumn("vol_before", F.avg("volume").over(before))
        .withColumn("vol_after", F.avg("volume").over(after))
        .withColumn("price_ratio", F.col("close") / F.col("prev_close_row"))
        .where(F.col("price_ratio").isNotNull() & _near_any(F.col("price_ratio")))
    )


def classify(
    cands: pd.DataFrame,
    official_days: set[tuple[str, object]],
    record_days: set[tuple[str, object]] = frozenset(),
) -> pd.DataFrame:
    """Nearest ratio, confidence and whether to apply, for collected candidate rows.
    `official_days`: (security_id, date) with an applied official action; `record_days`: with
    any official record (applied or not, e.g. a demerger)."""
    out = cands.copy()
    near = [nearest_ratio(p) for p in out["price_ratio"]]
    out["ratio_label"] = [n[0] for n in near]
    out["nearest_ratio"] = [n[1] for n in near]
    out["deviation"] = [n[2] for n in near]
    out["r_raw"] = out["price_ratio"].map(math.log)
    out["vol_ratio"] = out["vol_after"] / out["vol_before"]
    out["isin_changed"] = (
        out["isin"].notna() & out["prev_isin"].notna() & (out["isin"] != out["prev_isin"])
    )
    expected_rise = 1 / out["nearest_ratio"] - 1
    vol_ok = (out["vol_ratio"] - 1 >= VOLUME_SHARE * expected_rise).fillna(False)
    out["confidence"] = [
        "high" if isin else "medium" if vol else "low"
        for isin, vol in zip(out["isin_changed"], vol_ok, strict=True)
    ]
    keys = list(zip(out["security_id"], out["date"], strict=True))
    out["official_match"] = [k in official_days for k in keys]
    out["official_record"] = [k in record_days or k in official_days for k in keys]
    out["applied"] = (out["confidence"] == "high") & ~out["official_record"]
    return out
