"""Per-split validation data: scores, targets, baseline, controls, stressed cost (Phase 10).

Everything a score uses is dated inside its training window (Phase 8). The targets, the cost
check and nothing else look at the test event (D-030).
"""

from __future__ import annotations

import math
from datetime import date

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lf.score import target, weights

BASELINE_DAYS = 60
COST_SCENARIO, COST_SIZE = "combined", 0.10


def amfi_period(d: date) -> str:
    """The AMFI half-year list in force at date d: '2019H2' for 2019-12-31."""
    return f"{d.year}H{1 if d.month <= 6 else 2}"


def split_frame(
    feats: DataFrame,
    calendar: list[date],
    scores: pd.DataFrame,
    comps: pd.DataFrame,
    beta: DataFrame,
    scenarios: DataFrame,
    amfi: pd.DataFrame,
    sector: pd.DataFrame,
    split_id: str,
    train: tuple[date, date],
    event: dict,
) -> pd.DataFrame:
    """One row per scored stock with a target: score_<method>, score_adv, the robustness
    scores, amihud and cs targets, log_mcap, sector and the stressed cost."""
    mine = scores[scores["split_id"] == split_id]
    df = mine.pivot(index="security_id", columns="method", values="score").add_prefix("score_")

    days = [d for d in calendar if train[0] <= d <= train[1]][-BASELINE_DAYS:]
    adv = (feats.where(F.col("date").between(days[0], days[-1]))
           .groupBy("security_id").agg(F.avg("adv_20d").alias("adv")).toPandas()
           .set_index("security_id")["adv"])  # fmt: skip
    df["score_adv"] = -adv.reindex(df.index).map(_log)  # lower ADV = more fragile

    c = comps[comps["split_id"] == split_id].set_index("security_id")
    zc = [x for x in c.columns if x.startswith("z_")]
    df["score_equal_no_beta"] = c[[x for x in zc if x != "z_beta"]].mean(axis=1)
    b500 = (beta.where(F.col("date") <= train[1]).where(F.col("beta_500").isNotNull())
            .groupBy("security_id").agg(F.max_by("beta_500", "date").alias("b500"))
            .toPandas().set_index("security_id")["b500"])  # fmt: skip
    have = c.index.intersection(b500.index)
    zb = weights.winsor_z(pd.DataFrame({"b": b500.loc[have]}))["b"]
    df["score_equal_beta500"] = c.loc[have, [x for x in zc if x != "z_beta"]].assign(
        z_b500=zb).mean(axis=1)  # fmt: skip

    am = target.deterioration(feats, calendar, event["start"], event["end"]).toPandas()
    cs = target.deterioration(feats, calendar, event["start"], event["end"],
                              column="cs_spread", log=False).toPandas()  # fmt: skip
    df = df.join(am.set_index("security_id")["deterioration"].rename("amihud"), how="inner")
    df = df.join(cs.set_index("security_id")["deterioration"].rename("cs"), how="left")

    a = amfi[amfi["period"] == amfi_period(train[1])].dropna(subset=["security_id"])
    a = a.drop_duplicates("security_id").set_index("security_id")
    df["log_mcap"] = a["avg_mcap_cr"].reindex(df.index).map(_log)
    df["sector"] = sector.dropna(subset=["security_id"]).drop_duplicates("security_id") \
        .set_index("security_id")["industry"].reindex(df.index)  # fmt: skip

    cost = (scenarios.where((F.col("scenario") == COST_SCENARIO)
                            & (F.abs(F.col("size") - COST_SIZE) < 1e-6)
                            & F.col("date").between(event["start"], event["end"]))
            .groupBy("security_id").agg(F.avg("cost").alias("cost")).toPandas()
            .set_index("security_id")["cost"])  # fmt: skip
    df["stressed_cost"] = cost.reindex(df.index)
    return df


def _log(v) -> float:
    """log(v) for v > 0, else NaN (missing or non-positive)."""
    return math.log(v) if v is not None and v == v and v > 0 else float("nan")
