"""Deterministic scenario grid: eligible stock-days x scenarios x position sizes (Phase 9).

The small scenario x size table is broadcast to every stock-day (crossJoin + broadcast). Columns
are compact for disk (D-029): any Y gives cost_Y = 0.5 * cs_20d + Y * impact.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lf.stress.cost import DAYS_TOLERANCE, scenario_params


def cells(spark: SparkSession, cfg: dict, k: float, s: float) -> DataFrame:
    rows = []
    for name, spec in cfg["scenarios"].items():
        kk, ss = scenario_params(spec, k, s)
        rows += [(name, kk, ss, float(q)) for q in cfg["sizes"]]
    # Spark names are case-insensitive: "s" here would collide with the spread column
    return spark.createDataFrame(
        rows, "scenario string, k_mult double, adv_cut double, size double"
    )


def stock_days(feats: DataFrame, cfg: dict) -> DataFrame:
    """Eligible stock-days of the grid window with S (spread), sigma0 and ADV0 > 0."""
    g = cfg["grid"]
    return feats.where(
        F.col("eligible") & F.col("date").between(g["start"], g["end"])
        & F.col("cs_20d").isNotNull() & F.col("sigma_20d").isNotNull() & (F.col("adv_20d") > 0)
    ).select("security_id", "date", F.col("cs_20d").alias("spread"), "sigma_20d")  # fmt: skip


def priced(x: DataFrame, cfg: dict) -> DataFrame:
    """Grid columns from stock-days joined with scenario-size cells."""
    q_over_adv = F.col("size") / (1 - F.col("adv_cut"))  # Q = size * ADV0, ADV = (1 - s) * ADV0
    impact = F.col("k_mult") * F.col("sigma_20d") * F.sqrt(q_over_adv)
    y = float(cfg["impact_y_base"])
    days = {f"days_p{round(p * 100)}": F.ceil(q_over_adv / p - DAYS_TOLERANCE).cast("short")
            for p in cfg["participation"]}  # fmt: skip
    return x.select(
        "security_id", "date", F.year("date").alias("year"), "scenario",
        F.col("size").cast("float").alias("size"),
        impact.cast("float").alias("impact"),
        (0.5 * F.col("spread") + y * impact).cast("float").alias("cost"),
        *[c.alias(n) for n, c in days.items()],
    )  # fmt: skip


def build(feats: DataFrame, cells_df: DataFrame, cfg: dict) -> DataFrame:
    """The production grid: stock-days cross-joined with the broadcast cells."""
    return priced(stock_days(feats, cfg).crossJoin(F.broadcast(cells_df)), cfg)


def build_keyed(
    feats: DataFrame, cells_df: DataFrame, cfg: dict, hint: str, buckets: int = 64
) -> DataFrame:
    """The same grid as an equi-join, so a join strategy can be forced (E7, D-039): each
    stock-day gets key pmod(hash(security_id), buckets), and the cells are replicated once per
    key. Every stock-day meets every cell exactly once, as in the cross join. `hint` is a
    Spark join hint on the cells side: "broadcast" or "merge"."""
    spark = cells_df.sparkSession
    keys = spark.range(buckets).withColumnRenamed("id", "jk")
    cells = cells_df.crossJoin(keys).hint(hint)
    days = stock_days(feats, cfg).withColumn(
        "jk", F.pmod(F.hash("security_id"), F.lit(buckets)).cast("long")
    )
    return priced(days.join(cells, "jk"), cfg)
