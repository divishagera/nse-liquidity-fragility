"""Daily liquidity features in Spark (PLAN Phase 5; definitions: lf.features.spec, D-025, D-027).

The window logic is the DuckDB baseline's (lf.baseline.features_duckdb), ported to Spark SQL:
RANGE frames over pos, the market-trading-day number, so a 20-day window is
`RANGE BETWEEN 19 PRECEDING AND CURRENT ROW` whether or not the security traded every day.
Literals carry a D suffix so Spark reads them as doubles, not decimals.
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lf.features import spec

ELIGIBLE_MIN_DAYS = spec.MIN_20  # PLAN Phase 5: >= 15 days with volume > 0 in the 20-day window
PRICE_FLOOR = 1.0  # Rs; below it one tick (Rs 0.05) dominates Amihud and Corwin-Schultz (D-027)
WINSOR = (0.01, 0.99)
ZSCORE_COLUMNS = ["amihud_20d", "cs_20d", "cv_60d", "delivery_pct_20d", "adv_20d", "sigma_20d"]
EXTRA_COLUMNS = ["adv_20d", "sigma_20d"]
INPUT_COLUMNS = spec.INPUT_COLUMNS + ["close"]


def _d(x: float) -> str:
    return f"{x!r}D"


SQL = f"""
with cal as (
    select date, row_number() over (order by date) - 1 as pos from lf_calendar
),
base as (
    -- the calendar has one row per trading day (<= 5,208): broadcast it, so the big side is not
    -- shuffled by date and keeps any security_id layout for the windows below (D-041)
    select /*+ BROADCAST(c) */
           t.security_id, t.date, c.pos, t.volume, t.traded_value, t.ret, t.adj_high, t.adj_low,
           t.delivery_pct, t.close,
           case when t.volume > 0 and t.ret is not null and t.traded_value > 0
                then abs(t.ret) / (t.traded_value / {_d(spec.TV_UNIT)}) end as illiq,
           case when t.volume > 0 then 1 end as traded,
           lag(c.pos) over w as prev_pos, lag(t.adj_high) over w as h0, lag(t.adj_low) over w as l0
    from lf_rows t join cal c on t.date = c.date
    window w as (partition by t.security_id order by t.date)
),
cs_terms as (
    select *,
           pow(ln(h0 / l0), 2) + pow(ln(adj_high / adj_low), 2) as beta,
           pow(ln(greatest(h0, adj_high) / least(l0, adj_low)), 2) as gamma
    from base
),
cs_alpha as (
    select *, (sqrt(2 * beta) - sqrt(beta)) / {_d(spec.CS_K)} - sqrt(gamma / {_d(spec.CS_K)})
              as alpha
    from cs_terms
),
cs as (
    select *, case when pos - prev_pos = 1 then
                   case when s < 0 then 0.0D else s end end as cs_spread
    from (select *, 2 * (exp(alpha) - 1) / (1 + exp(alpha)) as s from cs_alpha)
)
select security_id, date, pos, close, traded_value, illiq,
       case when count(illiq) over w20 >= {spec.MIN_20}
            then avg(illiq) over w20 end as amihud_20d,
       cs_spread,
       case when count(cs_spread) over w20 >= {spec.MIN_20}
            then avg(cs_spread) over w20 end as cs_20d,
       case when count(traded_value) over w60 >= {spec.MIN_60}
            then stddev_samp(traded_value) over w60 / avg(traded_value) over w60 end as cv_60d,
       case when count(delivery_pct) over w20 >= {spec.MIN_20}
            then avg(delivery_pct) over w20 end as delivery_pct_20d,
       cast(count(traded) over w20 as bigint) as n_days_20,
       case when count(traded_value) over w20 >= {spec.MIN_20}
            then avg(traded_value) over w20 end as adv_20d,
       case when count(ret) over w20 >= {spec.MIN_20}
            then stddev_samp(ret) over w20 end as sigma_20d
from cs
window w20 as (partition by security_id order by pos
               range between {spec.WINDOW_20 - 1} preceding and current row),
       w60 as (partition by security_id order by pos
               range between {spec.WINDOW_60 - 1} preceding and current row)
"""


def features(spark: SparkSession, rows: DataFrame, calendar: DataFrame) -> DataFrame:
    """One row per input row: spec.DAILY_COLUMNS plus pos, close, traded_value, adv_20d and
    sigma_20d. `rows` holds INPUT_COLUMNS; `calendar` has the market trading days in `date`."""
    rows.select(*INPUT_COLUMNS).createOrReplaceTempView("lf_rows")
    calendar.select("date").distinct().createOrReplaceTempView("lf_calendar")
    return spark.sql(SQL)


def monthly(daily: DataFrame) -> DataFrame:
    """Monthly Amihud: mean illiq over the month's valid days, >= 15 valid days (spec)."""
    m = daily.groupBy("security_id", F.trunc("date", "month").alias("month")).agg(
        F.avg("illiq").alias("mean"), F.count("illiq").alias("n_days")
    )
    return m.select(
        "security_id",
        "month",
        F.when(F.col("n_days") >= spec.MIN_MONTH, F.col("mean")).alias("amihud_month"),
        F.col("n_days").cast("bigint"),
    )


def with_eligibility(daily: DataFrame) -> DataFrame:
    """eligible: >= 15 days with volume > 0 in the last 20 sessions and a close >= Rs 1."""
    ok = (F.col("n_days_20") >= ELIGIBLE_MIN_DAYS) & (F.col("close") >= PRICE_FLOOR)
    return daily.withColumn("eligible", F.coalesce(ok, F.lit(False)))


def zscores(daily: DataFrame, columns: list[str] = ZSCORE_COLUMNS) -> DataFrame:
    """Per date, among eligible rows: winsorise each column at its exact 1st and 99th
    percentiles, then z = (x - mean) / sample std. Ineligible rows and nulls get null."""
    elig = daily.where("eligible")
    lo, hi = WINSOR
    q = elig.groupBy("date").agg(
        *[F.expr(f"percentile({c}, array({lo}, {hi}))").alias(f"q_{c}") for c in columns]
    )
    e = elig.select("security_id", "date", *columns).join(q, "date")
    for c in columns:
        x, bounds = F.col(c), F.col(f"q_{c}")
        # greatest/least skip nulls, so a null must stay null explicitly
        clipped = F.least(F.greatest(x, bounds[0]), bounds[1])
        e = e.withColumn(f"w_{c}", F.when(x.isNull(), None).otherwise(clipped))
    by_date = Window.partitionBy("date")
    z = [
        (
            (F.col(f"w_{c}") - F.avg(f"w_{c}").over(by_date))
            / F.stddev_samp(f"w_{c}").over(by_date)
        ).alias(f"z_{c}")
        for c in columns
    ]
    return daily.join(e.select("security_id", "date", *z), ["security_id", "date"], "left")


def compute(
    spark: SparkSession, rows: DataFrame, calendar: DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(daily, monthly) in the baselines' pandas schema (spec.standardize), for parity checks."""
    d = features(spark, rows, calendar)
    m = monthly(d)
    return spec.standardize(d.select(*spec.DAILY_COLUMNS).toPandas(), m.toPandas())
