"""Daily liquidity features in DuckDB SQL (definitions: lf.features.spec, PLAN Appendix A).

Windows are RANGE frames over pos, the market-trading-day number, so a 20-day window is
`RANGE BETWEEN 19 PRECEDING AND CURRENT ROW` whether or not the security traded every day.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd

from lf.features import spec

_CS = f"""
    (sqrt(2 * beta) - sqrt(beta)) / {spec.CS_K!r} - sqrt(gamma / {spec.CS_K!r})
"""

SQL = f"""
with cal as (
    select date, row_number() over (order by date) - 1 as pos
    from (select distinct date from calendar)
),
base as (
    select t.security_id, t.date, c.pos, t.volume, t.traded_value, t.ret, t.adj_high, t.adj_low,
           t.delivery_pct,
           case when t.volume > 0 and t.ret is not null and t.traded_value > 0
                then abs(t.ret) / (t.traded_value / {spec.TV_UNIT!r}) end as illiq,
           case when t.volume > 0 then 1.0 end as traded,
           lag(c.pos) over w as prev_pos, lag(t.adj_high) over w as h0, lag(t.adj_low) over w as l0
    from rows t join cal c using (date)
    window w as (partition by t.security_id order by t.date)
),
cs_terms as (
    select *,
           pow(ln(h0 / l0), 2) + pow(ln(adj_high / adj_low), 2) as beta,
           pow(ln(greatest(h0, adj_high) / least(l0, adj_low)), 2) as gamma
    from base
),
cs as (
    select *, case when pos - prev_pos = 1 then
                   case when s < 0 then 0.0 else s end end as cs_spread
    from (select *, 2 * (exp(alpha) - 1) / (1 + exp(alpha)) as s
          from (select *, {_CS} as alpha from cs_terms))
)
select security_id, date, illiq,
       case when count(illiq) over w20 >= {spec.MIN_20}
            then avg(illiq) over w20 end as amihud_20d,
       cs_spread,
       case when count(cs_spread) over w20 >= {spec.MIN_20}
            then avg(cs_spread) over w20 end as cs_20d,
       case when count(traded_value) over w60 >= {spec.MIN_60}
            then stddev_samp(traded_value) over w60 / avg(traded_value) over w60 end as cv_60d,
       case when count(delivery_pct) over w20 >= {spec.MIN_20}
            then avg(delivery_pct) over w20 end as delivery_pct_20d,
       count(traded) over w20 as n_days_20
from cs
window w20 as (partition by security_id order by pos
               range between {spec.WINDOW_20 - 1} preceding and current row),
       w60 as (partition by security_id order by pos
               range between {spec.WINDOW_60 - 1} preceding and current row)
order by security_id, date
"""

MONTHLY_SQL = f"""
select security_id, month,
       case when n_days >= {spec.MIN_MONTH} then mean end as amihud_month, n_days
from (
    select security_id, date_trunc('month', date)::date as month,
           avg(illiq) as mean, count(illiq) as n_days
    from daily group by all
)
order by security_id, month
"""


def compute(
    rows: pd.DataFrame, calendar: pd.DataFrame | None = None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(daily, monthly) features. `rows` holds spec.INPUT_COLUMNS; `calendar` has a `date`
    column with the market trading days (default: the dates in `rows`)."""
    con = duckdb.connect()
    con.register("rows", rows[spec.INPUT_COLUMNS])
    con.register("calendar", calendar if calendar is not None else rows[["date"]])
    daily = con.sql(SQL).df()
    con.register("daily", daily)
    monthly = con.sql(MONTHLY_SQL).df()
    con.close()
    daily["n_days_20"] = daily["n_days_20"].astype("int64")
    monthly["n_days"] = monthly["n_days"].astype("int64")
    return spec.standardize(daily, monthly)


def run(silver_daily: Path, start, end, securities: list[str] | None = None):
    con = duckdb.connect()
    src = f"read_parquet('{silver_daily}/*/*.parquet', hive_partitioning = true)"
    where = f"date between DATE '{start}' and DATE '{end}'"
    calendar = con.sql(f"select distinct date from {src} where {where}").df()
    cols = ", ".join(spec.INPUT_COLUMNS)
    rows = con.sql(f"select {cols} from {src} where {where}").df()
    con.close()
    if securities is not None:
        rows = rows[rows["security_id"].isin(securities)]
    return compute(rows, calendar)
