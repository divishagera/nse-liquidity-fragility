"""Profile of the Kaggle 1-minute dataset (Phase 1): coverage, end dates and bar quality.

One DuckDB pass over the CSVs builds a (key, date) table; the functions below work on it.
"""

from __future__ import annotations

import math
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd

INDEX_CALENDAR_KEY = "NIFTY_50__EQ__INDICES__NSE__MINUTE"
SESSION_FIRST_BAR, SESSION_LAST_BAR = "09:15", "15:29"
BARS_PER_SESSION = 375  # 09:15 to 15:29 inclusive
MARCH_2020_STOP_WINDOW = (date(2020, 3, 16), date(2020, 3, 31))


def load_master(csv_dir: Path) -> pd.DataFrame:
    """master.csv: one row per file key, with tradingsymbol, name and segment (INDICES or NSE)."""
    master = pd.read_csv(Path(csv_dir) / "master.csv", dtype=str)
    return master.rename(columns={"from": "listed_from", "to": "listed_to"})


def symbol_days(csv_dir: Path) -> pd.DataFrame:
    """One row per (key, date) with bar counts and quality counters, read from *__MINUTE.csv.

    `valid_session_bars` counts regular-session bars that carry a price: the files also hold
    empty rows (all fields null), e.g. during the March 2020 trading halts.

    Timestamps look like '2017-01-02 09:15:00+05:30': the first 19 characters are IST wall
    time and the rest is the UTC offset, which is checked rather than assumed.
    """
    pattern = str(Path(csv_dir) / "*__MINUTE.csv")
    sql = f"""
    with bars as (
        select
            regexp_extract(filename, '([^/]+)\\.csv$', 1) as key,
            substr(timestamp, 20) as utc_offset,
            strptime(substr(timestamp, 1, 19), '%Y-%m-%d %H:%M:%S') as ts,
            open, high, low, close, volume
        from read_csv('{pattern}', header = true, filename = true,
            columns = {{'timestamp': 'VARCHAR', 'open': 'DOUBLE', 'high': 'DOUBLE',
                        'low': 'DOUBLE', 'close': 'DOUBLE', 'volume': 'DOUBLE'}})
    )
    select
        key,
        cast(ts as date) as date,
        count(*) as bars,
        count(*) filter (strftime(ts, '%H:%M')
            between '{SESSION_FIRST_BAR}' and '{SESSION_LAST_BAR}') as session_bars,
        count(*) filter (strftime(ts, '%H:%M')
            between '{SESSION_FIRST_BAR}' and '{SESSION_LAST_BAR}'
            and close is not null) as valid_session_bars,
        count(distinct ts) as distinct_ts,
        count(*) filter (utc_offset <> '+05:30') as bad_offset,
        count(*) filter (open is null or high is null or low is null or close is null
            or volume is null) as null_values,
        count(*) filter (high < low) as high_lt_low,
        count(*) filter (open > high or close > high or open < low or close < low)
            as ohlc_outside_range,
        count(*) filter (least(open, high, low, close) <= 0) as nonpositive_price,
        count(*) filter (volume = 0) as zero_volume,
        min(ts) as first_ts,
        max(ts) as last_ts
    from bars
    group by all
    order by key, date
    """
    sd = duckdb.connect().sql(sql).df()
    sd["date"] = pd.to_datetime(sd["date"]).dt.date
    return sd


def trading_calendar(
    sd: pd.DataFrame, start: date, end: date, index_key: str = INDEX_CALENDAR_KEY
) -> list[date]:
    """Trading days in [start, end]: dates on which the index series has priced session bars."""
    rows = sd[(sd["key"] == index_key) & (sd["valid_session_bars"] > 0)]
    return sorted(d for d in rows["date"] if start <= d <= end)


def calendar_checks(sd: pd.DataFrame, calendar: list[date], start: date, end: date) -> dict:
    """Weekdays missing from the calendar (should all be holidays), weekend sessions in it,
    and dates on which some file has bars although the index has none."""
    cal = set(calendar)
    days = [start + timedelta(n) for n in range((end - start).days + 1)]
    window = sd[(sd["date"] >= start) & (sd["date"] <= end) & (sd["valid_session_bars"] > 0)]
    return {
        "missing_weekdays": [d for d in days if d.weekday() < 5 and d not in cal],
        "weekend_sessions": [d for d in calendar if d.weekday() >= 5],
        "dates_without_index": sorted(set(window["date"]) - cal),
    }


def coverage(
    sd: pd.DataFrame, calendar: list[date], keys: list[str], min_session_bars: int = 1
) -> pd.Series:
    """Share of calendar days on which each key has >= min_session_bars priced session bars."""
    cal = set(calendar)
    ok = sd[sd["date"].isin(cal) & (sd["valid_session_bars"] >= min_session_bars)]
    days = ok.groupby("key")["date"].nunique().reindex(keys, fill_value=0)
    return days / len(cal)


def go_decision(cov: pd.Series, threshold: float = 0.90, min_symbols: int = 120) -> dict:
    """PLAN.md Phase 1 rule: GO if at least min_symbols symbols reach threshold coverage."""
    n_pass = int((cov >= threshold - 1e-12).sum())
    return {
        "go": n_pass >= min_symbols,
        "n_pass": n_pass,
        "n_symbols": int(cov.size),
        "threshold": threshold,
        "min_symbols": min_symbols,
    }


def strict_min_bars(share: float = 0.90) -> int:
    """Bars needed for a day to count as complete under the strict definition (338 of 375)."""
    return math.ceil(share * BARS_PER_SESSION)


def end_dates(
    sd: pd.DataFrame, keys: list[str], window: tuple[date, date] = MARCH_2020_STOP_WINDOW
) -> pd.DataFrame:
    """First and last date with priced bars per key, flagged when the last falls inside `window`."""
    priced = sd[sd["key"].isin(keys) & (sd["valid_session_bars"] > 0)]
    span = priced.groupby("key")["date"].agg(first_date="min", last_date="max")
    span["stops_in_window"] = span["last_date"].between(*window)
    return span.reindex(keys)


def month_check(
    sd: pd.DataFrame, calendar: list[date], keys: list[str], year: int, month: int
) -> pd.DataFrame:
    """Per key: trading days of the month present, and min/median priced session bars on them."""
    days = [d for d in calendar if d.year == year and d.month == month]
    rows = sd[sd["key"].isin(keys) & sd["date"].isin(set(days)) & (sd["valid_session_bars"] > 0)]
    out = rows.groupby("key")["valid_session_bars"].agg(
        days_present="count", min_bars="min", median_bars="median"
    )
    out = out.reindex(keys)
    out["days_present"] = out["days_present"].fillna(0).astype(int)
    out.insert(0, "days_expected", len(days))
    return out
