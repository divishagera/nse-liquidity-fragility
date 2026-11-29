"""The daily liquidity features: definitions shared by every engine (PLAN Appendix A, D-025).

Phase 4 implements them in pandas, Polars and DuckDB, and Phase 5 in Spark. All engines read
the same silver/daily columns and produce the same two tables:

daily (one row per security and trading day it traded):
    illiq            |ret| / (traded_value / 1e7): Amihud, traded value in Rs crore; null
                     unless volume > 0 and ret exists
    amihud_20d       mean illiq over the last 20 market trading days, >= 15 valid days
    cs_spread        Corwin-Schultz spread of the day pair (t-1, t), stored on day t, so it
                     uses no later prices; needs the previous market trading day (gap 1)
    cs_20d           mean cs_spread over the last 20 market trading days, >= 15 valid days
    cv_60d           sample std / mean of traded_value over the last 60 market trading days,
                     >= 45 days present
    delivery_pct_20d mean delivery_pct over the last 20 market trading days, >= 15 present
    n_days_20        days with volume > 0 in the last 20 market trading days (eligibility,
                     PLAN Phase 5: >= 15)
monthly (one row per security and calendar month):
    amihud_month     mean illiq over the month's valid days, >= 15 valid days

Windows count market trading days (the dates in the input), not the security's own rows: a
stock that misses 6 of 20 sessions has 14 valid days and gets no 20-day value.
"""

from __future__ import annotations

TV_UNIT = 1e7  # Rs crore
WINDOW_20, MIN_20 = 20, 15
WINDOW_60, MIN_60 = 60, 45
MIN_MONTH = 15

INPUT_COLUMNS = ["security_id", "date", "volume", "traded_value", "ret", "adj_high", "adj_low",
                 "delivery_pct"]  # fmt: skip
DAILY_COLUMNS = ["security_id", "date", "illiq", "amihud_20d", "cs_spread", "cs_20d", "cv_60d",
                 "delivery_pct_20d", "n_days_20"]  # fmt: skip
MONTHLY_COLUMNS = ["security_id", "month", "amihud_month", "n_days"]
KEYS = {"daily": ["security_id", "date"], "monthly": ["security_id", "month"]}
CS_K = 3 - 2 * 2**0.5  # 3 - 2*sqrt(2), the Corwin-Schultz constant


def standardize(daily, monthly):
    """One pandas output schema for every engine: datetime64[ns] dates and months, int64
    counts, float64 measures, rows sorted by key."""
    import pandas as pd

    daily = daily[DAILY_COLUMNS].copy()
    monthly = monthly[MONTHLY_COLUMNS].copy()
    daily["date"] = pd.to_datetime(daily["date"]).astype("datetime64[ns]")
    monthly["month"] = pd.to_datetime(monthly["month"]).astype("datetime64[ns]")
    for frame, count in ((daily, "n_days_20"), (monthly, "n_days")):
        frame[count] = frame[count].astype("int64")
        for c in frame.columns:
            if c not in ("security_id", "date", "month", count):
                frame[c] = frame[c].astype("float64")
    daily = daily.sort_values(KEYS["daily"]).reset_index(drop=True)
    monthly = monthly.sort_values(KEYS["monthly"]).reset_index(drop=True)
    return daily, monthly
