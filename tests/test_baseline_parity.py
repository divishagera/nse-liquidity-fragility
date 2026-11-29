"""Phase 4: the single-node engines on a hand-built market, and parity on real Silver."""

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from lf.baseline import features_duckdb, features_pandas, features_polars, parity
from lf.config import paths
from lf.features import spec

ENGINES = {"pandas": features_pandas, "polars": features_polars, "duckdb": features_duckdb}


def test_corwin_schultz_hand_values():
    # H = 11, L = 10 on both days: beta = 2 ln(1.1)^2, gamma = ln(1.1)^2, so alpha = ln(1.1)
    # exactly and S = 2 (1.1 - 1) / (1 + 1.1) = 0.2 / 2.1.
    assert features_pandas.corwin_schultz(11, 10, 11, 10) == pytest.approx(0.2 / 2.1, rel=1e-12)
    assert features_pandas.corwin_schultz(10.5, 10, 12, 11.5) == 0.0  # alpha < 0: clamped
    assert features_pandas.corwin_schultz(102, 98, 101, 99) == pytest.approx(0.011398, abs=1e-6)


# A synthetic market: 70 weekdays from 2024-01-01.
DAYS = [d for d in (date(2024, 1, 1) + timedelta(k) for k in range(100)) if d.weekday() < 5][:70]
MISSING_B = set(range(10, 16))  # B does not trade on days 10-15


def market() -> pd.DataFrame:
    rows = []
    for k, d in enumerate(DAYS):
        # A: ret 1%, Rs 2 crore a day -> illiq 0.01 / 2 = 0.005; H/L 11/10 -> S = 0.2/2.1.
        rows.append(("A", d, 100, 2e7, None if k == 0 else 0.01, 11.0, 10.0, 40.0))
        if k not in MISSING_B:
            rows.append(("B", d, 100, 2e7, None if k == 0 else 0.01, 11.0, 10.0, None))
        # C: traded value alternates Rs 1 and 3 crore -> 60-day CV = 0.5 * sqrt(60 / 59).
        rows.append(
            ("C", d, 100, 1e7 if k % 2 == 0 else 3e7, None if k == 0 else 0.0, 11.0, 10.0, 50.0)
        )
    return pd.DataFrame(rows, columns=spec.INPUT_COLUMNS)


def run(engine: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    df = market()
    if engine == "polars":
        import polars as pl

        return features_polars.compute(pl.from_pandas(df), pl.Series("date", DAYS))
    if engine == "duckdb":
        return features_duckdb.compute(df, pd.DataFrame({"date": DAYS}))
    return features_pandas.compute(df, np.array(DAYS, dtype=object))


def at(daily, sid, k, col):
    row = daily[(daily.security_id == sid) & (daily.date == pd.Timestamp(DAYS[k]))]
    return row[col].iloc[0]


@pytest.mark.parametrize("engine", ENGINES)
def test_amihud_needs_15_valid_days_in_20(engine):
    daily, _ = run(engine)
    assert at(daily, "A", 0, "illiq") != at(daily, "A", 0, "illiq")  # no ret on the first day
    assert at(daily, "A", 1, "illiq") == pytest.approx(0.005)
    assert math.isnan(at(daily, "A", 14, "amihud_20d"))  # days 1-14: 14 valid days
    assert at(daily, "A", 15, "amihud_20d") == pytest.approx(0.005)  # 15 valid days
    assert at(daily, "A", 19, "n_days_20") == 20


@pytest.mark.parametrize("engine", ENGINES)
def test_windows_count_market_days_not_rows(engine):
    daily, _ = run(engine)
    # Day 19: B traded on 14 of the last 20 market days (missed 10-15), so no 20-day values,
    # although it has 20 rows of its own by day 25.
    assert at(daily, "B", 19, "n_days_20") == 14
    assert math.isnan(at(daily, "B", 19, "amihud_20d"))
    assert math.isnan(at(daily, "B", 29, "amihud_20d"))  # window 10-29 still misses 6 days
    assert at(daily, "B", 30, "amihud_20d") == pytest.approx(0.005)  # window 11-30: 15 days
    assert math.isnan(at(daily, "B", 16, "cs_spread"))  # previous row is day 9: not consecutive


@pytest.mark.parametrize("engine", ENGINES)
def test_corwin_schultz_20d_cv_and_delivery(engine):
    daily, _ = run(engine)
    assert at(daily, "A", 1, "cs_spread") == pytest.approx(0.2 / 2.1)
    assert at(daily, "A", 20, "cs_20d") == pytest.approx(0.2 / 2.1)
    assert at(daily, "C", 59, "cv_60d") == pytest.approx(0.5 * math.sqrt(60 / 59))
    assert math.isnan(at(daily, "C", 43, "cv_60d")) and not math.isnan(at(daily, "C", 44, "cv_60d"))
    assert at(daily, "A", 20, "delivery_pct_20d") == pytest.approx(40.0)
    assert math.isnan(at(daily, "B", 30, "delivery_pct_20d"))  # no delivery data (BE-like)


@pytest.mark.parametrize("engine", ENGINES)
def test_monthly_amihud(engine):
    _, monthly = run(engine)
    jan = monthly[monthly.month == pd.Timestamp("2024-01-01")].set_index("security_id")
    assert jan.loc["A", "n_days"] == 22  # 23 sessions, no ret on the first
    assert jan.loc["A", "amihud_month"] == pytest.approx(0.005)
    assert jan.loc["B", "n_days"] == 16  # 6 sessions missed


def test_the_three_engines_agree_on_the_synthetic_market():
    ref = run("pandas")
    for engine in ("polars", "duckdb"):
        out = run(engine)
        for k, table in enumerate(("daily", "monthly")):
            r = parity.compare(ref[k], out[k], spec.KEYS[table])
            assert r["null_mismatch"].sum() == 0 and r["fails"].sum() == 0, (engine, table, r)


SILVER = paths()["silver"] / "daily"


@pytest.mark.skipif(not SILVER.exists(), reason="needs silver/daily (python -m lf.silver build)")
def test_parity_on_50_securities_over_two_years():
    """PLAN Phase 4 acceptance: the engines agree within 1e-9 relative error (with a 1e-12
    absolute floor for round-off at zero) on 50 securities x 2019-2020 of real Silver data."""
    ids = parity.sample_securities(SILVER, parity.SAMPLE_START, parity.SAMPLE_END)
    if len(ids) < parity.SAMPLE_SIZE:
        pytest.skip("silver/daily does not cover 2019-2020")
    out = {
        n: m.run(SILVER, parity.SAMPLE_START, parity.SAMPLE_END, ids) for n, m in ENGINES.items()
    }
    for other in ("polars", "duckdb"):
        for k, table in enumerate(("daily", "monthly")):
            r = parity.compare(out["pandas"][k], out[other][k], spec.KEYS[table])
            assert r["null_mismatch"].sum() == 0 and r["fails"].sum() == 0, (other, table, r)
