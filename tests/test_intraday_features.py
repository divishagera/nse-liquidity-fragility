"""Phase 6: intraday measures and Kyle's lambda on hand-built 1-minute bars."""

import math
from datetime import date, datetime, timedelta

import numpy as np
import pytest

from lf.features import intraday

SCHEMA = (
    "ts timestamp_ntz, date date, security_id string, segment string, close double, volume long"
)


def bar(d: date, hhmm: str, close, volume, sid="A"):
    h, m = map(int, hhmm.split(":"))
    return (datetime(d.year, d.month, d.day, h, m), d, sid, "NSE", close, volume)


def rv_reference(minutes: list[int], closes: list[float | None]) -> float:
    """NumPy reference: returns only between consecutive priced minutes."""
    priced = [(m, c) for m, c in zip(minutes, closes, strict=True) if c is not None]
    r = [math.log(c / pc) for (pm, pc), (m, c) in zip(priced, priced[1:], strict=False)
         if m - pm == 1]  # fmt: skip
    return float(np.sqrt(np.sum(np.square(r))))


def test_rv_matches_numpy_on_three_stock_days(spark):
    rng = np.random.default_rng(5)
    cases = {("A", date(2020, 3, 2)): None, ("A", date(2020, 3, 3)): 4, ("B", date(2020, 3, 2)): 7}
    rows, expected = [], {}
    for (sid, d), gap in cases.items():
        minutes = list(range(15, 45))  # 09:15 .. 09:44
        closes = [float(c) for c in 100 * np.exp(np.cumsum(rng.normal(0, 0.002, len(minutes))))]
        if gap is not None:
            closes[gap] = None  # an empty minute breaks the chain
        rows += [bar(d, f"09:{m:02d}", c, 10, sid) for m, c in zip(minutes, closes, strict=True)]
        expected[(sid, d)] = rv_reference(minutes, closes)
    out = intraday.daily_measures(spark.createDataFrame(rows, SCHEMA)).collect()
    got = {(r.security_id, r.date): r.rv for r in out}
    assert got == pytest.approx(expected, rel=1e-12)
    n = {(r.security_id, r.date): r.n_returns for r in out}
    assert n == {
        ("A", date(2020, 3, 2)): 29,
        ("A", date(2020, 3, 3)): 27,
        ("B", date(2020, 3, 2)): 27,
    }


def test_zero_volume_and_first_last_15_shares(spark):
    d = date(2020, 3, 4)
    rows = [bar(d, "09:15", 10.0, 100), bar(d, "09:16", 10.0, 0), bar(d, "12:00", 10.0, 50),
            bar(d, "15:20", 10.0, 50), bar(d, "15:21", None, None)]  # fmt: skip
    r = intraday.daily_measures(spark.createDataFrame(rows, SCHEMA)).first()
    assert (r.priced_bars, r.zero_volume_minutes, r.volume) == (4, 1, 200)
    assert (r.zero_volume_share, r.first15_share, r.last15_share) == (0.25, 0.5, 0.25)
    assert r.last15_unreliable is False


def test_last15_is_null_on_the_2019_09_23_gap(spark):
    d = date(2019, 9, 23)
    r = intraday.daily_measures(
        spark.createDataFrame([bar(d, "09:15", 10.0, 100), bar(d, "15:14", 10.0, 100)], SCHEMA)
    ).first()
    assert r.last15_share is None and r.last15_unreliable is True and r.first15_share == 0.5


def _lambda_bars(days: list[date], lam: float = 2.0):
    rows = []
    for d in days:
        close = 100.0
        for k in range(75):  # 09:15 .. 15:29 in 5-minute buckets
            v = 100_000 * (1 + k % 3)
            sign = 1 if k % 2 else -1
            if k:
                close *= math.exp(lam * sign * v / intraday.VOLUME_UNIT)  # r5 = lam * signed vol
            start = datetime(d.year, d.month, d.day, 9, 15) + timedelta(minutes=5 * k)
            for j in range(5):
                rows.append(
                    (start + timedelta(minutes=j), d, "A", "NSE", close, v if j == 0 else 0)
                )
    return rows


def test_kyle_lambda_is_exact_when_returns_are_linear_in_signed_volume(spark):
    bars = spark.createDataFrame(_lambda_bars([date(2020, 3, 2), date(2020, 3, 3)]), SCHEMA)
    r5 = intraday.five_minute_returns(bars)
    assert r5.count() == 2 * 74  # no return across days or from the first bucket
    lam = intraday.kyle_lambda(r5).first()
    assert (lam.month, lam.n) == (date(2020, 3, 1), 148)
    assert lam.kyle_lambda == pytest.approx(2.0, rel=1e-9)
    assert lam.kyle_lambda_se == pytest.approx(0.0, abs=1e-9)


def test_kyle_lambda_needs_enough_points(spark):
    bars = spark.createDataFrame(_lambda_bars([date(2020, 3, 2)]), SCHEMA)
    lam = intraday.kyle_lambda(intraday.five_minute_returns(bars)).first()
    assert lam.n == 74 and lam.kyle_lambda is None  # 74 < 100
