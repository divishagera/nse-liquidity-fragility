"""Split/bonus detector (D-020)."""

from datetime import date

import pandas as pd
import pytest

from lf.silver.split_detect import classify, nearest_ratio


def test_nearest_ratio_within_tolerance():
    label, ratio, dev = nearest_ratio(0.193)  # HEG 2024-10-18: 496.35 / 2570.40
    assert (label, ratio) == ("1/5", 0.2) and dev == pytest.approx(-0.035)
    assert nearest_ratio(0.5049)[0] == "1/2"
    assert nearest_ratio(0.8) is None  # an 20% fall is no standard ratio


def cand(sid, isin, prev_isin, ratio, vol_after=100.0):
    return dict(security_id=sid, symbol_raw=sid, date=date(2024, 10, 18), isin=isin,
                prev_isin=prev_isin, close=ratio * 100, prev_close_row=100.0,
                price_ratio=ratio, vol_before=100.0, vol_after=vol_after)  # fmt: skip


def test_isin_change_is_high_confidence_and_applied():
    out = classify(pd.DataFrame([cand("HEG", "INE545A01024", "INE545A01016", 0.193)]), set())
    assert (out.confidence.iloc[0], bool(out.applied.iloc[0])) == ("high", True)


def test_volume_alone_is_not_applied():
    out = classify(pd.DataFrame([cand("X", "INE1", "INE1", 0.49, vol_after=300.0),
                                 cand("Y", "INE2", "INE2", 0.49)]), set())  # fmt: skip
    assert out.confidence.tolist() == ["medium", "low"]
    assert not out.applied.any()


def test_an_official_record_that_day_blocks_the_detector():
    c = cand("SANOFI", "INE3", "INE4", 0.666)  # e.g. a demerger day
    out = classify(pd.DataFrame([c]), set(), {("SANOFI", date(2024, 10, 18))})
    assert bool(out.official_record.iloc[0]) and not out.applied.iloc[0]
