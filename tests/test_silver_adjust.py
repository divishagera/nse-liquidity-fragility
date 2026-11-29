"""Official corporate actions (D-019): ratios, the price-move check and backward factors."""

import math
from datetime import date

import pandas as pd
import pytest

from lf.silver import adjust


def one(subject, fv=None):
    (act,) = adjust.parse_subject(subject, fv)
    return act


def test_ratios_from_real_subjects():
    assert one("Bonus 3:1")["ratio"] == 0.25  # 3 new for 1 held: price x 1/4
    assert one("Bonus 1:2")["ratio"] == pytest.approx(2 / 3)
    assert one("Agm/ Div-100%/Bonus 1:1")["ratio"] == 0.5
    split = "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Re 1/- Per Share"
    assert (one(split)["kind"], one(split)["ratio"]) == ("split", 0.1)
    assert (
        one("Face Value Split (Sub-Division) - From Rs10/- Per Share To Rs 5/- Per Share")["ratio"]
        == 0.5
    )
    assert one("Consolidation of Shares From Rs 1/- Per Share To Rs 10/- Per Share")["ratio"] == 10
    assert one("Demerger")["kind"] == "demerger"
    assert adjust.parse_subject("Interim Dividend - Rs 5 Per Share") == []


def test_rights_factor_is_the_theoretical_ex_rights_price():
    act = one("Rights 1:1 @ Premium Rs 0/-", "1")
    assert (act["kind"], act["a"], act["b"], act["issue_price"]) == ("rights", 1, 1, 1.0)
    # TERP = (1 x 1.38 + 1 x 1.00) / 2 = 1.19; factor = 1.19 / 1.38
    assert adjust.rights_factor(1, 1, 1.0, 1.38) == pytest.approx(0.862319, abs=1e-6)
    assert adjust.rights_factor(1, 4, 50.0, 40.0) is None  # issue above the market price


def ctx(**kw):
    base = dict(symbol="ABC", isin="INE000A01018", series="EQ", ex_date=date(2024, 3, 5),
                subject="", kind="split", ratio=0.5, a=None, b=None, issue_price=None,
                security_id="INE000A01018", apply_date=date(2024, 3, 5), close=26.0,
                prev_close_row=100.0, r_raw=math.log(0.26))  # fmt: skip
    return {**base, **kw}


def test_split_and_bonus_on_one_day_multiply():
    out = adjust.resolve_official(pd.DataFrame([ctx(kind="split"), ctx(kind="bonus")]))
    assert out["applied"].tolist() == [True, True]
    ev = adjust.final_events(out, pd.DataFrame(), pd.DataFrame())
    assert math.exp(ev["log_ratio"].iloc[0]) == pytest.approx(0.25)


def test_a_record_without_a_price_move_is_not_applied():
    out = adjust.resolve_official(pd.DataFrame([ctx(close=101.0, r_raw=math.log(1.01))]))
    assert not out["applied"].iloc[0]
    assert out["reason"].iloc[0].startswith("record without price move")


def test_reasons_for_not_applying():
    out = adjust.resolve_official(pd.DataFrame([
        ctx(kind="demerger", ratio=None), ctx(security_id=None), ctx(apply_date=None),
        ctx(prev_close_row=None, r_raw=None),
    ]))  # fmt: skip
    assert out["reason"].tolist() == [
        "demerger: not adjusted", "no matching security",
        "no trade within 5 trading days of the ex-date", "no earlier rows to adjust",
    ]  # fmt: skip


def test_overrides_reject_and_apply():
    official = adjust.resolve_official(pd.DataFrame([ctx()]))
    overrides = pd.DataFrame({"security_id": ["INE000A01018", "INE999Z01011"],
                              "date": [date(2024, 3, 5), date(2024, 4, 1)],
                              "ratio": [None, 0.2], "action": ["reject", "apply"]})  # fmt: skip
    ev = adjust.final_events(official, pd.DataFrame(), overrides)
    assert ev[["security_id", "source"]].values.tolist() == [["INE999Z01011", "override"]]
    assert math.exp(ev["log_ratio"].iloc[0]) == pytest.approx(0.2)


def test_backward_factor_makes_a_1_to_5_split_continuous(spark):
    days = [date(2024, 1, k) for k in (1, 2, 3, 4, 5)]
    closes = [100.0, 102.0, 101.0, 20.4, 20.6]  # 1:5 split effective on 4 Jan
    rows = spark.createDataFrame(
        [("S", d, k, c, c, c, c) for k, (d, c) in enumerate(zip(days, closes, strict=True))],
        "security_id string, date date, pos long, open double, high double, low double, "
        "close double",
    )
    events = pd.DataFrame({"security_id": ["S"], "date": [days[3]], "log_ratio": [math.log(0.2)]})
    out = adjust.apply_events(spark, rows, events).orderBy("date").toPandas()
    assert out["adj_factor"].tolist() == pytest.approx([0.2, 0.2, 0.2, 1.0, 1.0])
    assert out["adj_close"].tolist() == pytest.approx([20.0, 20.4, 20.2, 20.4, 20.6])
    assert out["ret"].iloc[3] == pytest.approx(math.log(20.4 / 20.2))  # no -161% jump
    assert pd.isna(out["ret"].iloc[0]) and out["gap_days"].tolist()[1:] == [1, 1, 1, 1]
