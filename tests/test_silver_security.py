"""Security master (D-013): one security_id across ISIN and symbol changes."""

from datetime import date, timedelta

import pandas as pd

from lf.silver.schema import is_equity_isin
from lf.silver.security import link_spells

CAL = [date(2024, 1, 1) + timedelta(k) for k in range(60)]  # every day counts as a session here


def spells(*rows):
    return pd.DataFrame(rows, columns=["symbol_raw", "isin", "first_date", "last_date"])


def d(k):
    return CAL[k]


def ids(df):
    keys = zip(df["symbol_raw"], df["isin"].fillna("-"), strict=True)
    return dict(zip(keys, df["security_id"], strict=True))


def test_new_isin_at_a_split_keeps_the_security():
    out = link_spells(
        spells(("ABC", "INE000A01018", d(0), d(9)), ("ABC", "INE000A01026", d(10), d(20))), CAL
    )
    assert set(out.security_id) == {"INE000A01018"}
    assert out.set_index("isin").loc["INE000A01026", "link_rule"] == "same_symbol"


def test_a_long_gap_starts_a_new_security():
    out = link_spells(
        spells(("ABC", "INE000A01018", d(0), d(9)), ("ABC", "INE111B01011", d(16), d(20))), CAL
    )
    assert out.security_id.nunique() == 2


def test_renamed_symbol_keeps_its_isin_and_gets_the_current_symbol():
    out = link_spells(
        spells(("OLDCO", "INE000A01018", d(0), d(9)), ("NEWCO", "INE000A01018", d(10), d(20))), CAL
    )
    assert set(out.security_id) == {"INE000A01018"}
    assert set(out.symbol) == {"NEWCO"}


def test_pre_isin_rows_follow_a_two_step_symbol_change_chain():
    # IBSEC -> IBVENTURES -> DHANI (NSE symbolchange.csv); only the last spell carries an ISIN.
    sp = spells(("IBSEC", None, d(0), d(9)), ("IBVENTURES", None, d(10), d(19)),
                ("DHANI", "INE274G01010", d(20), d(30)))  # fmt: skip
    changes = pd.DataFrame({"old": ["IBSEC", "IBVENTURES"], "new": ["IBVENTURES", "DHANI"],
                            "effective": [d(10), d(20)]})  # fmt: skip
    out = link_spells(sp, CAL, changes)
    assert set(out.security_id) == {"INE274G01010"}
    assert ids(out)[("IBSEC", "-")] == "INE274G01010"
    assert set(out.symbol) == {"DHANI"}
    assert link_spells(sp, CAL).security_id.nunique() == 3  # without the symbol-change list


def test_a_symbol_that_never_reaches_an_isin_gets_a_noisin_id():
    out = link_spells(spells(("OLDLTD", None, d(0), d(9))), CAL)
    assert out.security_id.tolist() == ["NOISIN:OLDLTD"]


def test_equity_isin_filter():
    assert is_equity_isin("INE002A01018")  # equity shares (type 01)
    assert not is_equity_isin("INF204KB14I2")  # ETF / mutual fund unit
    assert not is_equity_isin("INE093R20011")  # rights entitlement (type 20)
    assert not is_equity_isin("IN9155A01020")  # partly paid
    assert not is_equity_isin(None)
