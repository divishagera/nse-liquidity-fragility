from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from lf.ingest import intraday_profile as ip
from lf.ingest.probe import check_zip_hash

FIXTURES = Path(__file__).parent / "fixtures" / "intraday"
AAA, BBB = "AAA__EQ__NSE__NSE__MINUTE", "BBB__EQ__NSE__NSE__MINUTE"
D = {n: date(2020, 3, n) for n in range(1, 32)}


@pytest.fixture(scope="module")
def sd():
    return ip.symbol_days(FIXTURES)


def _row(sd, key, day):
    return sd[(sd["key"] == key) & (sd["date"] == D[day])].iloc[0]


def test_load_master_reads_segments():
    master = ip.load_master(FIXTURES)
    assert dict(zip(master["key"], master["segment"], strict=True)) == {
        "NIFTY_50__EQ__INDICES__NSE__MINUTE": "INDICES",
        AAA: "NSE",
        BBB: "NSE",
    }


def test_symbol_days_counts(sd):
    aaa2, aaa3, aaa4, aaa6 = (_row(sd, AAA, n) for n in (2, 3, 4, 6))
    assert (aaa2.bars, aaa2.session_bars, aaa2.zero_volume) == (2, 2, 1)
    assert (aaa3.bars, aaa3.session_bars, aaa3.valid_session_bars) == (2, 1, 1)  # 15:30 bar
    assert (aaa4.bars, aaa4.distinct_ts) == (2, 1)  # duplicate timestamp
    assert (aaa6.high_lt_low, aaa6.ohlc_outside_range) == (1, 1)
    bbb2, bbb3 = _row(sd, BBB, 2), _row(sd, BBB, 3)
    assert (bbb2.bad_offset, bbb2.valid_session_bars) == (1, 2)  # one +00:00 timestamp
    assert (bbb3.session_bars, bbb3.valid_session_bars, bbb3.null_values) == (2, 0, 2)


def test_trading_calendar_and_checks(sd):
    cal = ip.trading_calendar(sd, D[1], D[31])
    assert cal == [D[2], D[3], D[4], D[6]]
    checks = ip.calendar_checks(sd, cal, D[2], D[6])
    assert checks == {"missing_weekdays": [D[5]], "weekend_sessions": [], "dates_without_index": []}


def test_calendar_checks_lists_weekend_sessions():
    sd = pd.DataFrame({"key": ["X"], "date": [D[7]], "valid_session_bars": [10]})
    assert ip.calendar_checks(sd, [D[6], D[7]], D[6], D[7])["weekend_sessions"] == [D[7]]


def test_coverage_main_and_strict(sd):
    cal = ip.trading_calendar(sd, D[1], D[31])
    assert ip.coverage(sd, cal, [AAA, BBB]).to_dict() == {AAA: 1.0, BBB: 0.25}
    assert ip.coverage(sd, cal, [AAA, BBB], min_session_bars=2).to_dict() == {AAA: 0.75, BBB: 0.25}
    assert ip.coverage(sd, cal, ["MISSING"]).to_dict() == {"MISSING": 0.0}


def test_go_decision():
    cov = pd.Series({"a": 1.0, "b": 0.25, "c": 450 / 500})  # c is exactly at the threshold
    assert ip.go_decision(cov, threshold=0.9, min_symbols=2) == {
        "go": True,
        "n_pass": 2,
        "n_symbols": 3,
        "threshold": 0.9,
        "min_symbols": 2,
    }
    assert ip.go_decision(cov, threshold=0.9, min_symbols=3)["go"] is False


def test_strict_min_bars_is_338_of_375():
    assert ip.strict_min_bars() == 338  # ceil(0.9 * 375) = ceil(337.5)


def test_end_dates_flag_last_priced_day_in_window(sd):
    ends = ip.end_dates(sd, [AAA, BBB], window=(D[1], D[2]))
    assert ends.loc[AAA].tolist() == [D[2], D[6], False]
    assert ends.loc[BBB].tolist() == [D[2], D[2], True]  # 3 March holds only empty rows


def test_month_check(sd):
    cal = ip.trading_calendar(sd, D[1], D[31])
    m = ip.month_check(sd, cal, [AAA, BBB], 2020, 3)
    assert m.loc[AAA, ["days_expected", "days_present", "min_bars", "median_bars"]].tolist() == [
        4,
        4,
        1,
        2,
    ]
    assert m.loc[BBB, ["days_present", "min_bars"]].tolist() == [1, 2]


def test_check_zip_hash_ignores_junk_lines(tmp_path):
    (tmp_path / "a.zip").write_bytes(b"abc")
    sha_abc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    (tmp_path / "SHA256SUMS").write_text(f" * Waiting in queue...\n\n{sha_abc}  a.zip\n")
    assert check_zip_hash(tmp_path) == {
        "hash_lines": 1,
        "non_hash_lines": 1,
        "matches": {"a.zip": True},
    }
    (tmp_path / "a.zip").write_bytes(b"abd")
    assert check_zip_hash(tmp_path)["matches"] == {"a.zip": False}
