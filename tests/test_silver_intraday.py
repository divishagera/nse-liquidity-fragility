"""silver/intraday_1m: session filter, IST timestamps, empty rows kept, symbol mapping."""

from datetime import date, datetime

import pandas as pd

from lf.silver import intraday

CSV = """timestamp,open,high,low,close,volume
2020-03-13 09:14:00+05:30,10,10,10,10,5.0
2020-03-13 09:15:00+05:30,10,11,9,10.5,100.0
2020-03-13 09:22:00+05:30,,,,,
2020-03-13 15:29:00+05:30,10.5,10.6,10.4,10.6,50.0
2020-03-13 15:30:00+05:30,10.6,10.6,10.6,10.6,7.0
"""


def test_session_bars_in_ist_with_empty_rows_kept(spark, tmp_path):
    (tmp_path / "M_M__EQ__NSE__NSE__MINUTE.csv").write_text(CSV)
    (tmp_path / "NIFTY_50__EQ__INDICES__NSE__MINUTE.csv").write_text(CSV)
    master = pd.DataFrame(
        {
            "key": ["M_M__EQ__NSE__NSE__MINUTE", "NIFTY_50__EQ__INDICES__NSE__MINUTE"],
            "tradingsymbol": ["M&M", "NIFTY 50"],
            "segment": ["NSE", "INDICES"],
        }
    )
    spells = pd.DataFrame(
        {
            "symbol_raw": ["M&M"],
            "security_id": ["INE101A01026"],
            "first_date": [date(2005, 1, 3)],
            "last_date": [date(2024, 12, 31)],
        }
    )
    keys = intraday.symbol_map(master, spells)
    out = intraday.read_intraday(spark, tmp_path, keys).orderBy("tradingsymbol", "ts").toPandas()
    mm = out[out.tradingsymbol == "M&M"]
    hhmm = [t.strftime("%H:%M") for t in mm.ts]
    assert hhmm == ["09:15", "09:22", "15:29"]  # 09:14 and 15:30 dropped
    assert mm.ts.iloc[0] == datetime(2020, 3, 13, 9, 15)  # IST wall time, no zone
    assert mm.close.isna().tolist() == [False, True, False]  # the halt minute stays empty
    assert set(mm.security_id) == {"INE101A01026"} and set(mm.utc_offset) == {"+05:30"}
    assert out[out.segment == "INDICES"].security_id.isna().all()
    assert set(out.year) == {2020} and mm.volume.tolist()[0] == 100


def test_parquet_readers_outside_spark_see_ist_wall_time(spark, tmp_path):
    (tmp_path / "csv").mkdir()
    (tmp_path / "csv" / "M_M__EQ__NSE__NSE__MINUTE.csv").write_text(CSV)
    keys = pd.DataFrame(
        {"key": ["M_M__EQ__NSE__NSE__MINUTE"], "tradingsymbol": ["M&M"], "segment": ["NSE"],
         "security_id": [None]}
    )  # fmt: skip
    intraday.read_intraday(spark, tmp_path / "csv", keys).write.parquet(str(tmp_path / "pq"))
    back = pd.read_parquet(tmp_path / "pq").sort_values("ts")
    assert back.ts.iloc[0] == pd.Timestamp("2020-03-13 09:15:00")  # not 03:45 (UTC)
