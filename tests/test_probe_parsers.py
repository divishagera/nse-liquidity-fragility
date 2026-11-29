import zipfile
from datetime import date

import pandas as pd

from lf.ingest.probe import (
    OLD_TO_COMMON,
    UDIFF_TO_COMMON,
    _equal,
    read_bhavcopy,
    read_mto,
)

OLD = (
    "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,LAST,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,TIMESTAMP,"
    "TOTALTRADES,ISIN,\n"
    "ABC,EQ,10,11,9,10.5,10.4,10,100,1050.5,03-JUN-2024,7,INE000A01010,\n"
    "76NHAI31,NA,1000,1000,1000,1000,0,999,5,5000,03-JUN-2024,1,INE906B07EJ8,\n"
)
UDIFF = (
    "TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,"
    "FininstrmActlXpryDt,StrkPric,OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,LastPric,"
    "PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,TtlTradgVol,TtlTrfVal,"
    "TtlNbOfTxsExctd,SsnId,NewBrdLotQty,Rmks,Rsvd1,Rsvd2,Rsvd3,Rsvd4\n"
    "2024-06-03,2024-06-03,CM,NSE,STK,1,INE000A01010,ABC,EQ,,,,,ABC LTD,10.00,11.00,9.00,"
    "10.50,10.40,10.00,,10.50,,,100,1050.50,7,F1,1,,,,,\n"
    "2024-06-03,2024-06-03,CM,NSE,STK,2,INE906B07EJ8,76NHAI31,NA,,,,,TFB,1000,1000,1000,"
    "1000,,999,,1000,,,5,5000,1,F1,1,,,,,\n"
)
MTO = (
    "Security Wise Delivery Position - Compulsory Rolling Settlement\n"
    "10,MTO,03062024,208721272,0000752\n"
    "Trade Date <03-JUN-2024>,Settlement Type <N>,Settlement No <2024105>\n"
    "Record Type,Sr No,Name of Security,Quantity Traded,Deliverable Quantity(gross across "
    "client level),% of Deliverable Quantity to Traded Quantity\n"
    "20,1,ABC,EQ,100,40,40.00\n"
)


def _zip(tmp_path, name, text):
    path = tmp_path / f"{name}.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr(f"{name}.csv", text)
    return path


def test_old_and_udiff_rows_map_to_the_same_values(tmp_path):
    old = read_bhavcopy(_zip(tmp_path, "old", OLD), OLD_TO_COMMON, "%d-%b-%Y")
    udf = read_bhavcopy(_zip(tmp_path, "udiff", UDIFF), UDIFF_TO_COMMON, "%Y-%m-%d")
    cols = ["date", "symbol", "series", "isin", "open", "high", "low", "close", "prev_close",
            "volume", "traded_value", "num_trades"]  # fmt: skip
    pd.testing.assert_frame_equal(old[cols], udf[cols])
    abc = old.iloc[0]
    assert (abc.date, abc.close, abc.volume, abc.traded_value, abc.num_trades) == (
        date(2024, 6, 3), 10.5, 100, 1050.5, 7,
    )  # fmt: skip


def test_series_na_is_kept_as_text(tmp_path):
    old = read_bhavcopy(_zip(tmp_path, "old", OLD), OLD_TO_COMMON, "%d-%b-%Y")
    assert old["series"].tolist() == ["EQ", "NA"]


def test_empty_last_price_becomes_missing(tmp_path):
    udf = read_bhavcopy(_zip(tmp_path, "udiff", UDIFF), UDIFF_TO_COMMON, "%Y-%m-%d")
    assert udf["last"].isna().tolist() == [False, True]


def test_read_mto_parses_seven_fields_by_position(tmp_path):
    path = tmp_path / "MTO_03062024.DAT"
    path.write_text(MTO)
    mto = read_mto(path)
    row = mto.iloc[0]
    assert (row.date, row.symbol, row.series) == (date(2024, 6, 3), "ABC", "EQ")
    assert (row.mto_volume, row.deliverable_qty, row.delivery_pct) == (100, 40, 40.0)


def test_equal_uses_a_relative_tolerance():
    a = pd.Series([1.0, 1e9, 2.0])
    b = pd.Series([1.0 + 1e-9, 1e9 + 100, 2.1])
    assert _equal(a, b).tolist() == [True, True, False]  # 100 / 1e9 = 1e-7 <= 1e-6
    assert _equal(pd.Series(["x", "y"]), pd.Series(["x", "z"])).tolist() == [True, False]
