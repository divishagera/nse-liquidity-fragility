"""Bhavcopy and MTO parsers: both formats map to the same rows (PLAN Phase 3 acceptance)."""

from datetime import date

import pandas as pd
from silver_fixtures import bar, mto_text, old_zip, udiff_zip

from lf.silver.parse_bhavcopy import parse_bhavcopy_bytes, parse_mto_bytes, read_bhavcopy

D = date(2024, 6, 3)
BARS = [
    bar("ABC", "EQ", "INE000A01018", 10, 11, 9, 10.5, 10, 100, trades=7),
    bar("76NHAI31", "NA", "INE906B07EJ8", 1000, 1000, 1000, 1000, 999, 5, trades=1),
]


def test_old_and_udiff_files_give_identical_rows(spark, tmp_path):
    (tmp_path / "old.zip").write_bytes(old_zip(D, BARS))
    (tmp_path / "udiff.zip").write_bytes(udiff_zip(D, BARS))
    df = read_bhavcopy(spark, [str(tmp_path / "old.zip"), str(tmp_path / "udiff.zip")]).toPandas()
    old = df[df.source_format == "old"].drop(columns="source_format").reset_index(drop=True)
    udf = df[df.source_format == "udiff"].drop(columns="source_format").reset_index(drop=True)
    pd.testing.assert_frame_equal(old.sort_values("symbol").reset_index(drop=True),
                                  udf.sort_values("symbol").reset_index(drop=True))  # fmt: skip
    abc = old[old.symbol == "ABC"].iloc[0]
    assert (abc.date, abc.close, abc.volume, abc.traded_value, abc.num_trades) == (
        D, 10.5, 100, 1050.0, 7,
    )  # fmt: skip


def test_series_na_stays_text():
    df = parse_bhavcopy_bytes(old_zip(D, BARS))
    assert df["series"].tolist() == ["EQ", "NA"]


def test_2005_header_without_isin_and_trades_gives_nulls():
    df = parse_bhavcopy_bytes(old_zip(date(2005, 1, 3), BARS[:1], with_isin=False))
    row = df.iloc[0]
    assert row.date == date(2005, 1, 3)
    assert row["isin"] is None and pd.isna(row["num_trades"])
    assert (row.close, row.volume) == (10.5, 100)


def test_mto_is_parsed_by_position():
    df = parse_mto_bytes(mto_text(D, [("ABC", "EQ", 100, 40)]))
    row = df.iloc[0]
    assert (row.date, row.symbol, row.series) == (D, "ABC", "EQ")
    assert (row.mto_volume, row.deliverable_qty, row.delivery_pct) == (100, 40, 40.0)
