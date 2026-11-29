"""AMFI, NIFTY/VIX and sector reference tables."""

import json
from datetime import date

import openpyxl
import pytest

from lf.silver import reference


@pytest.mark.parametrize(
    "name, period",
    [
        (
            "Avg. Market Capitalization of listed companies during Jul-Dec 2019.xlsx",
            ("2019H2", date(2019, 12, 31)),
        ),
        (
            "Avg. Market Capitalization of listed companies during -Jan-June 2018.xlsx",
            ("2018H1", date(2018, 6, 30)),
        ),
        ("Average_Market_Capitalization_30_Jun2024_2a1ab4c1d8.xlsx", ("2024H1", date(2024, 6, 30))),
        (
            "AverageMarketCapitalizationoflistedcompaniesduringthesixmonthsended31Dec2024.xlsx",
            ("2024H2", date(2024, 12, 31)),
        ),
        (
            "Average Market Capitalization of Listed Companies during Jul - Dec_2020_Final.xlsx",
            ("2020H2", date(2020, 12, 31)),
        ),
        ("list.xlsx", None),
    ],
)
def test_amfi_period_from_real_file_names(name, period):
    assert reference.amfi_period(name) == period


def _amfi_xlsx(path):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Average Market Capitalization of listed companies during Jul-Dec 2019"])
    ws.append(
        [
            "Sr. No.",
            "Company name",
            "ISIN",
            "BSE Symbol",
            "BSE 6 month Avg",
            "NSE Symbol",
            "NSE 6 month Avg",
            "Average of All Exchanges (Rs. Cr.)",
            "Categorization as per SEBI Circular dated Oct 6, 2017",
        ]
    )
    ws.append(
        [
            1,
            "Reliance Industries Ltd",
            "INE002A01018",
            "RELIANCE",
            1,
            "RELIANCE",
            1,
            862948.4,
            "Large Cap",
        ]
    )
    ws.append([2, "Some Mid Ltd", "INE000B01011", "SML", 1, None, 1, 25000.5, " Mid Cap"])
    ws.append([3, "Unlisted Co", "NA", None, None, None, None, 12.0, "Small Cap"])
    wb.save(path)


def test_parse_amfi_xlsx_finds_the_header_and_cleans_values(tmp_path):
    path = tmp_path / "Avg. Market Capitalization of listed companies during Jul-Dec 2019.xlsx"
    _amfi_xlsx(path)
    df = reference.parse_amfi_xlsx(path)
    assert df["category"].tolist() == ["Large Cap", "Mid Cap", "Small Cap"]  # trimmed
    assert df["isin"].tolist()[:2] == ["INE002A01018", "INE000B01011"]
    assert df["isin"].isna().tolist() == [False, False, True]  # 'NA' means missing
    assert df["avg_mcap_cr"].tolist() == [862948.4, 25000.5, 12.0]
    table, notes = reference.amfi_table([path])
    assert set(table["period"]) == {"2019H2"} and notes == []


def test_index_and_vix_tables(tmp_path):
    nifty = [
        {
            "EOD_INDEX_NAME": "NIFTY 50",
            "EOD_OPEN_INDEX_VAL": 21487.25,
            "EOD_HIGH_INDEX_VAL": 21741.35,
            "EOD_CLOSE_INDEX_VAL": 21725.7,
            "EOD_LOW_INDEX_VAL": 21448.85,
            "HIT_TURN_OVER": 41587.85,
            "HIT_TRADED_QTY": 410583065,
            "EOD_TIMESTAMP": "31-JAN-2024",
        }
    ]
    vix = [
        {
            "EOD_TIMESTAMP": "01-JAN-2024",
            "EOD_OPEN_INDEX_VAL": 14.5025,
            "EOD_HIGH_INDEX_VAL": 14.8675,
            "EOD_LOW_INDEX_VAL": 14.3275,
            "EOD_CLOSE_INDEX_VAL": 14.68,
            "EOD_PREV_CLOSE": 14.5025,
        }
    ]
    (tmp_path / "n.json").write_text(json.dumps({"data": nifty}))
    (tmp_path / "v.json").write_text(json.dumps({"data": vix}))
    n = reference.index_table({"nifty50": [tmp_path / "n.json"], "nifty_midcap150": []}).iloc[0]
    assert n["index"] == "nifty50"
    assert (n["date"], n["close"], n["traded_qty"], n["turnover_cr"]) == (
        date(2024, 1, 31),
        21725.7,
        410583065,
        41587.85,
    )
    v = reference.vix_table([tmp_path / "v.json"]).iloc[0]
    assert (v["date"], v["close"], v["prev_close"]) == (date(2024, 1, 1), 14.68, 14.5025)


def test_sector_table_reads_columns_by_name(tmp_path):
    (tmp_path / "ind_niftytotalmarket_list.csv").write_text(
        "Company Name,Industry,Symbol,Series,ISIN Code\n"
        "Reliance Industries Ltd.,Oil Gas & Consumable Fuels,RELIANCE,EQ,INE002A01018\n"
    )
    df = reference.sector_table([tmp_path / "ind_niftytotalmarket_list.csv"])
    assert df.iloc[0].tolist() == [
        "INE002A01018",
        "RELIANCE",
        "Oil Gas & Consumable Fuels",
        "ind_niftytotalmarket_list.csv",
    ]
