"""End to end on a tiny Bronze: parse, link, adjust, detect, deliver, write and QA."""

import json
import math
from datetime import date

import pandas as pd
import pytest
from silver_fixtures import TinyBronze, bar, old_zip

from lf.silver import build, quality

D = [date(2024, 1, k) for k in (1, 2, 3, 4, 5)]
OLD, NEW = "INE000A01018", "INE000A01026"  # ABC gets a new ISIN at its 1:5 split
XYZ_OLD, XYZ_NEW = "INE111B01011", "INE111B01029"  # XYZ: 1:2 split, no official record


def day(k):
    abc = [100.0, 102.0, 101.0, 20.4, 20.6][k]
    xyz = [50.0, 50.0, 25.5, 25.0, 25.2][k]
    rows = [
        bar("ABC", "EQ", OLD if k < 3 else NEW, abc, abc, abc, abc, abc, 1000 if k < 3 else 5000),
        bar("XYZ", "BE", XYZ_OLD if k < 2 else XYZ_NEW, xyz, xyz, xyz, xyz, xyz, 300),
        bar("NIFTYBEES", "EQ", "INF204KB14I2", 250.0, 251, 249, 250.0, 250, 9999),  # ETF: dropped
        bar("ABC-RE", "BE", "INE000A20012", 1.0, 1, 1, 1.0, 1, 10),  # rights entitlement: dropped
    ]
    return rows


@pytest.fixture
def built(spark, tmp_path):
    tb = TinyBronze(tmp_path)
    for k, d in enumerate(D):
        tb.bhavcopy(d, day(k))
        tb.mto(d, [("ABC", "EQ", 1000 if k < 3 else 5000, 400)])
    tb.corporate_actions(date(2024, 1, 1), [{
        "symbol": "ABC", "series": "EQ", "isin": OLD, "exDate": "04-Jan-2024", "faceVal": "10",
        "subject": "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 2/- Per Share",
    }])  # fmt: skip
    b = build.build_daily(spark, tb.manifest, tb.bronze, D[0], D[-1])
    silver = tmp_path / "silver"
    build.write_daily(b, silver)
    (silver / "_build_info.json").write_text(json.dumps({
        "start": str(D[0]), "end": str(D[-1]), "trading_days": 5,
        "series_counts": b.series_counts.to_dict("list"), "notes": b.notes,
    }))  # fmt: skip
    daily = spark.read.parquet(str(silver / "daily")).orderBy("security_id", "date").toPandas()
    yield b, silver, daily, tmp_path
    tb.manifest.close()


def test_one_security_per_stock_and_non_shares_dropped(built):
    _, _, daily, _ = built
    assert sorted(daily.security_id.unique()) == [OLD, XYZ_OLD]
    assert set(daily.symbol) == {"ABC", "XYZ"} and len(daily) == 10


def test_official_split_gives_a_continuous_adjusted_series(built):
    _, _, daily, _ = built
    abc = daily[daily.security_id == OLD]
    assert abc.adj_factor.tolist() == pytest.approx([0.2, 0.2, 0.2, 1.0, 1.0])
    assert abc.adj_close.tolist() == pytest.approx([20.0, 20.4, 20.2, 20.4, 20.6])
    assert abc.ret.iloc[3] == pytest.approx(math.log(20.4 / 20.2))
    assert abc["isin"].tolist() == [OLD, OLD, OLD, NEW, NEW]


def test_detector_applies_an_unrecorded_split_with_an_isin_change(built):
    b, _, daily, _ = built
    xyz = daily[daily.security_id == XYZ_OLD]
    assert xyz.adj_factor.tolist() == pytest.approx([0.5, 0.5, 1.0, 1.0, 1.0])
    assert xyz.ret.iloc[2] == pytest.approx(math.log(25.5 / 25.0))
    det = b.detected.set_index("security_id")
    assert det.loc[XYZ_OLD, "confidence"] == "high" and bool(det.loc[XYZ_OLD, "applied"])
    assert bool(det.loc[OLD, "official_match"]) and not det.loc[OLD, "applied"]


def test_delivery_join_and_gap_days(built):
    _, _, daily, _ = built
    abc = daily[daily.security_id == OLD]
    assert abc.delivery_pct.tolist() == pytest.approx([40.0, 40.0, 40.0, 8.0, 8.0])
    assert daily[daily.series == "BE"].delivery_pct.isna().all()
    assert abc.gap_days.tolist()[1:] == [1, 1, 1, 1]


def test_qa_report_passes_on_the_fixture(spark, built):
    _, silver, _, tmp_path = built
    r = quality.report(spark, silver, tmp_path / "qa")
    assert (r["duplicates"], r["extreme"], r["returns"], r["passed"]) == (0, 0, 8, True)
    md = (tmp_path / "qa" / "silver_qa.md").read_text()
    assert "0 of 8 returns (0.0000%), gate < 0.01%: PASS" in md
    spells = pd.read_parquet(silver / "security_master")
    assert spells.set_index("isin").loc[NEW, "link_rule"] == "same_symbol"


def test_a_file_whose_date_differs_from_the_manifest_fails_loudly(spark, tmp_path):
    tb = TinyBronze(tmp_path)
    tb.bhavcopy(D[0], day(0))
    path = tb.bhavcopy(D[1], day(1))
    path.chmod(0o644)
    path.write_bytes(old_zip(date(2020, 7, 13), day(1)))  # the file says another day
    with pytest.raises(ValueError, match="bhavcopy dates differ from the manifest"):
        build.build_daily(spark, tb.manifest, tb.bronze, D[0], D[-1])
    tb.manifest.close()
