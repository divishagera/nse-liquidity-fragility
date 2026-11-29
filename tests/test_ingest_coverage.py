"""Coverage report: expected vs downloaded days, the 99% gate and header variants."""

import json
from datetime import date

import pandas as pd
from fakes import zip_bytes

from lf.ingest import coverage
from lf.ingest.http import FetchResult, sha256_file
from lf.ingest.manifest import Manifest

D = {n: date(2024, 1, n) for n in range(1, 32)}
# Calendar: weekdays 1-12 Jan 2024 without Fri 5 Jan (a "holiday"), plus a session on Sat 6 Jan.
CALENDAR = {D[n] for n in (1, 2, 3, 4, 6, 8, 9, 10, 11, 12)}


def files(statuses: dict[int, str]) -> pd.DataFrame:
    return pd.DataFrame({"date": [D[n] for n in statuses], "status": list(statuses.values())})


ROWS = files(
    {
        1: "downloaded",
        2: "downloaded",
        3: "downloaded",
        4: "downloaded",
        5: "not_found",
        6: "downloaded",
        8: "downloaded",
        9: "downloaded",
        10: "failed",
        12: "downloaded",
    }
)  # fmt: skip  (11 Jan was never requested)


def test_coverage_against_the_calendar():
    by_year, missing, extra, note = coverage.daily_coverage(ROWS, CALENDAR, D[1], D[12])
    row = by_year.iloc[0]
    assert (row.year, row.expected, row.downloaded, row.missing) == (2024, 10, 8, 2)
    assert (row.coverage, row.holiday_404, row.outside_calendar) == (0.8, 1, 0)
    assert missing[["date", "status"]].values.tolist() == [
        [D[10], "failed"],
        [D[11], "not requested"],
    ]
    assert extra == [] and note == "NIFTY 50 trading days"


def test_downloaded_day_outside_the_calendar_is_listed():
    by_year, _, extra, _ = coverage.daily_coverage(ROWS, CALENDAR - {D[12]}, D[1], D[12])
    assert extra == [D[12]]
    assert (by_year.iloc[0].expected, by_year.iloc[0].outside_calendar) == (9, 1)


def test_fallback_without_a_calendar_uses_weekdays_without_a_404():
    by_year, missing, extra, note = coverage.daily_coverage(ROWS, set(), D[1], D[12])
    row = by_year.iloc[0]
    # 10 weekdays minus the 404 on 5 Jan = 9; downloaded among them: 1-4, 8, 9, 12 = 7.
    assert (row.expected, row.downloaded) == (9, 7)
    assert extra == [D[6]]  # a Saturday is not a weekday
    assert "no NIFTY 50" in note


def _record(m, bronze, source, day, rel, content):
    path = bronze / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    r = FetchResult(f"url:{rel}", str(path), "downloaded", 200, None, len(content),
                    sha256_file(path), 1, 0.1, "2026-11-29T00:00:00+00:00")  # fmt: skip
    m.record("r", source, day, rel, r)


def test_build_writes_the_gate_and_header_variants(tmp_path):
    bronze, out = tmp_path / "bronze", tmp_path / "out"
    old11 = "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,LAST,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,TIMESTAMP,\n"
    old13 = old11.rstrip(",\n") + ",TOTALTRADES,ISIN,\n"
    nifty = [{"EOD_TIMESTAMP": f"0{n}-JAN-2024"} for n in (1, 2, 3)]
    with Manifest(tmp_path / "m.sqlite") as m:
        _record(m, bronze, "nifty50", D[1], "nifty50/2024/nifty50_2024-01.json",
                json.dumps({"data": nifty}).encode())  # fmt: skip
        for n, header in ((1, old11), (2, old13), (3, old13)):
            _record(
                m, bronze, "bhavcopy_old", D[n], f"bhavcopy_old/2024/f{n}.zip", zip_bytes(header)
            )
        headline = coverage.build(m, bronze, out, D[1], D[3], today=date(2024, 3, 1))
    assert headline["bhavcopy"] == {"expected": 3, "downloaded": 3, "coverage": 1.0}
    assert headline["delivery"]["downloaded"] == 0
    md = (out / "coverage.md").read_text()
    assert "3 of 3 downloaded (100.00%); gate ≥ 99%: PASS" in md
    hv = pd.read_csv(out / "header_variants.csv")
    assert hv[["first_date", "last_date", "files", "fields"]].values.tolist() == [
        ["2024-01-01", "2024-01-01", 1, 12],
        ["2024-01-02", "2024-01-03", 2, 14],
    ]  # old-format lines end with a comma: 11 named columns -> 12 fields (FEASIBILITY §2)
    by_year = pd.read_csv(out / "coverage_by_year.csv")
    assert by_year.loc[by_year.source == "bhavcopy", "coverage"].tolist() == [1.0]
