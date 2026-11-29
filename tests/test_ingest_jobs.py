"""Job lists of the daily and monthly downloaders: URLs, Bronze paths and checks."""

from datetime import date
from pathlib import Path

from lf.ingest import bhavcopy, corporate_actions, delivery, indices
from lf.ingest.download import check_json, check_text, check_zip

ARCH = "https://nsearchives.nseindia.com"
API = "https://www.nseindia.com/api"


def test_bhavcopy_format_is_chosen_by_date_across_the_switch():
    jobs = bhavcopy.jobs(date(2024, 7, 4), date(2024, 7, 8))  # Thu, Fri, (weekend), Mon
    assert [(j.source, j.day) for j in jobs] == [
        ("bhavcopy_old", date(2024, 7, 4)),
        ("bhavcopy_old", date(2024, 7, 5)),
        ("bhavcopy_udiff", date(2024, 7, 8)),
    ]
    assert jobs[1].url == f"{ARCH}/content/historical/EQUITIES/2024/JUL/cm05JUL2024bhav.csv.zip"
    assert jobs[1].dest == Path("bhavcopy_old/2024/cm05JUL2024bhav.csv.zip")
    assert jobs[2].dest == Path("bhavcopy_udiff/2024/BhavCopy_NSE_CM_0_0_0_20240708_F_0000.csv.zip")
    assert all(j.check is check_zip for j in jobs)


def test_bhavcopy_includes_weekend_sessions_from_the_calendar():
    jobs = bhavcopy.jobs(date(2020, 1, 31), date(2020, 2, 3), calendar={date(2020, 2, 1)})
    assert [j.day for j in jobs] == [date(2020, 1, 31), date(2020, 2, 1), date(2020, 2, 3)]
    assert jobs[1].dest == Path("bhavcopy_old/2020/cm01FEB2020bhav.csv.zip")


def test_files_go_to_the_year_of_their_date():
    jobs = bhavcopy.jobs(date(2019, 12, 31), date(2020, 1, 1))
    assert [j.dest.parts[1] for j in jobs] == ["2019", "2020"]


def test_delivery_jobs():
    (job,) = delivery.jobs(date(2024, 7, 8), date(2024, 7, 8))
    assert job.url == f"{ARCH}/archives/equities/mto/MTO_08072024.DAT"
    assert job.dest == Path("delivery/2024/MTO_08072024.DAT")
    assert job.check is check_text


def test_index_jobs_are_monthly_and_skip_months_not_over():
    jobs = indices.jobs(date(2024, 1, 15), date(2024, 2, 10), today=date(2024, 2, 20))
    assert [(j.source, j.day) for j in jobs] == [
        ("nifty50", date(2024, 1, 1)),
        ("india_vix", date(2024, 1, 1)),
        ("nifty_smallcap250", date(2024, 1, 1)),
        ("nifty_midcap150", date(2024, 1, 1)),
    ]  # February ends after "today", so it is not requested yet
    nifty, vix = jobs[:2]
    assert jobs[2].url == (
        f"{API}/historicalOR/indicesHistory?indexType=NIFTY%20SMALLCAP%20250"
        "&from=01-01-2024&to=31-01-2024"
    )
    assert nifty.url == (
        f"{API}/historicalOR/indicesHistory?indexType=NIFTY%2050&from=01-01-2024&to=31-01-2024"
    )
    assert vix.url == f"{API}/historicalOR/vixhistory?from=01-01-2024&to=31-01-2024"
    assert nifty.dest == Path("nifty50/2024/nifty50_2024-01.json")
    assert (nifty.check, nifty.headers) == (check_json, {"Accept": "application/json"})


def test_corporate_action_jobs():
    (job,) = corporate_actions.jobs(date(2005, 3, 1), date(2005, 3, 31), today=date(2026, 1, 1))
    assert job.url == (
        f"{API}/corporates-corporateActions?index=equities&from_date=01-03-2005&to_date=31-03-2005"
    )
    assert job.dest == Path("corporate_actions/2005/corporate_actions_2005-03.json")


def test_reference_snapshot_is_reused_unless_refreshed(tmp_path):
    today = date(2026, 11, 29)
    first = corporate_actions.reference_jobs(tmp_path, today)
    assert [j.dest.as_posix() for j in first] == [
        "nse_reference/2026-11-29/symbolchange.csv",
        "nse_reference/2026-11-29/namechange.csv",
        "nse_reference/2026-11-29/EQUITY_L.csv",
        "nse_reference/2026-11-29/ind_niftytotalmarket_list.csv",
        "nse_reference/2026-11-29/ind_niftymicrocap250_list.csv",
        "nse_reference/2026-11-29/ind_nifty500list.csv",
    ]
    assert first[0].url == f"{ARCH}/content/equities/symbolchange.csv"
    assert first[3].url == f"{ARCH}/content/indices/ind_niftytotalmarket_list.csv"
    (tmp_path / "nse_reference" / "2026-11-01").mkdir(parents=True)
    later = corporate_actions.reference_jobs(tmp_path, date(2026, 12, 5))
    assert later[0].dest == Path("nse_reference/2026-11-01/symbolchange.csv")
    fresh = corporate_actions.reference_jobs(tmp_path, date(2026, 12, 5), refresh=True)
    assert fresh[0].dest == Path("nse_reference/2026-12-05/symbolchange.csv")
