"""NIFTY 50, NIFTY Smallcap 250, NIFTY Midcap 150 and India VIX daily history from NSE's JSON
API, one calendar month per request.

Responses are stored byte for byte as data/bronze/<source>/<yyyy>/<source>_YYYY-MM.json (an API
response has no file name of its own). The API returns at most 70 rows per call, so a month
(at most 23 sessions) is always complete. India VIX returns no rows before 2011 (DECISIONS D-015).

The NIFTY 50 dates are also the trading calendar: they decide which weekend dates are requested
for the daily files and which days the coverage report expects.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from lf.ingest import sources
from lf.ingest.dates import month_chunks, parse_nse_date
from lf.ingest.download import Job, check_json, json_rows

NIFTY, VIX = "nifty50", "india_vix"
SMALLCAP, MIDCAP = "nifty_smallcap250", "nifty_midcap150"
INDEX_SOURCES = (NIFTY, SMALLCAP, MIDCAP)  # same JSON layout; VIX has its own
_URLS = {
    NIFTY: sources.nifty50_url,
    VIX: sources.india_vix_url,
    SMALLCAP: sources.nifty_smallcap250_url,
    MIDCAP: sources.nifty_midcap150_url,
}
DATE_FIELD = "EOD_TIMESTAMP"  # e.g. "13-APR-2005", in both APIs


def monthly_jobs(source: str, url_for, start: date, end: date, today: date) -> list[Job]:
    """One job per whole month touching [start, end]; months not over before today are left out,
    so a partial month is never frozen into Bronze."""
    return [
        Job(source, first, url_for(first, last),
            Path(source, str(first.year), f"{source}_{first:%Y-%m}.json"),
            check_json, sources.JSON_HEADERS)
        for first, last in month_chunks(start, end)
        if last < today
    ]  # fmt: skip


def jobs(start: date, end: date, today: date) -> list[Job]:
    return [j for s, url in _URLS.items() for j in monthly_jobs(s, url, start, end, today)]


def read_rows(path: Path) -> list[dict]:
    return json_rows(json.loads(Path(path).read_bytes())) or []


def trading_calendar(bronze: Path) -> set[date]:
    """Every date with a NIFTY 50 close in the Bronze JSON files."""
    return {
        parse_nse_date(row[DATE_FIELD])
        for path in sorted((Path(bronze) / NIFTY).glob("*/*.json"))
        for row in read_rows(path)
    }
