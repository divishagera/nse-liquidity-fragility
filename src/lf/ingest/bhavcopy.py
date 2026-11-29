"""Daily bhavcopy jobs: old format up to 2024-07-05, UDiFF from 2024-07-08 (one format per day).

Files go to data/bronze/bhavcopy_old/<yyyy>/ and data/bronze/bhavcopy_udiff/<yyyy>/ under their
original names. Days are every weekday plus the weekend sessions in the NIFTY calendar; holidays
return 404 and are recorded as not_found.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from pathlib import Path

from lf.ingest import sources
from lf.ingest.dates import bhavcopy_format, request_days
from lf.ingest.download import Job, check_zip

SOURCES = ("bhavcopy_old", "bhavcopy_udiff")
_URLS = {"old": sources.bhavcopy_old_url, "udiff": sources.bhavcopy_udiff_url}


def jobs(start: date, end: date, calendar: Iterable[date] = ()) -> list[Job]:
    out = []
    for d in request_days(start, end, calendar):
        fmt = bhavcopy_format(d)
        url = _URLS[fmt](d)
        source = f"bhavcopy_{fmt}"
        out.append(Job(source, d, url, Path(source, str(d.year), sources.filename_from_url(url)),
                       check_zip))  # fmt: skip
    return out
