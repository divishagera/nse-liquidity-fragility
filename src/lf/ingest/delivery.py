"""Daily security-wise delivery (MTO) jobs, into data/bronze/delivery/<yyyy>/MTO_DDMMYYYY.DAT.

The same days as the bhavcopy: every weekday plus the weekend sessions in the NIFTY calendar.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from pathlib import Path

from lf.ingest import sources
from lf.ingest.dates import request_days
from lf.ingest.download import Job, check_text

SOURCE = "delivery"


def jobs(start: date, end: date, calendar: Iterable[date] = ()) -> list[Job]:
    out = []
    for d in request_days(start, end, calendar):
        url = sources.mto_url(d)
        out.append(Job(SOURCE, d, url, Path(SOURCE, str(d.year), sources.filename_from_url(url)),
                       check_text))  # fmt: skip
    return out
