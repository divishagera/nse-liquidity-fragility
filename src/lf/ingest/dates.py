"""Date helpers for the downloaders: weekdays, whole-month chunks and NSE date strings."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, timedelta

from lf.ingest import sources


def weekdays(start: date, end: date) -> list[date]:
    """Monday to Friday, start and end inclusive."""
    days, d = [], start
    while d <= end:
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(1)
    return days


def request_days(start: date, end: date, calendar: Iterable[date] = ()) -> list[date]:
    """Days to request a daily file for: every weekday plus the calendar's weekend sessions."""
    extra = {d for d in calendar if start <= d <= end and d.weekday() >= 5}
    return sorted(set(weekdays(start, end)) | extra)


def month_end(d: date) -> date:
    nxt = date(d.year + d.month // 12, d.month % 12 + 1, 1)
    return nxt - timedelta(1)


def month_chunks(start: date, end: date) -> list[tuple[date, date]]:
    """Whole calendar months that touch [start, end], as (first day, last day).

    Chunks are never clipped to the range, so a month always maps to the same URL and file
    whatever range a run asks for."""
    chunks, first = [], date(start.year, start.month, 1)
    while first <= end:
        last = month_end(first)
        chunks.append((first, last))
        first = last + timedelta(1)
    return chunks


def bhavcopy_format(d: date) -> str:
    """'old' up to 2024-07-05, 'udiff' after it (the official format from 2024-07-08)."""
    return "old" if d <= sources.OLD_FORMAT_LAST_DAY else "udiff"


def parse_nse_date(text: str) -> date:
    """'13-APR-2005' or '18-Jan-2005' (NSE API and archive style) -> date.

    A two-digit year means 20yy: the 2020-07-13 old-format bhavcopy, alone among 1,211 files,
    writes '13-Jul-20'."""
    day, mon, year = text.strip().split("-")
    y = int(year)
    return date(2000 + y if y < 100 else y, sources.MONTHS.index(mon.upper()) + 1, int(day))
