"""AMFI half-yearly market-cap lists: every .xlsx/.xls/.pdf linked from the categorisation page.

File names follow no pattern across the years and hosts, so links are scraped
(`sources.amfi_list_links`) and the period year is read from the name. Files go to
data/bronze/amfi/<yyyy>/<original name>. The Jul-Dec 2017 list exists only as a PDF; it is
downloaded like the rest and Phase 3 decides whether to parse it (FEASIBILITY P8, D-017).

The scraped links are cached in data/meta/amfi_links.txt, so a rerun makes no request at all;
`refresh` fetches the page again to pick up new lists.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

from lf.ingest import sources
from lf.ingest.download import Job, check_pdf, check_xls, check_zip
from lf.ingest.http import PoliteSession

SOURCE = "amfi"
_CHECKS = {".xlsx": check_zip, ".xls": check_xls, ".pdf": check_pdf}


def year_from_filename(name: str) -> int | None:
    """The last stand-alone 20xx in a file name: '...30_Jun2024_2a1ab4c1d8.xlsx' -> 2024."""
    years = re.findall(r"(?<!\d)(20\d\d)(?!\d)", name)
    return int(years[-1]) if years else None


def links(sess: PoliteSession, cache: Path, refresh: bool = False) -> list[str]:
    cache = Path(cache)
    if cache.exists() and not refresh:
        return cache.read_text().split()
    page, _, error = sess.get(sources.AMFI_CATEGORISATION_PAGE)
    if page is None or not page.ok:
        raise RuntimeError(f"AMFI page not available: {error or page.status_code}")
    found = sources.amfi_list_links(page.text)
    if not found:
        raise RuntimeError("no market-cap list links found on the AMFI page (layout changed?)")
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text("\n".join(found) + "\n")
    return found


def jobs(urls: list[str], start: date, end: date) -> list[Job]:
    """Lists whose year is within [start.year, end.year]; a name without a year is always kept."""
    out = []
    for url in urls:
        name = sources.filename_from_url(url)
        ext = Path(name).suffix.lower()
        year = year_from_filename(name)
        if ext not in _CHECKS or (year is not None and not start.year <= year <= end.year):
            continue
        out.append(Job(SOURCE, None, url, Path(SOURCE, str(year or "unknown"), name),
                       _CHECKS[ext]))  # fmt: skip
    return out
