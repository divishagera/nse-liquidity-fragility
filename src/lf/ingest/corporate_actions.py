"""Corporate actions (NSE API, one month per request) and NSE reference snapshots.

- data/bronze/corporate_actions/<yyyy>/corporate_actions_YYYY-MM.json: every equity corporate
  action with an ex-date in the month (splits, bonuses, dividends, ...). Early years are sparse
  (Jan-Apr 2005 has 15 records), which the Phase 3 split detector has to cover.
- data/bronze/nse_reference/<snapshot date>/{symbolchange,namechange,EQUITY_L}.csv: current-state
  lists for symbol changes, name changes and listed equities (old symbol -> ISIN, D-013, P12),
  plus the NSE index constituent lists with their Industry column (the sector source).
  They change over time, so each download is a dated snapshot; a new one is taken only on request.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from lf.ingest import sources
from lf.ingest.download import Job, check_text
from lf.ingest.indices import monthly_jobs

SOURCE, REFERENCE = "corporate_actions", "nse_reference"
DATE_FIELD = "exDate"  # e.g. "18-Jan-2005"


def jobs(start: date, end: date, today: date) -> list[Job]:
    return monthly_jobs(SOURCE, sources.corporate_actions_url, start, end, today)


def reference_jobs(bronze: Path, today: date, refresh: bool = False) -> list[Job]:
    """Jobs for the reference lists. Reuses the latest snapshot folder unless `refresh`, so a
    rerun requests nothing; a file missing from that snapshot is fetched into it."""
    existing = sorted(p.name for p in (Path(bronze) / REFERENCE).glob("????-??-??") if p.is_dir())
    snapshot = today if refresh or not existing else date.fromisoformat(existing[-1])
    return [
        Job(REFERENCE, snapshot, sources.reference_url(name),
            Path(REFERENCE, snapshot.isoformat(), name), check_text)
        for name in sources.REFERENCE_FILES + sources.INDEX_LIST_FILES
    ]  # fmt: skip
