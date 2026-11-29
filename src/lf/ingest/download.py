"""The shared download runner: skip what the manifest already has, fetch the rest politely.

Every downloader (bhavcopy, delivery, indices, corporate actions, AMFI) builds a list of `Job`s
and hands it to `run`. Rules (DECISIONS D-014):

- `downloaded` and the file is on disk: skipped, no request and no hashing.
- `not_found` (404, e.g. a holiday) and `empty` (a valid response with no rows): skipped unless
  `retry_missing`.
- `failed` (retries exhausted) and `invalid` (a 200 whose content failed its check): retried on
  the next run.
- A 200 is saved only if its content passes the job's check, so an HTML error page never enters
  Bronze. Saved files are made read-only (0444).
- The run stops after `max_consecutive_failures` failed/invalid fetches in a row, so a host that
  is blocking us is not hit again and again.
"""

from __future__ import annotations

import io
import json
import zipfile
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from lf.ingest.http import Check, PoliteSession
from lf.ingest.manifest import Manifest

READ_ONLY = 0o444
SKIP_UNLESS_RETRY = frozenset({"not_found", "empty"})


@dataclass(frozen=True)
class Job:
    source: str
    day: date | None  # trading day, first day of the month for monthly API pulls, or None
    url: str
    dest: Path  # relative to data/bronze
    check: Check
    headers: dict[str, str] | None = None


# ---------------------------------------------------------------- content checks


def _looks_like_html(content: bytes) -> bool:
    head = content[:512].lstrip().lower()
    return head.startswith((b"<!doctype html", b"<html", b"<?xml"))


def check_zip(content: bytes) -> str:
    """Bhavcopy .zip and AMFI .xlsx files are zip archives."""
    if zipfile.is_zipfile(io.BytesIO(content)):
        return "ok"
    return "invalid: not a zip archive"


def check_pdf(content: bytes) -> str:
    return "ok" if content.startswith(b"%PDF") else "invalid: not a PDF"


def check_xls(content: bytes) -> str:
    """Legacy Excel (.xls) files are OLE2 compound documents."""
    return "ok" if content.startswith(b"\xd0\xcf\x11\xe0") else "invalid: not an .xls file"


def check_text(content: bytes) -> str:
    """Plain text or CSV (MTO, NSE reference lists): non-empty and not an HTML page."""
    if not content.strip():
        return "invalid: empty body"
    return "invalid: HTML page" if _looks_like_html(content) else "ok"


def json_rows(obj: object) -> list | None:
    """The row list of an NSE API response: either a bare list or {"data": [...]}."""
    if isinstance(obj, list):
        return obj
    if isinstance(obj, dict) and isinstance(obj.get("data"), list):
        return obj["data"]
    return None


def check_json(content: bytes) -> str:
    """NSE API responses: JSON with a row list; no rows is `empty` (e.g. VIX before 2011)."""
    try:
        rows = json_rows(json.loads(content))
    except ValueError:
        return "invalid: not JSON"
    if rows is None:
        return "invalid: no row list in the JSON"
    return "ok" if rows else "empty"


# ---------------------------------------------------------------- runner


class Aborted(RuntimeError):
    """Too many consecutive failures: the host is probably refusing us."""


def run(
    jobs: Iterable[Job],
    sess: PoliteSession,
    manifest: Manifest,
    bronze: Path,
    run_id: str,
    retry_missing: bool = False,
    max_consecutive_failures: int = 10,
    log: Callable[[str], None] = print,
) -> Counter:
    """Fetch every job that the manifest does not already settle. Returns outcome counts,
    with `skipped` for jobs that needed no request."""
    jobs = list(jobs)
    by_dest: dict[Path, str] = {}
    for job in jobs:
        if by_dest.setdefault(job.dest, job.url) != job.url:
            raise ValueError(f"two URLs map to {job.dest}: {by_dest[job.dest]} and {job.url}")

    counts: Counter = Counter()
    failures_in_a_row = 0
    for job in jobs:
        dest = bronze / job.dest
        row = manifest.get(job.url)
        if row is not None and (
            (row["status"] == "downloaded" and dest.exists())
            or (row["status"] in SKIP_UNLESS_RETRY and not retry_missing)
        ):
            counts["skipped"] += 1
            continue

        r = sess.fetch(job.url, dest, headers=job.headers, check=job.check)
        if r.outcome == "downloaded":
            dest.chmod(READ_ONLY)
        manifest.record(run_id, job.source, job.day, job.dest.as_posix(), r)
        counts[r.outcome] += 1
        log(f"{r.outcome:10} {r.status or '-':>4} {job.source:17} {job.dest.name}")

        if r.outcome in ("failed", "invalid"):
            failures_in_a_row += 1
            if failures_in_a_row >= max_consecutive_failures:
                raise Aborted(
                    f"{failures_in_a_row} failed or invalid fetches in a row (last: {r.url}, "
                    f"{r.error}); stopping. Rerun later: finished files are kept."
                )
        else:
            failures_in_a_row = 0
    return counts
