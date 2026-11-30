"""Phase 2 ingestion CLI: raw files into data/bronze/, tracked in the SHA-256 manifest.

    python -m lf.ingest all --start 2024-01-01 --end 2024-12-31
    python -m lf.ingest bhavcopy --sample          # 2024-06-01 to 2024-07-31 (crosses UDiFF)
    python -m lf.ingest coverage --start 2024-01-01 --end 2024-12-31
    python -m lf.ingest verify                     # rehash every file against the manifest

`all` runs indices first, because the NIFTY 50 dates are the trading calendar, then bhavcopy,
delivery, corporate_actions, amfi, reference and the coverage report. Reruns request only what
the manifest has not settled (DECISIONS D-014).
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from lf.config import paths
from lf.ingest import amfi, bhavcopy, corporate_actions, coverage, delivery, download, indices
from lf.ingest.http import PoliteSession, sha256_file
from lf.ingest.manifest import Manifest

FULL_RANGE = (date(2005, 1, 1), date(2025, 12, 31))
SAMPLE_RANGE = (date(2024, 6, 1), date(2024, 7, 31))  # crosses the 2024-07-08 format switch
STEPS = ("indices", "bhavcopy", "delivery", "corporate_actions", "amfi", "reference")
USER_PLACED = ("intraday_raw",)  # Bronze folders placed by hand, not by the downloader


def _locations() -> tuple[Path, Path, Path]:
    p = paths()
    return p["bronze"], p["meta"], p["reports"] / "ingest"


def build_jobs(
    step: str, start: date, end: date, today: date, bronze: Path, meta: Path,
    sess: PoliteSession, refresh: bool,
) -> list[download.Job]:  # fmt: skip
    last_daily = min(end, today - timedelta(1))  # today's files may not be published yet
    if step == "indices":
        return indices.jobs(start, end, today)
    if step == "bhavcopy":
        return bhavcopy.jobs(start, last_daily, indices.trading_calendar(bronze))
    if step == "delivery":
        return delivery.jobs(start, last_daily, indices.trading_calendar(bronze))
    if step == "corporate_actions":
        return corporate_actions.jobs(start, end, today)
    if step == "amfi":
        return amfi.jobs(amfi.links(sess, meta / "amfi_links.txt", refresh), start, end)
    if step == "reference":
        return corporate_actions.reference_jobs(bronze, today, refresh)
    raise ValueError(step)


def verify(manifest: Manifest, bronze: Path) -> int:
    """Rehash every downloaded file; list files in Bronze that the manifest does not know."""
    files = manifest.files()
    done = files[files["status"] == "downloaded"]
    missing, changed = [], []
    for r in done.itertuples():
        path = bronze / r.path
        if not path.exists():
            missing.append(r.path)
        elif sha256_file(path) != r.sha256:
            changed.append(r.path)
    known = set(done["path"])
    unknown = sorted(
        p.relative_to(bronze).as_posix()
        for p in bronze.rglob("*")
        if p.is_file() and p.relative_to(bronze).parts[0] not in USER_PLACED
        and p.relative_to(bronze).as_posix() not in known
    )  # fmt: skip
    print(f"verified {len(done) - len(missing) - len(changed):,} of {len(done):,} files")
    for label, items in (
        ("missing", missing),
        ("hash changed", changed),
        ("not in manifest", unknown),
    ):
        print(f"{label}: {len(items)}" + "".join(f"\n  {i}" for i in items[:50]))
    return 1 if missing or changed or unknown else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lf.ingest", description=__doc__.splitlines()[0]
    )
    parser.add_argument("command", choices=[*STEPS, "all", "coverage", "verify"])
    parser.add_argument("--start", type=date.fromisoformat, default=FULL_RANGE[0])
    parser.add_argument("--end", type=date.fromisoformat, default=FULL_RANGE[1])
    parser.add_argument("--sample", action="store_true", help="use 2024-06-01 to 2024-07-31")
    parser.add_argument(
        "--retry-missing", action="store_true", help="retry 404s and empty responses"
    )
    parser.add_argument(
        "--refresh", action="store_true", help="re-scrape AMFI; new reference snapshot"
    )
    parser.add_argument(
        "--min-interval", type=float, default=2.0,
        help="seconds between requests (>= 1; raise it if NSE starts dropping connections)",
    )  # fmt: skip
    args = parser.parse_args(argv)
    start, end = SAMPLE_RANGE if args.sample else (args.start, args.end)
    if start > end:
        parser.error(f"--start {start} is after --end {end}")
    today = date.today()
    bronze, meta, out_dir = _locations()

    with Manifest(meta / "bronze_manifest.sqlite") as manifest:
        if args.command == "verify":
            return verify(manifest, bronze)
        if args.command != "coverage":
            # 90 s: the corporate-actions API can take ~60 s before its first byte (D-016).
            sess = PoliteSession(min_interval=max(args.min_interval, 1.0), jitter=0.5, timeout=90.0)
            run_id = datetime.now(UTC).isoformat(timespec="seconds")
            for step in STEPS if args.command == "all" else (args.command,):
                jobs = build_jobs(step, start, end, today, bronze, meta, sess, args.refresh)
                print(f"== {step}: {len(jobs)} jobs ({start} to {end})", flush=True)
                try:
                    counts = download.run(
                        jobs, sess, manifest, bronze, run_id, args.retry_missing,
                        log=lambda line: print(line, flush=True),
                    )  # fmt: skip
                except download.Aborted as exc:
                    print(f"ABORTED {step}: {exc}", file=sys.stderr)
                    return 2
                summary = ", ".join(f"{k}={v}" for k, v in sorted(counts.items()))
                print(f"== {step} done: {summary or 'nothing to do'}", flush=True)
        if args.command in ("all", "coverage"):
            headline = coverage.build(manifest, bronze, out_dir, start, end, today)
            for group, h in headline.items():
                got, exp, share = h["downloaded"], h["expected"], h["coverage"]
                print(f"{group}: {got:,}/{exp:,} expected days ({share:.2%})")
            print(f"wrote {out_dir / 'coverage.md'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
