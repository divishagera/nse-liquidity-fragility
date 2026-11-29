"""SQLite manifest of the Bronze downloads: what was fetched, from where, and its SHA-256.

It lives outside data/bronze/ because it changes on every run, while Bronze files never change
after download (CLAUDE.md rule 5; DECISIONS D-014). Two tables:

- `files`: one row per URL with its latest state, so a rerun knows what to skip.
- `requests`: an append-only log of every fetch, for auditing.
"""

from __future__ import annotations

import sqlite3
from datetime import date
from pathlib import Path

import pandas as pd

from lf.ingest.http import FetchResult

# Final states of a URL. "exists" (file already on disk, no request made) is stored as downloaded.
STATUSES = ("downloaded", "not_found", "empty", "invalid", "failed")

_SCHEMA = """
create table if not exists files (
    url text primary key,
    source text not null,
    date text,                -- trading day, or first day of the month for monthly API pulls
    path text,                -- relative to data/bronze
    bytes integer,
    sha256 text,
    status text not null,
    http_status integer,
    attempts integer not null, -- requests made for this URL over all runs
    first_attempt_at text not null,
    last_attempt_at text not null,
    error text
);
create index if not exists files_source_date on files (source, date);
create table if not exists requests (
    id integer primary key autoincrement,
    run_id text not null,
    source text not null,
    date text,
    url text not null,
    outcome text not null,
    http_status integer,
    attempts integer,
    bytes integer,
    sha256 text,
    elapsed_s real,
    fetched_at text not null,
    error text
);
"""


class Manifest:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(_SCHEMA)

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> Manifest:
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def get(self, url: str) -> sqlite3.Row | None:
        return self.db.execute("select * from files where url = ?", (url,)).fetchone()

    def record(
        self, run_id: str, source: str, day: date | None, rel_path: str, r: FetchResult
    ) -> None:
        """Log one fetch and update the URL's row. Committed at once, so a crash loses nothing."""
        iso = day.isoformat() if day else None
        status = "downloaded" if r.outcome in ("downloaded", "exists") else r.outcome
        self.db.execute(
            "insert into requests (run_id, source, date, url, outcome, http_status, attempts,"
            " bytes, sha256, elapsed_s, fetched_at, error) values (?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, source, iso, r.url, r.outcome, r.status, r.attempts, r.bytes, r.sha256,
             r.elapsed_s, r.fetched_at, r.error),
        )  # fmt: skip
        self.db.execute(
            """
            insert into files (url, source, date, path, bytes, sha256, status, http_status,
                               attempts, first_attempt_at, last_attempt_at, error)
            values (?,?,?,?,?,?,?,?,?,?,?,?)
            on conflict (url) do update set
                source = excluded.source, date = excluded.date, path = excluded.path,
                bytes = excluded.bytes, sha256 = excluded.sha256, status = excluded.status,
                http_status = excluded.http_status,
                attempts = files.attempts + excluded.attempts,
                last_attempt_at = excluded.last_attempt_at, error = excluded.error
            """,
            (r.url, source, iso, rel_path if status == "downloaded" else None,
             r.bytes if status == "downloaded" else None, r.sha256, status, r.status,
             r.attempts, r.fetched_at, r.fetched_at, r.error),
        )  # fmt: skip
        self.db.commit()

    def files(self, sources: tuple[str, ...] | None = None) -> pd.DataFrame:
        """The `files` table (optionally for some sources), with `date` as datetime.date."""
        sql, args = "select * from files", ()
        if sources:
            sql += f" where source in ({','.join('?' * len(sources))})"
            args = sources
        df = pd.read_sql_query(sql + " order by source, date, url", self.db, params=args)
        df["date"] = pd.to_datetime(df["date"]).dt.date
        return df

    def requests(self) -> pd.DataFrame:
        return pd.read_sql_query("select * from requests order by id", self.db)
