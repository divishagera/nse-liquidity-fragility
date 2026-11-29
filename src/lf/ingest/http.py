"""Polite, resumable HTTP downloads: throttled GET with retries (CLAUDE.md rule 10).

GET only: NSE's archive answers HEAD with 503 on some paths that GET serves fine (FEASIBILITY.md).
"""

from __future__ import annotations

import hashlib
import random
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import requests

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-IN,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})

# A content check returns "ok", "empty" (a valid response with no rows, e.g. `[]` from a JSON API)
# or "invalid: <reason>" (e.g. an HTML error page served with status 200). Only "ok" is saved.
Check = Callable[[bytes], str]


@dataclass
class FetchResult:
    url: str
    path: str | None
    outcome: str  # downloaded | exists | not_found | empty | invalid | failed
    status: int | None  # HTTP status of the last attempt; None if no response
    content_type: str | None
    bytes: int
    sha256: str | None
    attempts: int
    elapsed_s: float
    fetched_at: str
    error: str | None = None

    def as_dict(self) -> dict:
        return asdict(self)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class PoliteSession:
    """GET with a minimum spacing between requests, retries with exponential backoff,
    atomic writes (.part then rename) and skip-if-present, so interrupted runs resume."""

    def __init__(
        self,
        min_interval: float = 2.0,
        jitter: float = 0.5,
        max_attempts: int = 4,
        backoff: float = 2.0,
        timeout: float = 30.0,
        session: requests.Session | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        rng: Callable[[], float] = random.random,
    ):
        self.min_interval = min_interval
        self.jitter = jitter
        self.max_attempts = max_attempts
        self.backoff = backoff
        self.timeout = timeout
        self.session = session or requests.Session()
        self.session.headers.update(BROWSER_HEADERS)
        self._clock, self._sleep, self._rng = clock, sleep, rng
        self._last: float | None = None
        self.log: list[FetchResult] = []

    def _throttle(self) -> None:
        if self._last is not None:
            wait = self._last + self.min_interval + self.jitter * self._rng() - self._clock()
            if wait > 0:
                self._sleep(wait)
        self._last = self._clock()

    def get(
        self, url: str, headers: dict[str, str] | None = None
    ) -> tuple[requests.Response | None, int, str | None]:
        """Throttled GET. Returns (last response or None, attempts used, last error).

        `headers` are added to the browser headers for this request only."""
        resp, error = None, None
        for attempt in range(1, self.max_attempts + 1):
            self._throttle()
            try:
                resp = self.session.get(url, timeout=self.timeout, headers=headers)
                error = None
                if resp.status_code not in RETRY_STATUSES:
                    return resp, attempt, None
                error = f"HTTP {resp.status_code}"
            except requests.RequestException as exc:
                resp, error = None, f"{type(exc).__name__}: {exc}"
            if attempt < self.max_attempts:
                self._sleep(self.backoff * 2 ** (attempt - 1))
        return resp, self.max_attempts, error

    def fetch(
        self,
        url: str,
        dest: Path,
        headers: dict[str, str] | None = None,
        check: Check | None = None,
    ) -> FetchResult:
        """Download url to dest unless dest already exists. 404 is recorded, not retried.

        With `check`, a 200 response is written only if its content checks "ok"."""
        dest = Path(dest)
        now = datetime.now(UTC).isoformat(timespec="seconds")
        if dest.exists():
            result = FetchResult(
                url,
                str(dest),
                "exists",
                None,
                None,
                dest.stat().st_size,
                sha256_file(dest),
                0,
                0.0,
                now,
            )
            self.log.append(result)
            return result

        start = self._clock()
        resp, attempts, error = self.get(url, headers)
        elapsed = round(self._clock() - start, 3)
        status = resp.status_code if resp is not None else None
        ctype = resp.headers.get("Content-Type") if resp is not None else None

        verdict = (check(resp.content) if check else "ok") if status == 200 else None
        if verdict == "ok":
            dest.parent.mkdir(parents=True, exist_ok=True)
            part = dest.with_name(dest.name + ".part")
            part.write_bytes(resp.content)
            part.replace(dest)
            result = FetchResult(
                url,
                str(dest),
                "downloaded",
                status,
                ctype,
                len(resp.content),
                sha256_file(dest),
                attempts,
                elapsed,
                now,
            )
        elif verdict is not None:
            outcome, _, reason = verdict.partition(": ")
            result = FetchResult(
                url,
                None,
                outcome,
                status,
                ctype,
                len(resp.content),
                None,
                attempts,
                elapsed,
                now,
                reason or None,
            )
        else:
            outcome = "not_found" if status == 404 else "failed"
            result = FetchResult(
                url,
                None,
                outcome,
                status,
                ctype,
                0,
                None,
                attempts,
                elapsed,
                now,
                error or (f"HTTP {status}" if status else None),
            )
        self.log.append(result)
        return result
