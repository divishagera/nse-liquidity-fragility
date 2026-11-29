from datetime import date

from lf.ingest.http import FetchResult
from lf.ingest.manifest import Manifest

SHA = "ab" * 32


def result(outcome, status=200, attempts=1, at="2026-11-29T10:00:00+00:00", sha=None, size=0):
    return FetchResult("u", "/x", outcome, status, "application/zip", size, sha, attempts, 0.1, at,
                       None if outcome == "downloaded" else "HTTP 503")  # fmt: skip


def test_attempts_add_up_and_the_latest_state_wins(tmp_path):
    with Manifest(tmp_path / "m.sqlite") as m:
        m.record("r1", "delivery", date(2024, 6, 3), "delivery/2024/f.DAT",
                 result("failed", 503, 4, "2026-11-29T10:00:00+00:00"))  # fmt: skip
        assert m.get("u")["path"] is None  # nothing on disk yet
        m.record("r2", "delivery", date(2024, 6, 3), "delivery/2024/f.DAT",
                 result("downloaded", 200, 1, "2026-11-30T10:00:00+00:00", SHA, 123))  # fmt: skip
        row = m.get("u")
        assert (row["status"], row["attempts"], row["sha256"], row["bytes"]) == (
            "downloaded", 5, SHA, 123,
        )  # fmt: skip
        assert (row["first_attempt_at"], row["last_attempt_at"]) == (
            "2026-11-29T10:00:00+00:00", "2026-11-30T10:00:00+00:00",
        )  # fmt: skip
        assert (row["path"], row["date"], row["error"]) == (
            "delivery/2024/f.DAT",
            "2024-06-03",
            None,
        )
        assert m.requests()["outcome"].tolist() == ["failed", "downloaded"]


def test_exists_is_stored_as_downloaded(tmp_path):
    with Manifest(tmp_path / "m.sqlite") as m:
        m.record("r", "amfi", None, "amfi/2024/a.xlsx", result("exists", None, 0, sha=SHA, size=9))
        row = m.get("u")
        assert (row["status"], row["attempts"], row["date"], row["bytes"]) == (
            "downloaded",
            0,
            None,
            9,
        )


def test_files_filters_by_source_and_parses_dates(tmp_path):
    with Manifest(tmp_path / "m.sqlite") as m:
        m.record("r", "delivery", date(2024, 6, 3), "p", result("downloaded", sha=SHA))
        assert m.files(("delivery",))["date"].tolist() == [date(2024, 6, 3)]
        assert m.files(("bhavcopy_old",)).empty


def test_the_manifest_survives_reopening(tmp_path):
    with Manifest(tmp_path / "m.sqlite") as m:
        m.record("r", "delivery", date(2024, 6, 3), "p", result("downloaded", sha=SHA))
    with Manifest(tmp_path / "m.sqlite") as m:
        assert m.get("u")["status"] == "downloaded"
