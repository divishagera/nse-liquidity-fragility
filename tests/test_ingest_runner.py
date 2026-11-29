"""The shared runner: skip logic, retries, validation and idempotent reruns (network mocked)."""

from datetime import date
from pathlib import Path

import pytest
from fakes import FakeResponse, RoutedSession, polite, zip_bytes

from lf.ingest import download
from lf.ingest.download import Job, check_zip
from lf.ingest.manifest import Manifest

ZIP = zip_bytes()
HTML_404 = FakeResponse(404, b"<!DOCTYPE html><html>404</html>", "text/html")


def job(n: int) -> Job:
    d = date(2024, 6, n)
    return Job("bhavcopy_old", d, f"u{n}", Path(f"bhavcopy_old/2024/f{n}.zip"), check_zip)


@pytest.fixture
def env(tmp_path):
    manifest = Manifest(tmp_path / "meta" / "m.sqlite")
    yield tmp_path / "bronze", manifest
    manifest.close()


def run(routes, jobs, bronze, manifest, **kw):
    fake = RoutedSession(routes)
    sess, _ = polite(fake, max_attempts=kw.pop("max_attempts", 4))
    counts = download.run(jobs, sess, manifest, bronze, "run", log=lambda _: None, **kw)
    return counts, fake


def test_first_run_downloads_and_a_rerun_makes_no_request(env):
    bronze, manifest = env
    routes = {"u3": FakeResponse(200, ZIP), "u4": FakeResponse(200, ZIP), "u5": HTML_404}
    jobs = [job(3), job(4), job(5)]
    counts, fake = run(routes, jobs, bronze, manifest)
    assert (counts["downloaded"], counts["not_found"], len(fake.calls)) == (2, 1, 3)
    path = bronze / "bhavcopy_old/2024/f3.zip"
    assert path.read_bytes() == ZIP
    assert path.stat().st_mode & 0o777 == 0o444
    assert manifest.get("u5")["status"] == "not_found"

    counts, fake = run(routes, jobs, bronze, manifest)
    assert (dict(counts), fake.calls) == ({"skipped": 3}, [])


def test_not_found_is_retried_only_when_asked(env):
    bronze, manifest = env
    run({"u5": HTML_404}, [job(5)], bronze, manifest)
    counts, fake = run({"u5": FakeResponse(200, ZIP)}, [job(5)], bronze, manifest)
    assert (dict(counts), fake.calls) == ({"skipped": 1}, [])
    counts, fake = run(
        {"u5": FakeResponse(200, ZIP)}, [job(5)], bronze, manifest, retry_missing=True
    )
    assert (dict(counts), fake.calls) == ({"downloaded": 1}, ["u5"])


def test_failed_is_retried_on_the_next_run_and_attempts_add_up(env):
    bronze, manifest = env
    counts, _ = run({"u3": FakeResponse(503)}, [job(3)], bronze, manifest)
    assert counts["failed"] == 1 and manifest.get("u3")["attempts"] == 4
    counts, _ = run({"u3": FakeResponse(200, ZIP)}, [job(3)], bronze, manifest)
    row = manifest.get("u3")
    assert (counts["downloaded"], row["status"], row["attempts"]) == (1, "downloaded", 5)


def test_html_page_with_status_200_is_invalid_and_not_saved(env):
    bronze, manifest = env
    page = FakeResponse(200, b"<HTML><HEAD><TITLE>Access Denied</TITLE>", "text/html")
    counts, _ = run({"u3": page}, [job(3)], bronze, manifest)
    assert counts["invalid"] == 1
    assert not (bronze / "bhavcopy_old/2024/f3.zip").exists()
    assert manifest.get("u3")["error"] == "not a zip archive"
    counts, fake = run({"u3": FakeResponse(200, ZIP)}, [job(3)], bronze, manifest)
    assert (counts["downloaded"], fake.calls) == (1, ["u3"])


def test_run_stops_after_consecutive_failures(env):
    bronze, manifest = env
    jobs = [job(n) for n in range(3, 8)]
    fake = RoutedSession({f"u{n}": FakeResponse(503) for n in range(3, 8)})
    sess, _ = polite(fake, max_attempts=1)
    with pytest.raises(download.Aborted):
        download.run(jobs, sess, manifest, bronze, "run", max_consecutive_failures=3, log=print)
    assert fake.calls == ["u3", "u4", "u5"]
    assert [manifest.get(f"u{n}") is None for n in range(3, 8)] == [False] * 3 + [True] * 2


def test_a_success_resets_the_failure_count(env):
    bronze, manifest = env
    routes = {"u3": FakeResponse(503), "u4": FakeResponse(200, ZIP), "u5": FakeResponse(503)}
    counts, _ = run(routes, [job(3), job(4), job(5)], bronze, manifest, max_attempts=1,
                    max_consecutive_failures=2)  # fmt: skip
    assert (counts["failed"], counts["downloaded"]) == (2, 1)


def test_file_on_disk_without_a_manifest_row_is_recorded_without_a_request(env):
    bronze, manifest = env
    path = bronze / "bhavcopy_old/2024/f3.zip"
    path.parent.mkdir(parents=True)
    path.write_bytes(ZIP)
    counts, fake = run({}, [job(3)], bronze, manifest)
    assert (counts["exists"], fake.calls, manifest.get("u3")["status"]) == (1, [], "downloaded")


def test_a_deleted_file_is_downloaded_again(env):
    bronze, manifest = env
    run({"u3": FakeResponse(200, ZIP)}, [job(3)], bronze, manifest)
    path = bronze / "bhavcopy_old/2024/f3.zip"
    path.chmod(0o644)
    path.unlink()
    counts, fake = run({"u3": FakeResponse(200, ZIP)}, [job(3)], bronze, manifest)
    assert (counts["downloaded"], fake.calls) == (1, ["u3"])


def test_two_urls_for_one_file_are_refused(env):
    bronze, manifest = env
    clash = Job("bhavcopy_old", None, "other", job(3).dest, check_zip)
    with pytest.raises(ValueError, match="two URLs"):
        run({}, [job(3), clash], bronze, manifest)
