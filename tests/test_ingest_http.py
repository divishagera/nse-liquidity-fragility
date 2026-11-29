import requests
from fakes import FakeResponse, FakeSession, polite

SHA_ABC = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"


def make(script, **kw):
    fake = FakeSession(script)
    sess, clock = polite(fake, **kw)
    return sess, fake, clock


def test_requests_are_spaced_by_min_interval_plus_jitter(tmp_path):
    sess, _, clock = make([FakeResponse(200, b"a"), FakeResponse(200, b"b")])
    sess.fetch("u1", tmp_path / "1")
    sess.fetch("u2", tmp_path / "2")
    assert clock.sleeps == [2.25]  # 2.0 s + 0.5 * 0.5 s jitter


def test_no_wait_when_enough_time_has_passed(tmp_path):
    sess, _, clock = make([FakeResponse(200, b"a"), FakeResponse(200, b"b")])
    sess.fetch("u1", tmp_path / "1")
    clock.t += 10
    sess.fetch("u2", tmp_path / "2")
    assert clock.sleeps == []


def test_existing_file_is_skipped_without_a_request(tmp_path):
    dest = tmp_path / "f.zip"
    dest.write_bytes(b"abc")
    sess, fake, _ = make([])
    r = sess.fetch("u", dest)
    assert (r.outcome, r.sha256, r.bytes, fake.calls) == ("exists", SHA_ABC, 3, [])


def test_404_is_recorded_and_not_retried(tmp_path):
    sess, fake, _ = make([FakeResponse(404)])
    r = sess.fetch("u", tmp_path / "f")
    assert (r.outcome, r.status, r.attempts, len(fake.calls)) == ("not_found", 404, 1, 1)
    assert not (tmp_path / "f").exists()


def test_503_is_retried_with_exponential_backoff(tmp_path):
    sess, fake, clock = make(
        [FakeResponse(503), FakeResponse(503), FakeResponse(200, b"abc")], jitter=0.0
    )
    r = sess.fetch("u", tmp_path / "f")
    assert (r.outcome, r.attempts, r.sha256) == ("downloaded", 3, SHA_ABC)
    assert clock.sleeps == [2.0, 4.0]  # backoff 2 s, then 4 s; the throttle is already satisfied
    assert (tmp_path / "f").read_bytes() == b"abc"
    assert not (tmp_path / "f.part").exists()


def test_gives_up_after_max_attempts(tmp_path):
    sess, fake, _ = make([FakeResponse(503)] * 4)
    r = sess.fetch("u", tmp_path / "f")
    assert (r.outcome, r.status, r.attempts, r.error) == ("failed", 503, 4, "HTTP 503")
    assert len(fake.calls) == 4
    assert list(tmp_path.iterdir()) == []


def test_connection_errors_are_retried(tmp_path):
    sess, _, _ = make([requests.ConnectionError("reset"), FakeResponse(200, b"abc")])
    r = sess.fetch("u", tmp_path / "f")
    assert (r.outcome, r.attempts) == ("downloaded", 2)


def test_log_keeps_every_result(tmp_path):
    sess, _, _ = make([FakeResponse(404), FakeResponse(200, b"x")])
    sess.fetch("a", tmp_path / "a")
    sess.fetch("b", tmp_path / "b")
    assert [r.outcome for r in sess.log] == ["not_found", "downloaded"]


def test_per_request_headers_are_passed_through(tmp_path):
    sess, fake, _ = make([FakeResponse(200, b"[1]")])
    sess.fetch("u", tmp_path / "f", headers={"Accept": "application/json"})
    assert fake.call_headers == [{"Accept": "application/json"}]


def test_check_rejects_content_and_writes_nothing(tmp_path):
    sess, _, _ = make([FakeResponse(200, b"<html>blocked</html>")])
    r = sess.fetch("u", tmp_path / "f", check=lambda c: "invalid: HTML page")
    assert (r.outcome, r.status, r.error, r.bytes, r.path) == (
        "invalid",
        200,
        "HTML page",
        20,
        None,
    )
    assert list(tmp_path.iterdir()) == []


def test_check_empty_is_recorded_without_a_file(tmp_path):
    sess, _, _ = make([FakeResponse(200, b"[]")])
    r = sess.fetch("u", tmp_path / "f", check=lambda c: "empty")
    assert (r.outcome, r.error, r.path) == ("empty", None, None)
    assert not (tmp_path / "f").exists()


def test_check_ok_saves_the_file(tmp_path):
    sess, _, _ = make([FakeResponse(200, b"abc")])
    r = sess.fetch("u", tmp_path / "f", check=lambda c: "ok")
    assert (r.outcome, r.sha256) == ("downloaded", SHA_ABC)
