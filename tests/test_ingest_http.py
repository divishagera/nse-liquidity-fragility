import requests

from lf.ingest.http import PoliteSession

SHA_ABC = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"


class FakeClock:
    def __init__(self):
        self.t = 0.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.t += seconds


class FakeResponse:
    def __init__(self, status: int, content: bytes = b""):
        self.status_code = status
        self.content = content
        self.headers = {"Content-Type": "application/zip"}


class FakeSession:
    def __init__(self, script):
        self.script = list(script)
        self.calls: list[str] = []
        self.headers: dict = {}

    def get(self, url, timeout):
        self.calls.append(url)
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def make(script, **kw):
    clock = FakeClock()
    fake = FakeSession(script)
    sess = PoliteSession(session=fake, clock=clock.now, sleep=clock.sleep, rng=lambda: 0.5, **kw)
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
