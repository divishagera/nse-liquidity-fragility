"""Test doubles for the downloaders: a fake clock and fake HTTP sessions (no network)."""

import io
import zipfile

from lf.ingest.http import PoliteSession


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
    def __init__(self, status: int, content: bytes = b"", content_type: str = "application/zip"):
        self.status_code = status
        self.content = content
        self.headers = {"Content-Type": content_type}

    @property
    def ok(self) -> bool:
        return self.status_code < 400

    @property
    def text(self) -> str:
        return self.content.decode()


class FakeSession:
    """Replays a scripted list of responses (or exceptions), one per GET."""

    def __init__(self, script):
        self.script = list(script)
        self.calls: list[str] = []
        self.call_headers: list[dict | None] = []
        self.headers: dict = {}

    def get(self, url, timeout, headers=None):
        self.calls.append(url)
        self.call_headers.append(headers)
        item = self._next(url)
        if isinstance(item, Exception):
            raise item
        return item

    def _next(self, url):
        return self.script.pop(0)


class RoutedSession(FakeSession):
    """Answers by URL: routes[url] is a response, or a list replayed in order. Unknown URLs 404."""

    def __init__(self, routes):
        super().__init__([])
        self.routes = {u: list(r) if isinstance(r, list) else [r] for u, r in routes.items()}

    def _next(self, url):
        queue = self.routes.get(url)
        if not queue:
            return FakeResponse(404, b"<!DOCTYPE html><html>not found</html>", "text/html")
        return queue.pop(0) if len(queue) > 1 else queue[0]


def polite(fake, **kw):
    """A PoliteSession on `fake` with a fake clock (no real sleeping) and fixed jitter."""
    clock = FakeClock()
    sess = PoliteSession(session=fake, clock=clock.now, sleep=clock.sleep, rng=lambda: 0.5, **kw)
    return sess, clock


def zip_bytes(text: str = "SYMBOL,SERIES\nABC,EQ\n", member: str = "x.csv") -> bytes:
    """A small zip archive holding one CSV, like a bhavcopy file."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(member, text)
    return buf.getvalue()
