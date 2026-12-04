"""The dashboard page: reports/dashboard/index.html and plotly.min.js beside it (D-040, D-042).

The data (JSON) and the page's calculations (calc.js) are inlined; plotly.js, the same file at
every build, is written next to the page and loaded with <script src>, so the folder opens
offline from disk and is served as it is by GitHub Pages. Charts are drawn in the browser from
the JSON, in the dataviz reference palette, with light and dark modes.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from datetime import datetime
from pathlib import Path

import plotly

from lf.config import repo_root

HERE = Path(__file__).parent


def plotly_path() -> Path:
    return Path(plotly.__file__).parent / "package_data" / "plotly.min.js"


def git_version() -> str:
    """Short HEAD, with -dirty if tracked files other than the built dashboard differ from it."""

    def git(*args: str) -> str:
        r = subprocess.run(["git", *args], capture_output=True, text=True, cwd=repo_root())
        return r.stdout.strip() if r.returncode == 0 else ""

    head = git("rev-parse", "--short", "HEAD") or "unknown"
    dirty = git("status", "--porcelain", "--untracked-files=no", "--", ".",
                ":(exclude)reports/dashboard")  # fmt: skip
    return head + ("-dirty" if dirty else "")


def render(data: dict, built: str | None = None, git: str | None = None) -> str:
    """The page for `data` (lf.dashboard.collect.collect)."""
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False).replace("</", "<\\/")
    calc = (HERE / "calc.js").read_text().replace("</script", "<\\/script")
    template = (HERE / "template.html").read_text()
    # split on each marker once, so text inside calc.js or the data is never replaced
    head, rest = template.split("/*__CALC__*/")
    mid, tail = rest.split("__DATA__")
    head = head.replace("__BUILT__", built or datetime.now().strftime("%Y-%m-%d %H:%M"))
    head = head.replace("__GIT__", git or "unknown")
    return head + calc + mid + payload + tail


def write(index: Path, data: dict, git: str | None = None) -> Path:
    """Write the page to `index` and plotly.min.js beside it (copied only when it changed)."""
    index.parent.mkdir(parents=True, exist_ok=True)
    js = index.parent / "plotly.min.js"
    if not js.exists() or js.read_bytes() != plotly_path().read_bytes():
        shutil.copyfile(plotly_path(), js)
    index.write_text(render(data, git=git))
    return index
