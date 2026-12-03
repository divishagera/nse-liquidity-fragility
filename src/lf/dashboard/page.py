"""The dashboard page: one self-contained HTML file (D-040).

plotly.js (bundled with the plotly Python package) and the data are inlined, so the file opens
offline in any browser. Charts are drawn in the browser from the JSON, in the dataviz reference
palette, with light and dark modes. Every chart has a data table beside it.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import plotly


def plotly_js() -> str:
    return (Path(plotly.__file__).parent / "package_data" / "plotly.min.js").read_text()


def render(data: dict, js: str | None = None) -> str:
    """The page for `data` (lf.dashboard.collect.collect). `js` = plotly.js source (tests pass
    a stub)."""
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False).replace("</", "<\\/")
    built = datetime.now().strftime("%Y-%m-%d %H:%M")
    js = (js if js is not None else plotly_js()).replace("</script", "<\\/script")
    template = (Path(__file__).parent / "template.html").read_text()
    # split on each marker once, so text inside plotly.js or the data is never replaced
    head, rest = template.split("/*__PLOTLY__*/")
    mid, tail = rest.split("__DATA__")
    return head.replace("__BUILT__", built) + js + mid + payload + tail
