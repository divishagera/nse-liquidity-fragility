"""Build the dashboard: reports/dashboard/index.html and plotly.min.js (D-040, D-042).

    python -m lf.dashboard build [--out reports/dashboard/index.html]

Reads Gold, Silver reference tables, reports/tables and reports/benchmarks/results.jsonl;
needs no Spark session. Parts whose inputs are missing show "not built yet".
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from lf.config import paths, repo_root
from lf.dashboard import collect, page


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lf.dashboard", description=__doc__.split("\n")[0]
    )
    parser.add_argument("command", choices=["build"])
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)
    p = paths()
    out = args.out or p["reports"] / "dashboard" / "index.html"
    t0 = time.perf_counter()
    data = collect.collect(p["silver"], p["gold"], p["reports"], repo_root() / "configs")
    page.write(out, data, git=page.git_version())
    built = [k for k, v in data.items() if v]
    print(
        f"{out} ({out.stat().st_size / 2**20:.1f} MB, {time.perf_counter() - t0:.1f} s); "
        f"sections with data: {', '.join(built)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
