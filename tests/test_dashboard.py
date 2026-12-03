"""Phase 13 dashboard (D-040): data helpers, page assembly, and a build on the real lake."""

import json
import math
import re
import shutil
import subprocess

import pandas as pd
import pytest

from lf.config import paths, repo_root
from lf.dashboard import collect, page


def _payload(html: str) -> dict:
    m = re.search(r'<script type="application/json" id="lf-data">(.*?)</script>', html, re.S)
    return json.loads(m.group(1).replace("<\\/", "</"))


def test_records_and_column_are_json_safe():
    df = pd.DataFrame({"a": [1.234567891, math.nan], "b": ["x", None],
                       "d": pd.to_datetime(["2020-03-23", "2020-03-24"])})  # fmt: skip
    r = collect.records(df, digits=3)
    assert r[0] == {"a": 1.23, "b": "x", "d": "2020-03-23"}
    assert r[1]["a"] is None and r[1]["b"] is None
    assert collect.column(pd.Series([0.123456, math.inf, None]), 2) == [0.12, None, None]
    json.dumps(r, allow_nan=False)


def test_render_embeds_data_safely_and_keeps_every_section():
    data = {"overview": {"security_days": 10}, "market": None,
            "securities": {"id": ["A"], "symbol": ["</script><b>"], "category": [None]},
            "benchmarks": None}  # fmt: skip
    html = page.render(data, js="/* plotly stub __DATA__ /*__PLOTLY__*/ */")
    assert _payload(html) == data  # markers inside plotly.js are left alone
    assert "</script><b>" not in html.split('id="lf-data">')[1].split("</script>")[0]
    for tab in (
        "t-overview",
        "t-market",
        "t-score",
        "t-validation",
        "t-stress",
        "t-bench",
        "t-stock",
    ):
        assert f'id="{tab}"' in html
    assert "/* plotly stub __DATA__ /*__PLOTLY__*/ */" in html


def test_benchmarks_summary_from_results(tmp_path):
    lines = []
    for eng, secs in (("spark", 4.0), ("duckdb", 1.0)):
        for i, s in enumerate([9.0, secs, secs]):
            lines.append(
                {
                    "config": {"exp": "E1", "workload": "features", "engine": eng, "rows": 100},
                    "git": "g",
                    "warmup": i == 0,
                    "seconds": s,
                    "power": "ac",
                    "startup_s": 6.0 if eng == "spark" else None,
                }
            )
    for cores, s in ((1, 8.0), (2, 4.0)):
        for i in range(3):
            lines.append({"config": {"exp": "E2", "workload": "mc", "engine": "spark",
                                     "cores": cores}, "git": "g", "warmup": i == 0,
                          "seconds": s})  # fmt: skip
    path = tmp_path / "r.jsonl"
    path.write_text("\n".join(json.dumps(x) for x in lines) + "\n")
    b = collect.benchmarks(path)
    assert {r["engine"]: r["seconds"] for r in b["e1"]} == {"spark": 4.0, "duckdb": 1.0}
    assert b["spark_startup_s"] == 6.0 and b["power"] == ["ac"]
    assert [r["speedup"] for r in b["e2"]] == [1.0, 2.0]
    assert collect.benchmarks(tmp_path / "missing.jsonl") is None


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_page_script_parses(tmp_path):
    """The inline application script is valid JavaScript (a quote in a string once broke it)."""
    html = page.render({"overview": None}, js="")
    app = re.findall(r"<script>(.*?)</script>", html, re.S)[-1]
    (tmp_path / "app.js").write_text(app)
    r = subprocess.run(
        ["node", "--check", str(tmp_path / "app.js")], capture_output=True, text=True
    )
    assert r.returncode == 0, r.stderr


@pytest.mark.skipif(not (paths()["gold"] / "fragility_score").exists(), reason="no Gold lake")
def test_build_on_the_real_lake(tmp_path):
    p = paths()
    data = collect.collect(p["silver"], p["gold"], p["reports"], repo_root() / "configs")
    html = page.render(data, js="")
    got = _payload(html)
    assert got["overview"]["security_days"] > 1_000_000
    n = len(got["securities"]["id"])
    for split in got["scores"]["splits"].values():
        assert all(0 <= i < n for i in split["ids"])
        assert len(split["equal"]) == len(split["ids"]) == len(split["rank_equal"])
    assert len(got["market"]["date"]) == len(got["market"]["nifty"])
    assert {r["scenario"] for r in got["stress"]["grid"]} == {
        "normal",
        "vol_shock",
        "volume_shock",
        "combined",
    }
    assert len(html) < 4 * 2**20  # data only (plotly.js stubbed): keep the page light
