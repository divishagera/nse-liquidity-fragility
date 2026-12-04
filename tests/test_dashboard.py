"""Phase 13 dashboard (D-040, D-042): data helpers, the page's calculations (calc.js, run with
node) against hand-checked values and the Python results, page assembly, and builds on the real
lake, including every tab loaded in headless Chrome."""

import json
import math
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lf.config import load_yaml, paths, repo_root
from lf.dashboard import collect, page
from lf.stress import sensitivity
from lf.stress.cost import DAYS_TOLERANCE

CALC = Path(page.__file__).parent / "calc.js"
HAS_LAKE = (paths()["gold"] / "fragility_score").exists()
needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
needs_lake = pytest.mark.skipif(not HAS_LAKE, reason="no Gold lake")
CHROME = (
    shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
)


def _payload(html: str) -> dict:
    m = re.search(r'<script type="application/json" id="lf-data">(.*?)</script>', html, re.S)
    return json.loads(m.group(1).replace("<\\/", "</"))


def _node(body: str, data=None):
    """Run `body` with LF = calc.js (and DATA = data) in node; it must print one JSON value."""
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "t.js"
        prelude = f"const LF = require({json.dumps(str(CALC))});\n"
        if data is not None:
            (Path(tmp) / "data.json").write_text(json.dumps(data))
            prelude += f"const DATA = require({json.dumps(str(Path(tmp) / 'data.json'))});\n"
        src.write_text(prelude + body)
        r = subprocess.run(["node", str(src)], capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


# ------------------------------------------------------------------ data helpers


def test_records_and_column_are_json_safe():
    df = pd.DataFrame({"a": [1.234567891, math.nan], "b": ["x", None],
                       "d": pd.to_datetime(["2020-03-23", "2020-03-24"])})  # fmt: skip
    r = collect.records(df, digits=3)
    assert r[0] == {"a": 1.23, "b": "x", "d": "2020-03-23"}
    assert r[1]["a"] is None and r[1]["b"] is None
    assert collect.column(pd.Series([0.123456, math.inf, None]), 2) == [0.12, None, None]
    json.dumps(r, allow_nan=False)


def test_benchmarks_summary_from_results(tmp_path):
    lines = []
    for eng, secs in (("spark", 4.0), ("duckdb", 1.0)):
        for i, s in enumerate([9.0, secs, secs]):
            lines.append({"config": {"exp": "E1", "workload": "features", "engine": eng,
                                     "rows": 7_736_155},
                          "git": "g", "warmup": i == 0, "seconds": s, "power": "ac",
                          "startup_s": 6.0 if eng == "spark" else None})  # fmt: skip
    for cores, s in ((1, 8.0), (2, 4.0)):
        for i in range(3):
            lines.append({"config": {"exp": "E2", "workload": "mc", "engine": "spark",
                                     "cores": cores}, "git": "g", "warmup": i == 0,
                          "seconds": s})  # fmt: skip
    path = tmp_path / "r.jsonl"
    path.write_text("\n".join(json.dumps(x) for x in lines) + "\n")
    b = collect.benchmarks(path)
    assert {r["engine"]: r["seconds"] for r in b["e1"]} == {"spark": 4.0, "duckdb": 1.0}
    # the E2 lines have no "rows", so the medians hold it as a float: it must not be rounded
    assert {r["rows"] for r in b["e1"]} == {7_736_155}
    assert b["spark_startup_s"] == 6.0 and b["power"] == ["ac"]
    assert [r["speedup"] for r in b["e2"]] == [1.0, 2.0]
    assert collect.benchmarks(tmp_path / "missing.jsonl") is None


def test_whatif_inputs_by_hand(tmp_path):
    """Grid stock-days only (eligible, in the window, S and sigma0 present, ADV0 > 0); medians
    over them; values on the window's last day, missing for a stock not priced that day."""
    d = pd.to_datetime
    rows = [  # security_id, date, eligible, cs_20d, sigma_20d, adv_20d
        ("A", "2020-01-01", True, 0.01, 0.02, 100.0),
        ("A", "2020-06-01", True, 0.03, 0.04, 300.0),
        ("A", "2020-12-31", True, 0.02, 0.03, 200.0),
        ("B", "2020-01-01", True, 0.05, 0.06, 50.0),
        ("B", "2020-03-02", True, 0.07, 0.08, 0.0),  # ADV0 = 0: not priced
        ("B", "2020-06-01", False, 0.90, 0.90, 90.0),  # not eligible
        ("B", "2020-12-31", True, None, 0.05, 60.0),  # no spread
        ("B", "2019-12-31", True, 0.40, 0.40, 40.0),  # before the window
    ]
    df = pd.DataFrame(rows, columns=["security_id", "date", "eligible", "cs_20d", "sigma_20d",
                                     "adv_20d"])  # fmt: skip
    df["date"] = d(df["date"]).dt.date
    df["cs_20d"] = df["cs_20d"].astype("Float64")  # a real null, as Spark writes it (not NaN)
    for year, g in df.groupby(df["date"].map(lambda x: x.year)):
        (tmp_path / "features_daily" / f"year={year}").mkdir(parents=True)
        g.to_parquet(tmp_path / "features_daily" / f"year={year}" / "part-0.parquet", index=False)
    frame, meta = collect.whatif_frame(tmp_path, {"grid": {"start": "2020-01-01",
                                                           "end": "2020-12-31"}})  # fmt: skip
    assert meta == {"start": "2020-01-01", "end": "2020-12-31", "last_date": "2020-12-31",
                    "stock_days": 4}  # fmt: skip
    a, b = frame.set_index("security_id").loc["A"], frame.set_index("security_id").loc["B"]
    assert (a["days"], a["s_med"], a["sigma_med"], a["adv_med"]) == (3, 0.02, 0.03, 200.0)
    assert (a["s_last"], a["sigma_last"], a["adv_last"]) == (0.02, 0.03, 200.0)
    assert (b["days"], b["s_med"], b["sigma_med"], b["adv_med"]) == (1, 0.05, 0.06, 50.0)
    assert pd.isna(b["s_last"]) and pd.isna(b["sigma_last"])
    sec = pd.DataFrame({"security_id": ["B", "A"]})
    w = collect.whatif(frame, meta, sec)
    assert w["ids"] == [1, 0] and w["days"] == [3, 1]
    assert w["med"]["S"] == [0.02, 0.05] and w["last"]["S"] == [0.02, None]


# ------------------------------------------------------------------ calc.js


@needs_node
def test_calc_by_hand():
    got = _node("""
      const v = [10, 20, 20, 30];
      const boot1 = Array.from(LF.bootstrapDraws([1, 2, 3, 4, 5], [2, 1, 4, 3, 5], 50, 7));
      const boot2 = Array.from(LF.bootstrapDraws([1, 2, 3, 4, 5], [2, 1, 4, 3, 5], 50, 7));
      // the same draws, resampled the slow way: copies of each pair, ranked from scratch
      const rng = LF.mulberry32(7), naive = [];
      for (let b = 0; b < 50; b++) {
        const xs = [], ys = [], x = [1, 2, 3, 4, 5], y = [2, 1, 4, 3, 5];
        const counts = new Array(5).fill(0);
        for (let i = 0; i < 5; i++) counts[Math.floor(rng() * 5)] += 1;
        counts.forEach((c, j) => { for (let m = 0; m < c; m++) { xs.push(x[j]); ys.push(y[j]); } });
        naive.push(LF.spearman(xs, ys));
      }
      const twenty = Array.from({length: 20}, (_, i) => i + 1);
      console.log(JSON.stringify({
        cost: LF.cost(0.01, 0.02, 0.25, 2, 0.75, 1), days11: LF.days(1.1, 0.1, 0),
        days_s: LF.days(0.25, 0.1, 0.5), rank: Array.from(LF.rank(v)),
        rho: LF.spearman([1, 2, 3, 4], [1, 3, 2, 4]),
        rho_ties: LF.spearman([1, 2, 2, 3], [1, 2, 3, 4]),
        med: LF.median([3, 1, 2]), q25: LF.quantile([1, 2, 3, 4], 0.25),
        mean: LF.mean([1, null, 2]),
        pairs: LF.pairs([1, null, 3, NaN], [1, 2, null, 4]),
        dec: LF.deciles(twenty, twenty), dec_ties: LF.deciles([5, 5, 5, 5], [1, 2, 3, 4], 2),
        boot_same: boot1.every((b, i) => b === boot2[i]),
        boot_naive: Math.max(...boot1.map((b, i) =>
          Number.isNaN(b) && Number.isNaN(naive[i]) ? 0 : Math.abs(b - naive[i]))),
        ci_small: LF.spearmanCI([1, 2], [1, 2]),
      }));""")
    assert got["cost"] == pytest.approx(0.045)  # 0.5 * 0.01 + 1 * 2 * 0.02 * sqrt(0.25 / 0.25)
    assert got["days11"] == 11  # 1.1 / 0.1 = 11.000000000000002: the tolerance keeps it at 11
    assert got["days_s"] == 5  # 0.25 / 0.5 / 0.1
    assert got["rank"] == [1, 2.5, 2.5, 4]
    assert got["rho"] == pytest.approx(0.8)  # 1 - 6 * 2 / (4 * 15)
    assert got["rho_ties"] == pytest.approx(0.9486833, abs=1e-7)  # scipy.stats.spearmanr
    assert (got["med"], got["q25"], got["mean"]) == (2, 1.75, 1.5)
    assert got["pairs"] == {"x": [1], "y": [1], "index": [0]}
    assert [r["n"] for r in got["dec"]] == [2] * 10
    assert [r["mean"] for r in got["dec"]] == [2 * k - 0.5 for k in range(1, 11)]
    assert got["dec_ties"] == [
        {"decile": 1, "n": 2, "mean": 1.5},
        {"decile": 2, "n": 2, "mean": 3.5},
    ]
    assert got["boot_same"] and got["boot_naive"] < 1e-12
    assert got["ci_small"]["estimate"] is None


@needs_node
def test_calc_cost_and_days_match_the_python_model():
    rng = np.random.default_rng(1)
    n = 200
    S, sigma = rng.uniform(0, 0.05, n), rng.uniform(0.002, 0.1, n)
    size = rng.choice([0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0], n)
    k, s, p = rng.uniform(0.5, 3, n), rng.uniform(0, 0.9, n), rng.choice([0.1, 0.2, 0.05], n)
    data = {c: v.tolist() for c, v in dict(S=S, sigma=sigma, size=size, k=k, s=s, p=p).items()}
    got = _node(
        """
      const d = DATA, out = {cost: [], days: []};
      d.S.forEach((_, i) => {
        out.cost.push(LF.cost(d.S[i], d.sigma[i], d.size[i], d.k[i], d.s[i], 0.75));
                               out.days.push(LF.days(d.size[i], d.p[i], d.s[i])); });
      console.log(JSON.stringify(out));""",
        data,
    )
    py = [sensitivity.event_cost(S[i], sigma[i], size[i], k[i], s[i], 0.75) for i in range(n)]
    np.testing.assert_allclose(got["cost"], py, rtol=1e-12)
    # lf.stress.grid: ceil(size / (1 - s) / p - tolerance)
    assert got["days"] == np.ceil(size / (1 - s) / p - DAYS_TOLERANCE).astype(int).tolist()


@needs_node
@needs_lake
def test_calc_reproduces_the_published_validation():
    """With every stock, the page's Spearman rho, n and deciles equal Phase 10's tables."""
    p = paths()
    frame = collect.validation(p["gold"], p["reports"] / "tables",
                               collect.securities(p["gold"], p["silver"]))["frame"]  # fmt: skip
    got = _node(
        """
      const out = [];
      for (const sp in DATA) for (const s of ["equal", "pca", "supervised", "adv"])
        for (const t of ["amihud", "amihud_rank", "cs", "stressed_cost"]) {
          const pr = LF.pairs(DATA[sp]["score_" + s], DATA[sp][t]);
          out.push({sp, s, t, rho: LF.spearman(pr.x, pr.y), n: pr.x.length,
                    dec: LF.deciles(pr.x, pr.y)});
        }
      console.log(JSON.stringify(out));""",
        frame,
    )
    tables = p["reports"] / "tables"
    summ, dec = (
        pd.read_csv(tables / "validation_summary.csv"),
        pd.read_csv(tables / "validation_deciles.csv"),
    )
    test = {"amihud": "spearman_amihud", "amihud_rank": "spearman_amihud_rank", "cs": "spearman_cs",
            "stressed_cost": "spearman_stressed_cost"}  # fmt: skip
    compared = 0
    for g in got:
        row = summ[(summ.split == g["sp"]) & (summ.score == g["s"]) & (summ.test == test[g["t"]])]
        if len(row):
            compared += 1
            assert g["n"] == row.n.iloc[0]
            assert g["rho"] == pytest.approx(row.estimate.iloc[0], abs=1e-12), g
        d = dec[(dec.split == g["sp"]) & (dec.score == g["s"])].sort_values("decile")
        if g["t"] == "amihud" and len(d):
            assert [r["n"] for r in g["dec"]] == d.n.tolist()
            np.testing.assert_allclose([r["mean"] for r in g["dec"]], d["mean"], atol=1e-8)
    assert compared >= 60


# ------------------------------------------------------------------ page assembly


def test_render_embeds_data_safely_and_keeps_every_section():
    data = {"overview": {"security_days": 10}, "market": None, "benchmarks": None,
            "securities": {"id": ["A"], "symbol": ["</script><b>"], "category": [None],
                           "sector": ["/*__CALC__*/ __DATA__ __BUILT__ __GIT__"]}}  # fmt: skip
    html = page.render(data, built="2026-12-04 10:00", git="abc1234")
    assert _payload(html) == data  # markers inside the data are left alone
    assert "</script><b>" not in html.split('id="lf-data">')[1].split("</script>")[0]
    for tab in ("overview", "market", "score", "screener", "validation", "stress", "whatif",
                "bench", "stock"):  # fmt: skip
        assert f'id="t-{tab}"' in html and f'id="b-{tab}"' in html
    assert "Built 2026-12-04 10:00 from git <code>abc1234</code>" in html
    assert '<script src="plotly.min.js"></script>' in html
    assert "function spearmanCI" in html  # calc.js inlined
    assert 'id="js-errors"' in html


@needs_node
def test_page_scripts_parse(tmp_path):
    """Every inline script is valid JavaScript (a quote in a string once broke the page)."""
    html = page.render({"overview": None})
    scripts = re.findall(r"<script>(.*?)</script>", html, re.S)
    assert len(scripts) == 3  # error banner, calc.js, application
    for n, js in enumerate(scripts):
        (tmp_path / f"s{n}.js").write_text(js)
        r = subprocess.run(["node", "--check", str(tmp_path / f"s{n}.js")], capture_output=True,
                           text=True)  # fmt: skip
        assert r.returncode == 0, r.stderr


def test_write_puts_plotly_next_to_the_page(tmp_path):
    index = page.write(tmp_path / "site" / "index.html", {"overview": None}, git="g")
    js = tmp_path / "site" / "plotly.min.js"
    assert index.exists() and js.read_bytes() == page.plotly_path().read_bytes()
    before = js.stat().st_mtime_ns
    page.write(index, {"overview": None}, git="g")
    assert js.stat().st_mtime_ns == before  # unchanged library is not rewritten


# ------------------------------------------------------------------ real lake


@needs_lake
def test_build_on_the_real_lake():
    p = paths()
    data = collect.collect(p["silver"], p["gold"], p["reports"], repo_root() / "configs")
    html = page.render(data)
    got = _payload(html)
    assert got["overview"]["security_days"] > 1_000_000
    sec = got["securities"]
    n = len(sec["id"])
    assert len(sec["symbol"]) == len(sec["category"]) == len(sec["sector"]) == n
    for split in got["scores"]["splits"].values():
        assert all(0 <= i < n for i in split["ids"])
        assert len(split["equal"]) == len(split["ids"]) == len(split["rank_equal"])
    w = got["whatif"]
    assert all(0 <= i < n for i in w["ids"])
    for ref in ("med", "last"):
        assert {len(v) for v in w[ref].values()} == {len(w["ids"])}
    assert len(got["market"]["date"]) == len(got["market"]["nifty"])
    grid = got["stress"]["grid"]
    assert {r["scenario"] for r in grid} == {"normal", "vol_shock", "volume_shock", "combined"}
    assert len(html) < 4 * 2**20  # plotly.js lives beside the page: keep the page itself light


@needs_lake
def test_whatif_prices_the_grid_stock_days():
    """The What-if inputs come from exactly the stock-days of gold/scenarios."""
    import duckdb

    p, cfg = paths(), load_yaml("scenarios.yaml")
    frame, meta = collect.whatif_frame(p["gold"], cfg)
    rows, stocks = (
        duckdb.connect()
        .execute(
            "SELECT count(*), count(DISTINCT security_id) FROM "
            + collect._pq(p["gold"] / "scenarios")
        )
        .fetchone()
    )
    assert meta["stock_days"] * len(cfg["scenarios"]) * len(cfg["sizes"]) == rows
    assert len(frame) == stocks


@needs_node
@needs_lake
def test_grid_days_match_the_page_formula():
    """The page's days to sell equal the grid's days_p10/days_p20 for every scenario and size."""
    p, cfg = paths(), load_yaml("scenarios.yaml")
    grid = collect.stress(p["gold"], p["reports"] / "tables", cfg, Path("/nonexistent"))["grid"]
    k, s = cfg["calibrated"]["k"], cfg["calibrated"]["s"]
    cut = {name: (s if spec["volume"] else 0.0) for name, spec in cfg["scenarios"].items()}
    cells = [{"size": r["size"], "s": cut[r["scenario"]], "d10": r["days_p10"],
              "d20": r["days_p20"]}
             for r in grid]  # fmt: skip
    got = _node(
        "console.log(JSON.stringify(DATA.map(c =>"
        " [LF.days(c.size, 0.1, c.s), LF.days(c.size, 0.2, c.s)])));",
        cells,
    )
    assert got == [[c["d10"], c["d20"]] for c in cells]
    assert k > 1  # the calibrated block is present


@pytest.mark.skipif(not (HAS_LAKE and CHROME), reason="needs the Gold lake and Chrome")
def test_every_tab_runs_in_headless_chrome(tmp_path):
    """Each tab, and deep links that drive the controls, load with no script error."""
    p = paths()
    data = collect.collect(p["silver"], p["gold"], p["reports"], repo_root() / "configs")
    index = page.write(tmp_path / "site" / "index.html", data, git="test")
    hashes = {
        "overview": "RQ2", "market": "All years", "score": "Most fragile",
        "screener": "stocks · showing",
        "validation": "Published in validation_summary.csv", "stress": "Monte Carlo",
        "whatif": "median cost", "bench": "One host", "stock": "No stock selected",
        "whatif?k=2.0819&s=0.2674&size=0.25&ref=med&cat=Small%20Cap&stock=RELIANCE":
            "√(0.2500 ÷ 0.7326)",
        "screener?cmp=RELIANCE,TCS&sort=wi&dir=asc": "remove",
        "validation?split=S2&score=pca&target=amihud_rank&subset=cat:Small%20Cap":
            "Exploratory group",
        "market?ev=covid_2020": "March 2020 COVID crash", "stock=TCS": "INE467B01029",
    }  # fmt: skip
    for h, expect in hashes.items():
        profile = f"--user-data-dir={tmp_path / 'profile'}"
        r = subprocess.run([CHROME, "--headless=new", "--disable-gpu", profile,
                            "--virtual-time-budget=10000", "--dump-dom", f"{index.as_uri()}#{h}"],
                           capture_output=True, text=True, timeout=120)  # fmt: skip
        dom = r.stdout
        errors = re.search(r'<div id="js-errors"[^>]*>(.*?)</div>', dom, re.S)
        assert errors is not None and errors.group(1).strip() == "", (h, errors and errors.group(1))
        tab = re.split(r"[?=]", h)[0]
        section = re.search(r'<section[^>]*\bid="t-' + tab + r'"[^>]*>', dom)
        assert section and 'class="active"' in section.group(0), h
        assert expect in dom, (h, expect)
