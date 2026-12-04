"""Dashboard data: small JSON-ready summaries of Gold tables and report files (D-040).

Everything is read with DuckDB or pandas, so the 52M-row scenario grid is aggregated where it
lies and no Spark session is needed. Each collector returns None when its inputs are missing,
and the page then says that part has not been built yet.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import duckdb
import pandas as pd

from lf.config import load_yaml

SPLIT_METHODS = ["equal", "pca", "supervised"]


def _pq(path: Path) -> str:
    return f"read_parquet('{path}/**/*.parquet', hive_partitioning = true)"


def _clean(v):
    """JSON-safe scalars: NaN and inf become None, numpy scalars become Python numbers."""
    if v is None:
        return None
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


def records(df: pd.DataFrame, digits: int = 6) -> list[dict]:
    """DataFrame rows as JSON-safe dicts, floats rounded to `digits` significant digits."""
    out = []
    for row in df.to_dict("records"):
        rec = {}
        for k, v in row.items():
            v = _clean(v)
            if isinstance(v, float):
                v = float(f"{v:.{digits}g}")
            elif isinstance(v, pd.Timestamp):
                v = v.date().isoformat()
            elif hasattr(v, "isoformat"):
                v = v.isoformat()
            rec[k] = v
        out.append(rec)
    return out


def column(series: pd.Series, digits: int = 5) -> list:
    """One column as a JSON-safe list (compact storage for per-stock arrays)."""
    return [None if (x := _clean(v)) is None else
            (float(f"{x:.{digits}g}") if isinstance(x, float) else x) for v in series]  # fmt: skip


# ------------------------------------------------------------------ overview and market


def overview(silver: Path, gold: Path) -> dict | None:
    if not (silver / "daily").exists():
        return None
    con = duckdb.connect()
    r = con.sql(f"SELECT count(*) AS rows, count(DISTINCT date) AS days, "
                f"min(date) AS first, max(date) AS last FROM {_pq(silver / 'daily')}"
                ).df().iloc[0]  # fmt: skip
    out = {"security_days": int(r["rows"]), "trading_days": int(r["days"]),
           "first": str(r["first"])[:10], "last": str(r["last"])[:10]}  # fmt: skip
    master = silver / "security_master"
    if master.exists():
        m = pd.read_parquet(master)
        out["equity_securities"] = int(m.loc[m["equity"], "security_id"].nunique())
    if (gold / "features_daily").exists():
        out["feature_rows"] = int(con.execute(f"SELECT count(*) FROM {_pq(gold / 'features_daily')}"
                                          ).fetchone()[0])  # fmt: skip
    return out


def market(gold: Path, events_cfg: dict) -> dict | None:
    if not (gold / "regimes").exists():
        return None
    r = pd.read_parquet(gold / "regimes").sort_values("date")
    events = [{"id": k, "label": e["label"], "name": e["name"], "start": str(e["start"]),
               "end": str(e["end"]), "method": e["method"]}
              for k, e in events_cfg["events"].items()]  # fmt: skip
    splits = [{"id": k, "train": [str(x) for x in s["train"]], "test": s["test"]}
              for k, s in events_cfg["splits"].items()]  # fmt: skip
    return {
        "date": [str(d)[:10] for d in r["date"]],
        "nifty": column(r["nifty_close"], 6),
        "drawdown": column(r["nifty_drawdown"], 4),
        "vix": column(r["vix_close"], 4),
        "threshold": events_cfg["rules"]["drawdown_threshold"],
        "events": events,
        "splits": splits,
    }


# ------------------------------------------------------------------ fragility score


def securities(gold: Path, silver: Path, extra=()) -> pd.DataFrame:
    """One row per scored security and per id in `extra` (the What-if stocks): security_id,
    symbol, AMFI category (latest list) and NSE industry (where silver/sector lists the stock)."""
    s = pd.read_parquet(gold / "fragility_score", columns=["security_id", "symbol"])
    s = s.drop_duplicates("security_id")
    add = pd.DataFrame({"security_id": sorted(set(extra) - set(s["security_id"]))})
    if len(add) and (silver / "security_master").exists():
        cols = ["security_id", "symbol", "last_date"]
        m = pd.read_parquet(silver / "security_master", columns=cols)
        m = m.sort_values("last_date").drop_duplicates("security_id", keep="last")
        add = add.merge(m[["security_id", "symbol"]], on="security_id", how="left")
    s = pd.concat([s, add], ignore_index=True).sort_values("symbol", na_position="last")
    if (silver / "amfi_mcap").exists():
        a = pd.read_parquet(silver / "amfi_mcap").dropna(subset=["security_id"])
        a = a.sort_values("period").drop_duplicates("security_id", keep="last")
        s = s.merge(a[["security_id", "category"]], on="security_id", how="left")
        s["category"] = s["category"].str.strip()
    else:
        s["category"] = None
    if (silver / "sector").exists():  # the same industry column as gold/validation_frame
        sec = pd.read_parquet(silver / "sector").dropna(subset=["security_id"])
        sec = sec.drop_duplicates("security_id")[["security_id", "industry"]]
        s = s.merge(sec.rename(columns={"industry": "sector"}), on="security_id", how="left")
    else:
        s["sector"] = None
    s["symbol"] = s["symbol"].fillna(s["security_id"])
    return s.reset_index(drop=True)


def scores(gold: Path, tables: Path, sec: pd.DataFrame) -> dict | None:
    if not (gold / "fragility_score").exists():
        return None
    idx = {sid: i for i, sid in enumerate(sec["security_id"])}
    sc = pd.read_parquet(gold / "fragility_score")
    out = {}
    for split, g in sc.groupby("split_id"):
        piv = g.pivot(index="security_id", columns="method", values="score")
        rk = g.pivot(index="security_id", columns="method", values="rank_pct")
        d = {"ids": [idx[s] for s in piv.index]}
        d |= {m: column(piv[m], 4) for m in SPLIT_METHODS if m in piv}
        d |= {f"rank_{m}": column(rk[m], 3) for m in SPLIT_METHODS if m in rk}
        out[split] = d
    weights = (records(pd.read_csv(tables / "score_weights.csv"), 4)
               if (tables / "score_weights.csv").exists() else [])  # fmt: skip
    return {"splits": out, "weights": weights}


# ------------------------------------------------------------------ validation


# Significant digits per validation-frame column. The page recomputes Spearman rho and deciles
# from these, so rounding must not merge distinct values into ties: amihud_rank (differences of
# percentiles, equal up to float noise) is kept whole, and the scores to 9 digits. With these the
# page reproduces validation_summary.csv (tests/test_dashboard.py).
FRAME_DIGITS = {"score_equal": 9, "score_pca": 9, "score_supervised": 9, "score_adv": 9,
                "amihud": 9, "amihud_rank": 17, "cs": 9, "stressed_cost": 9,
                "log_mcap": 4}  # fmt: skip


def validation(gold: Path, tables: Path, sec: pd.DataFrame) -> dict | None:
    path = tables / "validation_summary.csv"
    if not path.exists():
        return None
    out = {"summary": records(pd.read_csv(path), 4)}
    if (tables / "validation_deciles.csv").exists():
        out["deciles"] = records(pd.read_csv(tables / "validation_deciles.csv"), 4)
    if (gold / "validation_frame").exists():
        idx = {sid: i for i, sid in enumerate(sec["security_id"])}
        f = pd.read_parquet(gold / "validation_frame")
        out["frame"] = {
            split: {"ids": [idx.get(s) for s in g["security_id"]],
                    **{c: column(g[c], d) for c, d in FRAME_DIGITS.items() if c in g}}
            for split, g in f.groupby("split")
        }  # fmt: skip
    return out


# ------------------------------------------------------------------ stress test


def mc_dir(gold: Path) -> Path | None:
    """The Monte Carlo summary with the most paths (P=5000 if built, else P=1000, ...)."""
    runs = sorted((gold / "mc_summary").glob("P=*"), key=lambda p: int(p.name[2:]))
    return runs[-1] if runs else None


def stress(gold: Path, tables: Path, cfg: dict, universe: Path) -> dict | None:
    if not (gold / "scenarios").exists():
        return None
    con = duckdb.connect()
    grid = con.sql(f"""
        SELECT scenario, round(size, 4) AS size, count(*) AS stock_days,
               median(cost) AS cost_median, quantile_cont(cost, 0.9) AS cost_p90,
               min(days_p10) AS days_p10, min(days_p20) AS days_p20
        FROM {_pq(gold / "scenarios")} GROUP BY ALL ORDER BY scenario, size""").df()
    out = {
        "grid": records(grid, 5),
        "y": cfg["impact_y_base"],
        "calibrated": {k: cfg["calibrated"][k] for k in ("k", "s", "sigma_s", "sigma_v")},
    }
    for name, file in (("sensitivity", "stress_event_sensitivity.csv"),
                       ("calibration", "stress_calibration.csv")):  # fmt: skip
        if (tables / file).exists():
            out[name] = records(pd.read_csv(tables / file), 5)
    mc = mc_dir(gold)
    if mc is not None and universe.exists():
        con.register("uni", pd.read_csv(universe)[["security_id", "category"]])
        y = cfg["impact_y_base"]
        q = f"""
            SELECT u.category, m.scenario, round(m.size, 4) AS size, count(*) AS rows,
                   avg(m.cost_mean) AS cost_mean, median(m.cost_p95) AS cost_p95,
                   avg(m.days_mean) AS days_mean
            FROM {_pq(mc)} m JOIN uni u USING (security_id)
            WHERE abs(m.y - {y}) < 1e-9 GROUP BY ALL ORDER BY 1, 2, 3"""
        out["mc"] = records(con.sql(q).df(), 5)
        ratio = con.sql(f"""
            SELECT m.scenario, round(m.size, 4) AS size,
                   median(m.cost_mean / g.cost) AS mc_over_deterministic, count(*) AS rows
            FROM {_pq(mc)} m JOIN {_pq(gold / "scenarios")} g
              ON g.security_id = m.security_id AND g.date = m.month_end
             AND g.scenario = m.scenario AND abs(g.size - m.size) < 1e-6
            WHERE abs(m.y - {y}) < 1e-9 AND g.cost > 0 GROUP BY ALL ORDER BY 1, 2""").df()
        out["mc_ratio"] = records(ratio, 5)
        out["mc_P"] = int(mc.name[2:])
    return out


GRID_FILTER = (
    "eligible AND date BETWEEN DATE '{start}' AND DATE '{end}' "
    "AND cs_20d IS NOT NULL AND sigma_20d IS NOT NULL AND adv_20d > 0"
)


def whatif_frame(gold: Path, cfg: dict) -> tuple[pd.DataFrame, dict] | None:
    """Inputs of the What-if calculator, one row per stock the Phase 9 grid prices.

    The stock-days are those of lf.stress.grid.stock_days (eligible, inside the grid window,
    spread S = cs_20d and sigma0 = sigma_20d present, ADV0 = adv_20d > 0). Per stock: the number
    of such days, the medians of S, sigma0 and ADV0 over them, and their values on the last day
    of the window (missing for a stock not priced that day)."""
    if not (gold / "features_daily").exists():
        return None
    con = duckdb.connect()
    where = GRID_FILTER.format(**cfg["grid"])
    con.execute(f"CREATE TEMP TABLE d AS SELECT security_id, date, cs_20d, sigma_20d, adv_20d "
                f"FROM {_pq(gold / 'features_daily')} WHERE {where}")  # fmt: skip
    n, last = con.execute("SELECT count(*), max(date) FROM d").fetchone()
    if not n:
        return None
    df = con.execute(
        """
        SELECT security_id, count(*) AS days,
               median(cs_20d) AS s_med, median(sigma_20d) AS sigma_med, median(adv_20d) AS adv_med,
               any_value(cs_20d) FILTER (WHERE date = $last) AS s_last,
               any_value(sigma_20d) FILTER (WHERE date = $last) AS sigma_last,
               any_value(adv_20d) FILTER (WHERE date = $last) AS adv_last
        FROM d GROUP BY security_id ORDER BY security_id""",
        {"last": last},
    ).df()
    meta = {"start": str(cfg["grid"]["start"]), "end": str(cfg["grid"]["end"]),
            "last_date": str(last)[:10], "stock_days": int(n)}  # fmt: skip
    return df, meta


def whatif(frame: pd.DataFrame, meta: dict, sec: pd.DataFrame) -> dict:
    """The What-if inputs as compact columns, stocks referred to by their index in `sec`."""
    idx = {sid: i for i, sid in enumerate(sec["security_id"])}
    return {**meta, "ids": [idx[s] for s in frame["security_id"]],
            "days": [int(x) for x in frame["days"]],
            "med": {"S": column(frame["s_med"]), "sigma": column(frame["sigma_med"]),
                    "adv": column(frame["adv_med"], 4)},
            "last": {"S": column(frame["s_last"]), "sigma": column(frame["sigma_last"]),
                     "adv": column(frame["adv_last"], 4)}}  # fmt: skip


# ------------------------------------------------------------------ benchmarks


COUNT_COLUMNS = ("rows", "input_rows", "P", "cores", "shuffle_partitions")


def _counts(t: pd.DataFrame) -> pd.DataFrame:
    """Whole-number configuration columns (rows, P, cores, ...) come back from the medians as
    floats when some configurations lack them; make them integers again, so `records` does not
    round 7,736,155 rows to 5 significant digits (7,736,200)."""
    t = t.copy()
    for c in COUNT_COLUMNS:
        if c in t and t[c].notna().all():
            t[c] = t[c].round().astype("int64")
    return t


def benchmarks(results: Path) -> dict | None:
    if not results.exists():
        return None
    from lf.bench import analyse

    df = analyse.load(results)
    if df.empty:
        return None
    out = {"git": sorted(df["git"].dropna().unique().tolist()),
           "power": sorted(df["power"].dropna().unique().tolist()) if "power" in df else [],
           "failed": len(analyse.failures(results))}  # fmt: skip

    def med(exp, keys, workload=None):
        d = df[df.exp == exp]
        if workload:
            d = d[d.workload == workload]
        return _counts(analyse.medians(d, keys)) if len(d) else None

    e1 = med("E1", ["engine", "rows"], "features")
    if e1 is not None:
        out["e1"] = records(e1, 5)
        startup = pd.to_numeric(df.loc[(df.exp == "E1") & (df.engine == "spark"), "startup_s"],
                                errors="coerce").dropna()  # fmt: skip
        out["spark_startup_s"] = round(float(startup.median()), 2) if len(startup) else None
    mc = med("E1", ["P", "input_rows"], "mc")
    if mc is not None:
        out["mc"] = records(mc.assign(paths_per_s=mc["P"] * mc["input_rows"] * 24
                                      / mc["seconds"]), 5)  # fmt: skip
    e2 = med("E2", ["workload", "cores"])
    if e2 is not None:
        out["e2"] = records(analyse.speedup(e2), 4)
    e3 = med("E3", ["cores", "P"])
    if e3 is not None:
        out["e3"] = records(analyse.weak_efficiency(e3.sort_values("cores")), 4)
    for exp, key in (("E4", "fmt"), ("E6", "cache"), ("E7", "strategy"), ("E8", "aqe")):
        t = med(exp, [key])
        if t is not None:
            out[exp.lower()] = records(t, 4)
    e5 = med("E5", ["layout", "shuffle_partitions"])
    if e5 is not None:
        out["e5"] = records(e5, 4)
    return out


def collect(silver: Path, gold: Path, reports: Path, configs: Path) -> dict:
    """Every dashboard section's data in one JSON-ready dict."""
    tables = reports / "tables"
    events_cfg = load_yaml("stress_events.yaml")
    data = {"overview": overview(silver, gold), "market": market(gold, events_cfg)}
    scen_cfg = load_yaml("scenarios.yaml")
    wi = whatif_frame(gold, scen_cfg)
    if (gold / "fragility_score").exists():
        sec = securities(gold, silver, wi[0]["security_id"] if wi else ())
        text = lambda col: [_clean(c) if isinstance(c, str) else None for c in sec[col]]  # noqa: E731
        data["securities"] = {"id": sec["security_id"].tolist(), "symbol": sec["symbol"].tolist(),
                              "category": text("category"), "sector": text("sector")}  # fmt: skip
        data["scores"] = scores(gold, tables, sec)
        data["validation"] = validation(gold, tables, sec)
        data["whatif"] = whatif(*wi, sec) if wi else None
    data["stress"] = stress(gold, tables, scen_cfg, configs / "mc_universe.csv")
    data["benchmarks"] = benchmarks(reports / "benchmarks" / "results.jsonl")
    json.dumps(data)  # fail here, not in the browser, if anything is not JSON-safe
    return data
