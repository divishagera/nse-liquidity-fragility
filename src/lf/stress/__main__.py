"""Phase 9 CLI: calibration, Monte Carlo universe, scenario grid, Monte Carlo.

    python -m lf.stress calibrate     # k, s, sigma_s, sigma_v -> configs/scenarios.yaml
    python -m lf.stress universe      # configs/mc_universe.csv (500 stocks, D-002)
    python -m lf.stress grid          # gold/scenarios
    python -m lf.stress mc --P 1000   # gold/mc_summary/P=1000

Timings go to reports/plans/stress_run.json.
"""

from __future__ import annotations

import argparse
import json
import time

import pandas as pd
import yaml
from pyspark.sql import functions as F

from lf.config import load_yaml, paths, repo_root
from lf.spark import get_spark
from lf.stress import calibrate, grid, montecarlo, universe

MARKER = "# --- calibrated (written by python -m lf.stress calibrate; do not edit by hand) ---"


def _record(step: str, info: dict) -> None:
    path = paths()["reports"] / "plans" / "stress_run.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    runs = json.loads(path.read_text()) if path.exists() else {}
    runs[step] = info
    path.write_text(json.dumps(runs, indent=2, default=str) + "\n")
    print(step, json.dumps(info, default=str), flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lf.stress", description=__doc__.split("\n")[0])
    parser.add_argument("command", choices=["calibrate", "universe", "grid", "mc"])
    parser.add_argument("--P", type=int, default=None, help="Monte Carlo paths")
    args = parser.parse_args(argv)

    p = paths()
    gold, silver = p["gold"], p["silver"]
    cfg = load_yaml("scenarios.yaml")
    spark = get_spark("local", app=f"lf-stress-{args.command}")
    feats = spark.read.parquet(str(gold / "features_daily"))
    t0 = time.perf_counter()

    if args.command == "calibrate":
        events = load_yaml("stress_events.yaml")["events"]
        sd = spark.read.parquet(str(silver / "daily")).select(
            "security_id", "date", "ret", "traded_value"
        )
        cal_days = sorted(r.date for r in feats.select("date").distinct().collect())
        table, cal = calibrate.calibrate(sd, feats.select("security_id", "date", "eligible"),
                                         cal_days, events)  # fmt: skip
        table.round(4).to_csv(p["reports"] / "tables" / "stress_calibration.csv", index=False)
        path = repo_root() / "configs" / "scenarios.yaml"
        head = path.read_text().split(MARKER)[0]
        block = {
            "calibrated": {k: (round(v, 4) if isinstance(v, float) else v) for k, v in cal.items()}
        }
        path.write_text(head + MARKER + "\n" + yaml.safe_dump(block, sort_keys=False))
        _record("calibrate", {**block["calibrated"], "seconds": round(time.perf_counter() - t0, 1)})

    elif args.command == "universe":
        u = cfg["montecarlo"]["universe"]
        el = (feats.where(F.col("date").between(u["start"], u["end"]))
              .groupBy("security_id").agg(F.avg(F.col("eligible").cast("double")).alias("share")))  # fmt: skip
        n_days = (
            feats.where(F.col("date").between(u["start"], u["end"]))
            .select("date")
            .distinct()
            .count()
        )
        share = el.toPandas()
        amfi = pd.read_parquet(silver / "amfi_mcap")
        amfi = amfi[(amfi["period"] == u["period"]) & amfi["security_id"].notna()].copy()
        amfi["category"] = amfi["category"].str.strip()
        # share is over the days a stock has rows; rescale to all trading days in the range
        rows = (
            feats.where(F.col("date").between(u["start"], u["end"]))
            .groupBy("security_id")
            .count()
            .toPandas()
        )
        share = share.merge(rows, on="security_id")
        share["share"] = share["share"] * share["count"] / n_days
        cand = share[share["share"] >= u["min_eligible_share"]].merge(
            amfi[["security_id", "category"]].drop_duplicates("security_id"), on="security_id"
        )
        drawn = universe.draw(cand, u["quota"], cfg["montecarlo"]["seed"])
        m = pd.read_parquet(silver / "security_master").sort_values("last_date")
        labels = m.groupby("security_id").tail(1)[["security_id", "symbol", "isin"]]
        drawn = drawn.merge(labels, on="security_id", how="left")
        drawn[["security_id", "symbol", "isin", "category"]].to_csv(
            repo_root() / "configs" / "mc_universe.csv", index=False)  # fmt: skip
        _record("universe", {
            "candidates_by_category": cand["category"].value_counts().to_dict(),
            "drawn_by_category": drawn["category"].value_counts().to_dict(),
            "seconds": round(time.perf_counter() - t0, 1)})  # fmt: skip

    elif args.command == "grid":
        cal = cfg["calibrated"]
        g = grid.build(feats, grid.cells(spark, cfg, cal["k"], cal["s"]), cfg)
        g.write.mode("overwrite").partitionBy("year").parquet(str(gold / "scenarios"))
        n = spark.read.parquet(str(gold / "scenarios")).count()
        _record("grid", {"rows": n, "seconds": round(time.perf_counter() - t0, 1)})

    else:
        P = args.P or cfg["montecarlo"]["P"]
        cal = cfg["calibrated"]
        ids = pd.read_csv(repo_root() / "configs" / "mc_universe.csv")["security_id"].tolist()
        u = cfg["montecarlo"]["universe"]
        f = feats.where(F.col("date").between(u["start"], u["end"]))
        month_ends = f.groupBy(F.trunc("date", "month")).agg(F.max("date").alias("month_end"))
        rows = (
            f.join(month_ends, f["date"] == month_ends["month_end"])
            .where(F.col("security_id").isin(ids) & F.col("cs_20d").isNotNull()
                   & F.col("sigma_20d").isNotNull() & (F.col("adv_20d") > 0))
            .select("security_id", "month_end", F.col("cs_20d").alias("S"),
                    F.col("sigma_20d").alias("sigma0"), F.col("adv_20d").alias("adv0"))
            .repartition(64)
        )  # fmt: skip
        n_rows = rows.count()
        out = rows.mapInPandas(montecarlo.make_mapper(cfg, cal, P), montecarlo.OUT_SCHEMA)
        out.write.mode("overwrite").parquet(str(gold / "mc_summary" / f"P={P}"))
        secs = round(time.perf_counter() - t0, 1)
        _record(f"mc_P{P}", {"input_rows": n_rows, "paths_total": n_rows * 24 * P,
                             "seconds": secs, "master": spark.sparkContext.master})  # fmt: skip
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
