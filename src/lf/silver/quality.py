"""Silver QA report: reports/tables/silver_qa.md and silver_extreme_returns.csv.

Reads the written Silver tables (not the build's lineage), so `python -m lf.silver qa` can run
on its own. The PLAN Phase 3 gates: no duplicate keys, and fewer than 0.01% of returns with
|ret| > 0.5 after adjustment (ret is the log return of Appendix A), each one listed.

Sub-rupee prices are counted apart (D-024): the tick is Rs 0.05, so a stock quoted at 0.05 or
0.10 moves +-69% in one tick (VISESHINFO did so 126 times in 2019-2020). Those returns are real,
not adjustment errors, so the gate is evaluated on returns where both closes are at least Rs 1;
the report gives both numbers and lists every row.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from lf.silver.schema import KEEP_SERIES

EXTREME = 0.5  # |log return|
GATE = 1e-4  # fewer than 0.01% of returns
SUB_RUPEE = 1.0  # Rs; below this a one-tick (Rs 0.05) move is 5% or more


def _md(df: pd.DataFrame, max_rows: int | None = None) -> str:
    if df.empty:
        return "None."
    shown = df.head(max_rows) if max_rows else df
    cols = list(shown.columns)
    lines = ["| " + " | ".join(map(str, cols)) + " |", "|" + "---|" * len(cols)]
    for row in shown.itertuples(index=False):
        lines.append("| " + " | ".join("" if pd.isna(v) else str(v) for v in row) + " |")
    if max_rows and len(df) > max_rows:
        lines.append(f"\n({len(df) - max_rows} more rows in the CSV.)")
    return "\n".join(lines)


def extremes(daily, threshold: float = EXTREME):
    """daily with ret_raw (unadjusted log return), and the rows with |ret| > threshold."""
    w = Window.partitionBy("security_id").orderBy("date")
    d = daily.withColumn("prev_close_raw", F.lag("close").over(w)).withColumn(
        "ret_raw", F.log(F.col("close") / F.col("prev_close_raw"))
    )
    cols = ["security_id", "symbol", "symbol_raw", "series", "date", "gap_days", "prev_close_raw",
            "close", "adj_factor", "ret_raw", "ret"]  # fmt: skip
    return d, d.where(F.abs("ret") > threshold).select(*cols).orderBy("date")


def report(spark: SparkSession, silver: Path, out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    info = json.loads((silver / "_build_info.json").read_text())
    daily = spark.read.parquet(str(silver / "daily"))
    spells = pd.read_parquet(silver / "security_master")
    actions = pd.read_parquet(silver / "corporate_actions")
    detected = pd.read_parquet(silver / "ca_detected")

    by_year = (daily.groupBy("year").pivot("series", list(KEEP_SERIES)).count()
               .orderBy("year").toPandas().fillna(0))  # fmt: skip
    for c in KEEP_SERIES:
        by_year[c] = by_year[c].astype(int)
    by_year["rows"] = by_year[list(KEEP_SERIES)].sum(axis=1)
    dup_sid = daily.groupBy("date", "security_id").count().where("count > 1").count()
    dup_isin = (daily.where(F.col("isin").isNotNull()).groupBy("date", "isin", "series").count()
                .where("count > 1").count())  # fmt: skip
    o, h, lo, c = (F.col(x) for x in ("open", "high", "low", "close"))
    eq, has_delivery = F.col("series") == "EQ", F.col("delivery_pct").isNotNull()

    def count(cond):
        return F.sum(cond.cast("int"))

    bad = (
        daily.select(
            count(F.least(o, h, lo, c) <= 0).alias("nonpositive_price"),
            count(h < lo).alias("high_below_low"),
            count((c > h) | (c < lo) | (o > h) | (o < lo)).alias("open_close_outside_range"),
            count(eq & has_delivery).alias("eq_with_delivery"),
            count(eq).alias("eq_rows"),
            count(~eq & has_delivery).alias("be_bz_with_delivery"),
        )
        .first()
        .asDict()
    )

    d, ext = extremes(daily)
    n_ret = d.where(F.col("ret").isNotNull()).count()
    n_raw = d.where(F.abs("ret_raw") > EXTREME).count()
    ext_pd = ext.toPandas()
    ext_pd["sub_rupee"] = ext_pd[["prev_close_raw", "close"]].min(axis=1) < SUB_RUPEE
    ext_pd.to_csv(out_dir / "silver_extreme_returns.csv", index=False)
    n_sub = int(ext_pd["sub_rupee"].sum())
    n_gate = len(ext_pd) - n_sub
    share = n_gate / n_ret if n_ret else 0.0
    share_all = len(ext_pd) / n_ret if n_ret else 0.0
    passed = share < GATE and dup_sid == 0 and dup_isin == 0

    multi_isin = (
        spells[spells["equity"] & spells["isin"].notna()].groupby("security_id")["isin"].nunique()
    )
    sec = spells[spells["equity"]]
    dropped = spells[~spells["equity"]].copy()
    dropped["reason"] = dropped["isin"].map(
        lambda i: "no ISIN" if i is None else "ETF/MF unit (INF)" if i.startswith("INF")
        else f"ISIN type {i[7:9]}" if i.startswith("INE") else f"ISIN prefix {i[:3]}"
    )  # fmt: skip
    series = pd.DataFrame(info["series_counts"]).sort_values("count", ascending=False)
    kept, other = (series[series["series"].isin(KEEP_SERIES) == k] for k in (True, False))
    rest = pd.DataFrame([{"series": f"{max(len(other) - 8, 0)} other series",
                          "count": int(other["count"].iloc[8:].sum())}])  # fmt: skip
    series_table = pd.concat(
        [kept.assign(kept=True), other.head(8).assign(kept=False), rest.assign(kept=False)]
    )

    act = actions.assign(outcome=actions["applied"].map({True: "applied", False: "not applied"}))
    act_table = act.groupby(["kind", "outcome"]).size().rename("records").reset_index()
    reasons = actions[~actions["applied"]].groupby(["kind", "reason"]).size().rename("records")
    det_keys = ["confidence", "official_match", "official_record", "applied"]
    det_table = (
        detected.groupby(det_keys).size().rename("days").reset_index()
        if len(detected)
        else pd.DataFrame()
    )

    md = [
        "# Silver QA (Phase 3)",
        "",
        f"Range {info['start']} to {info['end']}, {info['trading_days']} trading days. "
        "Generated by `python -m lf.silver qa` from `data/silver/`.",
        "",
        f"**Gates: duplicate (date, security_id) keys {dup_sid}; duplicate (date, isin, series) "
        f"keys {dup_isin}; |ret| > {EXTREME} after adjustment with both closes >= Rs 1: "
        f"{n_gate:,} of {n_ret:,} returns ({share:.4%}), gate < {GATE:.2%}: "
        f"{'PASS' if passed else 'FAIL'}.**",
        "",
        f"All prices: {len(ext_pd):,} ({share_all:.4%}), of which {n_sub:,} are sub-rupee tick "
        f"moves (D-024). Before adjustment: {n_raw:,} ({(n_raw / n_ret if n_ret else 0):.4%}).",
        "",
        "## Rows per year and series",
        "",
        _md(by_year[["year", "rows", *KEEP_SERIES]]),
        "",
        "## Price checks",
        "",
        _md(
            pd.DataFrame(
                [
                    {
                        k: bad[k]
                        for k in ("nonpositive_price", "high_below_low", "open_close_outside_range")
                    }
                ]
            )
        ),  # fmt: skip
        "",
        f"Delivery: {bad['eq_with_delivery']:,} of {bad['eq_rows']:,} EQ rows have MTO data "
        f"({(bad['eq_with_delivery'] / bad['eq_rows'] if bad['eq_rows'] else 0):.2%}); BE/BZ rows "
        f"with delivery: {bad['be_bz_with_delivery']} (MTO publishes none for them).",
        "",
        f"## Returns with |ret| > {EXTREME} after adjustment, closes >= Rs 1 ({n_gate})",
        "",
        _md(ext_pd[~ext_pd["sub_rupee"]].drop(columns="sub_rupee").round(4), max_rows=60),
        "",
        f"Sub-rupee rows ({n_sub}) by security: "
        + (
            ", ".join(
                f"{k} ({v})"
                for k, v in ext_pd[ext_pd["sub_rupee"]]["symbol"].value_counts().items()
            )
            or "none"
        )
        + ". All rows are in `silver_extreme_returns.csv`.",
        "",
        "## Securities (D-013)",
        "",
        f"{sec['security_id'].nunique():,} equity securities from {len(sec):,} (symbol, ISIN) "
        f"spells; {int((multi_isin > 1).sum()):,} carry more than one ISIN; "
        f"{int(sec['security_id'].str.startswith('NOISIN:').sum()):,} spells have no ISIN anywhere "
        "in their history (NOISIN).",
        "",
        _md(sec.groupby("link_rule").size().rename("spells").reset_index()),
        "",
        "Dropped spells (not equity shares):",
        "",
        _md(
            dropped.groupby("reason")["rows"]
            .agg(["size", "sum"])
            .rename(columns={"size": "spells", "sum": "rows"})
            .reset_index()
        ),  # fmt: skip
        "",
        "Series in the bhavcopy (only EQ, BE, BZ are kept; D-018):",
        "",
        _md(series_table[["series", "count", "kept"]]),
        "",
        "## Corporate actions (official records, D-019)",
        "",
        _md(act_table),
        "",
        "Reasons for not applying:",
        "",
        _md(reasons.reset_index()),
        "",
        "## Split/bonus detector (D-020)",
        "",
        _md(det_table),
        "",
        _md(
            detected[~detected["official_match"]][
                [
                    "security_id",
                    "symbol_raw",
                    "date",
                    "ratio_label",
                    "deviation",
                    "vol_ratio",
                    "isin_changed",
                    "official_record",
                    "confidence",
                    "applied",
                ]
            ].round(3)
            if len(detected)
            else pd.DataFrame(),
            max_rows=60,
        ),  # fmt: skip
        "",
        "## Notes",
        "",
        "\n".join(f"- {n}" for n in info.get("notes", [])) or "None.",
        "",
    ]
    (out_dir / "silver_qa.md").write_text("\n".join(md))
    return {"duplicates": dup_sid + dup_isin, "extreme": n_gate, "sub_rupee": n_sub,
            "returns": n_ret, "share": share, "passed": passed}  # fmt: skip
