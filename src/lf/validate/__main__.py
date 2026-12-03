"""Phase 10 CLI: out-of-sample validation for every split.

    python -m lf.validate run

Writes reports/tables/validation_summary.{csv,md}, validation_deciles.csv and
reports/figures/validation_deciles.png, validation_scatter.png.
"""

from __future__ import annotations

import argparse

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lf.config import load_yaml, paths  # noqa: E402
from lf.silver.build import write_table  # noqa: E402
from lf.silver.quality import _md as md_table  # noqa: E402
from lf.spark import get_spark  # noqa: E402
from lf.validate import oos, regress, stats  # noqa: E402

MAIN = ["equal", "pca", "supervised", "adv"]
ROBUST = ["equal_no_beta", "equal_beta500"]
# dataviz reference palette, categorical slots 1-2 (validated; contrast relief = legend + tables)
BLUE, ORANGE, INK, INK2, GRID = "#257de0", "#f47230", "#191919", "#666666", "#e6e6e6"


def run_split(df: pd.DataFrame, split_id: str) -> tuple[list[dict], pd.DataFrame]:
    rows, dec = [], []
    for s in MAIN + ROBUST:
        col = f"score_{s}"
        d = df.dropna(subset=[col, "amihud"])
        rows.append({"split": split_id, "score": s, "test": "spearman_amihud",
                     **stats.spearman_ci(d[col], d["amihud"])})  # fmt: skip
        if s in ROBUST:
            continue
        r = df.dropna(subset=[col, "amihud_rank"])
        rows.append({"split": split_id, "score": s, "test": "spearman_amihud_rank",
                     **stats.spearman_ci(r[col], r["amihud_rank"])})  # fmt: skip
        rows.append({"split": split_id, "score": s, "test": "top_minus_bottom_decile",
                     **stats.top_bottom(d[col], d["amihud"])})  # fmt: skip
        dec.append(stats.deciles(d[col], d["amihud"]).assign(split=split_id, score=s))
        for tag, sub in (("ols_hc3", df), ("ols_hc3_classified", df[df["sector"].notna()])):
            rows.append({"split": split_id, "score": s, "test": tag,
                         **regress.ols_hc3(sub, "amihud", col)})  # fmt: skip
        for tgt, test in (("stressed_cost", "spearman_stressed_cost"), ("cs", "spearman_cs")):
            e = df.dropna(subset=[col, tgt])
            rows.append({"split": split_id, "score": s, "test": test,
                         **stats.spearman_ci(e[col], e[tgt], n_boot=200)})  # fmt: skip
    c = df.dropna(subset=["score_adv", "log_mcap"])
    rows.append({"split": split_id, "score": "adv", "test": "collinearity_adv_mcap",
                 **stats.spearman_ci(c["score_adv"], c["log_mcap"], n_boot=200)})  # fmt: skip
    rows.append({"split": split_id, "score": "-", "test": "size_fallback_traded_value",
                 "estimate": float((df["size_source"] == "traded_value").sum()),
                 "n": int(df["size_source"].notna().sum())})  # fmt: skip
    return rows, pd.concat(dec, ignore_index=True)


def figures(decs: pd.DataFrame, frames: dict, titles: dict, out) -> None:
    splits = list(frames)
    fig, axes = plt.subplots(1, len(splits), figsize=(4 * len(splits), 3.4), sharex=True)
    width = 0.4
    for ax, sp in zip(axes, splits, strict=True):
        for k, (s, color, label) in enumerate((("equal", BLUE, "Fragility score (equal)"),
                                               ("adv", ORANGE, "ADV-only baseline"))):  # fmt: skip
            d = decs[(decs.split == sp) & (decs.score == s)]
            ax.bar(d["decile"] + (k - 0.5) * width, d["mean"], width=width * 0.9, color=color,
                   label=label, edgecolor="white", linewidth=1)  # fmt: skip
        _style(ax, titles[sp], "score decile (10 = most fragile)", "mean Δ log Amihud")
        ax.axhline(0, color=INK2, linewidth=0.8)
        ax.set_xticks(range(1, 11))
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, fontsize=9, loc="upper center", ncol=2,
               bbox_to_anchor=(0.5, 0.92))  # fmt: skip
    fig.suptitle("Liquidity deterioration in the test event, by pre-event decile", color=INK)
    fig.tight_layout(rect=(0, 0, 1, 0.86))
    fig.savefig(out / "validation_deciles.png", dpi=150)
    plt.close(fig)

    fig, axes = plt.subplots(1, len(splits), figsize=(4 * len(splits), 3.4))
    for ax, sp in zip(axes, splits, strict=True):
        d = frames[sp].dropna(subset=["score_equal", "amihud"])
        ax.scatter(d["score_equal"], d["amihud"], s=10, color=BLUE, alpha=0.35, linewidths=0)
        rho = stats.spearman_ci(d["score_equal"], d["amihud"], n_boot=1)["estimate"]
        ax.axhline(0, color=INK2, linewidth=0.8)
        ax.text(0.02, 0.96, f"Spearman ρ = {rho:.3f}, n = {len(d)}", transform=ax.transAxes,
                va="top", fontsize=8, color=INK)  # fmt: skip
        _style(ax, titles[sp], "pre-event fragility score (equal)", "Δ log Amihud in the event")
    fig.suptitle("Pre-event score vs realised deterioration", color=INK)
    fig.tight_layout()
    fig.savefig(out / "validation_scatter.png", dpi=150)
    plt.close(fig)


def _style(ax, title, xlabel, ylabel):
    ax.set_title(title, color=INK, fontsize=10)
    ax.set_xlabel(xlabel, color=INK2, fontsize=8)
    ax.set_ylabel(ylabel, color=INK2, fontsize=8)
    ax.tick_params(colors=INK2, labelsize=8)
    ax.grid(axis="y", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lf.validate", description=__doc__.split("\n")[0]
    )
    parser.add_argument("command", choices=["run"])
    parser.parse_args(argv)
    p = paths()
    gold, silver, rep = p["gold"], p["silver"], p["reports"]
    cfg = load_yaml("stress_events.yaml")
    spark = get_spark("local", app="lf-validate")
    feats = spark.read.parquet(str(gold / "features_daily")).select(
        "security_id", "date", "illiq", "cs_spread", "adv_20d"
    )
    feats.cache()
    calendar = sorted(r.date for r in feats.select("date").distinct().collect())
    beta = spark.read.parquet(str(gold / "liquidity_beta"))
    scen = spark.read.parquet(str(gold / "scenarios")).where(F.col("scenario") == oos.COST_SCENARIO)
    scores = pd.read_parquet(gold / "fragility_score")
    comps = pd.read_parquet(gold / "fragility_components")
    amfi, sector = pd.read_parquet(silver / "amfi_mcap"), pd.read_parquet(silver / "sector")

    rows, decs, frames = [], [], {}
    for sp, s in cfg["splits"].items():
        ev = cfg["events"][s["test"]]
        df = oos.split_frame(feats, calendar, scores, comps, beta, scen, amfi, sector, sp,
                             tuple(s["train"]), ev)  # fmt: skip
        frames[sp] = df
        r, d = run_split(df, sp)
        rows += [{**x, "test_event": s["test"]} for x in r]
        decs.append(d)
        print(sp, s["test"], "stocks", len(df), flush=True)

    tables, figs = rep / "tables", rep / "figures"
    figs.mkdir(parents=True, exist_ok=True)
    res = pd.DataFrame(rows)
    frame = pd.concat([f.reset_index().assign(split=sp) for sp, f in frames.items()],
                      ignore_index=True)  # fmt: skip
    write_table(frame, gold / "validation_frame")  # per-stock rows for the dashboard (D-037)
    res.to_csv(tables / "validation_summary.csv", index=False)
    dec = pd.concat(decs, ignore_index=True)
    dec.to_csv(tables / "validation_deciles.csv", index=False)
    titles = {sp: f"{sp} · {cfg['events'][s['test']]['label']}" for sp, s in cfg["splits"].items()}
    figures(dec, frames, titles, figs)
    (tables / "validation_summary.md").write_text(summary_md(res))
    return 0


def summary_md(res: pd.DataFrame) -> str:
    out = ["# Validation (Phase 10)", "",
           "Generated by `python -m lf.validate run` (D-030). Target: change in log mean Amihud "
           "from the 60 trading days before each test event to the event window. Scores use "
           "training-window data only.", ""]  # fmt: skip
    r = res.copy()
    for c in ("estimate", "lo", "hi", "t", "p", "r2"):
        if c in r:
            r[c] = r[c].map(lambda v: "" if pd.isna(v) else f"{v:.3g}")
    for test in r["test"].unique():
        cols = ["split", "test_event", "score", "estimate", "lo", "hi", "t", "p", "n", "r2"]
        sub = r[r["test"] == test][[c for c in cols if c in r]].dropna(axis=1, how="all")
        out += [f"## {test}", "", md_table(sub), ""]
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    raise SystemExit(main())
