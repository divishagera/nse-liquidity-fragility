"""Benchmark analysis from reports/benchmarks/results.jsonl alone: tables and figures.

python -m lf.bench.analyse
"""

from __future__ import annotations

import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from lf.config import paths  # noqa: E402
from lf.silver.quality import _md as md_table  # noqa: E402

OUT = paths()["reports"] / "benchmarks"
# dataviz reference palette, categorical slots 1-4 (validated; contrast relief = legend + tables)
COLORS = {"spark": "#257de0", "pandas": "#f47230", "polars": "#00b894", "duckdb": "#f2a600"}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"


def load(path=OUT / "results.jsonl") -> pd.DataFrame:
    rows = [json.loads(x) for x in path.read_text().splitlines() if x.strip()]
    flat = []
    for r in rows:
        if r.get("failed"):
            continue
        c = r["config"]
        flat.append({**{k: c.get(k) for k in ("exp", "workload", "engine", "fraction", "rows", "P",
                                               "cores", "fmt", "size_mb", "input_rows")},
                     "warmup": r["warmup"], "seconds": r["seconds"], "git": r["git"],
                     **{f"spark_{k}": v for k, v in (r.get("spark") or {}).items()}})  # fmt: skip
    return pd.DataFrame(flat)


def medians(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    m = df[~df["warmup"]].groupby(keys, dropna=False)
    return m.agg(seconds=("seconds", "median"), runs=("seconds", "size")).reset_index()


def speedup(e2: pd.DataFrame) -> pd.DataFrame:
    """Per workload: speed-up T(1)/T(n) and efficiency speed-up / n from median times."""
    out = []
    for _, g in e2.groupby("workload"):
        t1 = g.loc[g["cores"] == 1, "seconds"].iloc[0]
        out.append(g.assign(speedup=t1 / g["seconds"], efficiency=t1 / g["seconds"] / g["cores"]))
    return pd.concat(out, ignore_index=True)


def _style(ax, title, xlabel, ylabel):
    ax.set_title(title, color=INK, fontsize=10)
    ax.set_xlabel(xlabel, color=INK2, fontsize=8)
    ax.set_ylabel(ylabel, color=INK2, fontsize=8)
    ax.tick_params(colors=INK2, labelsize=8)
    ax.grid(color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)


def main() -> int:
    df = load()
    e1 = medians(df[(df.exp == "E1") & (df.workload == "features")],
                 ["engine", "fraction", "rows"]).sort_values(["engine", "rows"])  # fmt: skip
    mc = medians(df[(df.exp == "E1") & (df.workload == "mc")], ["P", "input_rows"]).sort_values("P")
    e2 = speedup(
        medians(df[df.exp == "E2"], ["workload", "cores"]).sort_values(["workload", "cores"])
    )
    e4 = medians(df[df.exp == "E4"], ["fmt", "size_mb"])
    e4_bytes = df[(df.exp == "E4") & ~df["warmup"]].groupby("fmt")["spark_inputBytes"].median()
    e4["input_mb"] = (e4["fmt"].map(e4_bytes) / 2**20).round(1)

    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    for eng, g in e1.groupby("engine"):
        ax.plot(g["rows"], g["seconds"], marker="o", markersize=5, linewidth=2,
                color=COLORS[eng], label=eng)  # fmt: skip
    ax.set_xscale("log")
    ax.set_yscale("log")
    _style(ax, "E1/E9: daily features, runtime vs data size (median of 3)",
           "input rows (security-day)", "seconds")  # fmt: skip
    ax.legend(frameon=False, fontsize=8)
    piv_e1 = e1.pivot(index="rows", columns="engine", values="seconds")
    if "spark" in piv_e1 and piv_e1.shape[1] > 1:
        best = piv_e1.drop(columns="spark").min(axis=1)
        wins = piv_e1.index[piv_e1["spark"] < best]
        ratio = piv_e1["spark"].iloc[-1] / best.iloc[-1]
        cross = (f"Spark fastest from {int(wins.min()):,} rows" if len(wins)
                 else f"no crossover up to {int(piv_e1.index.max()):,} rows")  # fmt: skip
        note = (
            f"At the largest size Spark takes {ratio:.1f}x the fastest single-node engine;\n{cross}"
        )
        ax.text(0.02, 0.97, note, transform=ax.transAxes, va="top", fontsize=8, color=INK)
    fig.tight_layout()
    fig.savefig(OUT / "e1_runtime_vs_size.png", dpi=150)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(9, 3.6))
    wl_color = {"features": COLORS["spark"], "mc": COLORS["pandas"]}
    wl_label = {"features": "daily features (25%)", "mc": "Monte Carlo (P = 100)"}
    for wl, g in e2.groupby("workload"):
        axes[0].plot(g["cores"], g["speedup"], marker="o", markersize=5, linewidth=2,
                     color=wl_color[wl], label=wl_label[wl])  # fmt: skip
        axes[1].plot(g["cores"], g["efficiency"], marker="o", markersize=5, linewidth=2,
                     color=wl_color[wl], label=wl_label[wl])  # fmt: skip
    cores = sorted(e2["cores"].unique())
    axes[0].plot(cores, cores, linestyle="--", linewidth=1, color=INK2, label="ideal")
    axes[1].axhline(1.0, linestyle="--", linewidth=1, color=INK2)
    _style(axes[0], "E2: speed-up (pinned E-cores)", "cores (local[n])", "T(1) / T(n)")
    _style(axes[1], "E2: parallel efficiency", "cores (local[n])", "speed-up / n")
    for ax in axes:
        ax.set_xticks(cores)
    axes[0].legend(frameon=False, fontsize=8)
    fig.tight_layout()
    fig.savefig(OUT / "e2_speedup.png", dpi=150)
    plt.close(fig)

    piv = e1.pivot(index=["fraction", "rows"], columns="engine", values="seconds").reset_index()
    mc = mc.assign(paths=lambda d: d["P"] * d["input_rows"] * 24)  # 4 scenarios x 6 sizes
    mc["paths_per_s"] = (mc["paths"] / mc["seconds"]).round(0)
    gits = ", ".join(sorted(df["git"].unique()))
    lines = ["# Benchmarks (Phase 11)", "",
             f"From `reports/benchmarks/results.jsonl` (git {gits}); "
             "median of the measured runs (3; E2: 2) after one warm-up, each configuration in a "
             "fresh process. Local mode on one host (D-026, D-031); OS page cache warm.", "",
             "## E1/E9: daily features, seconds by engine and size", "", md_table(piv.round(2)), "",
             "## E1: Monte Carlo (Spark, local[8])", "", md_table(mc.round(2)), "",
             "## E2: strong scaling (taskset 8-15, local[n])", "",
             md_table(e2.round(3)), "",
             "## E4: file format (load, filter 2020, aggregate)", "",
             md_table(e4.round(2)), ""]  # fmt: skip
    (OUT / "summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
