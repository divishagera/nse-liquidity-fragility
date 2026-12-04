"""Benchmark analysis from reports/benchmarks/results.jsonl alone: tables and figures for
E1-E9 (PLAN Phase 11; D-031, D-039).

python -m lf.bench.analyse [--results path] [--out dir]
"""

from __future__ import annotations

import argparse
import json
import textwrap
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from lf.config import paths  # noqa: E402
from lf.silver.quality import _md as md_table  # noqa: E402

OUT = paths()["reports"] / "benchmarks"
# dataviz reference palette, categorical slots 1-4 (validated; contrast relief = legend + tables)
COLORS = {"spark": "#257de0", "pandas": "#f47230", "polars": "#00b894", "duckdb": "#f2a600"}
SLOTS = ["#257de0", "#f47230", "#00b894", "#f2a600"]
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
CONFIG_KEYS = ["exp", "workload", "engine", "fraction", "rows", "P", "cores", "fmt", "size_mb",
               "input_rows", "mode", "workers", "cores_per_worker", "layout",
               "shuffle_partitions", "cache", "strategy", "aqe"]  # fmt: skip
DRIFT_NOTE = (
    "Configurations run one after another in a fixed order; on this laptop, differences "
    "below about 30% are within thermal drift (D-041)."
)
RUN_KEYS = ["startup_s", "peak_rss_mb", "jvm_peak_rss_mb", "swap_in_mb", "swap_out_mb", "power"]


def load(path: Path = OUT / "results.jsonl") -> pd.DataFrame:
    rows = [json.loads(x) for x in path.read_text().splitlines() if x.strip()]
    flat = []
    for r in rows:
        if r.get("failed"):
            continue
        c = r["config"]
        flat.append({**{k: c.get(k) for k in CONFIG_KEYS},
                     "warmup": r["warmup"], "seconds": r["seconds"], "git": r["git"],
                     **{k: r.get(k) for k in RUN_KEYS},
                     **{f"spark_{k}": v for k, v in (r.get("spark") or {}).items()}})  # fmt: skip
    return pd.DataFrame(flat)


def failures(path: Path = OUT / "results.jsonl") -> list[dict]:
    rows = [json.loads(x) for x in path.read_text().splitlines() if x.strip()]
    return [r["config"] for r in rows if r.get("failed")]


def medians(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    m = df[~df["warmup"]].groupby(keys, dropna=False)
    return m.agg(seconds=("seconds", "median"), runs=("seconds", "size")).reset_index()


def metric(df: pd.DataFrame, keys: list[str], col: str, how: str = "median") -> pd.Series:
    """One measured-run metric per configuration (median, max or sum over the runs); NaN
    where the runs did not record it (results from before D-039)."""
    if col not in df:
        return pd.Series(dtype=float)
    g = df[~df["warmup"]].groupby(keys, dropna=False)[col]
    return g.sum(min_count=1) if how == "sum" else g.agg(how)


def speedup(e2: pd.DataFrame) -> pd.DataFrame:
    """Per workload: speed-up T(1)/T(n) and efficiency speed-up / n from median times."""
    out = []
    for _, g in e2.groupby("workload"):
        t1 = g.loc[g["cores"] == 1, "seconds"].iloc[0]
        out.append(g.assign(speedup=t1 / g["seconds"], efficiency=t1 / g["seconds"] / g["cores"]))
    return pd.concat(out, ignore_index=True)


def weak_efficiency(e3: pd.DataFrame) -> pd.DataFrame:
    """Weak scaling: work grows with the cores, so the ideal time is flat and efficiency is
    T(1) / T(n)."""
    t1 = e3.loc[e3["cores"] == 1, "seconds"].iloc[0]
    return e3.assign(efficiency=t1 / e3["seconds"])


def crossovers(piv: pd.DataFrame, engine: str = "spark") -> dict:
    """For each other engine: the (rows below, rows above) interval where `engine` becomes and
    stays faster, None if it never does, or (None, first) if it is faster from the start."""
    out = {}
    for other in [c for c in piv.columns if c != engine]:
        faster = (piv[engine] < piv[other]).tolist()
        idx = piv.index.tolist()
        if not faster[-1]:
            out[other] = None
            continue
        k = len(faster) - 1
        while k > 0 and faster[k - 1]:
            k -= 1
        out[other] = (int(idx[k - 1]) if k > 0 else None, int(idx[k]))
    return out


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


def _int_cols(df: pd.DataFrame, cols) -> pd.DataFrame:
    df = df.copy()
    for c in cols:
        if c in df:
            df[c] = df[c].map(lambda v: "" if pd.isna(v) else f"{int(v):,}")
    return df


def fig_e1(e1: pd.DataFrame, cross: dict, out: Path) -> None:
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    for eng, g in e1.groupby("engine"):
        ax.plot(g["rows"], g["seconds"], marker="o", markersize=5, linewidth=2,
                color=COLORS[eng], label=eng)  # fmt: skip
    ax.set_xscale("log")
    ax.set_yscale("log")
    _style(ax, "E1/E9: daily features, runtime vs data size (median of 3)",
           "input rows (security-days)", "seconds")  # fmt: skip
    ax.legend(frameon=False, fontsize=8, loc="lower right")
    notes = []
    for other, iv in cross.items():
        if iv is None:
            notes.append(f"Spark slower than {other} at every size")
        elif iv[0] is None:
            notes.append(f"Spark faster than {other} at every size")
        else:
            notes.append(f"Spark overtakes {other} between {iv[0]:,} and {iv[1]:,} rows")
            ax.axvspan(iv[0], iv[1], color=COLORS[other], alpha=0.08, linewidth=0)
    ax.text(0.02, 0.97, "\n".join(notes), transform=ax.transAxes, va="top", fontsize=8,
            color=INK)  # fmt: skip
    fig.tight_layout()
    fig.savefig(out / "e1_runtime_vs_size.png", dpi=150)
    plt.close(fig)


def fig_e2(e2: pd.DataFrame, out: Path) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.6))
    labels = {"features": "daily features (25%)", "intraday": "intraday aggregation",
              "mc": "Monte Carlo (P = 100)"}  # fmt: skip
    for k, (wl, g) in enumerate(e2.groupby("workload")):
        for ax, col in zip(axes, ("speedup", "efficiency"), strict=True):
            ax.plot(g["cores"], g[col], marker="o", markersize=5, linewidth=2, color=SLOTS[k],
                    label=labels.get(wl, wl))  # fmt: skip
    cores = sorted(e2["cores"].unique())
    axes[0].plot(cores, cores, linestyle="--", linewidth=1, color=INK2, label="ideal")
    axes[1].axhline(1.0, linestyle="--", linewidth=1, color=INK2)
    _style(axes[0], "E2: speed-up", "total cores (workers x cores per worker)", "T(1) / T(n)")
    _style(axes[1], "E2: parallel efficiency", "total cores", "speed-up / n")
    for ax in axes:
        ax.set_xticks(cores)
    axes[0].legend(frameon=False, fontsize=8)
    fig.tight_layout()
    fig.savefig(out / "e2_speedup.png", dpi=150)
    plt.close(fig)


def fig_e3(e3: pd.DataFrame, out: Path) -> None:
    """Seconds against cores: with the work growing in step with the cores, ideal weak scaling
    keeps the 1-core time (dashed). Points below it mean efficiency above 1."""
    e3 = e3.sort_values("cores")
    fig, ax = plt.subplots(figsize=(5.2, 3.6))
    ax.plot(e3["cores"], e3["seconds"], marker="o", markersize=5, linewidth=2,
            color=SLOTS[0], label="Monte Carlo, P = 100 x cores")  # fmt: skip
    t1 = e3.loc[e3["cores"] == 1, "seconds"].iloc[0]
    ax.axhline(t1, linestyle="--", linewidth=1, color=INK2, label="ideal: the 1-core time")
    last = len(e3) - 1
    for i, (c, s, P) in enumerate(zip(e3["cores"], e3["seconds"], e3["P"], strict=True)):
        ha, dx, dy = (("left", 6, 5) if i == 0 else ("right", -2, -15) if i == last
                      else ("center", 0, -15))  # fmt: skip
        ax.annotate(f"P = {int(P):,}", (c, s), textcoords="offset points", xytext=(dx, dy),
                    ha=ha, fontsize=7, color=INK2)  # fmt: skip
    _style(ax, "E3: weak scaling", "total cores (work grows with them)", "seconds (median of 3)")
    ax.set_xticks(sorted(e3["cores"].unique()))
    ax.set_ylim(0, t1 * 1.25)
    ax.legend(frameon=False, fontsize=8, loc="lower left")
    fig.tight_layout()
    fig.savefig(out / "e3_weak_scaling.png", dpi=150)
    plt.close(fig)


def fig_e5(e5: pd.DataFrame, out: Path) -> None:
    fig, ax = plt.subplots(figsize=(6.4, 3.8))
    labels = {"none": "single file", "year": "partitioned by year",
              "year_bucket": "by year + 16 security buckets"}  # fmt: skip
    for k, (layout, g) in enumerate(e5.groupby("layout")):
        g = g.sort_values("shuffle_partitions")
        ax.plot(g["shuffle_partitions"], g["seconds"], marker="o", markersize=5, linewidth=2,
                color=SLOTS[k], label=labels.get(layout, layout))  # fmt: skip
    ax.set_xscale("log")
    ax.set_xticks(sorted(e5["shuffle_partitions"].unique()))
    ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
    ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())
    ax.set_ylim(0, e5["seconds"].max() * 1.15)
    _style(ax, "E5: daily features by shuffle partitions and storage layout",
           "spark.sql.shuffle.partitions", "seconds (median of 3)")  # fmt: skip
    ax.legend(frameon=False, fontsize=8, loc="lower right")
    fig.text(0.01, 0.01, textwrap.fill(DRIFT_NOTE, 105), fontsize=7, color=INK2)
    fig.tight_layout(rect=(0, 0.07, 1, 1))
    fig.savefig(out / "e5_partitioning.png", dpi=150)
    plt.close(fig)


def analyse(df: pd.DataFrame, out: Path, failed: list[dict] | None = None) -> str:
    """Write every table and figure the results support; return summary.md's text."""
    sections = []
    e1_df = df[(df.exp == "E1") & (df.workload == "features")]
    if len(e1_df):
        keys = ["engine", "fraction", "rows"]
        e1 = medians(e1_df, keys).sort_values(["engine", "rows"])
        # Spark: Python driver + driver JVM (which runs the executors in local mode); the sum
        # of the two peaks is an upper bound on their joint peak. NaN where not recorded.
        py = pd.to_numeric(e1_df["peak_rss_mb"], errors="coerce")
        jvm = pd.to_numeric(e1_df["jvm_peak_rss_mb"], errors="coerce")
        e1_df = e1_df.assign(mem_mb=py.where(e1_df.engine != "spark", py + jvm))
        rss = metric(e1_df, keys, "mem_mb", "max").rename("peak_rss_mb")
        swap = (
            metric(e1_df, keys, "swap_in_mb", "sum") + metric(e1_df, keys, "swap_out_mb", "sum")
        ).rename("swap_mb")
        e1 = e1.join(rss, on=keys).join(swap, on=keys)
        piv_e1 = e1.pivot(index="rows", columns="engine", values="seconds")
        cross = crossovers(piv_e1) if "spark" in piv_e1 and piv_e1.shape[1] > 1 else {}
        fig_e1(e1, cross, out)
        piv = e1.pivot(index=["fraction", "rows"], columns="engine", values="seconds")
        mem = e1.pivot(index=["fraction", "rows"], columns="engine", values="peak_rss_mb")
        sw = e1.pivot(index=["fraction", "rows"], columns="engine", values="swap_mb")
        startup = pd.to_numeric(e1_df.loc[e1_df.engine == "spark", "startup_s"]).dropna()
        startup = startup.median() if len(startup) else None
        lines = ["## E1/E9: daily features, seconds by engine and size", "",
                 md_table(_int_cols(piv.round(2).reset_index(), ["rows"])), ""]  # fmt: skip
        for other, iv in cross.items():
            if iv is None:
                lines.append(f"- Spark is slower than {other} at every size.")
            elif iv[0] is None:
                lines.append(f"- Spark is faster than {other} at every size.")
            else:
                lines.append(f"- Spark overtakes {other} between {iv[0]:,} and {iv[1]:,} rows.")
        if startup is not None:
            lines.append(f"- Spark session start-up (JVM, executors, first job), excluded from "
                         f"the times above: median {startup:.1f} s per process.")  # fmt: skip
        lines.append("")
        if mem.notna().any().any():
            lines += ["Peak resident memory, MB: the worker process for pandas, Polars and "
                      "DuckDB; for Spark the Python driver plus the driver JVM, which runs the "
                      "executors in local mode (sum of the two peaks, an upper bound):", "",
                      md_table(_int_cols(mem.round(0).reset_index(), ["rows"])), ""]  # fmt: skip
        if sw.notna().any().any():
            lines += ["Swap traffic, summed over the measured runs (in + out, MB, "
                      "system-wide):", "",
                      md_table(_int_cols(sw.round(1).reset_index(), ["rows"])), ""]  # fmt: skip
        sections += lines

    mc_df = df[(df.exp == "E1") & (df.workload == "mc")]
    if len(mc_df):
        mc = medians(mc_df, ["P", "input_rows"]).sort_values("P")
        mc = mc.assign(paths=lambda d: d["P"] * d["input_rows"] * 24)  # 4 scenarios x 6 sizes
        mc["paths_per_s"] = (mc["paths"] / mc["seconds"]).round(0)
        sections += ["## E1: Monte Carlo (Spark, local[8])", "",
                     md_table(_int_cols(mc.round(2), ["P", "input_rows", "paths",
                                                      "paths_per_s"])), ""]  # fmt: skip

    e2_df = df[df.exp == "E2"]
    if len(e2_df):
        local = e2_df["mode"].isna().all()
        keys = ["workload", "cores"] if local else ["workload", "workers", "cores_per_worker",
                                                    "cores"]  # fmt: skip
        e2 = speedup(medians(e2_df, keys).sort_values(["workload", "cores"]))
        fig_e2(e2, out)
        where = ("local[n], pinned E-cores" if local else
                 "standalone cluster, workers x cores per worker, 4 GB in total")  # fmt: skip
        table = md_table(_int_cols(e2.round(3), ["workers", "cores_per_worker"]))
        sections += [f"## E2: strong scaling ({where})", "", table, ""]

    e3_df = df[df.exp == "E3"]
    if len(e3_df):
        e3 = weak_efficiency(medians(e3_df, ["workers", "cores_per_worker", "cores", "P"])
                             .sort_values("cores"))  # fmt: skip
        fig_e3(e3, out)
        sections += ["## E3: weak scaling (Monte Carlo, P = 100 per core, cluster)", "",
                     md_table(_int_cols(e3.round(3), ["workers", "cores_per_worker", "P"])), "",
                     "Efficiency is T(1) / T(n). Above 1 means the part of the job that does "
                     "not grow with P (reading and filtering the inputs) is spread over the "
                     "cores too, so it shrinks while the per-core path work stays the same.",
                     ""]  # fmt: skip

    e4_df = df[df.exp == "E4"]
    if len(e4_df):
        e4 = medians(e4_df, ["fmt", "size_mb"])
        e4["input_mb"] = (e4["fmt"].map(metric(e4_df, ["fmt"], "spark_inputBytes")) / 2**20
                          ).round(1)  # fmt: skip
        sections += ["## E4: file format (load, filter 2020, aggregate)", "",
                     md_table(e4.round(2)), ""]  # fmt: skip

    e5_df = df[df.exp == "E5"]
    if len(e5_df):
        e5 = medians(e5_df, ["layout", "shuffle_partitions"])
        fig_e5(e5, out)
        piv = e5.pivot(index="shuffle_partitions", columns="layout", values="seconds")
        shuffle = (metric(e5_df, ["layout"], "spark_shuffleWriteBytes") / 2**20).round(0)
        stages = metric(e5_df, ["layout"], "spark_stages")
        lay = pd.DataFrame({"shuffle_write_mb": shuffle, "stages": stages}).reset_index()
        sections += ["## E5: shuffle partitions x storage layout (daily features, seconds)", "",
                     md_table(_int_cols(piv.round(2).reset_index(), ["shuffle_partitions"])), "",
                     DRIFT_NOTE, "",
                     "Median shuffle write and stage count per layout (all partition settings):",
                     "", md_table(lay), ""]  # fmt: skip

    for exp, key, title in (
        ("E6", "cache", "E6: caching (Phase 8 scoring of all four splits)"),
        ("E7", "strategy", "E7: join strategy (Phase 9 scenario grid)"),
        ("E8", "aqe", "E8: adaptive query execution (intraday aggregation)"),
    ):
        d = df[df.exp == exp]
        if len(d):
            t = medians(d, [key])
            t["shuffle_write_mb"] = (t[key].map(metric(d, [key], "spark_shuffleWriteBytes"))
                                     / 2**20).round(1)  # fmt: skip
            t["vs_first"] = (t["seconds"] / t["seconds"].iloc[0]).round(3)
            sections += [f"## {title}", "", md_table(t.round(2)), ""]

    gits = ", ".join(sorted(df["git"].dropna().unique()))
    power = ", ".join(sorted(df["power"].dropna().unique())) if "power" in df else ""
    head = ["# Benchmarks (Phase 11)", "",
            f"From `reports/benchmarks/results.jsonl` (git {gits}); median of the measured runs "
            "after one warm-up, each configuration in a fresh process. One host; OS page cache "
            f"warm (dropping it needs root). Power during the runs: {power or 'not recorded'}.",
            ""]  # fmt: skip
    if failed:
        head += [f"**{len(failed)} configuration(s) failed** and are left out: "
                 + "; ".join(json.dumps({k: c.get(k) for k in CONFIG_KEYS if c.get(k)
                                         is not None}) for c in failed), ""]  # fmt: skip
    return "\n".join(head + sections) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m lf.bench.analyse")
    parser.add_argument("--results", type=Path, default=OUT / "results.jsonl")
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    text = analyse(load(args.results), args.out, failures(args.results))
    (args.out / "summary.md").write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
