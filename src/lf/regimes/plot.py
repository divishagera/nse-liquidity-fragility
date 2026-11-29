"""reports/figures/regimes.png: NIFTY 50 with the named stress events, drawdown and VIX.

Three panels on one time axis (no dual y-axis): NIFTY 50 close on a log scale with the event
windows shaded and labelled, the drawdown from the running peak with the 10% line and the
breach days, and India VIX against its trailing 80th percentile. One hue marks the events and
each band carries its name, so identity never relies on colour.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib
import matplotlib.ticker

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

INK, MUTED, GRID = "#0b0b0b", "#52514e", "#e4e3df"
SERIES, EVENT, STRESS = "#2a78d6", "#2a78d6", "#8d8c86"  # categorical slot 1; neutral gray


def plot_regimes(regimes: pd.DataFrame, events: dict, threshold: float, out: Path) -> Path:
    r = regimes.assign(date=pd.to_datetime(regimes["date"]))
    fig, (ax1, ax2, ax3) = plt.subplots(
        3, 1, figsize=(12, 8), sharex=True, height_ratios=[3, 1.4, 1.4], layout="constrained"
    )
    for ax in (ax1, ax2, ax3):
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        for side in ("left", "bottom"):
            ax.spines[side].set_color(MUTED)
        ax.tick_params(colors=MUTED, labelsize=9)

    for k, ev in enumerate(sorted(events.values(), key=lambda e: str(e["start"]))):
        a, b = pd.Timestamp(ev["start"]), pd.Timestamp(ev["end"]) + pd.Timedelta(days=1)
        for ax in (ax1, ax2, ax3):
            ax.axvspan(a, b, color=EVENT, alpha=0.22, linewidth=0)
        ax1.annotate(
            ev.get("label", ev["name"]),
            (a + (b - a) / 2, 1.0 + 0.045 * (k % 2)),
            xycoords=("data", "axes fraction"),
            ha="center",
            va="bottom",
            fontsize=8,
            color=INK,
            annotation_clip=False,
        )

    ax1.plot(r["date"], r["nifty_close"], color=SERIES, linewidth=1.4)
    ax1.set_yscale("log")
    ticks = [
        t for t in (2000, 3000, 5000, 10000, 20000, 30000) if t <= r["nifty_close"].max() * 1.2
    ]
    ax1.set_yticks(ticks, [f"{t:,}" for t in ticks])
    ax1.yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
    ax1.set_ylabel("NIFTY 50 (log)", color=MUTED, fontsize=9)

    ax2.fill_between(r["date"], r["nifty_drawdown"] * 100, 0, color=STRESS, alpha=0.35, linewidth=0)
    ax2.plot(r["date"], r["nifty_drawdown"] * 100, color=STRESS, linewidth=0.8)
    ax2.axhline(-threshold * 100, color=INK, linewidth=0.9, linestyle=(0, (4, 3)))
    ax2.annotate(
        f"{threshold:.0%} below the running peak",
        (r["date"].iloc[0], -threshold * 100),
        xytext=(2, -3),
        textcoords="offset points",
        va="top",
        fontsize=8,
        color=INK,
        bbox={"facecolor": "white", "edgecolor": "none", "pad": 1},
    )
    ax2.set_ylabel("Drawdown (%)", color=MUTED, fontsize=9)

    ax3.plot(r["date"], r["vix_close"], color=SERIES, linewidth=0.9)
    ax3.plot(r["date"], r["vix_p80"], color=INK, linewidth=0.9, linestyle=(0, (4, 3)))
    last = r.dropna(subset=["vix_p80"]).iloc[-1]
    ax3.annotate("VIX", (last["date"], last["vix_close"]), xytext=(4, 10),
                 textcoords="offset points", fontsize=8, color=INK)  # fmt: skip
    ax3.annotate("trailing 80th pct", (last["date"], last["vix_p80"]), xytext=(4, -12),
                 textcoords="offset points", fontsize=8, color=INK)  # fmt: skip
    ax3.set_ylabel("India VIX", color=MUTED, fontsize=9)
    ax3.xaxis.set_major_locator(mdates.YearLocator(2))
    ax3.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))

    fig.suptitle("Stress regimes: NIFTY 50 drawdowns, India VIX and the named events",
                 x=0.01, ha="left", fontsize=12, color=INK)  # fmt: skip
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=150)
    plt.close(fig)
    return out
