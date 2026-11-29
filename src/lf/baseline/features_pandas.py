"""Daily liquidity features in pandas + NumPy (definitions: lf.features.spec, PLAN Appendix A).

Windows are evaluated exactly: each security's values are laid on its market-day grid (NaN
where it did not trade) and every window is read with sliding_window_view, rather than with
pandas' incremental rolling sums, so this engine can serve as the reference for the parity
tests.
"""

from __future__ import annotations

import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view

from lf.features import spec


def corwin_schultz(h0, l0, h1, l1):
    """Corwin-Schultz spread of a two-day pair (Appendix A); negative estimates become 0."""
    beta = np.log(h0 / l0) ** 2 + np.log(h1 / l1) ** 2
    gamma = np.log(np.maximum(h0, h1) / np.minimum(l0, l1)) ** 2
    alpha = (np.sqrt(2 * beta) - np.sqrt(beta)) / spec.CS_K - np.sqrt(gamma / spec.CS_K)
    s = 2 * (np.exp(alpha) - 1) / (1 + np.exp(alpha))
    return np.where(s < 0, 0.0, s)


def _windows(grid: np.ndarray, w: int) -> np.ndarray:
    """(n, w) view: row i holds grid[i-w+1 .. i], NaN-padded before the first day."""
    return sliding_window_view(np.concatenate([np.full(w - 1, np.nan), grid]), w)


def _window_stats(values: np.ndarray, offsets: np.ndarray, span: int, w: int, minimum: int,
                  stat: str) -> np.ndarray:  # fmt: skip
    grid = np.full(span, np.nan)
    grid[offsets] = values
    win = _windows(grid, w)
    n = np.sum(~np.isnan(win), axis=1)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)  # all-NaN windows
        if stat == "mean":
            out = np.nanmean(win, axis=1)
        elif stat == "cv":
            out = np.nanstd(win, axis=1, ddof=1) / np.nanmean(win, axis=1)
        else:  # count
            out = n.astype(float)
    if stat != "count":
        out = np.where(n >= minimum, out, np.nan)
    return out[offsets]


def compute(
    df: pd.DataFrame, calendar: np.ndarray | None = None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(daily, monthly) features from silver/daily rows (spec.INPUT_COLUMNS). `calendar` is the
    sorted market trading days; by default the dates present in `df`."""
    d = df[spec.INPUT_COLUMNS].sort_values(["security_id", "date"]).reset_index(drop=True)
    cal = np.sort(d["date"].unique()) if calendar is None else np.asarray(calendar)
    d["pos"] = pd.Index(cal).get_indexer(d["date"])
    valid = (d["volume"] > 0) & d["ret"].notna() & (d["traded_value"] > 0)
    d["illiq"] = np.where(valid, d["ret"].abs() / (d["traded_value"] / spec.TV_UNIT), np.nan)

    g = d.groupby("security_id", sort=False)
    consecutive = (d["pos"] - g["pos"].shift()) == 1
    cs = corwin_schultz(g["adj_high"].shift(), g["adj_low"].shift(), d["adj_high"], d["adj_low"])
    d["cs_spread"] = np.where(consecutive, cs, np.nan)
    d["traded"] = np.where(d["volume"] > 0, 1.0, np.nan)

    windows = {  # output: (input, window, minimum valid days, statistic)
        "amihud_20d": ("illiq", spec.WINDOW_20, spec.MIN_20, "mean"),
        "cs_20d": ("cs_spread", spec.WINDOW_20, spec.MIN_20, "mean"),
        "cv_60d": ("traded_value", spec.WINDOW_60, spec.MIN_60, "cv"),
        "delivery_pct_20d": ("delivery_pct", spec.WINDOW_20, spec.MIN_20, "mean"),
        "n_days_20": ("traded", spec.WINDOW_20, 0, "count"),
    }
    values = {src: d[src].to_numpy(dtype=float) for src, *_ in windows.values()}
    all_pos = d["pos"].to_numpy()
    cols = {c: np.full(len(d), np.nan) for c in windows}
    for idx in g.indices.values():
        pos = all_pos[idx]
        off, span = pos - pos[0], pos[-1] - pos[0] + 1
        for out, (src, w, minimum, stat) in windows.items():
            cols[out][idx] = _window_stats(values[src][idx], off, span, w, minimum, stat)
    for c, v in cols.items():
        d[c] = v
    d["n_days_20"] = d["n_days_20"].astype("int64")
    daily = d[spec.DAILY_COLUMNS]

    d["month"] = pd.to_datetime(d["date"]).dt.to_period("M").dt.start_time.dt.date
    m = d.groupby(["security_id", "month"], sort=True)["illiq"].agg(["mean", "count"]).reset_index()
    m["amihud_month"] = m["mean"].where(m["count"] >= spec.MIN_MONTH)
    monthly = m.rename(columns={"count": "n_days"})[spec.MONTHLY_COLUMNS]
    return spec.standardize(daily, monthly)


def run(silver_daily: Path, start, end, securities: list[str] | None = None):
    """Read silver/daily for [start, end] (optionally some securities) and compute. The market
    calendar is taken from all securities in the range."""
    years = list(range(start.year, end.year + 1))
    df = pd.read_parquet(silver_daily, columns=spec.INPUT_COLUMNS, filters=[("year", "in", years)])
    df = df[(df["date"] >= start) & (df["date"] <= end)]
    calendar = np.sort(df["date"].unique())
    if securities is not None:
        df = df[df["security_id"].isin(securities)]
    return compute(df, calendar)
