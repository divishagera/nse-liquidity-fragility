"""Rank correlation with a bootstrap interval, deciles, top-minus-bottom (PLAN Phase 10)."""

from __future__ import annotations

import numpy as np
import pandas as pd
from scipy import stats

N_BOOT, SEED = 1000, 20261130


def spearman_ci(x, y, n_boot: int = N_BOOT, seed: int = SEED, alpha: float = 0.05) -> dict:
    """Spearman rho, its p-value, and a percentile bootstrap CI (resampling stocks)."""
    x, y = np.asarray(x, dtype=float), np.asarray(y, dtype=float)
    n = len(x)
    res = stats.spearmanr(x, y)
    rng = np.random.default_rng(seed)
    boot = np.empty(n_boot)
    for b in range(n_boot):
        i = rng.integers(0, n, n)
        boot[b] = stats.spearmanr(x[i], y[i]).statistic
    lo, hi = np.nanpercentile(boot, [100 * alpha / 2, 100 * (1 - alpha / 2)])
    return {"estimate": float(res.statistic), "lo": float(lo), "hi": float(hi),
            "p": float(res.pvalue), "n": n}  # fmt: skip


def deciles(score: pd.Series, target: pd.Series, q: int = 10) -> pd.DataFrame:
    """Mean target per score decile; decile q holds the highest scores (most fragile)."""
    d = pd.qcut(score.rank(method="first"), q, labels=range(1, q + 1))
    g = pd.DataFrame({"decile": d.astype(int), "target": target}).groupby("decile")["target"]
    return g.agg(n="size", mean="mean").reset_index()


def top_bottom(score: pd.Series, target: pd.Series, q: int = 10) -> dict:
    """Mean target in the top decile minus the bottom decile, with a Welch t-test."""
    d = pd.qcut(score.rank(method="first"), q, labels=False)
    top, bottom = target[d == q - 1], target[d == 0]
    t = stats.ttest_ind(top, bottom, equal_var=False)
    return {"estimate": float(top.mean() - bottom.mean()), "t": float(t.statistic),
            "p": float(t.pvalue), "n": int(len(top) + len(bottom))}  # fmt: skip
