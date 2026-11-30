"""Standardisation and the three weightings (PLAN Phase 8): equal, PCA, supervised."""

from __future__ import annotations

import numpy as np
import pandas as pd

WINSOR = (1.0, 99.0)  # percentiles across stocks, linear interpolation


def winsor_z(df: pd.DataFrame) -> pd.DataFrame:
    """Per column: clip at the 1st and 99th percentiles across rows, then (x - mean) / sd."""
    out = {}
    for c in df.columns:
        x = df[c].to_numpy(dtype=float)
        lo, hi = np.percentile(x, WINSOR)
        w = np.clip(x, lo, hi)
        out[c] = (w - w.mean()) / w.std(ddof=1)
    return pd.DataFrame(out, index=df.index)


def equal(z: pd.DataFrame) -> pd.Series:
    return z.mean(axis=1)


def pca(z: pd.DataFrame, anchor: str = "level") -> tuple[pd.Series, pd.Series, float]:
    """First principal component: (scores, loadings, explained share). The sign is set so the
    scores correlate positively with z[anchor]."""
    vals, vecs = np.linalg.eigh(np.cov(z.to_numpy().T, ddof=1))
    v = vecs[:, -1]
    scores = z.to_numpy() @ v
    if np.corrcoef(scores, z[anchor])[0, 1] < 0:
        v, scores = -v, -scores
    return (
        pd.Series(scores, index=z.index),
        pd.Series(v, index=z.columns),
        float(vals[-1] / vals.sum()),
    )


def supervised(z: pd.DataFrame, y: pd.Series) -> tuple[pd.Series, float, int]:
    """OLS of y on the z-scores with an intercept: (coefficients without the intercept, R^2, n)."""
    X = np.column_stack([np.ones(len(z)), z.to_numpy()])
    beta, *_ = np.linalg.lstsq(X, y.to_numpy(dtype=float), rcond=None)
    resid = y.to_numpy() - X @ beta
    r2 = 1 - (resid @ resid) / ((y - y.mean()) @ (y - y.mean()))
    return pd.Series(beta[1:], index=z.columns), float(r2), len(z)


def apply(z: pd.DataFrame, w: pd.Series) -> pd.Series:
    return pd.Series(z[w.index].to_numpy() @ w.to_numpy(), index=z.index)


def rank_pct(score: pd.Series) -> pd.Series:
    """Percent rank, 1 = highest score = most fragile (ties share the average rank)."""
    return score.rank(pct=True)
