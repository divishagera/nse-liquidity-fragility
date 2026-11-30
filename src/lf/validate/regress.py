"""OLS of deterioration on the score with size and sector controls, HC3 errors (Phase 10)."""

from __future__ import annotations

import numpy as np
import pandas as pd
import statsmodels.api as sm

MIN_SECTOR = 10  # sectors with fewer stocks in the sample are pooled into "Other"


def design(df: pd.DataFrame, score: str, size: str = "log_mcap", sector: str = "sector"):
    """X = [const, z(score), size, sector dummies (largest sector is the base)]."""
    z = (df[score] - df[score].mean()) / df[score].std(ddof=1)
    sec = df[sector].fillna("Unclassified")
    counts = sec.value_counts()
    sec = sec.where(sec.map(counts) >= MIN_SECTOR, "Other")
    base = sec.value_counts().index[0]
    dummies = pd.get_dummies(sec, prefix="sec", dtype=float).drop(columns=f"sec_{base}")
    X = pd.concat([z.rename("score"), df[size].rename("size"), dummies], axis=1)
    return sm.add_constant(X, has_constant="add")


def ols_hc3(df: pd.DataFrame, target: str, score: str, size: str = "log_mcap") -> dict:
    """Coefficient of the standardised score (per 1 sd), its HC3 t and p, n and R^2."""
    d = df.dropna(subset=[target, score, size])
    X = design(d, score, size)
    fit = sm.OLS(d[target].to_numpy(dtype=float), X.to_numpy(dtype=float)).fit(cov_type="HC3")
    j = list(X.columns).index("score")
    return {"estimate": float(fit.params[j]), "t": float(fit.tvalues[j]),
            "p": float(fit.pvalues[j]), "n": int(fit.nobs), "r2": float(fit.rsquared),
            "size_coef": float(fit.params[list(X.columns).index("size")])}  # fmt: skip


def zscore(x: pd.Series) -> pd.Series:
    return (x - x.mean()) / x.std(ddof=1) if x.std(ddof=1) > 0 else x * np.nan
