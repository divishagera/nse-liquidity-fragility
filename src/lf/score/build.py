"""Fragility scores per split: components on the training window, three weightings (D-028).

Everything a split's score uses is dated inside its training window: the components, and the
supervised fit, whose event lies inside the window too (fit_event). A leakage test changes all
data after the window and checks that nothing changes (tests/test_score.py).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

import pandas as pd
from pyspark.sql import DataFrame

from lf.score import components as comp
from lf.score import target, weights

METHODS = ("equal", "pca", "supervised")
FEATURE_COLUMNS = ["security_id", "date", "eligible", "illiq", "cv_60d", "delivery_pct_20d",
                   "cs_spread"]  # fmt: skip
FIT_MIN_LEAD = 250  # the fit event must start >= 250 trading days after the window opens
FIT_GAP = 61  # fit components end 61 trading days before the fit event (before its pre-window)


@dataclass
class SplitResult:
    components: pd.DataFrame  # security_id, raw components, z_* columns
    scores: pd.DataFrame  # security_id, method, score, rank_pct
    weights: pd.DataFrame  # method, component, weight
    info: dict = field(default_factory=dict)


def fit_event(events: dict, calendar: list[date], train: tuple[date, date]) -> str:
    """The latest event that ends inside the training window and starts >= 250 trading days
    after it opens (so the fit has a year of components before it)."""
    days = [d for d in calendar if train[0] <= d <= train[1]]
    earliest = days[FIT_MIN_LEAD] if len(days) > FIT_MIN_LEAD else None
    ok = {k: e for k, e in events.items()
          if earliest and e["start"] >= earliest and e["end"] <= train[1]}  # fmt: skip
    if not ok:
        raise ValueError(f"no event fits inside training window {train}")
    return max(ok, key=lambda k: ok[k]["end"])


def score_split(
    feats: DataFrame,
    deltas: DataFrame,
    calendar: list[date],
    train: tuple[date, date],
    events: dict,
) -> SplitResult:
    cols = comp.COMPONENTS
    c = comp.window_components(feats, deltas, calendar, *train).set_index("security_id")
    z = weights.winsor_z(c[cols])

    fit_id = fit_event(events, calendar, train)
    ev = events[fit_id]
    fit_end = [d for d in calendar if d < ev["start"]][-FIT_GAP]
    cf = comp.window_components(feats, deltas, calendar, train[0], fit_end).set_index("security_id")
    det = target.deterioration(feats, calendar, ev["start"], ev["end"]).toPandas()
    y = det.set_index("security_id")["deterioration"]
    common = cf.index.intersection(y.index)
    zf = weights.winsor_z(cf.loc[common, cols])
    coef, r2, n_fit = weights.supervised(zf, y.loc[common])

    s_pca, load, explained = weights.pca(z)
    raw = {"equal": weights.equal(z), "pca": s_pca, "supervised": weights.apply(z, coef)}
    scores = pd.concat(
        [
            pd.DataFrame(
                {
                    "security_id": z.index,
                    "method": m,
                    "score": s.to_numpy(),
                    "rank_pct": weights.rank_pct(s).to_numpy(),
                }
            )
            for m, s in raw.items()
        ],  # fmt: skip
        ignore_index=True,
    )
    w = pd.concat(
        [
            pd.DataFrame({"method": "equal", "component": cols, "weight": 1 / len(cols)}),
            pd.DataFrame({"method": "pca", "component": cols, "weight": load[cols].to_numpy()}),
            pd.DataFrame(
                {"method": "supervised", "component": cols, "weight": coef[cols].to_numpy()}
            ),  # fmt: skip
        ],
        ignore_index=True,
    )
    components = c.join(z.add_prefix("z_")).reset_index()
    info = {
        "train": [str(train[0]), str(train[1])],
        "stocks": len(c),
        "fit_event": fit_id,
        "fit_window": [str(train[0]), str(fit_end)],
        "fit_n": n_fit,
        "fit_r2": round(r2, 4),
        "pca_explained": round(explained, 4),
        "corr_beta_level": round(float(c["beta"].corr(c["level"], method="spearman")), 3),
        "score_corr": pd.DataFrame(raw).corr(method="spearman").round(3).to_dict(),
    }
    return SplitResult(components, scores, w, info)


def score_all(feats: DataFrame, deltas: DataFrame, calendar: list[date], cfg: dict) -> dict:
    """{split_id: SplitResult} for every split in stress_events.yaml (CLI and benchmark E6)."""
    return {
        split_id: score_split(feats, deltas, calendar, tuple(s["train"]), cfg["events"])
        for split_id, s in cfg["splits"].items()
    }
