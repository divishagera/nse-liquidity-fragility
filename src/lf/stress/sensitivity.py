"""Per-event scenario sensitivity (D-038): Appendix A's cost and days under each calibration
event's own k and s, next to the calibrated (median-of-events) scenarios.

The calibrated combined scenario is a typical stress (k = 1.13, s = 0.33). This table shows the
range: the same stock-days and position sizes as the deterministic grid, priced with the k and s
measured in each event. The formulas are lf.stress.cost (Appendix A), unchanged.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from lf.stress import cost

QUANTILES = {"cost_median": 0.5, "cost_p90": 0.9}


def event_cost(S, sigma0, size, k: float, s: float, Y: float):
    """Appendix A cost of selling size x ADV0 when sigma = k sigma0 and ADV = (1 - s) ADV0.
    ADV0 cancels: Q / ADV = size / (1 - s)."""
    return cost.cost(S, k * np.asarray(sigma0), 1.0 - s, size, Y)


def scenario_rows(cal: dict, events: pd.DataFrame) -> pd.DataFrame:
    """(scenario, k, s) rows: the four calibrated scenarios, then one row per event."""
    k, s = cal["k"], cal["s"]
    rows = [("normal", 1.0, 0.0), ("vol_shock", k, 0.0), ("volume_shock", 1.0, s),
            ("combined", k, s)]  # fmt: skip
    rows += [(f"event:{e.event}", float(e.k), float(e.s)) for e in events.itertuples()]
    return pd.DataFrame(rows, columns=["scenario", "k", "s"])


def table(days: pd.DataFrame, scen: pd.DataFrame, sizes, participation, Y: float) -> pd.DataFrame:
    """Median and p90 cost over the stock-days (columns S, sigma0) for every scenario x size,
    with days to liquidate at each participation rate (the same for every stock, because Q is
    a share of ADV0) and the median cost relative to the calibrated combined scenario."""
    S, sig = days["S"].to_numpy(float), days["sigma0"].to_numpy(float)
    out = []
    for r in scen.itertuples():
        for q in sizes:
            c = event_cost(S, sig, q, r.k, r.s, Y)
            rec = {"scenario": r.scenario, "k": r.k, "s": r.s, "size": float(q)}
            rec |= {name: float(np.quantile(c, p)) for name, p in QUANTILES.items()}
            for p in participation:
                rec[f"days_p{round(p * 100)}"] = int(cost.days(q, 1.0 - r.s, p))
            out.append(rec)
    t = pd.DataFrame(out)
    base = t[t["scenario"] == "combined"].set_index("size")["cost_median"]
    t["vs_combined"] = t["cost_median"] / t["size"].map(base)
    return t
