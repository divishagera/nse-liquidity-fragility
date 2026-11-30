"""The Monte Carlo sample: 500 stocks stratified by AMFI category (D-002)."""

from __future__ import annotations

import numpy as np
import pandas as pd

ORDER = ["Large Cap", "Mid Cap", "Small Cap"]


def draw(candidates: pd.DataFrame, quota: dict[str, int], seed: int) -> pd.DataFrame:
    """Draw quota[c] stocks per category with a fixed seed. A category with fewer candidates
    than its quota gives all of them and passes the shortfall to the next category down.
    `candidates` has security_id and category; returns them with `drawn`."""
    rng = np.random.default_rng(seed)
    out, carry = [], 0
    for cat in ORDER:
        pool = sorted(candidates.loc[candidates["category"] == cat, "security_id"])
        want = quota.get(cat, 0) + carry
        take = min(want, len(pool))
        carry = want - take
        picked = rng.choice(pool, size=take, replace=False) if take else []
        out += [{"security_id": s, "category": cat} for s in sorted(picked)]
    return pd.DataFrame(out, columns=["security_id", "category"])
