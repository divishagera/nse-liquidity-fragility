"""Engine parity (PLAN Phase 4 acceptance: agreement within 1e-9 relative error).

python -m lf.baseline.parity    # 50 securities x 2019-2020 from silver/daily
"""

from __future__ import annotations

import sys
import time
from datetime import date

import numpy as np
import pandas as pd

from lf.config import paths
from lf.features import spec

RTOL = 1e-9
# Absolute floor for values at round-off level: where a Corwin-Schultz estimate is exactly 0
# (high = low), one engine returns 0.0 and another 2.2e-16. Real spreads are 1e-3 to 1e-2.
ATOL = 1e-12
SAMPLE_START, SAMPLE_END, SAMPLE_SIZE, SEED = date(2019, 1, 1), date(2020, 12, 31), 50, 7


def compare(a: pd.DataFrame, b: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    """Per value column: rows, null mismatches, the largest relative difference
    |a - b| / max(|a|, |b|) among values larger than ATOL, the largest absolute difference, and
    the pairs failing |a - b| <= max(RTOL * max(|a|, |b|), ATOL)."""
    if list(a[keys].itertuples(index=False)) != list(b[keys].itertuples(index=False)):
        raise AssertionError("the engines produced different keys or row order")
    rows = []
    for c in [c for c in a.columns if c not in keys]:
        x, y = a[c].to_numpy(dtype=float), b[c].to_numpy(dtype=float)
        nx, ny = np.isnan(x), np.isnan(y)
        both = ~nx & ~ny
        scale = np.maximum(np.abs(x[both]), np.abs(y[both]))
        diff = np.abs(x[both] - y[both])
        rel = np.divide(diff, scale, out=np.zeros_like(scale), where=scale > ATOL)
        fails = int((diff > np.maximum(RTOL * scale, ATOL)).sum())
        rows.append({"column": c, "rows": len(x), "present": int(both.sum()),
                     "null_mismatch": int((nx != ny).sum()),
                     "max_rel_diff": float(rel.max()) if rel.size else 0.0,
                     "max_abs_diff": float(diff.max()) if diff.size else 0.0,
                     "fails": fails})  # fmt: skip
    return pd.DataFrame(rows)


def sample_securities(silver_daily, start: date, end: date, n: int = SAMPLE_SIZE, seed: int = SEED):
    """n securities drawn with a fixed seed among those trading on >= 90% of days in the range,
    plus whatever the draw hits; deterministic for a given Silver build."""
    years = list(range(start.year, end.year + 1))
    d = pd.read_parquet(
        silver_daily, columns=["security_id", "date"], filters=[("year", "in", years)]
    )
    d = d[(d["date"] >= start) & (d["date"] <= end)]
    days = d.groupby("security_id").size()
    pool = sorted(days[days >= 0.9 * d["date"].nunique()].index)
    rng = np.random.default_rng(seed)
    return sorted(rng.choice(pool, size=min(n, len(pool)), replace=False).tolist())


def main() -> int:
    from lf.baseline import features_duckdb, features_pandas, features_polars

    silver = paths()["silver"] / "daily"
    ids = sample_securities(silver, SAMPLE_START, SAMPLE_END)
    out = {}
    for name, mod in (("pandas", features_pandas), ("polars", features_polars),
                      ("duckdb", features_duckdb)):  # fmt: skip
        t = time.perf_counter()
        out[name] = mod.run(silver, SAMPLE_START, SAMPLE_END, ids)
        print(f"{name}: {time.perf_counter() - t:.2f} s, daily {out[name][0].shape}")
    worst, failures = 0.0, 0
    for other in ("polars", "duckdb"):
        for k, table in enumerate(("daily", "monthly")):
            r = compare(out["pandas"][k], out[other][k], spec.KEYS[table])
            print(f"\npandas vs {other}, {table}:\n{r.to_string(index=False)}")
            failures += int(r["null_mismatch"].sum() + r["fails"].sum())
            worst = max(worst, r["max_rel_diff"].max())
    ok = failures == 0
    print(f"\nworst relative difference {worst:.3g} (limit {RTOL:g}, absolute floor {ATOL:g}); "
          f"failing values {failures}: {'PASS' if ok else 'FAIL'}")  # fmt: skip
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
