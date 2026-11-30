"""Monte Carlo liquidation (PLAN Appendix A) as a pandas function API over Spark rows.

One input row = (security, month-end) with S, sigma0, ADV0. Its generator is seeded from
(security_id, month, base seed), so path p is the p-th draw of that stream and the result does
not depend on how Spark partitions the rows. The same daily draws serve every scenario and
size (common random numbers). Only summaries leave the function.
"""

from __future__ import annotations

import zlib
from collections.abc import Iterator

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lf.stress.cost import scenario_params

QUANTILES = (0.5, 0.95, 0.99)
OUT_SCHEMA = (
    "security_id string, month_end date, scenario string, size double, y double, "
    "cost_mean double, cost_median double, cost_p95 double, cost_p99 double, "
    "days_mean double, days_median double, days_p95 double, days_p99 double, unfinished double"
)


def seed_for(security_id: str, month_end, base: int) -> np.random.SeedSequence:
    month = month_end.year * 12 + month_end.month
    return np.random.SeedSequence([zlib.crc32(security_id.encode()), month, base])


def simulate(S, sigma0, adv0, sizes, params, sigma_s, sigma_v, p, P, ys, seed, cap=250):
    """Paths for every (scenario, size). Returns dict: cost[y] (n_scen, n_size, P) as a
    fraction of Q, days (same shape), unfinished (bool, same shape)."""
    rng = np.random.default_rng(seed)
    k = np.array([a for a, _ in params])[:, None, None]
    s = np.array([b for _, b in params])[:, None, None]
    Q = np.asarray(sizes, dtype=float)[None, :, None] * adv0
    shape = (len(params), len(sizes), P)
    rem = np.broadcast_to(Q, shape).copy()
    spread = np.zeros(shape)
    impact = np.zeros(shape)
    days = np.zeros(shape, dtype=np.int32)
    mu_v = np.log(1 - s) - 0.5 * sigma_v**2
    mu_s = np.log(k) - 0.5 * sigma_s**2
    for _ in range(cap):
        active = rem > 0
        if not active.any():
            break
        zv, zs = rng.standard_normal((2, P))
        V = np.exp(mu_v + sigma_v * zv) * adv0
        sig_d = np.exp(mu_s + sigma_s * zs) * sigma0
        sell = np.minimum(rem, p * V)
        spread += sell * 0.5 * S
        impact += sell * sig_d * np.sqrt(sell / V)
        days += active
        rem -= sell
    return {
        "cost": {y: (spread + y * impact) / Q for y in ys},
        "days": days,
        "unfinished": rem > 0,
    }


def summarise(row, out, scen_names, sizes, ys) -> list[dict]:
    recs = []
    d = out["days"]
    dq = np.quantile(d, QUANTILES, axis=-1)
    dmean, unf = d.mean(axis=-1), out["unfinished"].mean(axis=-1)
    for y in ys:
        c = out["cost"][y]
        cq, cmean = np.quantile(c, QUANTILES, axis=-1), c.mean(axis=-1)
        for i, sc in enumerate(scen_names):
            for j, size in enumerate(sizes):
                recs.append({
                    "security_id": row.security_id, "month_end": row.month_end, "scenario": sc,
                    "size": float(size), "y": float(y),
                    "cost_mean": cmean[i, j], "cost_median": cq[0, i, j],
                    "cost_p95": cq[1, i, j], "cost_p99": cq[2, i, j],
                    "days_mean": dmean[i, j], "days_median": dq[0, i, j],
                    "days_p95": dq[1, i, j], "days_p99": dq[2, i, j], "unfinished": unf[i, j],
                })  # fmt: skip
    return recs


def make_mapper(cfg: dict, cal: dict, P: int):
    mc = cfg["montecarlo"]
    names = list(cfg["scenarios"])
    params = [scenario_params(cfg["scenarios"][n], cal["k"], cal["s"]) for n in names]
    sizes, ys = cfg["sizes"], cfg["impact_y"]

    def mapper(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        for b in batches:
            recs = []
            for row in b.itertuples(index=False):
                out = simulate(row.S, row.sigma0, row.adv0, sizes, params, cal["sigma_s"],
                               cal["sigma_v"], mc["participation"], P, ys,
                               seed_for(row.security_id, row.month_end, mc["seed"]),
                               mc["cap_days"])  # fmt: skip
                recs += summarise(row, out, names, sizes, ys)
            yield pd.DataFrame(recs, columns=[c.split()[0] for c in OUT_SCHEMA.split(", ")])

    return mapper


def inputs(feats: DataFrame, ids: list[str], start, end) -> DataFrame:
    """(security, month-end) rows for the universe: S = cs_20d, sigma0, ADV0 on the last
    trading day of each month in [start, end], where all three exist."""
    f = feats.where(F.col("date").between(start, end))
    month_ends = f.groupBy(F.trunc("date", "month")).agg(F.max("date").alias("month_end"))
    return (
        f.join(month_ends, f["date"] == month_ends["month_end"])
        .where(F.col("security_id").isin(ids) & F.col("cs_20d").isNotNull()
               & F.col("sigma_20d").isNotNull() & (F.col("adv_20d") > 0))
        .select("security_id", "month_end", F.col("cs_20d").alias("S"),
                F.col("sigma_20d").alias("sigma0"), F.col("adv_20d").alias("adv0"))
        .repartition(64)
    )  # fmt: skip
