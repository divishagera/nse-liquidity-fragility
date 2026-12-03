"""Phase 9: cost model, days, scenario grid, Monte Carlo reproducibility, universe, calibration."""

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from lf.stress import calibrate, cost, grid, montecarlo, universe

CFG = {
    "sizes": [0.005, 0.01, 0.02, 0.05, 0.10, 0.25],
    "participation": [0.10, 0.20],
    "impact_y": [0.5, 0.75, 1.0],
    "impact_y_base": 0.75,
    "scenarios": {"normal": {"vol": False, "volume": False},
                  "vol_shock": {"vol": True, "volume": False},
                  "volume_shock": {"vol": False, "volume": True},
                  "combined": {"vol": True, "volume": True}},
    "grid": {"start": date(2020, 1, 1), "end": date(2024, 12, 31)},
    "montecarlo": {"P": 50, "cap_days": 250, "participation": 0.10, "seed": 7},
}  # fmt: skip
CAL = {"k": 1.5, "s": 0.4, "sigma_s": 0.3, "sigma_v": 0.7}


# ---------------------------------------------------------------- cost and days (Appendix A)


def test_cost_rises_with_size_and_sigma_and_falls_with_adv():
    base = cost.cost(0.01, 0.02, 1e8, 1e6, 0.75)
    assert base == pytest.approx(0.005 + 0.75 * 0.02 * 0.1)  # sqrt(1e6 / 1e8) = 0.1
    assert cost.cost(0.01, 0.02, 1e8, 4e6, 0.75) > base
    assert cost.cost(0.01, 0.04, 1e8, 1e6, 0.75) > base
    assert cost.cost(0.01, 0.02, 2e8, 1e6, 0.75) < base


def test_days_is_q_over_p_adv_on_whole_numbers():
    assert cost.days(3e7, 1e8, 0.1).tolist() == 3  # 3e7 / 1e7 = 3 exactly
    assert cost.days(2.5e7, 1e8, 0.1).tolist() == 3  # 2.5 -> 3: a partial day is a day
    assert cost.days(1.1 * 1e8, 1e8, 0.1).tolist() == 11  # 11.000000000000002 without D-001
    assert math.ceil((1.1 * 1e8) / (0.1 * 1e8)) == 12  # the float error the tolerance absorbs


def test_scenario_params():
    s = CFG["scenarios"]
    assert [cost.scenario_params(s[n], 1.5, 0.4) for n in s] == [
        (1.0, 0.0), (1.5, 0.0), (1.0, 0.4), (1.5, 0.4)]  # fmt: skip


# ---------------------------------------------------------------- deterministic grid


def test_grid_values_and_ordering(spark):
    feats = spark.createDataFrame(
        [("a", date(2021, 3, 1), True, 0.01, 0.02, 1e8),
         ("b", date(2021, 3, 1), False, 0.01, 0.02, 1e8),
         ("c", date(2019, 3, 1), True, 0.01, 0.02, 1e8)],
        "security_id string, date date, eligible boolean, cs_20d double, sigma_20d double, "
        "adv_20d double",
    )  # fmt: skip
    g = grid.build(feats, grid.cells(spark, CFG, 1.5, 0.4), CFG).toPandas()
    assert len(g) == 24 and set(g.security_id) == {"a"}  # b ineligible, c before 2020
    row = g[(g.scenario == "combined") & np.isclose(g["size"], 0.25)].iloc[0]
    impact = 1.5 * 0.02 * math.sqrt(0.25 / 0.6)
    assert row.impact == pytest.approx(impact, rel=1e-6)
    assert row.cost == pytest.approx(0.005 + 0.75 * impact, rel=1e-6)
    assert (row.days_p10, row.days_p20) == (5, 3)  # 0.25 / 0.6 / 0.1 = 4.17; / 0.2 = 2.08
    by = g.pivot_table(index="size", columns="scenario", values="cost")
    assert (by.combined >= by.vol_shock).all() and (by.vol_shock > by.normal).all()
    assert (by.volume_shock > by.normal).all()


# ---------------------------------------------------------------- Monte Carlo


def _sim(P=200, seed=1, **kw):
    params = [cost.scenario_params(s, CAL["k"], CAL["s"]) for s in CFG["scenarios"].values()]
    args = dict(S=0.01, sigma0=0.02, adv0=1e8, sizes=CFG["sizes"], params=params,
                sigma_s=CAL["sigma_s"], sigma_v=CAL["sigma_v"], p=0.1, P=P, ys=[0.75],
                seed=np.random.SeedSequence(seed))  # fmt: skip
    args.update(kw)
    return montecarlo.simulate(**args)


def test_without_noise_mc_equals_the_deterministic_cost():
    out = _sim(P=5, sigma_s=0.0, sigma_v=0.0)
    # size 5% of ADV0, combined: V = 0.6 * ADV0, p * V = 6% >= 5%, so one day, one sale
    i, j = 3, 3
    expected = cost.cost(0.01, 1.5 * 0.02, 0.6e8, 0.05e8, 0.75)
    assert out["cost"][0.75][i, j] == pytest.approx(np.full(5, expected))
    assert out["days"][i, j].tolist() == [1] * 5
    # 25% of ADV0 under combined: 6% a day -> 5 days (4 full days of 6%, then 1%)
    assert out["days"][i, 5].tolist() == [5] * 5


def test_one_path_by_hand_two_days():
    # no noise, normal scenario, size 0.15 with p = 0.1: sell 0.1 then 0.05 (of ADV0)
    params = [(1.0, 0.0)]
    out = montecarlo.simulate(0.01, 0.02, 1.0, [0.15], params, 0.0, 0.0, 0.1, 1, [1.0],
                              np.random.SeedSequence(0))  # fmt: skip
    total = 0.15 * 0.005 + 0.02 * (0.1 * math.sqrt(0.1) + 0.05 * math.sqrt(0.05))
    assert out["cost"][1.0][0, 0, 0] == pytest.approx(total / 0.15)
    assert out["days"][0, 0, 0] == 2


def test_same_seed_same_summary_and_more_stress_costs_more():
    a, b = _sim(seed=42), _sim(seed=42)
    np.testing.assert_array_equal(a["cost"][0.75], b["cost"][0.75])
    assert not np.array_equal(a["cost"][0.75], _sim(seed=43)["cost"][0.75])
    m = a["cost"][0.75].mean(axis=-1)
    assert (m[3] > m[0]).all()  # combined > normal at every size
    assert (np.diff(m, axis=1) > 0).all()  # cost rises with size in every scenario


def test_spark_mc_is_identical_across_partitionings(spark):
    rows = pd.DataFrame(
        {
            "security_id": ["a", "b", "c"],
            "month_end": [date(2021, 1, 29)] * 3,
            "S": [0.01, 0.02, 0.005],
            "sigma0": [0.02, 0.03, 0.01],
            "adv0": [1e8, 5e6, 1e9],
        }
    )
    df = spark.createDataFrame(
        rows, "security_id string, month_end date, S double, sigma0 double, adv0 double"
    )
    mapper = montecarlo.make_mapper(CFG, CAL, P=30)
    keys = ["security_id", "scenario", "size", "y"]
    one = df.repartition(1).mapInPandas(mapper, montecarlo.OUT_SCHEMA).toPandas().sort_values(keys)
    four = df.repartition(4).mapInPandas(mapper, montecarlo.OUT_SCHEMA).toPandas().sort_values(keys)
    pd.testing.assert_frame_equal(one.reset_index(drop=True), four.reset_index(drop=True))
    assert len(one) == 3 * 4 * 6 * 3


# ---------------------------------------------------------------- universe and calibration


def test_universe_quota_and_shortfall_passes_down():
    cand = pd.DataFrame({"security_id": [f"L{i}" for i in range(3)] + [f"M{i}" for i in range(10)]
                         + [f"S{i}" for i in range(10)],
                         "category": ["Large Cap"] * 3 + ["Mid Cap"] * 10
                         + ["Small Cap"] * 10})  # fmt: skip
    d = universe.draw(cand, {"Large Cap": 5, "Mid Cap": 4, "Small Cap": 2}, seed=1)
    # Large has 3 of 5 -> all 3, shortfall 2 moves to Mid (6), Small gets 2
    assert d["category"].value_counts().to_dict() == {"Large Cap": 3, "Mid Cap": 6, "Small Cap": 2}
    assert d.equals(universe.draw(cand, {"Large Cap": 5, "Mid Cap": 4, "Small Cap": 2}, seed=1))


def test_event_ratios_by_hand(spark):
    cal = [date(2020, 1, 1) + timedelta(k) for k in range(80)]
    rows = []
    for name, f in (("a", 1.0), ("b", 2.0), ("c", 3.0)):
        for k, d in enumerate(cal):
            ev = k >= 60
            ret = (0.02 if k % 2 else -0.02) * (2 if ev else 1)  # std doubles in the event
            tv = 1e6 * f * (0.5 if ev else 1)  # traded value halves
            rows.append((name, d, ret, tv, True))
    sd = spark.createDataFrame(
        rows, "security_id string, date date, ret double, traded_value double, eligible boolean"
    )
    r = calibrate.event_ratios(sd, sd, cal, {"start": cal[60], "end": cal[79]})
    # sample std (ddof 1) of alternating +-x over n days is x * sqrt(n / (n - 1)): 60 vs 20 days
    k = 2 * math.sqrt((20 / 19) / (60 / 59))
    assert (r["stocks"], r["k"], r["adv_ratio"]) == (3, pytest.approx(k), pytest.approx(0.5))
    assert r["s"] == pytest.approx(0.5) and r["share_adv_down"] == 1.0


def test_event_cost_by_hand_and_sensitivity_table():
    from lf.stress import sensitivity

    # S = 1%, sigma0 = 2%, 25% of ADV0, k = 2, s = 0.75: 0.005 + 1 * 0.04 * sqrt(0.25 / 0.25)
    assert sensitivity.event_cost(0.01, 0.02, 0.25, 2.0, 0.75, 1.0) == pytest.approx(0.045)
    days = pd.DataFrame({"S": [0.01, 0.02, 0.03], "sigma0": [0.02, 0.02, 0.02]})
    events = pd.DataFrame({"event": ["x"], "k": [2.0], "s": [0.75]})
    scen = sensitivity.scenario_rows({"k": 1.5, "s": 0.5}, events)
    assert scen["scenario"].tolist() == [
        "normal",
        "vol_shock",
        "volume_shock",
        "combined",
        "event:x",
    ]
    t = sensitivity.table(days, scen, [0.25], [0.10], 1.0).set_index("scenario")
    # normal: median S = 0.02 -> 0.01 + 0.02 * 0.5 = 0.02; event x: 0.01 + 0.04 = 0.05
    assert t.loc["normal", "cost_median"] == pytest.approx(0.02)
    assert t.loc["event:x", "cost_median"] == pytest.approx(0.05)
    # combined: 0.01 + 1.5 * 0.02 * sqrt(0.5) ; days = ceil(0.25 / (0.1 * 0.5)) = 5
    assert t.loc["combined", "cost_median"] == pytest.approx(0.01 + 0.03 * 0.5**0.5)
    assert t.loc["combined", "days_p10"] == 5 and t.loc["normal", "days_p10"] == 3
    assert t.loc["event:x", "days_p10"] == 10 and t.loc["combined", "vs_combined"] == 1.0


def test_keyed_grid_equals_the_cross_join_for_both_hints(spark):
    """E7 (D-039): the replicated-key equi-join is the same grid as the broadcast cross join."""
    rows = [(f"s{i}", date(2021, 3, 1) + timedelta(days=d), True, 0.01 + i / 1e3, 0.02, 1e8)
            for i in range(7) for d in range(3)]  # fmt: skip
    feats = spark.createDataFrame(
        rows, "security_id string, date date, eligible boolean, cs_20d double, "
        "sigma_20d double, adv_20d double")  # fmt: skip
    cells = grid.cells(spark, CFG, 1.5, 0.4)
    keys = ["security_id", "date", "scenario", "size"]
    ref = grid.build(feats, cells, CFG).toPandas().sort_values(keys).reset_index(drop=True)
    assert len(ref) == 7 * 3 * 24
    for hint in ("broadcast", "merge"):
        g = grid.build_keyed(feats, cells, CFG, hint, buckets=4)
        got = g.toPandas().sort_values(keys).reset_index(drop=True)
        pd.testing.assert_frame_equal(got[ref.columns], ref)
