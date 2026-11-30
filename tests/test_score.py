"""Phase 8: fragility components, weightings, deterioration target and the leakage test."""

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import functions as F

from lf.score import build, components, target, weights

FEAT_SCHEMA = (
    "security_id string, date date, eligible boolean, illiq double, cv_60d double, "
    "delivery_pct_20d double, cs_spread double"
)
DELTA_SCHEMA = "security_id string, date date, pos long, d_illiq double, d_mkt double"
CAL = [date(2020, 1, 1) + timedelta(k) for k in range(600)]  # every day is a trading day here


# ---------------------------------------------------------------- weights


def test_winsor_z_matches_hand_values():
    z = weights.winsor_z(pd.DataFrame({"x": [1.0, 2, 3, 4, 100]}))
    w = np.array([1.04, 2, 3, 4, 96.16])  # 1 + 0.04 * 1 and 4 + 0.96 * 96
    assert z["x"].tolist() == pytest.approx(((w - w.mean()) / w.std(ddof=1)).tolist(), rel=1e-12)


def test_pca_loading_and_sign_follow_level():
    a = np.array([-1.0, 0.0, 1.0, 2.0])
    z = pd.DataFrame({"level": a, "other": -a})  # perfectly (negatively) correlated
    scores, load, share = weights.pca(z)
    assert share == pytest.approx(1.0)
    assert load.tolist() == pytest.approx([1 / math.sqrt(2), -1 / math.sqrt(2)])
    assert np.corrcoef(scores, a)[0, 1] == pytest.approx(1.0)


def test_supervised_recovers_known_weights():
    rng = np.random.default_rng(0)
    z = pd.DataFrame(rng.normal(size=(30, 2)), columns=["a", "b"])
    coef, r2, n = weights.supervised(z, 2 * z["a"] - z["b"] + 0.5)
    assert coef.tolist() == pytest.approx([2.0, -1.0]) and r2 == pytest.approx(1.0) and n == 30


def test_rank_pct_highest_is_one():
    assert weights.rank_pct(pd.Series([3.0, 1.0, 2.0])).tolist() == pytest.approx([1, 1 / 3, 2 / 3])


# ---------------------------------------------------------------- target


def test_deterioration_is_change_in_log_mean(spark):
    rows = [
        ("a", d, True, 0.01 if k < 60 else 0.04, 0.5, 40.0, 0.01) for k, d in enumerate(CAL[:70])
    ]
    rows += [("b", d, True, 0.01, 0.5, 40.0, 0.01) for d in CAL[:62]]  # only 2 event days
    feats = spark.createDataFrame(rows, FEAT_SCHEMA)
    det = target.deterioration(feats, CAL, CAL[60], CAL[69]).toPandas().set_index("security_id")
    assert list(det.index) == ["a"]
    assert det.loc["a", "deterioration"] == pytest.approx(math.log(4))
    assert (det.loc["a", "pre_days"], det.loc["a", "event_days"]) == (60, 10)


# ---------------------------------------------------------------- components


def test_window_components_hand_values(spark):
    days = CAL[:300]
    rows = []
    for k, d in enumerate(days):
        illiq = 0.0 if k % 5 == 0 else 0.02  # one zero-return day in five
        rows.append(("good", d, True, illiq, 0.5, 40.0, 0.01))
        rows.append(("rare", d, k % 2 == 0, 0.02, 0.5, 40.0, 0.01))  # eligible half the time
    feats = spark.createDataFrame(rows, FEAT_SCHEMA)
    x = [0.01 * (k - 7) for k in range(15)]
    deltas = spark.createDataFrame(
        [("good", days[19 + 20 * k], 19 + 20 * k, 3 * v, v) for k, v in enumerate(x)], DELTA_SCHEMA
    )
    c = components.window_components(feats, deltas, CAL, days[0], days[-1]).set_index("security_id")
    assert list(c.index) == ["good"]  # "rare": eligible on 50% < 75% of the last 250 days
    g = c.loc["good"]
    assert g.level == pytest.approx(math.log(0.016))  # mean of 0.02 on 4 of 5 days
    assert g["tail"] == pytest.approx(0.0)  # positive values all 0.02: p95 / median = 1
    assert (g.variability, g.delivery, g.spread) == (pytest.approx(0.5), -40.0, pytest.approx(0.01))
    assert (g.beta, g.beta_n) == (pytest.approx(3.0), 15)


# ---------------------------------------------------------------- synthetic market and leakage

TRAIN = (CAL[0], CAL[399])
EVENTS = {
    "fit_ev": {"start": CAL[300], "end": CAL[310]},  # inside the training window
    "test_ev": {"start": CAL[450], "end": CAL[460]},  # after it
}


def synthetic(spark, perturb_after: date | None = None):
    rng = np.random.default_rng(11)
    feats, deltas = [], []
    for i in range(14):
        sid = f"s{i:02d}"
        lvl, cv, dlv, cs, b = rng.normal(-5, 1), rng.uniform(0.3, 1), rng.uniform(20, 70), \
            rng.uniform(0.005, 0.03), rng.normal(1, 0.5)  # fmt: skip
        for k, d in enumerate(CAL):
            stress = 1.0 + (1 + i / 7) * (300 <= k <= 310 or 450 <= k <= 460)
            illiq = math.exp(lvl + rng.normal(0, 0.5)) * stress
            row = [sid, d, True, illiq, cv + rng.normal(0, 0.05), dlv, cs * rng.uniform(0.5, 1.5)]
            if perturb_after and d > perturb_after:
                row[3:] = [v * 10 for v in row[3:]]
            feats.append(tuple(row))
        for k in range(19, len(CAL), 20):
            x = rng.normal(0, 0.01)
            y = b * x + rng.normal(0, 0.002)
            if perturb_after and CAL[k] > perturb_after:
                x, y = x + 5, y - 5
            deltas.append((sid, CAL[k], k, y, x))
    return spark.createDataFrame(feats, FEAT_SCHEMA), spark.createDataFrame(deltas, DELTA_SCHEMA)


def test_fit_event_is_the_latest_inside_training():
    assert build.fit_event(EVENTS, CAL, TRAIN) == "fit_ev"
    with pytest.raises(ValueError):
        build.fit_event({"late": {"start": CAL[450], "end": CAL[460]}}, CAL, TRAIN)


def test_no_leakage_from_data_after_the_training_window(spark):
    """PLAN Phase 8 acceptance: changing any data after the training window (which contains
    the test event) changes neither the components nor any of the three scores."""
    base = build.score_split(*synthetic(spark), CAL, TRAIN, EVENTS)
    moved = build.score_split(*synthetic(spark, perturb_after=TRAIN[1]), CAL, TRAIN, EVENTS)
    assert base.info["stocks"] == 14 and base.info["fit_event"] == "fit_ev"
    pd.testing.assert_frame_equal(base.components, moved.components)
    pd.testing.assert_frame_equal(base.scores, moved.scores)
    pd.testing.assert_frame_equal(base.weights, moved.weights)
    # and the perturbation is real: the test-event deterioration does change
    f0, _ = synthetic(spark)
    f1, _ = synthetic(spark, perturb_after=TRAIN[1])
    ev = EVENTS["test_ev"]
    d0 = target.deterioration(f0, CAL, ev["start"], ev["end"]).agg(F.sum("event_mean")).first()[0]
    d1 = target.deterioration(f1, CAL, ev["start"], ev["end"]).agg(F.sum("event_mean")).first()[0]
    assert d1 == pytest.approx(10 * d0)


def test_scores_have_one_row_per_stock_and_method(spark):
    r = build.score_split(*synthetic(spark), CAL, TRAIN, EVENTS)
    assert r.scores.groupby("method").size().to_dict() == {m: 14 for m in build.METHODS}
    assert r.scores.groupby("method")["rank_pct"].max().tolist() == [1.0, 1.0, 1.0]
