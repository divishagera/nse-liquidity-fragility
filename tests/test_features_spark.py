"""Phase 5: Spark daily features, liquidity beta, eligibility and z-scores."""

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest
import statsmodels.api as sm
from pyspark.sql import functions as F
from test_baseline_parity import DAYS, SILVER, at, market

from lf.baseline import features_pandas, parity
from lf.features import daily, liquidity_beta, spec

ROW_SCHEMA = (
    "security_id string, date date, volume long, traded_value double, ret double, "
    "adj_high double, adj_low double, delivery_pct double, close double"
)


def to_spark(spark, df: pd.DataFrame, schema: str):
    """pandas -> Spark with real nulls: Spark keeps NaN as a value, not as null."""
    obj = df.astype(object).where(df.notna(), None)
    return spark.createDataFrame([tuple(r) for r in obj.itertuples(index=False)], schema)


def synthetic(spark):
    rows = market().assign(close=10.0)
    return to_spark(spark, rows, ROW_SCHEMA), spark.createDataFrame(
        [(d,) for d in DAYS], "date date"
    )


@pytest.fixture(scope="module")
def synth(spark):
    rows, cal = synthetic(spark)
    return daily.compute(spark, rows, cal)


@pytest.fixture(scope="module")
def synth_full(spark):
    rows, cal = synthetic(spark)
    return daily.features(spark, rows, cal).toPandas()


# ---------------------------------------------------------------- the Phase 4 hand values


def test_amihud_and_windows_on_the_synthetic_market(synth):
    d, _ = synth
    assert math.isnan(at(d, "A", 0, "illiq"))
    assert at(d, "A", 1, "illiq") == pytest.approx(0.005)
    assert math.isnan(at(d, "A", 14, "amihud_20d"))
    assert at(d, "A", 15, "amihud_20d") == pytest.approx(0.005)
    assert at(d, "B", 19, "n_days_20") == 14
    assert math.isnan(at(d, "B", 29, "amihud_20d"))
    assert at(d, "B", 30, "amihud_20d") == pytest.approx(0.005)
    assert math.isnan(at(d, "B", 16, "cs_spread"))


def test_cs_cv_delivery_and_monthly(synth):
    d, m = synth
    assert at(d, "A", 1, "cs_spread") == pytest.approx(0.2 / 2.1)
    assert at(d, "C", 59, "cv_60d") == pytest.approx(0.5 * math.sqrt(60 / 59))
    assert math.isnan(at(d, "C", 43, "cv_60d")) and not math.isnan(at(d, "C", 44, "cv_60d"))
    assert at(d, "A", 20, "delivery_pct_20d") == pytest.approx(40.0)
    jan = m[m.month == pd.Timestamp("2024-01-01")].set_index("security_id")
    assert (jan.loc["A", "n_days"], jan.loc["B", "n_days"]) == (22, 16)


def test_spark_matches_pandas_on_the_synthetic_market(spark, synth):
    rows = market()
    ref = features_pandas.compute(rows, np.array(DAYS, dtype=object))
    for k, table in enumerate(("daily", "monthly")):
        r = parity.compare(ref[k], synth[k], spec.KEYS[table])
        assert r["null_mismatch"].sum() == 0 and r["fails"].sum() == 0, (table, r)


@pytest.mark.skipif(not SILVER.exists(), reason="needs silver/daily")
def test_calendar_join_is_broadcast_even_when_the_tables_look_large(spark):
    """D-041: on the full panel the calendar's size estimate is far above the broadcast
    threshold, so without the hint the first join is a sort-merge join on date, which shuffles
    every row. Threshold -1 makes the tiny test data plan like the full panel."""
    rows, cal = synthetic(spark)
    old = {k: spark.conf.get(k) for k in ("spark.sql.autoBroadcastJoinThreshold",
                                          "spark.sql.adaptive.enabled")}  # fmt: skip
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    try:
        hinted = daily.features(spark, rows, cal)._jdf.queryExecution().executedPlan().toString()
        plain = spark.sql(daily.SQL.replace("/*+ BROADCAST(c) */", ""))
        plain = plain._jdf.queryExecution().executedPlan().toString()
    finally:
        for k, v in old.items():
            spark.conf.set(k, v)
    assert "BroadcastHashJoin" in hinted and "SortMergeJoin" not in hinted
    assert "SortMergeJoin" in plain  # what the hint prevents


def test_parity_with_pandas_on_50_securities_over_two_years(spark):
    """PLAN Phase 5 acceptance: Spark matches the Phase 4 baseline within 1e-9 on the parity
    sample (the same rows and the same market calendar as the baselines)."""
    ids = parity.sample_securities(SILVER, parity.SAMPLE_START, parity.SAMPLE_END)
    if len(ids) < parity.SAMPLE_SIZE:
        pytest.skip("silver/daily does not cover 2019-2020")
    src = spark.read.parquet(str(SILVER)).where(
        F.col("date").between(parity.SAMPLE_START, parity.SAMPLE_END)
    )
    out = daily.compute(spark, src.where(F.col("security_id").isin(ids)), src)
    ref = features_pandas.run(SILVER, parity.SAMPLE_START, parity.SAMPLE_END, ids)
    for k, table in enumerate(("daily", "monthly")):
        r = parity.compare(ref[k], out[k], spec.KEYS[table])
        assert r["null_mismatch"].sum() == 0 and r["fails"].sum() == 0, (table, r)


# ---------------------------------------------------------------- ADV, sigma, eligibility


def _v(full, sid, k, col):
    row = full[(full.security_id == sid) & (full.date == DAYS[k])]
    return row[col].iloc[0]


def test_adv_and_sigma_need_15_of_20_days(synth_full):
    assert _v(synth_full, "A", 14, "adv_20d") == pytest.approx(2e7)  # days 0-14: 15 values
    assert _v(synth_full, "A", 13, "adv_20d") is None or math.isnan(
        _v(synth_full, "A", 13, "adv_20d")
    )
    assert _v(synth_full, "C", 19, "adv_20d") == pytest.approx(2e7)  # 1 and 3 crore alternate
    sigma14, sigma15 = _v(synth_full, "A", 14, "sigma_20d"), _v(synth_full, "A", 15, "sigma_20d")
    assert sigma14 is None or math.isnan(sigma14)  # returns on days 1-14 only: 14 values
    assert sigma15 == pytest.approx(0.0, abs=1e-15)  # constant 1% return


def test_eligibility_needs_15_traded_days_and_a_rupee(spark):
    df = spark.createDataFrame(
        [("a", 15, 1.0), ("b", 14, 50.0), ("c", 20, 0.95), ("d", 20, None)],
        "security_id string, n_days_20 long, close double",
    )
    got = {r.security_id: r.eligible for r in daily.with_eligibility(df).collect()}
    assert got == {"a": True, "b": False, "c": False, "d": False}


def test_zscores_winsorise_then_standardise_among_eligible(spark):
    d0 = date(2024, 1, 2)
    rows = [(f"s{i}", d0, float(x), True) for i, x in enumerate([1, 2, 3, 4, 100])]
    rows += [("null", d0, None, True), ("inel", d0, 7.0, False)]
    df = spark.createDataFrame(rows, "security_id string, date date, x double, eligible boolean")
    z = {r.security_id: r.z_x for r in daily.zscores(df, ["x"]).collect()}
    # exact percentiles with linear interpolation: 1 + 0.04 * (2 - 1) and 4 + 0.96 * (100 - 4)
    w = np.array([1.04, 2, 3, 4, 96.16])
    expected = (w - w.mean()) / w.std(ddof=1)
    assert [z[f"s{i}"] for i in range(5)] == pytest.approx(expected.tolist(), rel=1e-12)
    assert z["null"] is None and z["inel"] is None


# ---------------------------------------------------------------- market illiquidity and beta


def test_market_illiquidity_is_adv_weighted_over_eligible_stocks(spark):
    days = [date(2024, 1, 1) + timedelta(k) for k in range(15)]
    rows = []
    for k, d in enumerate(days):
        rows += [("a", d, k, 0.01, 1e7, True), ("b", d, k, 0.03, 3e7, True),
                 ("x", d, k, 1.0, 5e7, False)]  # fmt: skip
    df = spark.createDataFrame(
        rows,
        "security_id string, date date, pos long, illiq double, adv_20d double, eligible boolean",
    )
    m = liquidity_beta.market_illiq(df).orderBy("pos").toPandas()
    # (0.01 * 1e7 + 0.03 * 3e7) / 4e7 = 0.025; the ineligible stock is left out
    assert m["illiq_mkt"].tolist() == pytest.approx([0.025] * 15)
    assert m["n_stocks"].tolist() == [2] * 15
    assert m["amihud_mkt_20d"].isna().sum() == 14 and m["amihud_mkt_20d"].iloc[-1] == pytest.approx(
        0.025
    )


def test_deltas_use_consecutive_grid_dates_only(spark):
    base = date(2024, 1, 1)
    stock = [(19, 1.0), (39, 1.5), (59, 1.2), (99, 2.0)]  # no row on grid date 79
    d = spark.createDataFrame(
        [("s", base + timedelta(p), p, a) for p, a in stock]
        + [("s", base + timedelta(40), 40, 9.0)],
        "security_id string, date date, pos long, amihud_20d double",
    )
    mk = spark.createDataFrame(
        [(p, m) for p, m in [(19, 0.1), (39, 0.2), (59, 0.15), (79, 0.3), (99, 0.25)]],
        "pos long, amihud_mkt_20d double",
    )
    got = liquidity_beta.deltas(d, mk).orderBy("pos").toPandas()
    assert got["pos"].tolist() == [39, 59]  # 99 follows 59, not 79: not consecutive
    assert got["d_illiq"].tolist() == pytest.approx([0.5, -0.3])
    assert got["d_mkt"].tolist() == pytest.approx([0.1, -0.05])


def test_points_per_window():
    assert (liquidity_beta.max_points(250), liquidity_beta.min_points(250)) == (13, 10)
    assert (liquidity_beta.max_points(500), liquidity_beta.min_points(500)) == (25, 19)


def _beta_input(spark, x, y, sid="s"):
    base = date(2020, 1, 1)
    rows = [(sid, base + timedelta(20 * k), 19 + 20 * k, float(b), float(a))
            for k, (a, b) in enumerate(zip(x, y, strict=True))]  # fmt: skip
    return spark.createDataFrame(
        rows, "security_id string, date date, pos long, d_illiq double, d_mkt double"
    )


def test_beta_exact_slope_and_zero_se(spark):
    x = np.linspace(-0.02, 0.03, 13)
    out = liquidity_beta.rolling_beta(_beta_input(spark, x, 2 * x)).orderBy("pos").toPandas()
    last = out.iloc[-1]
    assert (last.n_250, last.beta_250) == (13, pytest.approx(2.0, rel=1e-12))
    assert last.se_250 == pytest.approx(0.0, abs=1e-9)
    assert math.isnan(out.iloc[8].beta_250) and not math.isnan(out.iloc[9].beta_250)  # 9 vs 10 pts
    assert out["beta_500"].isna().all()  # 13 points < 19


def test_beta_and_se_match_statsmodels_on_noisy_data(spark):
    rng = np.random.default_rng(3)
    x = rng.normal(0, 0.01, 25)
    y = 0.8 * x + rng.normal(0, 0.004, 25)
    out = liquidity_beta.rolling_beta(_beta_input(spark, x, y)).orderBy("pos").toPandas()
    last = out.iloc[-1]
    for W, k in ((250, 13), (500, 25)):
        fit = sm.OLS(y[-k:], sm.add_constant(x[-k:])).fit()
        assert last[f"n_{W}"] == k
        assert last[f"beta_{W}"] == pytest.approx(fit.params[1], rel=1e-9)
        assert last[f"se_{W}"] == pytest.approx(fit.bse[1], rel=1e-9)
