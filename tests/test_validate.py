"""Phase 10: statistics, regression and split assembly helpers."""

from datetime import date

import numpy as np
import pandas as pd
import pytest
import statsmodels.api as sm

from lf.validate import oos, regress, stats


def test_spearman_ci_is_one_on_monotone_data():
    x = np.arange(50.0)
    r = stats.spearman_ci(x, x**3, n_boot=200)
    assert [r["estimate"], r["lo"], r["hi"]] == pytest.approx([1.0, 1.0, 1.0]) and r["n"] == 50


def test_spearman_ci_brackets_the_estimate():
    rng = np.random.default_rng(1)
    x = rng.normal(size=400)
    r = stats.spearman_ci(x, x + rng.normal(size=400), n_boot=300)
    assert r["lo"] < r["estimate"] < r["hi"] and r["p"] < 1e-10


def test_deciles_and_top_minus_bottom_by_hand():
    score = pd.Series(np.arange(100.0))
    target = pd.Series(np.repeat(np.arange(10.0), 10))  # decile k (1-based) has target k - 1
    d = stats.deciles(score, target)
    assert d["decile"].tolist() == list(range(1, 11)) and d["mean"].tolist() == list(range(10))
    assert (d["n"] == 10).all()
    tb = stats.top_bottom(score, target + np.tile([0.0, 0.1], 50))  # some spread for the t-test
    assert tb["estimate"] == pytest.approx(9.0) and tb["n"] == 20 and tb["p"] < 1e-10


def test_ols_hc3_matches_statsmodels_and_recovers_the_slope():
    rng = np.random.default_rng(2)
    n = 300
    df = pd.DataFrame({"s": rng.normal(size=n), "log_mcap": rng.normal(10, 2, size=n),
                       "sector": rng.choice(["A", "B", "C"], size=n)})  # fmt: skip
    df["y"] = 0.5 * (df["s"] - df["s"].mean()) / df["s"].std() - 0.1 * df["log_mcap"] \
        + (df["sector"] == "B") * 0.3 + rng.normal(0, 0.1, size=n)  # fmt: skip
    r = regress.ols_hc3(df, "y", "s")
    X = regress.design(df, "s")
    ref = sm.OLS(df["y"], X).fit(cov_type="HC3")
    assert r["estimate"] == pytest.approx(ref.params["score"], rel=1e-10)
    assert r["t"] == pytest.approx(ref.tvalues["score"], rel=1e-10)
    assert r["estimate"] == pytest.approx(0.5, abs=0.02) and r["n"] == n


def test_design_pools_small_sectors_and_marks_unclassified():
    df = pd.DataFrame({"s": np.arange(30.0), "log_mcap": np.ones(30),
                       "sector": ["Big"] * 20 + ["Tiny"] * 2 + [None] * 8})  # fmt: skip
    X = regress.design(df, "s")
    # Big is the base; Tiny (2 < 10) -> Other; None -> Unclassified (8 < 10) -> Other too
    assert [c for c in X.columns if c.startswith("sec_")] == ["sec_Other"]


def test_amfi_period_and_log():
    assert oos.amfi_period(date(2019, 12, 31)) == "2019H2"
    assert oos.amfi_period(date(2023, 6, 30)) == "2023H1"
    assert oos._log(np.e) == pytest.approx(1.0)
    assert np.isnan(oos._log(0.0)) and np.isnan(oos._log(None)) and np.isnan(oos._log(np.nan))


def test_rank_change_by_hand():
    from lf.score.target import rank_change

    pre = pd.Series([1.0, 2.0, 3.0, 4.0, np.nan])
    event = pd.Series([4.0, 3.0, 2.0, 1.0, 9.0])
    # pre ranks .25 .5 .75 1, event ranks 1 .75 .5 .25 among the four rows with both values
    assert rank_change(pre, event).tolist()[:4] == pytest.approx([0.75, 0.25, -0.25, -0.75])
    assert np.isnan(rank_change(pre, event).iloc[4])
    # a stock whose measure rises 10x while keeping its place has no rank change
    assert rank_change(pd.Series([1e-6, 1.0]), pd.Series([1e-5, 2.0])).tolist() == [0.0, 0.0]


def test_size_control_falls_back_to_traded_value_on_the_mcap_scale():
    # stocks with both: log mcap = 3 + 2 * log tv exactly, so the missing one gets 3 + 2 * 4
    mcap = pd.Series([5.0, 7.0, 9.0, np.nan, np.nan])
    tv = pd.Series([1.0, 2.0, 3.0, 4.0, np.nan])
    size, source = oos.size_control(mcap, tv)
    assert size.tolist()[:4] == pytest.approx([5.0, 7.0, 9.0, 11.0]) and np.isnan(size.iloc[4])
    assert source.tolist()[:4] == ["amfi"] * 3 + ["traded_value"] and pd.isna(source.iloc[4])
