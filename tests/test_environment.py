"""The pinned single-node stack works together under numpy < 2 (DECISIONS D-009)."""

import duckdb
import matplotlib
import numpy as np
import pandas as pd
import polars as pl
import pyarrow as pa
import statsmodels.api as sm
from scipy import stats

matplotlib.use("Agg")


def test_numpy_is_1x():
    assert np.__version__.startswith("1.")


def test_engines_agree_on_a_mean():
    values = [1.0, 2.0, 3.0, 4.0]
    assert pd.Series(values).mean() == 2.5
    assert pl.Series(values).mean() == 2.5
    rel = duckdb.sql("select avg(v) from (values (1.0), (2.0), (3.0), (4.0)) t(v)")
    assert rel.fetchall() == [(2.5,)]
    assert pa.compute.mean(pa.array(values)).as_py() == 2.5


def test_polars_and_duckdb_round_trip_through_numpy_and_pandas():
    df = pl.DataFrame({"x": [1, 2, 3]})
    assert df["x"].to_numpy().sum() == 6
    assert duckdb.sql("select 2 * x as y from df").df()["y"].tolist() == [2, 4, 6]


def test_scipy_and_statsmodels():
    x = np.array([0.0, 1.0, 2.0, 3.0])
    y = 2 * x + 1
    fit = sm.OLS(y, sm.add_constant(x)).fit()
    assert np.allclose(fit.params, [1.0, 2.0])
    assert stats.spearmanr(x, y).statistic == 1.0
