from datetime import date
from pathlib import Path

import pandas as pd
import pytest
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf

from lf.config import paths, repo_root
from lf.spark import find_java17, get_spark, java_major_version


def _fake_jdk(root: Path, name: str, version: str) -> Path:
    home = root / name
    home.mkdir()
    (home / "release").write_text(f'IMPLEMENTOR="Test"\nJAVA_VERSION="{version}"\n')
    return home


def test_spark_35_runs_on_java_17(spark):
    assert spark.version.startswith("3.5.")
    java = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
    assert java.split(".")[0] == "17"


def test_parquet_roundtrip_partitioned_by_year(spark, tmp_path):
    rows = [
        (date(2019, 12, 31), "INE002A01018", 1200, 1510.25),
        (date(2020, 1, 1), "INE009A01021", 0, None),
        (date(2020, 1, 2), None, 35, 99.5),
    ]
    df = spark.createDataFrame(rows, "date date, isin string, volume long, close double")
    df = df.withColumn("year", F.year("date"))
    out = tmp_path / "daily"
    df.write.partitionBy("year").parquet(str(out))

    back = spark.read.parquet(str(out)).select(*df.columns)
    assert back.schema == df.schema
    assert back.orderBy("date").collect() == df.orderBy("date").collect()
    assert sorted(p.name for p in out.glob("year=*")) == ["year=2019", "year=2020"]

    only_2020 = back.filter(F.col("year") == 2020)
    plan = only_2020._jdf.queryExecution().executedPlan().toString()
    assert "PartitionFilters: [isnotnull(year" in plan and "= 2020)]" in plan
    assert only_2020.count() == 2


def test_profile_and_overrides_applied(spark):
    assert spark.conf.get("spark.sql.session.timeZone") == "Asia/Kolkata"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "2"
    assert spark.sparkContext.master == "local[8]"


def test_pandas_udf_through_arrow(spark):
    @pandas_udf("double")
    def half(v: pd.Series) -> pd.Series:
        return v / 2

    keys = {"spark.sql.execution.arrow.pyspark.enabled": "true",
            "spark.sql.execution.arrow.pyspark.fallback.enabled": "false"}  # fmt: skip
    # restore, not unset: unset falls back to Spark's default (Arrow off), not the project's
    # configs/spark.yaml (Arrow on), and later tests' toPandas() of timestamps then fail
    before = {k: spark.conf.get(k, None) for k in keys}
    for k, v in keys.items():
        spark.conf.set(k, v)
    try:
        df = spark.createDataFrame([(1, 3.0), (2, 5.0), (3, -1.0)], "id long, v double")
        out = df.select("id", half("v").alias("h")).orderBy("id").toPandas()
    finally:
        for k, v in before.items():
            spark.conf.set(k, v) if v is not None else spark.conf.unset(k)
    assert out["h"].tolist() == [1.5, 2.5, -0.5]


@pytest.mark.parametrize(
    ("version", "major"), [("17.0.21", 17), ("1.8.0_402", 8), ("25.0.2", 25), ("21", 21)]
)
def test_java_major_version(tmp_path, version, major):
    assert java_major_version(_fake_jdk(tmp_path, "jdk", version)) == major


def test_find_java17_prefers_java_home_then_candidates(tmp_path, monkeypatch):
    j25 = _fake_jdk(tmp_path, "j25", "25.0.2")
    j17 = _fake_jdk(tmp_path, "j17", "17.0.21")
    monkeypatch.setenv("JAVA_HOME", str(j17))
    assert find_java17([j25]) == j17
    monkeypatch.setenv("JAVA_HOME", str(j25))
    assert find_java17([tmp_path / "missing", j17]) == j17


def test_get_spark_without_java17_raises_helpful_error(tmp_path, monkeypatch):
    j25 = _fake_jdk(tmp_path, "j25", "25.0.2")
    monkeypatch.setenv("JAVA_HOME", str(j25))
    monkeypatch.setattr("lf.spark._default_candidates", lambda: [tmp_path / "missing"])
    with pytest.raises(RuntimeError, match="make jdk"):
        get_spark("local")


def test_get_spark_rejects_unknown_mode():
    with pytest.raises(ValueError, match="mode must be one of"):
        get_spark("yarn")


def test_paths_are_absolute_under_repo_root():
    p = paths()
    assert set(p) >= {"bronze", "silver", "gold", "reports"}
    for path in p.values():
        assert path.is_absolute()
        assert path.is_relative_to(repo_root())
    assert p["bronze"] == repo_root() / "data" / "bronze"
