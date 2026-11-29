import pytest

from lf.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark(
        "local",
        app="lf-tests",
        conf_overrides={"spark.sql.shuffle.partitions": 2, "spark.ui.enabled": False},
    )
    yield session
    session.stop()
