import pytest

from lf.spark import get_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = get_spark(
        "local",
        app="lf-tests",
        conf_overrides={
            "spark.sql.shuffle.partitions": 2,
            "spark.ui.enabled": False,
            # catalog tables (the E5 bucketed-table test) stay out of the repo root
            "spark.sql.warehouse.dir": str(tmp_path_factory.mktemp("warehouse")),
        },
    )
    yield session
    session.stop()
