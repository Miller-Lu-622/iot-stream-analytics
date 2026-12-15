import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """A local Spark session with the Iceberg catalog on a temp directory.
    Only where Spark is installed (``make test-spark``); skipped elsewhere."""
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    from iot_pipeline import lake

    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
    )
    session = lake.configure(builder, f"file://{warehouse}").getOrCreate()
    yield session
    session.stop()
