import os
from uuid import uuid4

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("RUN_SPARK_TESTS") != "1",
        reason="Requires the Spark Docker cluster.",
    ),
]


@pytest.fixture(scope="module")
def spark():
    from processing.spark.session import create_spark_session

    session = create_spark_session(
        app_name="DataFlow Nexus - S3A Integration Tests",
        enable_s3a=True,
    )

    yield session

    session.stop()


@pytest.fixture(scope="module")
def settings():
    from processing.spark.connectors.s3a import get_s3a_config

    return get_s3a_config()


def test_spark_version(spark):
    assert spark.version == "3.5.5"


def test_distributed_master(spark):
    assert spark.sparkContext.master.startswith("spark://")


def test_hadoop_version(spark):
    version = spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()

    assert version == "3.3.4"


def test_s3a_class_available(spark):
    java_class = (
        spark.sparkContext._jvm.java.lang.Thread.currentThread()
        .getContextClassLoader()
        .loadClass("org.apache.hadoop.fs.s3a.S3AFileSystem")
    )

    assert java_class is not None


def test_read_customers(spark, settings):
    path = f"s3a://{settings.bronze_bucket}/customers.csv"

    dataframe = spark.read.option("header", True).csv(path)

    assert dataframe.count() > 0
    assert "customer_id" in dataframe.columns


def test_read_orders(spark, settings):
    path = f"s3a://{settings.bronze_bucket}/orders.csv"

    dataframe = spark.read.option("header", True).csv(path)

    assert dataframe.count() > 0
    assert "order_id" in dataframe.columns


def test_parquet_roundtrip(spark, settings):
    from pyspark.sql import functions as F

    path = (
        f"s3a://{settings.silver_bucket}/"
        f"{settings.test_prefix}/"
        f"integration-{uuid4().hex}"
    )

    dataframe = spark.range(1000).withColumn("value", F.col("id") * 10)

    jvm = spark.sparkContext._jvm

    java_path = jvm.org.apache.hadoop.fs.Path(path)

    filesystem = java_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())

    try:
        dataframe.write.mode("errorifexists").parquet(path)

        restored = spark.read.parquet(path)

        assert restored.count() == 1000

        assert dataframe.exceptAll(restored).count() == 0

        assert restored.exceptAll(dataframe).count() == 0

    finally:
        filesystem.delete(java_path, True)
