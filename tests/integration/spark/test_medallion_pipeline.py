"""Distributed integration tests for the Spark medallion pipeline."""

import json
import os
from decimal import Decimal
from uuid import uuid4

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_SPARK_TESTS") != "1",
    reason="Distributed Spark integration tests are opt-in.",
)


@pytest.fixture(scope="module")
def spark_session():
    from processing.spark.session import create_spark_session

    spark = create_spark_session(
        app_name="DataFlow Nexus - Medallion Integration",
        enable_s3a=True,
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "true")

    yield spark

    spark.catalog.clearCache()
    spark.stop()


def read_manifest(spark, uri):
    rows = spark.read.text(uri, wholetext=True).collect()
    assert len(rows) == 1
    return json.loads(rows[0]["value"])


@pytest.fixture(scope="module")
def silver_manifest(spark_session):
    return read_manifest(
        spark_session,
        os.environ["NEXUS_SILVER_MANIFEST"],
    )


@pytest.fixture(scope="module")
def gold_manifest(spark_session):
    return read_manifest(
        spark_session,
        os.environ["NEXUS_GOLD_MANIFEST"],
    )


@pytest.fixture(scope="module")
def silver_frames(spark_session, silver_manifest):
    return {
        name: spark_session.read.parquet(metadata["destination"])
        for name, metadata in silver_manifest["tables"].items()
    }


def test_distributed_master(spark_session):
    assert spark_session.sparkContext.master.startswith("spark://")


def test_silver_publication(silver_manifest):
    assert silver_manifest["status"] == "passed"
    assert silver_manifest["roundtrip_verified"]
    assert silver_manifest["quality_gate"]["failed_checks"] == 0


def test_silver_manifest_identity(silver_manifest):
    assert silver_manifest["manifest_uri"] == os.environ["NEXUS_SILVER_MANIFEST"]


def test_gold_publication(gold_manifest):
    assert gold_manifest["status"] == "passed"
    assert gold_manifest["total_datasets"] == 9
    assert gold_manifest["roundtrip_verified"]


def test_gold_manifest_identity(gold_manifest):
    assert gold_manifest["manifest_uri"] == os.environ["NEXUS_GOLD_MANIFEST"]


def test_medallion_lineage(silver_manifest, gold_manifest):
    assert gold_manifest["source_manifest"] == silver_manifest["manifest_uri"]
    assert gold_manifest["run_id"] == silver_manifest["run_id"]


def test_gold_reconciliation(gold_manifest):
    assert gold_manifest["reconciliation"]["failed_checks"] == 0


@pytest.mark.parametrize(
    "table",
    ["customers", "products", "orders", "order_items", "payments"],
)
def test_silver_record_counts(table, silver_frames, silver_manifest):
    assert (
        silver_frames[table].count()
        == silver_manifest["tables"][table]["silver_records"]
    )


@pytest.mark.parametrize(
    "table,key",
    [
        ("customers", "customer_id"),
        ("products", "product_id"),
        ("orders", "order_id"),
        ("order_items", "order_item_id"),
        ("payments", "payment_id"),
    ],
)
def test_primary_keys(table, key, silver_frames):
    from pyspark.sql import functions as F

    frame = silver_frames[table]

    assert frame.filter(F.col(key).isNull() | (F.col(key) <= 0)).count() == 0

    assert frame.groupBy(key).count().filter(F.col("count") > 1).count() == 0


@pytest.mark.parametrize(
    "child,parent,key",
    [
        ("orders", "customers", "customer_id"),
        ("order_items", "orders", "order_id"),
        ("order_items", "products", "product_id"),
        ("payments", "orders", "order_id"),
    ],
)
def test_foreign_keys(child, parent, key, silver_frames):
    assert (
        silver_frames[child]
        .join(
            silver_frames[parent].select(key),
            key,
            "left_anti",
        )
        .count()
        == 0
    )


def test_total_source_records(silver_manifest, silver_frames):
    actual = sum(frame.count() for frame in silver_frames.values())

    assert actual == silver_manifest["total_records"]
    assert actual >= int(os.getenv("NEXUS_MIN_SOURCE_RECORDS", "1000000"))


def test_exact_financial_reconciliation(silver_frames):
    from pyspark.sql import functions as F

    orders = silver_frames["orders"].agg(F.sum("total_amount")).first()[0]

    items = silver_frames["order_items"].agg(F.sum("line_total")).first()[0]

    payments = silver_frames["payments"].agg(F.sum("amount")).first()[0]

    assert isinstance(orders, Decimal)
    assert orders == items == payments


def test_line_total_calculation(silver_frames):
    from pyspark.sql import functions as F

    frame = silver_frames["order_items"]

    expected = (F.col("quantity") * F.col("unit_price")).cast("decimal(28,2)")

    assert frame.filter(~F.col("line_total").eqNullSafe(expected)).count() == 0


def test_inventory_value_calculation(silver_frames):
    from pyspark.sql import functions as F

    frame = silver_frames["products"]

    expected = (F.col("stock_quantity") * F.col("unit_price")).cast("decimal(28,2)")

    assert frame.filter(~F.col("inventory_value").eqNullSafe(expected)).count() == 0


def test_payment_cardinality(silver_frames):
    from pyspark.sql import functions as F

    orders = silver_frames["orders"]
    payments = silver_frames["payments"].groupBy("order_id").count()

    invalid = orders.join(
        payments,
        "order_id",
        "left",
    ).filter(F.col("count").isNull() | (F.col("count") != 1))

    assert invalid.count() == 0


def test_order_partition_columns(silver_frames):
    from pyspark.sql import functions as F

    frame = silver_frames["orders"]

    invalid = frame.filter(
        ~F.col("order_year").eqNullSafe(F.year("order_date"))
        | ~F.col("order_month").eqNullSafe(F.month("order_date"))
        | ~F.col("order_day").eqNullSafe(F.to_date("order_date"))
    )

    assert invalid.count() == 0


@pytest.mark.parametrize(
    "dataset",
    [
        "daily_sales",
        "monthly_sales",
        "product_performance",
        "category_performance",
        "customer_analytics",
        "city_performance",
        "payment_analytics",
        "order_status_summary",
        "business_kpis",
    ],
)
def test_gold_dataset_counts(dataset, spark_session, gold_manifest):
    metadata = gold_manifest["datasets"][dataset]

    frame = spark_session.read.parquet(metadata["destination"])

    assert frame.count() == metadata["records"]
    assert metadata["roundtrip_verified"]


def test_invalid_numeric_values(spark_session):
    from processing.spark.validation.quality import invalid_type

    frame = spark_session.createDataFrame(
        [("12.50",), ("abc",), ("12.345",), ("-1.00",)],
        ["amount"],
    )

    assert frame.filter(invalid_type("amount", "decimal(18,2)")).count() == 3


def test_duplicate_detection(spark_session):
    from pyspark.sql import functions as F

    frame = spark_session.createDataFrame(
        [(1,), (1,), (2,)],
        ["id"],
    )

    assert frame.groupBy("id").count().filter(F.col("count") > 1).count() == 1


def test_orphan_detection(spark_session):
    parent = spark_session.createDataFrame(
        [(1,), (2,)],
        ["id"],
    )

    child = spark_session.createDataFrame(
        [(1,), (2,), (999,)],
        ["id"],
    )

    result = child.join(parent, "id", "left_anti").collect()

    assert [row.id for row in result] == [999]


def test_manifest_publication_safety(spark_session):
    from processing.spark.jobs.bronze_to_silver import publish_manifest

    destination = f"s3a://nexus-silver/integration-tests/{uuid4().hex}"

    uri = f"{destination}/manifest.json"

    report = {
        "status": "passed",
        "manifest_uri": uri,
        "test": True,
    }

    path = spark_session._jvm.org.apache.hadoop.fs.Path(destination)

    filesystem = path.getFileSystem(spark_session._jsc.hadoopConfiguration())

    try:
        publish_manifest(spark_session, destination, report)

        assert read_manifest(spark_session, uri) == report

        with pytest.raises(Exception):
            publish_manifest(
                spark_session,
                destination,
                {"status": "different"},
            )

        assert read_manifest(spark_session, uri) == report

    finally:
        filesystem.delete(path, True)
