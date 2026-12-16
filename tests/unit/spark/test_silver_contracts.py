"""Unit tests for Silver-layer transformation contracts."""

import pytest

from processing.spark.transformations.contracts import (
    COMPRESSION_CODEC,
    DERIVED_COLUMNS,
    OUTPUT_PARTITIONS,
    PARTITION_COLUMNS,
    expected_schema,
    silver_path,
    storage_reduction_percent,
)
from processing.spark.validation.schemas import TABLE_SCHEMAS


def test_compression():
    assert COMPRESSION_CODEC == "snappy"


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_original_columns_preserved(table):
    schema = expected_schema(table)

    for column, data_type in TABLE_SCHEMAS[table].items():
        assert schema[column] == data_type


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_derived_columns(table):
    schema = expected_schema(table)

    for column, data_type in DERIVED_COLUMNS[table].items():
        assert schema[column] == data_type


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_partition_columns_exist(table):
    schema = expected_schema(table)

    for column in PARTITION_COLUMNS[table]:
        assert column in schema


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_positive_output_partitions(table):
    assert OUTPUT_PARTITIONS[table] > 0


def test_order_partitioning():
    assert PARTITION_COLUMNS["orders"] == (
        "order_year",
        "order_month",
    )


def test_inventory_precision():
    assert expected_schema("products")["inventory_value"] == ("decimal(28,2)")


def test_line_total_precision():
    assert expected_schema("order_items")["line_total"] == ("decimal(28,2)")


def test_order_day_type():
    assert expected_schema("orders")["order_day"] == "date"


def test_valid_silver_path():
    assert silver_path(
        "nexus-silver",
        "ecommerce-1m",
        "run-123",
        "transform-456",
    ) == ("s3a://nexus-silver/workloads/ecommerce-1m/run-123/transform-456")


@pytest.mark.parametrize(
    "value",
    ["", "../test", "a/b", "a b", "s3a://bucket"],
)
def test_invalid_workload(value):
    with pytest.raises(ValueError):
        silver_path(
            "nexus-silver",
            value,
            "run-123",
            "transform-456",
        )


@pytest.mark.parametrize(
    "bucket",
    ["", "INVALID", "a/b", "s3a://bucket"],
)
def test_invalid_bucket(bucket):
    with pytest.raises(ValueError):
        silver_path(
            bucket,
            "ecommerce-1m",
            "run-123",
            "transform-456",
        )


@pytest.mark.parametrize(
    "source,output,expected",
    [
        (100, 50, 50.0),
        (100, 25, 75.0),
        (100, 100, 0.0),
        (100, 125, -25.0),
        (100, 0, 100.0),
    ],
)
def test_storage_reduction(source, output, expected):
    assert (
        storage_reduction_percent(
            source,
            output,
        )
        == expected
    )


@pytest.mark.parametrize(
    "source,output",
    [(0, 10), (-1, 10), (100, -1)],
)
def test_invalid_storage_sizes(source, output):
    with pytest.raises(ValueError):
        storage_reduction_percent(source, output)
