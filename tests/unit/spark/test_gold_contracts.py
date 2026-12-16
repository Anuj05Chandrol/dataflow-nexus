"""Unit tests for Gold analytical contracts."""

from decimal import Decimal

import pytest

from processing.spark.analytics.contracts import (
    COMPRESSION_CODEC,
    GOLD_DATASETS,
    GOLD_KEYS,
    MONEY_TYPE,
    OUTPUT_PARTITIONS,
    SOURCE_TABLES,
    gold_path,
    percentage,
    reconcile_amounts,
)


def test_dataset_count():
    assert len(GOLD_DATASETS) == 9


def test_dataset_names_unique():
    assert len(set(GOLD_DATASETS)) == 9


def test_source_table_count():
    assert len(SOURCE_TABLES) == 5


def test_compression():
    assert COMPRESSION_CODEC == "snappy"


def test_money_precision():
    assert MONEY_TYPE == "decimal(38,2)"


@pytest.mark.parametrize("dataset", GOLD_DATASETS)
def test_dataset_has_grain(dataset):
    assert dataset in GOLD_KEYS


@pytest.mark.parametrize("dataset", GOLD_DATASETS)
def test_positive_output_partitions(dataset):
    assert OUTPUT_PARTITIONS[dataset] > 0


def test_business_kpi_grain():
    assert GOLD_KEYS["business_kpis"] == ()


def test_monthly_grain():
    assert GOLD_KEYS["monthly_sales"] == (
        "order_year",
        "order_month",
    )


def test_payment_grain():
    assert GOLD_KEYS["payment_analytics"] == (
        "payment_method",
        "payment_status",
    )


def test_valid_gold_path():
    assert gold_path(
        "nexus-gold",
        "ecommerce-1m",
        "run-123",
        "silver-123",
        "gold-123",
    ) == ("s3a://nexus-gold/workloads/ecommerce-1m/run-123/silver-123/gold-123")


@pytest.mark.parametrize(
    "value",
    ["", "../test", "a/b", "a b", "s3a://bucket"],
)
def test_invalid_workload(value):
    with pytest.raises(ValueError):
        gold_path(
            "nexus-gold",
            value,
            "run-123",
            "silver-123",
            "gold-123",
        )


@pytest.mark.parametrize(
    "bucket",
    ["", "INVALID", "a/b", "s3a://bucket"],
)
def test_invalid_bucket(bucket):
    with pytest.raises(ValueError):
        gold_path(
            bucket,
            "ecommerce-1m",
            "run-123",
            "silver-123",
            "gold-123",
        )


@pytest.mark.parametrize(
    "numerator,denominator,expected",
    [
        (0, 0, "0.00"),
        (0, 100, "0.00"),
        (25, 100, "25.00"),
        (100, 100, "100.00"),
        (1, 3, "33.33"),
        (2, 3, "66.67"),
    ],
)
def test_percentage(
    numerator,
    denominator,
    expected,
):
    assert percentage(
        numerator,
        denominator,
    ) == Decimal(expected)


@pytest.mark.parametrize(
    "numerator,denominator",
    [
        (-1, 100),
        (1, -100),
        (101, 100),
        (1, 0),
    ],
)
def test_invalid_percentage(
    numerator,
    denominator,
):
    with pytest.raises(ValueError):
        percentage(numerator, denominator)


@pytest.mark.parametrize(
    "left,right,expected",
    [
        ("100.00", "100.00", True),
        ("100.0", "100.00", True),
        ("100.01", "100.00", False),
        ("0.00", "0", True),
        ("99999999999.99", "99999999999.99", True),
    ],
)
def test_financial_reconciliation(
    left,
    right,
    expected,
):
    assert (
        reconcile_amounts(
            left,
            right,
        )
        is expected
    )
