"""Unit tests for distributed quality schema contracts."""

import re

import pytest

from processing.spark.validation.schemas import (
    FOREIGN_KEYS,
    INTEGER_PATTERN,
    MONEY_PATTERN,
    ORDER_STATUSES,
    PAYMENT_METHODS,
    PAYMENT_STATUSES,
    PRIMARY_KEYS,
    TABLE_SCHEMAS,
    validate_columns,
)


def test_table_count():
    assert len(TABLE_SCHEMAS) == 5


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_schema_column_count(table):
    assert len(TABLE_SCHEMAS[table]) == 5


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_primary_key_exists(table):
    assert PRIMARY_KEYS[table] in TABLE_SCHEMAS[table]


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_valid_columns(table):
    validate_columns(table, list(TABLE_SCHEMAS[table]))


@pytest.mark.parametrize("table", TABLE_SCHEMAS)
def test_missing_columns(table):
    with pytest.raises(ValueError):
        validate_columns(table, [])


def test_unexpected_column():
    columns = list(TABLE_SCHEMAS["orders"]) + ["unexpected"]

    with pytest.raises(ValueError):
        validate_columns("orders", columns)


def test_foreign_key_contracts():
    for child, column, parent, key in FOREIGN_KEYS:
        assert column in TABLE_SCHEMAS[child]
        assert key in TABLE_SCHEMAS[parent]


@pytest.mark.parametrize(
    "value",
    ["0", "1", "199.99", "100.0", "0.01"],
)
def test_valid_money(value):
    assert re.fullmatch(MONEY_PATTERN, value)


@pytest.mark.parametrize(
    "value",
    ["-1", "NaN", "Infinity", "abc", "1.001", "", "1e3"],
)
def test_invalid_money(value):
    assert not re.fullmatch(MONEY_PATTERN, value)


@pytest.mark.parametrize("value", ["0", "1", "250000"])
def test_valid_integer(value):
    assert re.fullmatch(INTEGER_PATTERN, value)


@pytest.mark.parametrize("value", ["-1", "1.5", "abc", ""])
def test_invalid_integer(value):
    assert not re.fullmatch(INTEGER_PATTERN, value)


def test_order_statuses():
    assert set(ORDER_STATUSES) == {
        "completed",
        "shipped",
        "pending",
        "cancelled",
        "returned",
    }


def test_payment_statuses():
    assert set(PAYMENT_STATUSES) == {
        "successful",
        "pending",
        "failed",
        "refunded",
    }


def test_payment_methods():
    assert len(PAYMENT_METHODS) == 5


def test_money_schema():
    assert TABLE_SCHEMAS["orders"]["total_amount"] == "decimal(18,2)"
    assert TABLE_SCHEMAS["payments"]["amount"] == "decimal(18,2)"
    assert TABLE_SCHEMAS["order_items"]["unit_price"] == "decimal(18,2)"
