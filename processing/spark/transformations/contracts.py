"""Contracts for Silver-layer datasets."""

import re

from processing.spark.validation.schemas import TABLE_SCHEMAS

COMPRESSION_CODEC = "snappy"

DERIVED_COLUMNS = {
    "customers": {},
    "products": {
        "inventory_value": "decimal(28,2)",
    },
    "orders": {
        "order_day": "date",
        "order_year": "integer",
        "order_month": "integer",
    },
    "order_items": {
        "line_total": "decimal(28,2)",
    },
    "payments": {},
}

PARTITION_COLUMNS = {
    "customers": (),
    "products": (),
    "orders": ("order_year", "order_month"),
    "order_items": (),
    "payments": (),
}

OUTPUT_PARTITIONS = {
    "customers": 1,
    "products": 1,
    "orders": 4,
    "order_items": 4,
    "payments": 2,
}


def expected_schema(table):
    """Return the complete Silver schema."""

    return {
        **TABLE_SCHEMAS[table],
        **DERIVED_COLUMNS[table],
    }


def silver_path(bucket, workload, run_id, transformation_id):
    """Build an isolated Silver publication path."""

    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("Invalid Silver bucket.")

    for value in (workload, run_id, transformation_id):
        if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
            raise ValueError("Invalid publication identifier.")

    return f"s3a://{bucket}/workloads/{workload}/{run_id}/{transformation_id}"


def storage_reduction_percent(source_bytes, output_bytes):
    """Calculate the storage reduction percentage."""

    if source_bytes <= 0 or output_bytes < 0:
        raise ValueError("Invalid storage sizes.")

    return round(
        (1 - output_bytes / source_bytes) * 100,
        4,
    )
