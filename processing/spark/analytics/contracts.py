"""Contracts for Gold-layer analytical datasets."""

import re
from decimal import Decimal

GOLD_DATASETS = (
    "daily_sales",
    "monthly_sales",
    "product_performance",
    "category_performance",
    "customer_analytics",
    "city_performance",
    "payment_analytics",
    "order_status_summary",
    "business_kpis",
)

SOURCE_TABLES = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
)

COMPRESSION_CODEC = "snappy"

MONEY_TYPE = "decimal(38,2)"

GOLD_KEYS = {
    "daily_sales": ("order_day",),
    "monthly_sales": ("order_year", "order_month"),
    "product_performance": ("product_id",),
    "category_performance": ("category",),
    "customer_analytics": ("customer_id",),
    "city_performance": ("city",),
    "payment_analytics": (
        "payment_method",
        "payment_status",
    ),
    "order_status_summary": ("status",),
    "business_kpis": (),
}

OUTPUT_PARTITIONS = {
    "daily_sales": 1,
    "monthly_sales": 1,
    "product_performance": 1,
    "category_performance": 1,
    "customer_analytics": 2,
    "city_performance": 1,
    "payment_analytics": 1,
    "order_status_summary": 1,
    "business_kpis": 1,
}


def gold_path(
    bucket,
    workload,
    run_id,
    transformation_id,
    analytics_id,
):
    """Build an isolated Gold publication path."""

    if not re.fullmatch(
        r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]",
        bucket,
    ):
        raise ValueError("Invalid Gold bucket.")

    for value in (
        workload,
        run_id,
        transformation_id,
        analytics_id,
    ):
        if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
            raise ValueError("Invalid publication identifier.")

    return (
        f"s3a://{bucket}/workloads/"
        f"{workload}/{run_id}/"
        f"{transformation_id}/{analytics_id}"
    )


def percentage(numerator, denominator):
    """Calculate a percentage using decimal arithmetic."""

    numerator = Decimal(str(numerator))
    denominator = Decimal(str(denominator))

    if denominator < 0 or numerator < 0:
        raise ValueError("Negative counts are invalid.")

    if numerator > denominator:
        raise ValueError("Numerator exceeds denominator.")

    if denominator == 0:
        return Decimal("0.00")

    return (numerator * Decimal("100") / denominator).quantize(Decimal("0.01"))


def reconcile_amounts(left, right):
    """Compare financial amounts without floating-point loss."""

    return Decimal(str(left)) == Decimal(str(right))
