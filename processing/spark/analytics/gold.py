"""Distributed analytical aggregations over Silver datasets."""

from decimal import Decimal
from functools import reduce
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import functions as F

from processing.spark.analytics.contracts import (
    COMPRESSION_CODEC,
    GOLD_DATASETS,
    GOLD_KEYS,
    MONEY_TYPE,
    OUTPUT_PARTITIONS,
    SOURCE_TABLES,
    reconcile_amounts,
)
from processing.spark.transformations.silver import (
    parquet_storage_stats,
    verify_schema,
)


def money_sum(column):
    """Return a fixed-precision financial sum."""

    return F.coalesce(
        F.sum(column).cast(MONEY_TYPE),
        F.lit(0).cast(MONEY_TYPE),
    )


def read_silver_tables(spark, manifest):
    """Read and validate all five Silver datasets."""

    frames = {}

    try:
        for table in SOURCE_TABLES:
            metadata = manifest["tables"][table]

            if metadata["status"] != "passed":
                raise RuntimeError(f"{table}: Silver verification failed.")

            if not metadata["roundtrip_verified"]:
                raise RuntimeError(f"{table}: Silver round-trip unavailable.")

            destination = metadata["destination"]

            expected = f"{manifest['destination_uri']}/{table}"

            if destination != expected:
                raise RuntimeError(f"{table}: Silver path mismatch.")

            frame = spark.read.parquet(destination)

            verify_schema(table, frame)

            frame = frame.persist(StorageLevel.MEMORY_AND_DISK)

            frames[table] = frame

            count = frame.count()

            if count != metadata["silver_records"]:
                raise RuntimeError(f"{table}: Silver record count mismatch.")

            print(f"LOADED SILVER {table}: {count:,}")

        return frames

    except Exception:
        for frame in frames.values():
            frame.unpersist()
        raise


def build_daily_sales(orders):
    """Aggregate order value by calendar day."""

    return orders.groupBy("order_day").agg(
        F.count("*").alias("order_count"),
        F.countDistinct("customer_id").alias("unique_customers"),
        money_sum("total_amount").alias("gross_order_value"),
        F.avg("total_amount").cast("decimal(28,2)").alias("average_order_value"),
    )


def build_monthly_sales(orders):
    """Aggregate order value by calendar month."""

    return orders.groupBy(
        "order_year",
        "order_month",
    ).agg(
        F.count("*").alias("order_count"),
        F.countDistinct("customer_id").alias("unique_customers"),
        money_sum("total_amount").alias("gross_order_value"),
        F.avg("total_amount").cast("decimal(28,2)").alias("average_order_value"),
    )


def build_product_performance(products, items):
    """Calculate product-level demand and order value."""

    metrics = items.groupBy("product_id").agg(
        F.sum("quantity").alias("units_ordered"),
        F.count("*").alias("order_line_count"),
        F.countDistinct("order_id").alias("order_count"),
        money_sum("line_total").alias("gross_item_value"),
    )

    return (
        products.select(
            "product_id",
            "product_name",
            "category",
            "unit_price",
            "stock_quantity",
            "inventory_value",
        )
        .join(metrics, "product_id", "left")
        .fillna(
            0,
            subset=[
                "units_ordered",
                "order_line_count",
                "order_count",
                "gross_item_value",
            ],
        )
    )


def build_category_performance(products, items):
    """Calculate category-level sales activity."""

    joined = items.join(
        products.select("product_id", "category"),
        "product_id",
        "inner",
    )

    return joined.groupBy("category").agg(
        F.countDistinct("product_id").alias("products_ordered"),
        F.sum("quantity").alias("units_ordered"),
        F.count("*").alias("order_line_count"),
        F.countDistinct("order_id").alias("order_count"),
        money_sum("line_total").alias("gross_item_value"),
    )


def build_customer_analytics(customers, orders):
    """Calculate customer lifetime order activity."""

    metrics = orders.groupBy("customer_id").agg(
        F.count("*").alias("order_count"),
        money_sum("total_amount").alias("lifetime_order_value"),
        F.avg("total_amount").cast("decimal(28,2)").alias("average_order_value"),
        F.min("order_day").alias("first_order_date"),
        F.max("order_day").alias("last_order_date"),
    )

    return (
        customers.select("customer_id", "city")
        .join(metrics, "customer_id", "left")
        .fillna(
            0,
            subset=[
                "order_count",
                "lifetime_order_value",
                "average_order_value",
            ],
        )
        .withColumn(
            "customer_segment",
            F.when(
                F.col("order_count") == 0,
                F.lit("inactive"),
            )
            .when(
                F.col("order_count") == 1,
                F.lit("one_time"),
            )
            .otherwise(F.lit("repeat")),
        )
    )


def build_city_performance(customers, orders):
    """Calculate order activity by customer city."""

    joined = orders.join(
        customers.select("customer_id", "city"),
        "customer_id",
        "inner",
    )

    return joined.groupBy("city").agg(
        F.count("*").alias("order_count"),
        F.countDistinct("customer_id").alias("unique_customers"),
        money_sum("total_amount").alias("gross_order_value"),
    )


def build_payment_analytics(payments):
    """Summarize payments by method and status."""

    return payments.groupBy(
        "payment_method",
        "payment_status",
    ).agg(
        F.count("*").alias("payment_count"),
        F.countDistinct("order_id").alias("order_count"),
        money_sum("amount").alias("payment_value"),
    )


def build_order_status_summary(orders):
    """Summarize order fulfillment states."""

    return orders.groupBy("status").agg(
        F.count("*").alias("order_count"),
        money_sum("total_amount").alias("gross_order_value"),
    )


def build_business_kpis(frames):
    """Build a one-row executive KPI dataset."""

    orders = frames["orders"]

    order_metrics = orders.agg(
        F.count("*").alias("total_orders"),
        F.countDistinct("customer_id").alias("active_customers"),
        money_sum("total_amount").alias("gross_order_value"),
        F.avg("total_amount").cast("decimal(28,2)").alias("average_order_value"),
        F.min("order_day").alias("first_order_date"),
        F.max("order_day").alias("last_order_date"),
    )

    customer_metrics = frames["customers"].agg(F.count("*").alias("total_customers"))

    product_metrics = frames["products"].agg(
        F.count("*").alias("total_products"),
        money_sum("inventory_value").alias("total_inventory_value"),
    )

    item_metrics = frames["order_items"].agg(
        F.count("*").alias("total_order_lines"),
        F.sum("quantity").alias("total_units_ordered"),
        money_sum("line_total").alias("gross_item_value"),
    )

    payment_metrics = frames["payments"].agg(
        F.count("*").alias("total_payments"),
        money_sum("amount").alias("total_payment_value"),
    )

    return reduce(
        lambda left, right: left.crossJoin(right),
        [
            order_metrics,
            customer_metrics,
            product_metrics,
            item_metrics,
            payment_metrics,
        ],
    )


def build_gold_datasets(frames):
    """Create all nine analytical datasets."""

    customers = frames["customers"]
    products = frames["products"]
    orders = frames["orders"]
    items = frames["order_items"]
    payments = frames["payments"]

    return {
        "daily_sales": build_daily_sales(orders),
        "monthly_sales": build_monthly_sales(orders),
        "product_performance": (build_product_performance(products, items)),
        "category_performance": (build_category_performance(products, items)),
        "customer_analytics": (build_customer_analytics(customers, orders)),
        "city_performance": (build_city_performance(customers, orders)),
        "payment_analytics": (build_payment_analytics(payments)),
        "order_status_summary": (build_order_status_summary(orders)),
        "business_kpis": build_business_kpis(frames),
    }


def validate_grain(name, frame):
    """Ensure every analytical key is unique and non-null."""

    keys = GOLD_KEYS[name]

    if not keys:
        if frame.count() != 1:
            raise RuntimeError("Business KPIs must contain exactly one row.")
        return

    missing_key = reduce(
        lambda left, right: left | right,
        [F.col(key).isNull() for key in keys],
    )

    if frame.filter(missing_key).limit(1).count():
        raise RuntimeError(f"{name}: null analytical key.")

    duplicates = (
        frame.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count()
    )

    if duplicates:
        raise RuntimeError(f"{name}: duplicate analytical key.")


def sum_value(frame, column):
    """Return an exact aggregate value."""

    result = frame.agg(money_sum(column).alias("value")).first()

    return result["value"]


def reconcile_gold(frames, datasets):
    """Reconcile analytical totals against Silver data."""

    order_value = sum_value(
        frames["orders"],
        "total_amount",
    )

    item_value = sum_value(
        frames["order_items"],
        "line_total",
    )

    payment_value = sum_value(
        frames["payments"],
        "amount",
    )

    order_count = frames["orders"].count()

    item_count = frames["order_items"].count()

    payment_count = frames["payments"].count()

    checks = {}

    def check(name, actual, expected):
        passed = reconcile_amounts(actual, expected)

        checks[name] = {
            "actual": str(actual),
            "expected": str(expected),
            "passed": passed,
        }

        if not passed:
            raise RuntimeError(
                f"Reconciliation failed: {name}. Actual={actual}, expected={expected}"
            )

        print(f"RECONCILED: {name}")

    for name in (
        "daily_sales",
        "monthly_sales",
        "city_performance",
        "order_status_summary",
    ):
        check(
            f"{name}.order_value",
            sum_value(
                datasets[name],
                "gross_order_value",
            ),
            order_value,
        )

        check(
            f"{name}.order_count",
            sum_value(datasets[name], "order_count"),
            order_count,
        )

    for name in (
        "product_performance",
        "category_performance",
    ):
        check(
            f"{name}.item_value",
            sum_value(
                datasets[name],
                "gross_item_value",
            ),
            item_value,
        )

        check(
            f"{name}.line_count",
            sum_value(
                datasets[name],
                "order_line_count",
            ),
            item_count,
        )

    check(
        "customer_analytics.order_value",
        sum_value(
            datasets["customer_analytics"],
            "lifetime_order_value",
        ),
        order_value,
    )

    check(
        "customer_analytics.order_count",
        sum_value(
            datasets["customer_analytics"],
            "order_count",
        ),
        order_count,
    )

    check(
        "customer_analytics.customer_count",
        datasets["customer_analytics"].count(),
        frames["customers"].count(),
    )

    check(
        "product_performance.product_count",
        datasets["product_performance"].count(),
        frames["products"].count(),
    )

    check(
        "payment_analytics.payment_value",
        sum_value(
            datasets["payment_analytics"],
            "payment_value",
        ),
        payment_value,
    )

    check(
        "payment_analytics.payment_count",
        sum_value(
            datasets["payment_analytics"],
            "payment_count",
        ),
        payment_count,
    )

    check(
        "silver.orders_vs_items",
        order_value,
        item_value,
    )

    kpis = datasets["business_kpis"].first()

    check(
        "business_kpis.order_value",
        kpis["gross_order_value"],
        order_value,
    )

    check(
        "business_kpis.item_value",
        kpis["gross_item_value"],
        item_value,
    )

    check(
        "business_kpis.payment_value",
        kpis["total_payment_value"],
        payment_value,
    )

    check(
        "business_kpis.order_count",
        kpis["total_orders"],
        order_count,
    )

    check(
        "business_kpis.customer_count",
        kpis["total_customers"],
        frames["customers"].count(),
    )

    check(
        "business_kpis.product_count",
        kpis["total_products"],
        frames["products"].count(),
    )

    check(
        "business_kpis.payment_count",
        kpis["total_payments"],
        payment_count,
    )

    check(
        "business_kpis.order_line_count",
        kpis["total_order_lines"],
        item_count,
    )

    return {
        "status": "passed",
        "total_checks": len(checks),
        "passed_checks": len(checks),
        "failed_checks": 0,
        "checks": checks,
    }


def publish_gold(
    spark,
    frames,
    destination_uri,
):
    """Validate, write and reconcile all Gold datasets."""

    started = perf_counter()

    datasets = build_gold_datasets(frames)

    results = {}
    restored_datasets = {}

    try:
        for name in GOLD_DATASETS:
            table_started = perf_counter()

            print(f"BUILDING GOLD DATASET: {name}")

            frame = datasets[name].persist(StorageLevel.MEMORY_AND_DISK)

            datasets[name] = frame

            count = frame.count()

            if count == 0:
                raise RuntimeError(f"{name}: empty analytical dataset.")

            validate_grain(name, frame)

            destination = f"{destination_uri}/{name}"

            (
                frame.coalesce(OUTPUT_PARTITIONS[name])
                .write.mode("errorifexists")
                .option("compression", COMPRESSION_CODEC)
                .parquet(destination)
            )

            restored = spark.read.parquet(destination)

            if dict(frame.dtypes) != dict(restored.dtypes):
                raise RuntimeError(f"{name}: Parquet schema mismatch.")

            restored_count = restored.count()

            if restored_count != count:
                raise RuntimeError(f"{name}: record count mismatch.")

            missing = frame.exceptAll(restored.select(*frame.columns)).count()

            extra = restored.select(*frame.columns).exceptAll(frame).count()

            if missing or extra:
                raise RuntimeError(f"{name}: round-trip mismatch.")

            storage = parquet_storage_stats(
                spark,
                destination,
            )

            restored_datasets[name] = restored

            results[name] = {
                "status": "passed",
                "records": count,
                "missing_records": missing,
                "extra_records": extra,
                "schema": dict(restored.dtypes),
                "destination": destination,
                "grain": list(GOLD_KEYS[name]),
                "roundtrip_verified": True,
                "execution_seconds": round(
                    perf_counter() - table_started,
                    4,
                ),
                **storage,
            }

            frame.unpersist()

            print(f"VERIFIED GOLD {name}: {count:,}")

        print("===== GOLD FINANCIAL RECONCILIATION =====")

        reconciliation = reconcile_gold(
            frames,
            restored_datasets,
        )

        kpis = restored_datasets["business_kpis"].first().asDict()

        kpis = {
            key: (
                str(value)
                if isinstance(value, Decimal) or hasattr(value, "isoformat")
                else value
            )
            for key, value in kpis.items()
        }

        total_bytes = sum(result["parquet_bytes"] for result in results.values())

        return {
            "status": "passed",
            "total_datasets": len(results),
            "total_gold_records": sum(result["records"] for result in results.values()),
            "total_parquet_files": sum(
                result["parquet_files"] for result in results.values()
            ),
            "total_parquet_bytes": total_bytes,
            "total_size_mib": round(
                total_bytes / 1048576,
                4,
            ),
            "execution_seconds": round(
                perf_counter() - started,
                4,
            ),
            "format": "parquet",
            "compression": COMPRESSION_CODEC,
            "roundtrip_verified": True,
            "reconciliation": reconciliation,
            "business_kpis": kpis,
            "datasets": results,
        }

    finally:
        for frame in datasets.values():
            frame.unpersist()
