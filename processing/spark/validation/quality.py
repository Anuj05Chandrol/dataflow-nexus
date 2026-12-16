"""Distributed data quality checks using Spark DataFrames."""

from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import functions as F

from processing.spark.validation.schemas import (
    CATEGORIES,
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


def invalid_count(condition):
    """Aggregate invalid rows without collecting source records."""

    return F.coalesce(
        F.sum(F.when(condition, 1).otherwise(0)),
        F.lit(0),
    )


def invalid_type(column, data_type):
    """Detect invalid values before decimal rounding or casting."""

    raw = F.col(column)

    casted = F.expr(f"try_cast(`{column}` AS {data_type})")

    condition = casted.isNull()

    if data_type.startswith("decimal"):
        condition = condition | ~raw.rlike(MONEY_PATTERN)

    elif data_type in ("integer", "long"):
        condition = condition | ~raw.rlike(INTEGER_PATTERN)

    return condition


def validate_workload(spark, manifest, source_uri):
    """Validate source tables and relational business rules."""

    started = perf_counter()

    checks = []
    tables = {}
    frames = {}

    def record(name, violations):
        violations = int(violations)

        checks.append(
            {
                "check": name,
                "violations": violations,
                "status": "passed" if violations == 0 else "failed",
            }
        )

        print(f"CHECK {name}: {violations:,} violations")

    def count_check(name, dataframe):
        record(name, dataframe.count())

    try:
        spark.conf.set(
            "spark.sql.csv.parser.columnPruning.enabled",
            "false",
        )

        for table, schema in TABLE_SCHEMAS.items():
            print(f"VALIDATING TABLE: {table}")

            raw = (
                spark.read.option("header", True)
                .option("mode", "FAILFAST")
                .csv(f"{source_uri}/{table}.csv")
            )

            validate_columns(table, raw.columns)

            expressions = [F.count("*").alias("records")]

            for column, data_type in schema.items():
                value = F.col(column)

                expressions.append(
                    invalid_count(value.isNull() | (F.trim(value) == "")).alias(
                        f"missing_{column}"
                    )
                )

                if data_type != "string":
                    expressions.append(
                        invalid_count(invalid_type(column, data_type)).alias(
                            f"invalid_{column}"
                        )
                    )

            stats = raw.agg(*expressions).first().asDict()

            actual = stats.pop("records")

            expected = manifest["files"][table]["records"]

            tables[table] = {
                "records": actual,
                "expected_records": expected,
                "input_partitions": raw.rdd.getNumPartitions(),
            }

            record(
                f"{table}.record_count",
                abs(actual - expected),
            )

            for name, value in stats.items():
                record(f"{table}.{name}", value)

            frame = raw.select(
                *[
                    F.expr(f"try_cast(`{column}` AS {data_type})").alias(column)
                    for column, data_type in schema.items()
                ]
            ).persist(StorageLevel.MEMORY_AND_DISK)

            frames[table] = frame

            key = PRIMARY_KEYS[table]

            count_check(
                f"{table}.duplicate_primary_keys",
                frame.groupBy(key).count().filter(F.col("count") > 1),
            )

            count_check(
                f"{table}.nonpositive_primary_keys",
                frame.filter(F.col(key) <= 0),
            )

        customers = frames["customers"]
        products = frames["products"]
        orders = frames["orders"]
        items = frames["order_items"]
        payments = frames["payments"]

        for child, column, parent, parent_key in FOREIGN_KEYS:
            references = frames[parent].select(F.col(parent_key).alias(column))

            count_check(
                f"{child}.{column}.foreign_key",
                frames[child].join(
                    references,
                    column,
                    "left_anti",
                ),
            )

        count_check(
            "customers.duplicate_emails",
            customers.groupBy(F.lower(F.trim("email")))
            .count()
            .filter(F.col("count") > 1),
        )

        count_check(
            "customers.invalid_email",
            customers.filter(~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")),
        )

        count_check(
            "products.invalid_category",
            products.filter(~F.col("category").isin(*CATEGORIES)),
        )

        count_check(
            "products.invalid_price",
            products.filter(F.col("unit_price") <= 0),
        )

        count_check(
            "products.invalid_stock",
            products.filter(F.col("stock_quantity") < 0),
        )

        count_check(
            "orders.invalid_status",
            orders.filter(~F.col("status").isin(*ORDER_STATUSES)),
        )

        count_check(
            "orders.invalid_total",
            orders.filter(F.col("total_amount") <= 0),
        )

        count_check(
            "order_items.invalid_quantity",
            items.filter(F.col("quantity") <= 0),
        )

        count_check(
            "order_items.invalid_price",
            items.filter(F.col("unit_price") <= 0),
        )

        count_check(
            "order_items.duplicate_order_product",
            items.groupBy("order_id", "product_id").count().filter(F.col("count") > 1),
        )

        count_check(
            "payments.invalid_method",
            payments.filter(~F.col("payment_method").isin(*PAYMENT_METHODS)),
        )

        count_check(
            "payments.invalid_status",
            payments.filter(~F.col("payment_status").isin(*PAYMENT_STATUSES)),
        )

        count_check(
            "payments.invalid_amount",
            payments.filter(F.col("amount") <= 0),
        )

        count_check(
            "orders.before_customer_creation",
            orders.join(
                customers.select("customer_id", "created_at"),
                "customer_id",
            ).filter(F.col("order_date") < F.col("created_at")),
        )

        item_totals = items.groupBy("order_id").agg(
            F.sum(F.col("quantity") * F.col("unit_price")).alias("calculated_total"),
            F.count("*").alias("item_count"),
        )

        order_reconciliation = orders.join(
            item_totals,
            "order_id",
            "left",
        )

        count_check(
            "orders.missing_items",
            order_reconciliation.filter(F.col("item_count").isNull()),
        )

        count_check(
            "orders.total_reconciliation",
            order_reconciliation.filter(
                ~F.col("total_amount").eqNullSafe(F.col("calculated_total"))
            ),
        )

        payment_totals = payments.groupBy("order_id").agg(
            F.sum("amount").alias("payment_total"),
            F.count("*").alias("payment_count"),
        )

        payment_reconciliation = orders.join(
            payment_totals,
            "order_id",
            "left",
        )

        count_check(
            "orders.payment_cardinality",
            payment_reconciliation.filter(
                F.col("payment_count").isNull() | (F.col("payment_count") != 1)
            ),
        )

        count_check(
            "orders.payment_reconciliation",
            payment_reconciliation.filter(
                ~F.col("total_amount").eqNullSafe(F.col("payment_total"))
            ),
        )

        payment_rules = payments.join(
            orders.select("order_id", "status"),
            "order_id",
        )

        valid_payment = (
            F.when(
                F.col("status") == "returned",
                F.col("payment_status") == "refunded",
            )
            .when(
                F.col("status") == "cancelled",
                F.col("payment_status").isin("failed", "refunded"),
            )
            .when(
                F.col("status") == "pending",
                F.col("payment_status") == "pending",
            )
            .when(
                (F.col("status") == "shipped")
                & (F.col("payment_method") == "Cash on Delivery"),
                F.col("payment_status") == "pending",
            )
            .otherwise(F.col("payment_status") == "successful")
        )

        count_check(
            "payments.order_status_consistency",
            payment_rules.filter(~F.coalesce(valid_payment, F.lit(False))),
        )

        total_records = sum(item["records"] for item in tables.values())

        record(
            "workload.total_record_count",
            abs(total_records - manifest["total_records"]),
        )

        failed = sum(item["status"] == "failed" for item in checks)

        elapsed = perf_counter() - started

        return {
            "status": "passed" if failed == 0 else "failed",
            "workload": manifest["workload"],
            "run_id": manifest["run_id"],
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "total_records": total_records,
            "total_checks": len(checks),
            "passed_checks": len(checks) - failed,
            "failed_checks": failed,
            "total_violations": sum(item["violations"] for item in checks),
            "execution_seconds": round(elapsed, 4),
            "records_per_second": round(total_records / elapsed, 2),
            "tables": tables,
            "checks": checks,
        }

    finally:
        for frame in frames.values():
            frame.unpersist()
