import json
from time import perf_counter
from uuid import uuid4

from pyspark.sql import functions as F

from processing.spark.connectors.s3a import (
    build_s3a_path,
    get_s3a_config,
)
from processing.spark.session import create_spark_session

TABLES = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
)


def main():
    settings = get_s3a_config()

    spark = create_spark_session(
        app_name="DataFlow Nexus - MinIO S3A Integration",
        enable_s3a=True,
    )

    start_time = perf_counter()

    try:
        print("=" * 60)
        print("DATAFLOW NEXUS - SPARK MINIO INTEGRATION")
        print("=" * 60)

        print(f"Spark version: {spark.version}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(f"S3 endpoint: {settings.endpoint}")

        hadoop_version = (
            spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
        )

        print(f"Hadoop version: {hadoop_version}")

        record_counts = {}
        read_start = perf_counter()

        for table in TABLES:
            source_path = build_s3a_path(
                settings.bronze_bucket,
                f"{table}.csv",
            )

            dataframe = (
                spark.read.option("header", True)
                .option("mode", "FAILFAST")
                .csv(source_path)
            )

            record_count = dataframe.count()

            assert record_count > 0, f"Empty source dataset: {table}"

            record_counts[table] = record_count

            print(f"{table}: {record_count:,} records")

        read_seconds = perf_counter() - read_start

        orders_path = build_s3a_path(
            settings.bronze_bucket,
            "orders.csv",
        )

        orders = (
            spark.read.option("header", True)
            .option("mode", "FAILFAST")
            .csv(orders_path)
        )

        transformed = orders.select(
            F.col("order_id").cast("long"),
            F.col("customer_id").cast("long"),
            F.to_timestamp("order_date").alias("order_date"),
            F.col("status"),
            F.col("total_amount").cast("decimal(14,2)"),
        )

        invalid_records = transformed.filter(
            F.col("order_id").isNull()
            | F.col("customer_id").isNull()
            | F.col("order_date").isNull()
            | F.col("status").isNull()
            | F.col("total_amount").isNull()
        ).count()

        assert invalid_records == 0

        run_id = uuid4().hex

        destination_path = build_s3a_path(
            settings.silver_bucket,
            (f"{settings.test_prefix}/{run_id}/orders"),
        )

        write_start = perf_counter()

        (
            transformed.repartition(2)
            .write.mode("errorifexists")
            .parquet(destination_path)
        )

        write_seconds = perf_counter() - write_start

        restored = spark.read.parquet(destination_path)

        restored_count = restored.count()

        assert restored_count == record_counts["orders"]

        assert restored.schema == transformed.schema or (
            restored.schema.simpleString() == transformed.schema.simpleString()
        )

        missing_records = transformed.exceptAll(restored).count()

        extra_records = restored.exceptAll(transformed).count()

        assert missing_records == 0
        assert extra_records == 0

        total_records = sum(record_counts.values())

        report = {
            "status": "success",
            "spark_version": spark.version,
            "hadoop_version": hadoop_version,
            "master": spark.sparkContext.master,
            "source_tables": len(record_counts),
            "record_counts": record_counts,
            "total_source_records": total_records,
            "orders_written": restored_count,
            "invalid_records": invalid_records,
            "missing_records": missing_records,
            "extra_records": extra_records,
            "read_seconds": round(read_seconds, 4),
            "write_seconds": round(write_seconds, 4),
            "execution_seconds": round(
                perf_counter() - start_time,
                4,
            ),
            "destination": destination_path,
            "roundtrip_verified": True,
        }

        print("\nS3A CONNECTIVITY REPORT")

        print(json.dumps(report, indent=4))

        print("\nSPARK MINIO INTEGRATION: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
