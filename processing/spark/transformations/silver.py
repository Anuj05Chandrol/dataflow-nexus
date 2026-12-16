"""Distributed Bronze-to-Silver transformation engine."""

from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import functions as F

from processing.spark.transformations.contracts import (
    COMPRESSION_CODEC,
    OUTPUT_PARTITIONS,
    PARTITION_COLUMNS,
    expected_schema,
    storage_reduction_percent,
)
from processing.spark.validation.schemas import (
    TABLE_SCHEMAS,
    validate_columns,
)


def read_bronze_table(spark, source_uri, table):
    """Read source CSV and enforce the declared schema."""

    raw = (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .csv(f"{source_uri}/{table}.csv")
    )

    validate_columns(table, raw.columns)

    return raw.select(
        *[
            F.col(column).cast(data_type).alias(column)
            for column, data_type in TABLE_SCHEMAS[table].items()
        ]
    )


def transform_table(table, frame):
    """Apply deterministic Silver transformations."""

    if table == "customers":
        return (
            frame.withColumn(
                "full_name",
                F.trim("full_name"),
            )
            .withColumn(
                "email",
                F.lower(F.trim("email")),
            )
            .withColumn(
                "city",
                F.trim("city"),
            )
        )

    if table == "products":
        return (
            frame.withColumn(
                "product_name",
                F.trim("product_name"),
            )
            .withColumn(
                "category",
                F.trim("category"),
            )
            .withColumn(
                "inventory_value",
                (F.col("unit_price") * F.col("stock_quantity")).cast("decimal(28,2)"),
            )
        )

    if table == "orders":
        return (
            frame.withColumn(
                "status",
                F.lower(F.trim("status")),
            )
            .withColumn(
                "order_day",
                F.to_date("order_date"),
            )
            .withColumn(
                "order_year",
                F.year("order_date"),
            )
            .withColumn(
                "order_month",
                F.month("order_date"),
            )
        )

    if table == "order_items":
        return frame.withColumn(
            "line_total",
            (F.col("quantity") * F.col("unit_price")).cast("decimal(28,2)"),
        )

    if table == "payments":
        return frame.withColumn(
            "payment_method",
            F.trim("payment_method"),
        ).withColumn(
            "payment_status",
            F.lower(F.trim("payment_status")),
        )

    raise ValueError(f"Unsupported table: {table}")


def verify_schema(table, frame):
    """Validate Parquet column names and data types."""

    actual = dict(frame.dtypes)

    expected = {
        column: {
            "integer": "int",
            "long": "bigint",
        }.get(data_type, data_type)
        for column, data_type in expected_schema(table).items()
    }

    if actual != expected:
        raise RuntimeError(
            f"{table}: schema mismatch. Expected {expected}, received {actual}"
        )


def parquet_storage_stats(spark, uri):
    """Measure Parquet files using Hadoop filesystem metadata."""

    context = spark.sparkContext

    path = context._jvm.org.apache.hadoop.fs.Path(uri)

    filesystem = path.getFileSystem(context._jsc.hadoopConfiguration())

    files = filesystem.listFiles(path, True)

    total_bytes = 0
    file_count = 0

    while files.hasNext():
        entry = files.next()

        if entry.getPath().getName().endswith(".parquet"):
            total_bytes += entry.getLen()
            file_count += 1

    if file_count == 0:
        raise RuntimeError(f"No Parquet files found: {uri}")

    return {
        "parquet_bytes": total_bytes,
        "parquet_files": file_count,
    }


def transform_workload(
    spark,
    manifest,
    source_uri,
    destination_uri,
):
    """Transform, publish and verify every Silver table."""

    started = perf_counter()

    results = {}

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    spark.conf.set(
        "spark.sql.ansi.enabled",
        "true",
    )

    spark.conf.set(
        "spark.sql.parquet.compression.codec",
        COMPRESSION_CODEC,
    )

    for table in TABLE_SCHEMAS:
        table_started = perf_counter()

        print(f"TRANSFORMING TABLE: {table}")

        expected_records = manifest["files"][table]["records"]

        source_bytes = manifest["files"][table]["size_bytes"]

        destination = f"{destination_uri}/{table}"

        source = read_bronze_table(
            spark,
            source_uri,
            table,
        )

        transformed = transform_table(
            table,
            source,
        ).persist(StorageLevel.MEMORY_AND_DISK)

        try:
            verify_schema(table, transformed)

            source_count = transformed.count()

            if source_count != expected_records:
                raise RuntimeError(f"{table}: source record count mismatch.")

            partitions = PARTITION_COLUMNS[table]

            if partitions:
                output = transformed.repartition(
                    OUTPUT_PARTITIONS[table],
                    *partitions,
                )
            else:
                output = transformed.repartition(OUTPUT_PARTITIONS[table])

            writer = output.write.mode("errorifexists").option(
                "compression", COMPRESSION_CODEC
            )

            if partitions:
                writer = writer.partitionBy(*partitions)

            write_started = perf_counter()

            writer.parquet(destination)

            write_seconds = perf_counter() - write_started

            verify_started = perf_counter()

            restored = spark.read.parquet(destination)

            verify_schema(table, restored)

            restored_count = restored.count()

            if restored_count != source_count:
                raise RuntimeError(f"{table}: Parquet record count mismatch.")

            columns = transformed.columns

            original = transformed.select(*columns)

            roundtrip = restored.select(*columns)

            missing = original.exceptAll(roundtrip).count()

            extra = roundtrip.exceptAll(original).count()

            if missing or extra:
                raise RuntimeError(
                    f"{table}: round-trip mismatch. Missing={missing}, extra={extra}"
                )

            verification_seconds = perf_counter() - verify_started

            storage = parquet_storage_stats(
                spark,
                destination,
            )

            elapsed = perf_counter() - table_started

            results[table] = {
                "status": "passed",
                "source_records": source_count,
                "silver_records": restored_count,
                "missing_records": missing,
                "extra_records": extra,
                "source_bytes": source_bytes,
                **storage,
                "storage_reduction_percent": (
                    storage_reduction_percent(
                        source_bytes,
                        storage["parquet_bytes"],
                    )
                ),
                "compression": COMPRESSION_CODEC,
                "partition_columns": list(partitions),
                "schema": dict(restored.dtypes),
                "write_seconds": round(write_seconds, 4),
                "verification_seconds": round(
                    verification_seconds,
                    4,
                ),
                "execution_seconds": round(elapsed, 4),
                "destination": destination,
                "roundtrip_verified": True,
            }

            print(
                f"VERIFIED {table}: "
                f"{restored_count:,} records, "
                f"{storage['parquet_files']} Parquet files"
            )

        finally:
            transformed.unpersist()

    total_records = sum(item["silver_records"] for item in results.values())

    total_source_bytes = sum(item["source_bytes"] for item in results.values())

    total_parquet_bytes = sum(item["parquet_bytes"] for item in results.values())

    if total_records != manifest["total_records"]:
        raise RuntimeError("Silver workload count mismatch.")

    elapsed = perf_counter() - started

    return {
        "status": "passed",
        "workload": manifest["workload"],
        "run_id": manifest["run_id"],
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "source_uri": source_uri,
        "destination_uri": destination_uri,
        "format": "parquet",
        "compression": COMPRESSION_CODEC,
        "total_records": total_records,
        "total_tables": len(results),
        "total_parquet_files": sum(item["parquet_files"] for item in results.values()),
        "source_bytes": total_source_bytes,
        "parquet_bytes": total_parquet_bytes,
        "source_size_mib": round(
            total_source_bytes / 1048576,
            4,
        ),
        "parquet_size_mib": round(
            total_parquet_bytes / 1048576,
            4,
        ),
        "storage_reduction_percent": (
            storage_reduction_percent(
                total_source_bytes,
                total_parquet_bytes,
            )
        ),
        "execution_seconds": round(elapsed, 4),
        "records_per_second": round(
            total_records / elapsed,
            2,
        ),
        "roundtrip_verified": True,
        "tables": results,
    }
