import json
from time import perf_counter

from pyspark.sql import functions as F

from processing.spark.session import create_spark_session


def main():
    spark = create_spark_session("DataFlow Nexus - Distributed Smoke Test")

    try:
        print("=" * 60)
        print("DATAFLOW NEXUS - APACHE SPARK")
        print("=" * 60)

        print(f"Spark version: {spark.version}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(f"Default parallelism: {spark.sparkContext.defaultParallelism}")

        total_records = 1_000_000

        start_time = perf_counter()

        dataframe = spark.range(
            start=0,
            end=total_records,
            numPartitions=8,
        )

        dataframe = dataframe.withColumn(
            "category",
            F.col("id") % 10,
        ).withColumn(
            "value",
            F.col("id") * 2,
        )

        print(f"Input partitions: {dataframe.rdd.getNumPartitions()}")

        result = (
            dataframe.groupBy("category")
            .agg(
                F.count("*").alias("records"),
                F.sum("value").alias("total_value"),
                F.avg("value").alias("average_value"),
            )
            .orderBy("category")
        )

        rows = result.collect()

        execution_time = perf_counter() - start_time

        processed_records = sum(row["records"] for row in rows)

        actual_sum = sum(row["total_value"] for row in rows)

        expected_sum = total_records * (total_records - 1)

        assert processed_records == total_records
        assert len(rows) == 10
        assert actual_sum == expected_sum

        print("\nAGGREGATION RESULTS")

        for row in rows:
            print(row.asDict())

        report = {
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "processed_records": processed_records,
            "input_partitions": (dataframe.rdd.getNumPartitions()),
            "aggregation_groups": len(rows),
            "sum_verified": True,
            "execution_seconds": round(
                execution_time,
                4,
            ),
            "records_per_second": round(
                processed_records / execution_time,
                2,
            ),
            "status": "success",
        }

        print("\nSPARK PERFORMANCE REPORT")

        print(json.dumps(report, indent=4))

        print("\nSPARK SMOKE TEST: PASSED")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
