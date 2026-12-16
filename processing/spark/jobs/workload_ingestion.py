"""Distributed ingestion and workload count reconciliation."""

import argparse
import json
from time import perf_counter

from processing.spark.session import create_spark_session

TABLES = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--min-records", type=int, default=0)
    args = parser.parse_args()

    spark = create_spark_session(
        app_name="DataFlow Nexus - Workload Ingestion",
        enable_s3a=True,
    )

    start = perf_counter()

    try:
        if not spark.sparkContext.master.startswith("spark://"):
            raise RuntimeError("Distributed Spark master required.")

        manifest_rows = spark.read.text(
            args.manifest,
            wholetext=True,
        ).collect()

        if len(manifest_rows) != 1:
            raise RuntimeError("Expected exactly one manifest.")

        manifest = json.loads(manifest_rows[0]["value"])

        if manifest["storage"]["status"] != "success":
            raise RuntimeError("Incomplete workload publication.")

        if manifest["storage"]["verified_files"] != len(TABLES):
            raise RuntimeError("Incomplete source verification.")

        source_uri = args.manifest.rsplit("/", 1)[0]

        if source_uri != manifest["storage"]["s3a_uri"]:
            raise RuntimeError("Manifest location mismatch.")

        results = {}

        print("=" * 60)
        print("DATAFLOW NEXUS - DISTRIBUTED INGESTION")
        print("=" * 60)

        for table in TABLES:
            table_start = perf_counter()

            dataframe = (
                spark.read.option("header", True)
                .option("mode", "FAILFAST")
                .csv(f"{source_uri}/{table}.csv")
            )

            actual = dataframe.count()
            expected = manifest["files"][table]["records"]

            if actual != expected:
                raise RuntimeError(f"{table}: expected {expected}, received {actual}")

            results[table] = {
                "records": actual,
                "expected_records": expected,
                "columns": len(dataframe.columns),
                "input_partitions": dataframe.rdd.getNumPartitions(),
                "execution_seconds": round(perf_counter() - table_start, 4),
                "status": "passed",
            }

            print(f"{table}: {actual:,} records - VERIFIED")

        total = sum(item["records"] for item in results.values())

        if total != manifest["total_records"]:
            raise RuntimeError("Total record count mismatch.")

        if total < args.min_records:
            raise RuntimeError("Minimum workload size not reached.")

        elapsed = perf_counter() - start

        report = {
            "status": "success",
            "workload": manifest["workload"],
            "run_id": manifest["run_id"],
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "total_records": total,
            "expected_records": manifest["total_records"],
            "source_tables": len(results),
            "execution_seconds": round(elapsed, 4),
            "records_per_second": round(total / elapsed, 2),
            "record_counts_verified": True,
            "tables": results,
        }

        print("SPARK INGESTION REPORT")
        print(json.dumps(report, indent=4))
        print("DISTRIBUTED INGESTION: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
