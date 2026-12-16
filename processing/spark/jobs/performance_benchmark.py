"""Benchmark Spark optimization strategies on Silver data."""

import argparse
import json
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.sql import functions as F

from processing.spark.jobs.bronze_to_silver import (
    publish_manifest,
)
from processing.spark.optimization.benchmarks import (
    assert_equivalent,
    benchmark_query,
    classify_speedup,
    compare_queries,
)
from processing.spark.session import create_spark_session
from processing.spark.transformations.silver import (
    parquet_storage_stats,
)


def order_summary(frame):
    """Return a deterministic aggregate result."""

    return frame.agg(
        F.count("*").alias("records"),
        F.sum("total_amount").alias("order_value"),
        F.sum("order_id").alias("order_id_checksum"),
    )


def join_summary(frame):
    """Aggregate a joined analytical dataset."""

    return frame.agg(
        F.count("*").alias("records"),
        F.sum("line_total").alias("item_value"),
        F.sum("quantity").alias("units"),
    )


def public_result(result):
    """Convert benchmark results into JSON-safe values."""

    return {
        key: ([row.asDict() for row in value] if key == "result" else value)
        for key, value in result.items()
    }


def verify_layout(original, restored):
    """Verify exact schema and bidirectional row equality."""

    if dict(original.dtypes) != dict(restored.dtypes):
        raise RuntimeError("Layout schema mismatch.")

    columns = original.columns

    missing = original.exceptAll(restored.select(*columns)).count()

    extra = restored.select(*columns).exceptAll(original).count()

    if missing or extra:
        raise RuntimeError(f"Layout mismatch: missing={missing}, extra={extra}")

    return {
        "records": restored.count(),
        "missing_records": missing,
        "extra_records": extra,
        "roundtrip_verified": True,
    }


def write_layout(spark, frame, path, partitions, keys=()):
    """Write an isolated Parquet layout and verify it."""

    started = perf_counter()

    if keys:
        output = frame.repartition(partitions, *keys)
    else:
        output = frame.repartition(partitions)

    writer = output.write.mode("errorifexists").option("compression", "snappy")

    if keys:
        writer = writer.partitionBy(*keys)

    writer.parquet(path)

    write_seconds = perf_counter() - started

    restored = spark.read.parquet(path)

    verification = verify_layout(frame, restored)

    return {
        "destination": path,
        "partition_columns": list(keys),
        "requested_partitions": partitions,
        "write_seconds": round(write_seconds, 4),
        **verification,
        **parquet_storage_stats(spark, path),
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--manifest", required=True)

    parser.add_argument(
        "--repeats",
        type=int,
        default=3,
    )

    args = parser.parse_args()

    if args.repeats < 1:
        raise ValueError("Repeats must be positive.")

    started = perf_counter()

    spark = create_spark_session(
        app_name="DataFlow Nexus - Performance Benchmark",
        enable_s3a=True,
    )

    cached = None

    try:
        if not spark.sparkContext.master.startswith("spark://"):
            raise RuntimeError("Distributed Spark required.")

        spark.conf.set("spark.sql.ansi.enabled", "true")

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC",
        )

        spark.conf.set(
            "spark.sql.shuffle.partitions",
            "8",
        )

        spark.conf.set(
            "spark.sql.adaptive.enabled",
            "true",
        )

        rows = spark.read.text(
            args.manifest,
            wholetext=True,
        ).collect()

        if len(rows) != 1:
            raise RuntimeError("Expected one Silver manifest.")

        manifest = json.loads(rows[0]["value"])

        if manifest["status"] != "passed":
            raise RuntimeError("Silver publication incomplete.")

        if not manifest["roundtrip_verified"]:
            raise RuntimeError("Silver verification failed.")

        if manifest["manifest_uri"] != args.manifest:
            raise RuntimeError("Silver manifest mismatch.")

        if manifest["quality_gate"]["failed_checks"]:
            raise RuntimeError("Silver quality gate failed.")

        if manifest["total_records"] < 1000000:
            raise RuntimeError("Million-record workload required.")

        benchmark_id = (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            + "-"
            + uuid4().hex[:8]
        )

        destination = (
            "s3a://nexus-silver/benchmarks/"
            f"{manifest['workload']}/"
            f"{manifest['run_id']}/"
            f"{benchmark_id}"
        )

        print(f"BENCHMARK DESTINATION: {destination}")

        paths = {
            name: metadata["destination"]
            for name, metadata in manifest["tables"].items()
        }

        orders = spark.read.parquet(paths["orders"])

        items = spark.read.parquet(paths["order_items"])

        products = spark.read.parquet(paths["products"])

        order_count = orders.count()

        if order_count != manifest["tables"]["orders"]["silver_records"]:
            raise RuntimeError("Order count mismatch.")

        print(f"BENCHMARK ORDERS: {order_count:,}")

        results = {}

        def run(name, factory):
            print(f"RUNNING BENCHMARK: {name}")

            result = benchmark_query(
                factory,
                repeats=args.repeats,
                warmups=1,
            )

            print(f"{name}: {result['median_seconds']:.6f} seconds")

            return result

        def compare(name, baseline, candidate):
            comparison = compare_queries(
                baseline,
                candidate,
            )

            results[name] = {
                "baseline": public_result(baseline),
                "candidate": public_result(candidate),
                **comparison,
                "classification": classify_speedup(comparison["speedup"]),
            }

            print(f"VERIFIED {name}: {comparison['speedup']:.4f}x")

        print("===== PARQUET STORAGE LAYOUTS =====")

        layouts = {
            "monthly": {
                "destination": paths["orders"],
                "partition_columns": [
                    "order_year",
                    "order_month",
                ],
                "records": order_count,
                **parquet_storage_stats(
                    spark,
                    paths["orders"],
                ),
            },
            "unpartitioned": write_layout(
                spark,
                orders,
                f"{destination}/orders_unpartitioned",
                2,
            ),
            "yearly": write_layout(
                spark,
                orders,
                f"{destination}/orders_yearly",
                3,
                ("order_year",),
            ),
        }

        unpartitioned_path = layouts["unpartitioned"]["destination"]

        yearly_path = layouts["yearly"]["destination"]

        sample = (
            orders.select(
                "order_year",
                "order_month",
            )
            .distinct()
            .orderBy(
                "order_year",
                "order_month",
            )
            .first()
        )

        selected_year = sample["order_year"]

        selected_month = sample["order_month"]

        def filtered_query(path):
            frame = spark.read.parquet(path)

            return order_summary(
                frame.filter(
                    (F.col("order_year") == selected_year)
                    & (F.col("order_month") == selected_month)
                )
            )

        print("===== PARTITION PRUNING =====")

        unpartitioned = run(
            "unpartitioned_month_filter",
            lambda: filtered_query(unpartitioned_path),
        )

        monthly = run(
            "monthly_partition_filter",
            lambda: filtered_query(paths["orders"]),
        )

        yearly = run(
            "yearly_partition_filter",
            lambda: filtered_query(yearly_path),
        )

        compare(
            "monthly_partition_pruning",
            unpartitioned,
            monthly,
        )

        compare(
            "yearly_partition_pruning",
            unpartitioned,
            yearly,
        )

        compare(
            "monthly_vs_yearly_filter",
            monthly,
            yearly,
        )

        print("===== FULL SCAN AND FILE COMPACTION =====")

        monthly_full = run(
            "monthly_full_scan",
            lambda: order_summary(spark.read.parquet(paths["orders"])),
        )

        compacted_full = run(
            "unpartitioned_full_scan",
            lambda: order_summary(spark.read.parquet(unpartitioned_path)),
        )

        yearly_full = run(
            "yearly_full_scan",
            lambda: order_summary(spark.read.parquet(yearly_path)),
        )

        compare(
            "unpartitioned_compaction",
            monthly_full,
            compacted_full,
        )

        compare(
            "yearly_compaction",
            monthly_full,
            yearly_full,
        )

        print("===== COLUMN PRUNING =====")

        def column_query(all_columns):
            frame = spark.read.parquet(unpartitioned_path)

            if all_columns:
                columns = frame.columns
            else:
                columns = ["order_id", "total_amount"]

            payload = F.to_json(F.struct(*[F.col(name) for name in columns]))

            return frame.agg(
                F.count("*").alias("records"),
                F.sum("total_amount").alias("order_value"),
                F.sum(F.length(payload)).alias("serialized_characters"),
            )

        wide = run(
            "all_column_serialization",
            lambda: column_query(True),
        )

        narrow = run(
            "selected_column_serialization",
            lambda: column_query(False),
        )

        for left, right in zip(
            wide["result"],
            narrow["result"],
        ):
            assert_equivalent(
                (
                    left["records"],
                    left["order_value"],
                ),
                (
                    right["records"],
                    right["order_value"],
                ),
            )

        results["column_pruning"] = {
            "baseline": public_result(wide),
            "candidate": public_result(narrow),
            "result_verified": True,
            "equivalent_business_totals": True,
            "identical_workload": False,
            "note": (
                "Projection and serialization comparison; "
                "not an isolated column-read benchmark."
            ),
        }

        print("===== PREDICATE PUSHDOWN =====")

        def predicate_query():
            frame = spark.read.parquet(unpartitioned_path)

            return order_summary(frame.filter(F.col("total_amount") > 50000))

        spark.conf.set(
            "spark.sql.parquet.filterPushdown",
            "false",
        )

        pushdown_off = run(
            "predicate_pushdown_disabled",
            predicate_query,
        )

        spark.conf.set(
            "spark.sql.parquet.filterPushdown",
            "true",
        )

        pushdown_on = run(
            "predicate_pushdown_enabled",
            predicate_query,
        )

        compare(
            "predicate_pushdown",
            pushdown_off,
            pushdown_on,
        )

        print("===== JOIN OPTIMIZATION =====")

        spark.conf.set(
            "spark.sql.autoBroadcastJoinThreshold",
            "-1",
        )

        spark.conf.set(
            "spark.sql.adaptive.enabled",
            "false",
        )

        def joined_query(broadcast):
            left = spark.read.parquet(paths["order_items"])

            right = spark.read.parquet(paths["products"]).select(
                "product_id",
                "category",
            )

            if broadcast:
                right = F.broadcast(right)
            else:
                left = left.hint("merge")
                right = right.hint("merge")

            joined = left.join(
                right,
                "product_id",
                "inner",
            )

            return join_summary(joined.filter(F.col("category") == "Electronics"))

        merge = run(
            "sort_merge_join",
            lambda: joined_query(False),
        )

        broadcast = run(
            "broadcast_hash_join",
            lambda: joined_query(True),
        )

        if "SortMergeJoin" not in merge["physical_plan"]:
            raise RuntimeError("Sort-merge plan not observed.")

        if "BroadcastHashJoin" not in broadcast["physical_plan"]:
            raise RuntimeError("Broadcast plan not observed.")

        compare(
            "broadcast_join",
            merge,
            broadcast,
        )

        print("===== SHUFFLE PARTITION OPTIMIZATION =====")

        def shuffle_query():
            frame = spark.read.parquet(paths["order_items"])

            grouped = frame.groupBy("product_id").agg(
                F.sum("quantity").alias("units"),
                F.sum("line_total").alias("value"),
            )

            return grouped.agg(
                F.count("*").alias("products"),
                F.sum("units").alias("units"),
                F.sum("value").alias("value"),
                F.max("units").alias("maximum_units"),
            )

        shuffle_results = {}

        for partitions in (2, 4, 8, 16):
            spark.conf.set(
                "spark.sql.shuffle.partitions",
                str(partitions),
            )

            shuffle_results[partitions] = run(
                f"shuffle_{partitions}",
                shuffle_query,
            )

        shuffle_baseline = shuffle_results[8]

        for partitions, result in shuffle_results.items():
            if partitions != 8:
                compare(
                    f"shuffle_8_vs_{partitions}",
                    shuffle_baseline,
                    result,
                )

        best_shuffle = min(
            shuffle_results,
            key=lambda key: shuffle_results[key]["median_seconds"],
        )

        print(f"FASTEST OBSERVED SHUFFLE: {best_shuffle}")

        print("===== ADAPTIVE QUERY EXECUTION =====")

        spark.conf.set(
            "spark.sql.shuffle.partitions",
            "8",
        )

        spark.conf.set(
            "spark.sql.adaptive.enabled",
            "false",
        )

        aqe_off = run(
            "aqe_disabled",
            shuffle_query,
        )

        spark.conf.set(
            "spark.sql.adaptive.enabled",
            "true",
        )

        aqe_on = run(
            "aqe_enabled",
            shuffle_query,
        )

        compare(
            "adaptive_query_execution",
            aqe_off,
            aqe_on,
        )

        print("===== CACHE OPTIMIZATION =====")

        spark.catalog.clearCache()

        def uncached_query():
            return order_summary(spark.read.parquet(paths["orders"]))

        uncached = run(
            "uncached_order_summary",
            uncached_query,
        )

        cache_started = perf_counter()

        cached = spark.read.parquet(paths["orders"]).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        cached.count()

        cache_materialization = perf_counter() - cache_started

        cached_result = run(
            "cached_order_summary",
            lambda: order_summary(cached),
        )

        compare(
            "cache_repeated_queries",
            uncached,
            cached_result,
        )

        results["cache_repeated_queries"]["cache_materialization_seconds"] = round(
            cache_materialization, 6
        )

        saving = uncached["median_seconds"] - cached_result["median_seconds"]

        results["cache_repeated_queries"]["estimated_break_even_queries"] = (
            int(cache_materialization / saving) + 1 if saving > 0 else None
        )

        cached.unpersist(blocking=True)

        cached = None

        print("===== SOURCE VERIFICATION =====")

        assert_equivalent(
            items.count(),
            manifest["tables"]["order_items"]["silver_records"],
        )

        assert_equivalent(
            products.count(),
            manifest["tables"]["products"]["silver_records"],
        )

        comparable = {
            name: result for name, result in results.items() if "speedup" in result
        }

        improved = sum(
            result["classification"] == "improved" for result in comparable.values()
        )

        regressed = sum(
            result["classification"] == "regressed" for result in comparable.values()
        )

        equivalent = sum(
            result["classification"] == "approximately_equal"
            for result in comparable.values()
        )

        report = {
            "status": "passed",
            "benchmark_id": benchmark_id,
            "workload": manifest["workload"],
            "run_id": manifest["run_id"],
            "source_manifest": args.manifest,
            "source_records": manifest["total_records"],
            "benchmark_order_records": order_count,
            "spark_version": spark.version,
            "master": spark.sparkContext.master,
            "repeats_per_configuration": args.repeats,
            "warmups_per_configuration": 1,
            "timing_metric": "median",
            "selected_year": selected_year,
            "selected_month": selected_month,
            "total_experiments": len(results),
            "comparable_experiments": len(comparable),
            "improved_experiments": improved,
            "regressed_experiments": regressed,
            "approximately_equal_experiments": equivalent,
            "all_results_verified": all(
                result["result_verified"] for result in results.values()
            ),
            "fastest_observed_shuffle_partitions": best_shuffle,
            "shuffle_timings": {
                str(key): public_result(value) for key, value in shuffle_results.items()
            },
            "layouts": layouts,
            "experiments": results,
            "destination_uri": destination,
            "manifest_uri": f"{destination}/manifest.json",
            "execution_seconds": round(
                perf_counter() - started,
                4,
            ),
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

        # Normalize Decimal and other non-JSON scalar types.
        report = json.loads(json.dumps(report, default=str))

        publish_manifest(
            spark,
            destination,
            report,
        )

        print("PERFORMANCE_REPORT_BEGIN")
        print(json.dumps(report, indent=4))
        print("PERFORMANCE_REPORT_END")

        print("SPARK PERFORMANCE BENCHMARK: PASSED")

    finally:
        if cached is not None:
            cached.unpersist()

        spark.catalog.clearCache()
        spark.stop()


if __name__ == "__main__":
    main()
