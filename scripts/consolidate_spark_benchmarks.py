"""Validate and consolidate Stage 8 benchmark evidence."""

import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BENCHMARKS = ROOT / "docs" / "benchmarks"


def load_report(name):
    return json.loads((BENCHMARKS / name).read_text(encoding="utf-8-sig"))


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def main():
    quality = load_report("spark_quality_1m.json")
    silver = load_report("spark_silver_1m.json")
    gold = load_report("spark_gold_1m.json")
    performance = load_report("spark_performance_1m.json")
    resources = load_report("spark_performance_resources.json")

    reports = [quality, silver, gold, performance]

    require(
        all(report["status"] == "passed" for report in reports),
        "Benchmark status verification failed.",
    )

    require(
        len({report["run_id"] for report in reports}) == 1,
        "Workload lineage mismatch.",
    )

    require(quality["failed_checks"] == 0, "Quality checks failed.")
    require(quality["total_violations"] == 0, "Quality violations.")
    require(silver["roundtrip_verified"], "Silver round-trip failed.")
    require(gold["roundtrip_verified"], "Gold round-trip failed.")

    require(
        silver["total_records"] == quality["total_records"],
        "Source count mismatch.",
    )

    require(
        gold["source_manifest"] == silver["manifest_uri"],
        "Gold lineage mismatch.",
    )

    require(gold["total_datasets"] == 9, "Gold dataset mismatch.")

    require(
        gold["reconciliation"]["failed_checks"] == 0,
        "Gold reconciliation failed.",
    )

    require(
        performance["source_manifest"] == silver["manifest_uri"],
        "Performance lineage mismatch.",
    )

    require(
        performance["all_results_verified"],
        "Performance result verification failed.",
    )

    require(
        performance["source_records"] == silver["total_records"],
        "Performance source count mismatch.",
    )

    require(
        performance["total_experiments"] == 13,
        "Experiment count mismatch.",
    )

    require(resources["total_samples"] > 0, "Resource evidence missing.")

    optimizations = {
        name: {
            "speedup": result["speedup"],
            "time_reduction_percent": result["time_reduction_percent"],
            "classification": result["classification"],
        }
        for name, result in performance["experiments"].items()
        if "speedup" in result
    }

    report = {
        "status": "passed",
        "stage": 8,
        "spark_version": silver["spark_version"],
        "run_id": silver["run_id"],
        "source_records": silver["total_records"],
        "quality_checks": quality["total_checks"],
        "quality_violations": quality["total_violations"],
        "silver_roundtrip_verified": silver["roundtrip_verified"],
        "bronze_size_mib": silver["source_size_mib"],
        "silver_size_mib": silver["parquet_size_mib"],
        "silver_storage_reduction_percent": silver["storage_reduction_percent"],
        "gold_datasets": gold["total_datasets"],
        "gold_records": gold["total_gold_records"],
        "gold_reconciliation": gold["reconciliation"],
        "performance_experiments": performance["total_experiments"],
        "fastest_observed_shuffle_partitions": performance[
            "fastest_observed_shuffle_partitions"
        ],
        "peak_observed_memory_mib": resources["peak_observed_combined_mib"],
        "optimizations": optimizations,
        "silver_manifest": silver["manifest_uri"],
        "gold_manifest": gold["manifest_uri"],
        "performance_manifest": performance["manifest_uri"],
        "limitations": [
            "Synthetic local workload.",
            "Three measured repetitions per configuration.",
            "Sampled memory is not exact peak memory.",
            "Column projection includes serialization work.",
            "Results are specific to the tested hardware.",
        ],
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    output = BENCHMARKS / "stage8_summary.json"

    output.write_text(
        json.dumps(report, indent=4) + "\n",
        encoding="utf-8",
    )

    print(json.dumps(report, indent=4))
    print("STAGE 8 BENCHMARK EVIDENCE: PASSED")


if __name__ == "__main__":
    main()
