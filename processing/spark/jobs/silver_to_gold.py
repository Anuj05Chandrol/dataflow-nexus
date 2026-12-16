"""Execute the Silver-to-Gold analytical pipeline."""

import argparse
import json
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from processing.spark.analytics.contracts import (
    gold_path,
)
from processing.spark.analytics.gold import (
    publish_gold,
    read_silver_tables,
)
from processing.spark.jobs.bronze_to_silver import (
    publish_manifest,
)
from processing.spark.session import create_spark_session


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--manifest", required=True)

    parser.add_argument(
        "--gold-bucket",
        default="nexus-gold",
    )

    args = parser.parse_args()

    started = perf_counter()

    spark = create_spark_session(
        app_name="DataFlow Nexus - Silver to Gold",
        enable_s3a=True,
    )

    frames = {}

    try:
        if not spark.sparkContext.master.startswith("spark://"):
            raise RuntimeError("Distributed Spark master required.")

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC",
        )

        spark.conf.set(
            "spark.sql.ansi.enabled",
            "true",
        )

        rows = spark.read.text(
            args.manifest,
            wholetext=True,
        ).collect()

        if len(rows) != 1:
            raise RuntimeError("Expected exactly one Silver manifest.")

        manifest = json.loads(rows[0]["value"])

        if manifest["status"] != "passed":
            raise RuntimeError("Silver publication incomplete.")

        if not manifest["roundtrip_verified"]:
            raise RuntimeError("Silver round-trip verification failed.")

        if manifest["quality_gate"]["failed_checks"]:
            raise RuntimeError("Silver quality gate failed.")

        if manifest["manifest_uri"] != args.manifest:
            raise RuntimeError("Silver manifest URI mismatch.")

        if manifest["total_tables"] != 5:
            raise RuntimeError("Expected five Silver tables.")

        analytics_id = (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            + "-"
            + uuid4().hex[:8]
        )

        destination = gold_path(
            args.gold_bucket,
            manifest["workload"],
            manifest["run_id"],
            manifest["transformation_id"],
            analytics_id,
        )

        print(f"GOLD DESTINATION: {destination}")

        frames = read_silver_tables(
            spark,
            manifest,
        )

        source_records = sum(frame.count() for frame in frames.values())

        if source_records != manifest["total_records"]:
            raise RuntimeError("Silver workload count mismatch.")

        report = publish_gold(
            spark,
            frames,
            destination,
        )

        report.update(
            {
                "workload": manifest["workload"],
                "run_id": manifest["run_id"],
                "transformation_id": (manifest["transformation_id"]),
                "analytics_id": analytics_id,
                "source_records": source_records,
                "source_manifest": args.manifest,
                "destination_uri": destination,
                "manifest_uri": (f"{destination}/manifest.json"),
                "spark_version": spark.version,
                "master": spark.sparkContext.master,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "pipeline_seconds_before_manifest": round(
                    perf_counter() - started,
                    4,
                ),
            }
        )

        publish_manifest(
            spark,
            destination,
            report,
        )

        print("GOLD_REPORT_BEGIN")
        print(json.dumps(report, indent=4))
        print("GOLD_REPORT_END")

        print("SILVER TO GOLD: PASSED")

    finally:
        for frame in frames.values():
            frame.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
