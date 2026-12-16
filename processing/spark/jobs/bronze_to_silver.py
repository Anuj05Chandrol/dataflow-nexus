"""Execute quality-gated Bronze-to-Silver publication."""

import argparse
import json
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from processing.spark.session import create_spark_session
from processing.spark.transformations.contracts import silver_path
from processing.spark.transformations.silver import transform_workload
from processing.spark.validation.quality import validate_workload


def publish_manifest(spark, destination, report):
    """Publish the completion manifest after all tables pass."""

    context = spark.sparkContext

    path = context._jvm.org.apache.hadoop.fs.Path(f"{destination}/manifest.json")

    filesystem = path.getFileSystem(context._jsc.hadoopConfiguration())

    payload = json.dumps(
        report,
        indent=4,
        ensure_ascii=True,
    )

    stream = filesystem.create(path, False)

    try:
        stream.writeBytes(payload)
    finally:
        stream.close()

    restored = spark.read.text(
        f"{destination}/manifest.json",
        wholetext=True,
    ).collect()

    if len(restored) != 1:
        raise RuntimeError("Silver manifest verification failed.")

    if json.loads(restored[0]["value"]) != report:
        raise RuntimeError("Silver manifest content mismatch.")


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--manifest", required=True)

    parser.add_argument(
        "--silver-bucket",
        default="nexus-silver",
    )

    args = parser.parse_args()

    started = perf_counter()

    spark = create_spark_session(
        app_name="DataFlow Nexus - Bronze to Silver",
        enable_s3a=True,
    )

    try:
        if not spark.sparkContext.master.startswith("spark://"):
            raise RuntimeError("Distributed Spark master required.")

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC",
        )

        rows = spark.read.text(
            args.manifest,
            wholetext=True,
        ).collect()

        if len(rows) != 1:
            raise RuntimeError("Expected exactly one Bronze manifest.")

        manifest = json.loads(rows[0]["value"])

        source_uri = args.manifest.rsplit("/", 1)[0]

        if manifest["storage"]["status"] != "success":
            raise RuntimeError("Bronze publication incomplete.")

        if manifest["storage"]["verified_files"] != 5:
            raise RuntimeError("Bronze integrity verification incomplete.")

        if manifest["storage"]["s3a_uri"] != source_uri:
            raise RuntimeError("Bronze manifest location mismatch.")

        print("===== EXECUTING FRESH QUALITY GATE =====")

        quality = validate_workload(
            spark,
            manifest,
            source_uri,
        )

        if (
            quality["status"] != "passed"
            or quality["failed_checks"] != 0
            or quality["total_violations"] != 0
        ):
            raise RuntimeError("Quality gate failed. Silver publication blocked.")

        print(f"QUALITY GATE PASSED: {quality['passed_checks']} checks")

        transformation_id = (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            + "-"
            + uuid4().hex[:8]
        )

        destination = silver_path(
            args.silver_bucket,
            manifest["workload"],
            manifest["run_id"],
            transformation_id,
        )

        print(f"SILVER DESTINATION: {destination}")

        report = transform_workload(
            spark,
            manifest,
            source_uri,
            destination,
        )

        report["transformation_id"] = transformation_id

        report["created_at"] = datetime.now(timezone.utc).isoformat()

        report["quality_gate"] = {
            "status": quality["status"],
            "total_checks": quality["total_checks"],
            "passed_checks": quality["passed_checks"],
            "failed_checks": quality["failed_checks"],
            "total_violations": quality["total_violations"],
            "execution_seconds": quality["execution_seconds"],
        }

        report["manifest_uri"] = f"{destination}/manifest.json"

        report["pipeline_seconds_before_manifest"] = round(
            perf_counter() - started,
            4,
        )

        publish_manifest(
            spark,
            destination,
            report,
        )

        print("SILVER_REPORT_BEGIN")
        print(json.dumps(report, indent=4))
        print("SILVER_REPORT_END")

        print("BRONZE TO SILVER: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
