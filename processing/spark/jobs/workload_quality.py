"""Execute distributed quality validation for a published workload."""

import argparse
import json

from processing.spark.session import create_spark_session
from processing.spark.validation.quality import validate_workload


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--manifest", required=True)

    args = parser.parse_args()

    spark = create_spark_session(
        app_name="DataFlow Nexus - Distributed Quality",
        enable_s3a=True,
    )

    try:
        if not spark.sparkContext.master.startswith("spark://"):
            raise RuntimeError("Distributed Spark master required.")

        rows = spark.read.text(
            args.manifest,
            wholetext=True,
        ).collect()

        if len(rows) != 1:
            raise RuntimeError("Expected exactly one manifest.")

        manifest = json.loads(rows[0]["value"])

        source_uri = args.manifest.rsplit("/", 1)[0]

        if manifest["storage"]["status"] != "success":
            raise RuntimeError("Incomplete workload publication.")

        if manifest["storage"]["verified_files"] != 5:
            raise RuntimeError("Source integrity verification incomplete.")

        if manifest["storage"]["s3a_uri"] != source_uri:
            raise RuntimeError("Manifest location mismatch.")

        report = validate_workload(
            spark,
            manifest,
            source_uri,
        )

        print("QUALITY_REPORT_BEGIN")
        print(json.dumps(report, indent=4))
        print("QUALITY_REPORT_END")

        if report["status"] != "passed":
            raise RuntimeError("Distributed data quality validation failed.")

        print("DISTRIBUTED DATA QUALITY: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
