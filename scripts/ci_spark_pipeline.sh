#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p logs

compose=(
    docker compose
    -f compose.yaml
    -f compose.spark.yaml
    -f compose.spark-s3.yaml
)

spark_args=(
    --master spark://spark-master:7077
    --deploy-mode client
    --driver-memory 1g
    --executor-memory 1g
    --executor-cores 1
    --total-executor-cores 2
    --conf spark.driver.host=spark-driver
    --conf spark.driver.bindAddress=0.0.0.0
    --conf spark.driver.port=37001
    --conf spark.blockManager.port=37002
    --conf spark.sql.shuffle.partitions=8
    --conf spark.sql.adaptive.enabled=true
)

bronze_manifest=$(python - <<'PY'
import json
from pathlib import Path

report = json.loads(
    Path("logs/workload_report.json").read_text()
)

assert report["storage"]["status"] == "success"
assert report["storage"]["verified_files"] == 5
assert report["total_records"] >= 40000

print(report["storage"]["s3a_uri"] + "/manifest.json")
PY
)

run_spark() {
    "${compose[@]}" run --rm --use-aliases \
        spark-driver \
        /opt/spark/bin/spark-submit \
        "${spark_args[@]}" "$@"
}

extract_report() {
    python - "$1" "$2" "$3" <<'PY'
import json
import re
import sys
from pathlib import Path

log_path, marker, output_path = sys.argv[1:]

text = Path(log_path).read_text(
    encoding="utf-8",
    errors="replace",
)

match = re.search(
    rf"{marker}_REPORT_BEGIN\s*(.*?)\s*{marker}_REPORT_END",
    text,
    flags=re.DOTALL,
)

if not match:
    raise RuntimeError(f"{marker} report missing.")

report = json.loads(match.group(1))

assert report["status"] == "passed"
assert report["roundtrip_verified"]

Path(output_path).write_text(
    json.dumps(report, indent=4) + "\n"
)

print(report["manifest_uri"])
PY
}

echo "===== BRONZE TO SILVER ====="

run_spark \
    /workspace/processing/spark/jobs/bronze_to_silver.py \
    --manifest "$bronze_manifest" \
    --silver-bucket nexus-silver \
    2>&1 | tee logs/spark-ci-silver.log

silver_manifest=$(extract_report \
    logs/spark-ci-silver.log \
    SILVER \
    logs/spark-ci-silver.json)

echo "===== SILVER TO GOLD ====="

run_spark \
    /workspace/processing/spark/jobs/silver_to_gold.py \
    --manifest "$silver_manifest" \
    --gold-bucket nexus-gold \
    2>&1 | tee logs/spark-ci-gold.log

gold_manifest=$(extract_report \
    logs/spark-ci-gold.log \
    GOLD \
    logs/spark-ci-gold.json)

echo "===== VALIDATE PIPELINE REPORTS ====="

python - <<'PY'
import json
from pathlib import Path

def read(name):
    return json.loads(Path(name).read_text())

source = read("logs/workload_report.json")
silver = read("logs/spark-ci-silver.json")
gold = read("logs/spark-ci-gold.json")

assert silver["total_records"] == source["total_records"]
assert silver["total_tables"] == 5

assert silver["quality_gate"]["total_checks"] == 81
assert silver["quality_gate"]["failed_checks"] == 0
assert silver["quality_gate"]["total_violations"] == 0

assert gold["source_records"] == source["total_records"]
assert gold["source_manifest"] == silver["manifest_uri"]
assert gold["total_datasets"] == 9
assert gold["reconciliation"]["total_checks"] == 27
assert gold["reconciliation"]["failed_checks"] == 0

print("Pipeline reports verified.")
PY

echo "===== DISTRIBUTED INTEGRATION TESTS ====="

mkdir -p logs/spark-ci-test-reports

# The Spark image runs as UID 185.
# Only this dedicated CI report directory is writable.
chmod 777 logs/spark-ci-test-reports

submit_args="${spark_args[*]} pyspark-shell"

"${compose[@]}" run --rm --use-aliases \
    -v "$PWD/logs/spark-ci-test-reports:/test-reports:rw" \
    -e RUN_SPARK_TESTS=1 \
    -e NEXUS_MIN_SOURCE_RECORDS=40000 \
    -e "NEXUS_SILVER_MANIFEST=$silver_manifest" \
    -e "NEXUS_GOLD_MANIFEST=$gold_manifest" \
    -e "PYSPARK_SUBMIT_ARGS=$submit_args" \
    spark-driver \
    python3 -m pytest \
    tests/integration/spark \
    -p no:cacheprovider \
    --junitxml=/test-reports/integration.xml \
    2>&1 | tee logs/spark-ci-integration.log

python - <<'PY'
import xml.etree.ElementTree as ET

root = ET.parse(
    "logs/spark-ci-test-reports/integration.xml"
).getroot()

suites = list(root.iter("testsuite"))

tests = sum(int(s.get("tests", 0)) for s in suites)
failures = sum(int(s.get("failures", 0)) for s in suites)
errors = sum(int(s.get("errors", 0)) for s in suites)
skipped = sum(int(s.get("skipped", 0)) for s in suites)

assert tests >= 47
assert failures == 0
assert errors == 0
assert skipped == 0

print(f"Distributed integration tests passed: {tests}")
PY

echo "DISTRIBUTED SPARK CI: PASSED"
