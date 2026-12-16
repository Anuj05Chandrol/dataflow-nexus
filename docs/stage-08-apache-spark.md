# Stage 8 - Apache Spark Distributed Processing

## Overview

DataFlow Nexus implements distributed batch processing with
Apache Spark 3.5.5, PySpark, Docker and MinIO object storage.

The pipeline processes synthetic e-commerce data through
Bronze, Silver and Gold medallion layers.

## Architecture

Synthetic Data Generator
    -> Bronze CSV on MinIO
    -> Distributed Spark Quality Validation
    -> Silver Typed Parquet
    -> Distributed Analytical Aggregations
    -> Gold Business Data Marts

The Silver layer also supports isolated Spark performance
benchmarking experiments.

## Infrastructure

- Apache Spark standalone master.
- Two distributed Spark workers.
- Containerized Spark driver.
- Hadoop S3A object storage integration.
- MinIO Bronze, Silver and Gold buckets.
- Snappy-compressed Parquet.
- Fixed-precision decimal calculations.
- Versioned workload and transformation paths.

## Bronze Layer

Raw synthetic CSV data covering customers, products,
orders, order items and payments.

## Silver Layer

Schema enforcement, distributed data quality validation,
normalization, derived columns and Parquet conversion.

Silver publication requires record-count reconciliation
and bidirectional row comparison.

Orders are partitioned by year and month.

## Gold Layer

Nine analytical datasets:

1. Daily sales.
2. Monthly sales.
3. Product performance.
4. Category performance.
5. Customer analytics.
6. City performance.
7. Payment analytics.
8. Order status summary.
9. Business KPIs.

Gold publication includes financial reconciliation and
Parquet round-trip verification.

Recorded payment values do not necessarily represent
successfully collected revenue.

## Verified Workload

| Metric | Result |
|---|---:|
| Source records | 1,154,412 |
| Customers | 25,000 |
| Products | 5,000 |
| Orders | 250,000 |
| Order items | 624,412 |
| Payments | 250,000 |
| Quality checks passed | 81 |
| Quality violations | 0 |
| Gold datasets | 9 |
| Financial reconciliation checks passed | 27 |

## Performance Benchmarks

| Experiment | Observed result |
|---|---:|
| Repeated-query caching | 4.24x speedup |
| Unpartitioned file compaction | 64.07% lower latency |
| Broadcast hash join | 43.45% lower latency |
| Bronze-to-Silver storage reduction | 52.21% |
| Peak sampled container memory | 2.88 GiB |

Performance experiments use one warm-up and three measured
executions per configuration, reporting median latency.

Negative results are retained in benchmark reports.

Four shuffle partitions performed best for the tested
aggregation. The global configuration remains unchanged.

## Infrastructure Startup

From the repository root, use Docker Compose with
compose.yaml, compose.spark.yaml and compose.spark-s3.yaml.

Start MinIO, spark-master, spark-worker-1 and spark-worker-2.

Spark Master UI is available on localhost port 8080.

MinIO Console is available on localhost port 9001.

## Testing

Host unit tests are located in tests/unit.

Run the unit suite using:

    python -m pytest tests/unit -q

Distributed Spark tests are located in tests/integration/spark.

Enable distributed tests using RUN_SPARK_TESTS=1.

Medallion integration tests additionally require
NEXUS_SILVER_MANIFEST and NEXUS_GOLD_MANIFEST.

Run distributed tests inside the Spark driver container
with the standalone master and S3A configuration.

## Benchmark Evidence

Individual reports are located in docs/benchmarks.

Consolidated engineering evidence is available in
stage8_summary.json.

Final regression evidence is available in
stage8_test_summary.json.

## Security and Publication

Credentials are supplied through environment variables.

Local environment files and generated workloads must not
be committed to Git.

Versioned paths prevent accidental output overwrites.

Completion manifests are published after verification.

## Limitations

This is a synthetic local engineering environment,
not a production deployment.

Performance measurements are hardware-specific.

Memory measurements are periodic Docker statistics,
not exact instantaneous peaks.

Column-pruning timings include serialization differences.

Negative tests provide targeted validation rather than
exhaustive corrupted-workload coverage.

Production deployment requires additional security,
access controls, observability and operational hardening.