"""Generate and publish reproducible synthetic workloads."""

import argparse
import json
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

from ingestion.generators.config import GeneratorConfig
from ingestion.generators.ecommerce import EcommerceGenerator
from ingestion.workloads.config import ROOT_DIR, WorkloadConfig
from ingestion.workloads.manifest import build_manifest, save_manifest
from ingestion.workloads.publisher import publish_workload


def main():
    parser = argparse.ArgumentParser(
        description="Generate isolated e-commerce workloads."
    )

    parser.add_argument("--name", default="ecommerce-1m")
    parser.add_argument("--customers", type=int, default=25_000)
    parser.add_argument("--products", type=int, default=5_000)
    parser.add_argument("--orders", type=int, default=250_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--min-records", type=int, default=0)
    parser.add_argument("--publish", action="store_true")

    args = parser.parse_args()

    config = WorkloadConfig(
        name=args.name,
        customers=args.customers,
        products=args.products,
        orders=args.orders,
        seed=args.seed,
    )

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_id = f"{timestamp}-{uuid4().hex[:8]}"

    dataset_dir = config.output_root / config.name / run_id
    dataset_dir.mkdir(parents=True, exist_ok=False)

    generator_config = GeneratorConfig(
        customers=config.customers,
        products=config.products,
        orders=config.orders,
        seed=config.seed,
        output_dir=dataset_dir,
    )

    print("=" * 60)
    print("DATAFLOW NEXUS - WORKLOAD GENERATION")
    print("=" * 60)
    print(f"Workload: {config.name}")
    print(f"Run ID: {run_id}")
    print(f"Estimated records: {config.estimated_records:,}")

    start = perf_counter()

    EcommerceGenerator(generator_config).generate_all()

    manifest = build_manifest(
        config=config,
        run_id=run_id,
        dataset_dir=dataset_dir,
        generation_seconds=perf_counter() - start,
    )

    if manifest["total_records"] < args.min_records:
        raise RuntimeError("Generated workload is smaller than required.")

    save_manifest(manifest, dataset_dir / "manifest.json")

    if args.publish:
        manifest = publish_workload(dataset_dir, manifest)

    save_manifest(
        manifest,
        ROOT_DIR / "logs" / "workload_report.json",
    )

    print(json.dumps(manifest, indent=4))
    print("WORKLOAD GENERATION: PASSED")

    if args.publish:
        print("MINIO WORKLOAD PUBLICATION: PASSED")


if __name__ == "__main__":
    main()
