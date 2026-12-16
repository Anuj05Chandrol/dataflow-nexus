"""Dataset manifest generation and serialization."""

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from ingestion.workloads.config import WorkloadConfig
from storage.object_store.integrity import calculate_sha256

TABLES = (
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
)


def count_csv_records(file_path: Path) -> int:
    with file_path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.reader(file)

        if next(reader, None) is None:
            raise ValueError(f"Missing CSV header: {file_path}")

        return sum(1 for _ in reader)


def build_manifest(
    config: WorkloadConfig,
    run_id: str,
    dataset_dir: Path,
    generation_seconds: float,
) -> dict:
    files = {}

    for table in TABLES:
        path = dataset_dir / f"{table}.csv"

        if not path.is_file():
            raise FileNotFoundError(path)

        files[table] = {
            "filename": path.name,
            "records": count_csv_records(path),
            "size_bytes": path.stat().st_size,
            "sha256": calculate_sha256(path),
        }

    total_records = sum(item["records"] for item in files.values())
    total_bytes = sum(item["size_bytes"] for item in files.values())

    return {
        "manifest_version": 1,
        "workload": config.name,
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "data_type": "synthetic",
        "seed": config.seed,
        "parameters": {
            "customers": config.customers,
            "products": config.products,
            "orders": config.orders,
        },
        "files": files,
        "total_records": total_records,
        "total_bytes": total_bytes,
        "total_size_mib": round(total_bytes / 1024**2, 4),
        "generation_seconds": round(generation_seconds, 4),
    }


def save_manifest(manifest: dict, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)

    temporary = destination.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(manifest, indent=4),
        encoding="utf-8",
    )

    temporary.replace(destination)

    return destination
