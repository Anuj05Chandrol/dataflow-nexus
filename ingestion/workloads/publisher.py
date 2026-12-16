"""Publish isolated workloads with checksum verification."""

from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from ingestion.workloads.manifest import save_manifest
from storage.object_store.buckets import create_buckets
from storage.object_store.downloader import download_file
from storage.object_store.integrity import calculate_sha256
from storage.object_store.uploader import upload_file


def publish_workload(dataset_dir: Path, manifest: dict) -> dict:
    bucket = "nexus-bronze"
    prefix = f"workloads/{manifest['workload']}/{manifest['run_id']}"

    create_buckets()

    start = perf_counter()
    uploaded_files = {}

    with TemporaryDirectory() as temporary:
        temporary_dir = Path(temporary)

        for table, metadata in manifest["files"].items():
            source = dataset_dir / metadata["filename"]

            if calculate_sha256(source) != metadata["sha256"]:
                raise RuntimeError(f"Source checksum mismatch: {table}")

            object_key = f"{prefix}/{source.name}"

            uploaded = upload_file(
                file_path=source,
                bucket=bucket,
                object_key=object_key,
            )

            destination = temporary_dir / source.name

            restored = download_file(
                bucket=bucket,
                object_key=object_key,
                destination=destination,
                expected_checksum=metadata["sha256"],
            )

            if not restored["integrity_verified"]:
                raise RuntimeError(f"Integrity verification failed: {table}")

            uploaded_files[table] = {
                "object_key": object_key,
                "size_bytes": uploaded["size_bytes"],
                "sha256": uploaded["sha256"],
                "integrity_verified": True,
                "upload_seconds": uploaded["upload_seconds"],
                "download_seconds": restored["download_seconds"],
            }

            destination.unlink()

    published = {
        **manifest,
        "storage": {
            "bucket": bucket,
            "prefix": prefix,
            "s3a_uri": f"s3a://{bucket}/{prefix}",
            "verified_files": len(uploaded_files),
            "files": uploaded_files,
            "transfer_seconds": round(perf_counter() - start, 4),
            "status": "success",
        },
    }

    manifest_path = save_manifest(
        published,
        dataset_dir / "manifest.json",
    )

    upload_file(
        file_path=manifest_path,
        bucket=bucket,
        object_key=f"{prefix}/manifest.json",
    )

    return published
