"""Unit tests for workload configuration and manifests."""

import json

import pytest

from ingestion.generators.config import GeneratorConfig
from ingestion.generators.ecommerce import EcommerceGenerator
from ingestion.workloads.config import WorkloadConfig
from ingestion.workloads.manifest import (
    build_manifest,
    count_csv_records,
    save_manifest,
)
from storage.object_store.integrity import calculate_sha256


@pytest.fixture
def workload(tmp_path):
    config = WorkloadConfig(
        name="test-workload",
        customers=20,
        products=10,
        orders=50,
        output_root=tmp_path,
    )

    EcommerceGenerator(
        GeneratorConfig(
            customers=20,
            products=10,
            orders=50,
            seed=42,
            output_dir=tmp_path,
        )
    ).generate_all()

    manifest = build_manifest(config, "test-run", tmp_path, 1.0)

    return config, manifest, tmp_path


def test_default_workload():
    config = WorkloadConfig()
    assert config.customers == 25_000
    assert config.products == 5_000
    assert config.orders == 250_000


def test_estimated_records():
    assert WorkloadConfig().estimated_records == 1_155_000


@pytest.mark.parametrize("name", ["", "../invalid", "invalid/name", "UPPER"])
def test_invalid_name(name):
    with pytest.raises(ValueError):
        WorkloadConfig(name=name)


@pytest.mark.parametrize("field", ["customers", "products", "orders"])
def test_invalid_counts(field):
    with pytest.raises(ValueError):
        WorkloadConfig(**{field: 0})


def test_minimum_products():
    with pytest.raises(ValueError):
        WorkloadConfig(products=3)


def test_manifest_tables(workload):
    _, manifest, _ = workload
    assert len(manifest["files"]) == 5


def test_customer_count(workload):
    _, manifest, _ = workload
    assert manifest["files"]["customers"]["records"] == 20


def test_order_count(workload):
    _, manifest, _ = workload
    assert manifest["files"]["orders"]["records"] == 50


def test_total_records(workload):
    _, manifest, _ = workload
    assert manifest["total_records"] == sum(
        item["records"] for item in manifest["files"].values()
    )


def test_checksums(workload):
    _, manifest, directory = workload

    for item in manifest["files"].values():
        assert item["sha256"] == calculate_sha256(directory / item["filename"])


def test_file_sizes(workload):
    _, manifest, directory = workload

    for item in manifest["files"].values():
        assert item["size_bytes"] == (directory / item["filename"]).stat().st_size


def test_serialization(workload):
    _, manifest, directory = workload

    destination = save_manifest(manifest, directory / "manifest.json")

    assert json.loads(destination.read_text(encoding="utf-8")) == manifest


def test_missing_file(workload):
    config, _, directory = workload

    (directory / "orders.csv").unlink()

    with pytest.raises(FileNotFoundError):
        build_manifest(config, "test-run", directory, 1.0)


def test_csv_count(tmp_path):
    path = tmp_path / "test.csv"
    path.write_text("id,name\n1,Alice\n2,Bob\n", encoding="utf-8")

    assert count_csv_records(path) == 2


def test_empty_csv(tmp_path):
    path = tmp_path / "empty.csv"
    path.touch()

    with pytest.raises(ValueError):
        count_csv_records(path)
