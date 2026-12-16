"""Configuration for isolated synthetic workloads."""

import re
from dataclasses import dataclass
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class WorkloadConfig:
    name: str = "ecommerce-1m"
    customers: int = 25_000
    products: int = 5_000
    orders: int = 250_000
    seed: int = 42
    output_root: Path = ROOT_DIR / "data" / "workloads"

    def __post_init__(self):
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,63}", self.name):
            raise ValueError("Invalid workload name.")

        if min(self.customers, self.products, self.orders) <= 0:
            raise ValueError("Record counts must be positive.")

        if self.products < 4:
            raise ValueError("At least four products are required.")

    @property
    def estimated_records(self) -> int:
        return self.customers + self.products + self.orders * 2 + int(self.orders * 2.5)
