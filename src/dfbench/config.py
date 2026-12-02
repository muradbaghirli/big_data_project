"""Project-wide settings, resolved from environment variables with sensible defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

# DFBENCH_ROOT lets the Docker image (non-editable install) point at the mounted project.
PROJECT_ROOT = Path(os.environ.get("DFBENCH_ROOT", Path(__file__).resolve().parents[2]))

ICEBERG_VERSION = os.environ.get("DFBENCH_ICEBERG_VERSION", "1.12.0")
COMET_VERSION = os.environ.get("DFBENCH_COMET_VERSION", "1.2.0")
SPARK_BINARY = "3.5"
SCALA_BINARY = "2.12"

TPCH_TABLES: tuple[str, ...] = (
    "region",
    "nation",
    "customer",
    "supplier",
    "part",
    "partsupp",
    "orders",
    "lineitem",
)

# Build order matters: marts read from models, models read from raw.
MODELS: tuple[str, ...] = (
    "dim_date",
    "dim_customer",
    "dim_supplier",
    "dim_part",
    "fact_orders",
    "fact_partsupp",
    "fact_lineitem",
)
MARTS: tuple[str, ...] = (
    "mart_customer_rfm",
    "mart_customer_cohort_retention",
    "mart_supplier_performance",
    "mart_supply_margin_rank",
    "mart_part_affinity",
)
NAMESPACES: tuple[str, ...] = ("raw", "models", "marts")


def _env_float(name: str, default: float) -> float:
    """Read a float from the environment.

    Args:
        name: Environment variable name.
        default: Value used when the variable is unset.

    Returns:
        The parsed value.
    """
    return float(os.environ.get(name) or default)


@dataclass(frozen=True)
class Settings:
    """Runtime settings for one benchmark invocation.

    Attributes:
        scale_factor: TPC-H scale factor (1, 10, ...).
        catalog_uri: Iceberg REST catalog endpoint.
        threads: Worker threads given to every engine (DataFusion partitions, Spark cores).
        memory_limit_gb: Memory budget for the query engine itself.
        spark_offheap_gb: Off-heap memory for Comet (subtracted from the Spark heap budget).
    """

    scale_factor: int = 1
    catalog_uri: str = field(
        default_factory=lambda: os.environ.get("DFBENCH_CATALOG_URI", "http://localhost:8181")
    )
    threads: int = field(
        default_factory=lambda: int(os.environ.get("DFBENCH_THREADS") or os.cpu_count() or 4)
    )
    memory_limit_gb: float = field(default_factory=lambda: _env_float("DFBENCH_MEMORY_GB", 14.0))
    spark_offheap_gb: float = field(
        default_factory=lambda: _env_float("DFBENCH_COMET_OFFHEAP_GB", 10.0)
    )

    @property
    def root(self) -> Path:
        """Project root directory."""
        return PROJECT_ROOT

    @property
    def data_dir(self) -> Path:
        """Directory holding the generated TPC-H Parquet files for this scale factor."""
        return PROJECT_ROOT / "data" / f"sf{self.scale_factor}"

    @property
    def warehouse_dir(self) -> Path:
        """Local directory backing the Iceberg warehouse (shared with the REST container)."""
        return PROJECT_ROOT / "warehouse"

    @property
    def spill_dir(self) -> Path:
        """Scratch directory used for DataFusion and Spark spill/shuffle files."""
        return Path(os.environ.get("DFBENCH_SPILL_DIR", PROJECT_ROOT / ".spill"))

    @property
    def results_dir(self) -> Path:
        """Directory for benchmark CSVs, answers and figures."""
        return PROJECT_ROOT / "results"

    @property
    def sql_dir(self) -> Path:
        """Directory holding all SQL files."""
        return PROJECT_ROOT / "sql"

    @property
    def jars_dir(self) -> Path:
        """Directory with the Iceberg and Comet jars for Spark."""
        return PROJECT_ROOT / "jars"
