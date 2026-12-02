"""One-time setup steps: TPC-H data generation, raw Iceberg load, Spark jars."""

from __future__ import annotations

import logging
import shutil
import subprocess
import urllib.request
from pathlib import Path

import pyarrow.parquet as pq

from dfbench.catalog import create_table, ensure_namespaces, get_catalog
from dfbench.config import (
    COMET_VERSION,
    ICEBERG_VERSION,
    SCALA_BINARY,
    SPARK_BINARY,
    TPCH_TABLES,
    Settings,
)
from dfbench.engines.spark_engine import comet_jar, iceberg_jar

log = logging.getLogger(__name__)

MAVEN = "https://repo1.maven.org/maven2"


def generate_data(settings: Settings, force: bool = False) -> None:
    """Generate TPC-H Parquet files with ``tpchgen-cli``.

    Each table is split into ``max(1, SF)`` files so the raw load can stream one file at a
    time and never holds a whole large table in memory.

    Args:
        settings: Benchmark settings (scale factor, output directory).
        force: Regenerate even if the output directory already exists.
    """
    out = settings.data_dir
    if out.exists() and any(out.iterdir()) and not force:
        log.info("data already present in %s (use --force to regenerate)", out)
        return
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    exe = shutil.which("tpchgen-cli") or str(Path(__file__).parents[2] / ".venv/bin/tpchgen-cli")
    cmd = [
        exe,
        "parquet",
        "--scale-factor",
        str(settings.scale_factor),
        "--parts",
        str(max(1, settings.scale_factor)),
        "--compression",
        "ZSTD(1)",
        "--output-dir",
        str(out),
    ]
    log.info("running %s", " ".join(cmd))
    subprocess.run(cmd, check=True)


def table_files(settings: Settings, table: str) -> list[Path]:
    """List the generated Parquet files of one TPC-H table.

    Args:
        settings: Benchmark settings.
        table: TPC-H table name.

    Returns:
        Sorted list of Parquet files.

    Raises:
        FileNotFoundError: If the table was not generated.
    """
    d = settings.data_dir
    files = sorted((d / table).glob("*.parquet")) or sorted(d.glob(f"{table}.parquet"))
    if not files:
        raise FileNotFoundError(f"no parquet files for {table} under {d}; run datagen first")
    return files


def load_raw(settings: Settings) -> None:
    """Load the generated Parquet files into ``raw.<table>`` Iceberg tables.

    Loading is engine-neutral (pyiceberg + pyarrow) so every engine reads byte-identical
    Iceberg tables. Each source file is appended in its own snapshot inside one transaction.

    Args:
        settings: Benchmark settings.
    """
    catalog = get_catalog(settings)
    ensure_namespaces(catalog)
    for name in TPCH_TABLES:
        files = table_files(settings, name)
        schema = pq.read_schema(files[0])
        table = create_table(catalog, f"raw.{name}", schema)
        target = table.schema().as_arrow()
        rows = 0
        with table.transaction() as tx:
            for f in files:
                data = pq.read_table(f).cast(target)
                tx.append(data)
                rows += data.num_rows
        log.info("raw.%s: %d rows from %d files", name, rows, len(files))


def download_jars(settings: Settings) -> None:
    """Download the Iceberg Spark runtime and Comet jars from Maven Central.

    Args:
        settings: Benchmark settings (jar directory).
    """
    settings.jars_dir.mkdir(parents=True, exist_ok=True)
    targets = {
        iceberg_jar(settings): (
            f"{MAVEN}/org/apache/iceberg/iceberg-spark-runtime-{SPARK_BINARY}_{SCALA_BINARY}/"
            f"{ICEBERG_VERSION}/{iceberg_jar(settings).name}"
        ),
        comet_jar(settings): (
            f"{MAVEN}/org/apache/datafusion/comet-spark-spark{SPARK_BINARY}_{SCALA_BINARY}/"
            f"{COMET_VERSION}/{comet_jar(settings).name}"
        ),
    }
    for path, url in targets.items():
        if path.exists():
            log.info("%s already present", path.name)
            continue
        log.info("downloading %s", url)
        tmp = path.with_suffix(".part")
        urllib.request.urlretrieve(url, tmp)  # noqa: S310 - fixed Maven Central URL
        tmp.rename(path)
