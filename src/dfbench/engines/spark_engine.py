"""Spark engine (local mode), optionally accelerated by the DataFusion Comet plugin."""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

import pyarrow as pa

from dfbench.config import COMET_VERSION, ICEBERG_VERSION, SCALA_BINARY, SPARK_BINARY, Settings
from dfbench.engines.base import Engine

# Spark 3.5 needs Java 17; this is where `brew install openjdk@17` puts it.
_COMET_SHUFFLE_MANAGER = "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager"
_BREW_JDK = "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"


def iceberg_jar(settings: Settings) -> Path:
    """Path of the Iceberg Spark runtime jar.

    Args:
        settings: Benchmark settings.

    Returns:
        Jar path inside ``jars/``.
    """
    return settings.jars_dir / (
        f"iceberg-spark-runtime-{SPARK_BINARY}_{SCALA_BINARY}-{ICEBERG_VERSION}.jar"
    )


def comet_jar(settings: Settings) -> Path:
    """Path of the Comet jar.

    Args:
        settings: Benchmark settings.

    Returns:
        Jar path inside ``jars/``.
    """
    return settings.jars_dir / f"comet-spark-spark{SPARK_BINARY}_{SCALA_BINARY}-{COMET_VERSION}.jar"


def spark_conf(settings: Settings, comet: bool) -> dict[str, str]:
    """Build the Spark configuration for a run.

    Both Spark variants get the same total memory budget. For Comet, part of it is moved
    off-heap because Comet's native operators allocate outside the JVM heap.

    Args:
        settings: Benchmark settings.
        comet: Whether to enable the Comet plugin.

    Returns:
        Spark configuration key/value pairs.
    """
    jars = [iceberg_jar(settings)] + ([comet_jar(settings)] if comet else [])
    for jar in jars:
        if not jar.exists():
            raise FileNotFoundError(f"{jar} missing - run `dfbench setup-jars` first")
    classpath = ":".join(str(j) for j in jars)

    total_gb = settings.memory_limit_gb
    heap_gb = total_gb - settings.spark_offheap_gb if comet else total_gb
    settings.spill_dir.mkdir(parents=True, exist_ok=True)

    conf = {
        "spark.master": f"local[{settings.threads}]",
        "spark.app.name": f"dfbench-{'comet' if comet else 'spark'}-sf{settings.scale_factor}",
        "spark.driver.memory": f"{int(heap_gb * 1024)}m",
        "spark.jars": ",".join(str(j) for j in jars),
        "spark.driver.extraClassPath": classpath,
        "spark.executor.extraClassPath": classpath,
        "spark.local.dir": str(settings.spill_dir),
        "spark.sql.shuffle.partitions": str(settings.threads * 2),
        "spark.sql.adaptive.enabled": "true",
        "spark.ui.enabled": "true",
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.type": "rest",
        "spark.sql.catalog.lake.uri": settings.catalog_uri,
        "spark.sql.defaultCatalog": "lake",
        # Same file format settings as the pyiceberg writer used by DataFusion.
        "spark.sql.iceberg.compression-codec": "zstd",
    }
    if comet:
        conf |= {
            "spark.plugins": "org.apache.spark.CometPlugin",
            "spark.shuffle.manager": _COMET_SHUFFLE_MANAGER,
            "spark.comet.enabled": "true",
            "spark.comet.exec.enabled": "true",
            "spark.comet.exec.shuffle.enabled": "true",
            "spark.comet.scan.icebergNative.enabled": "true",
            "spark.comet.explainFallback.enabled": "true",
            "spark.memory.offHeap.enabled": "true",
            "spark.memory.offHeap.size": f"{int(settings.spark_offheap_gb * 1024)}m",
        }
    # Free-form overrides, e.g. DFBENCH_SPARK_CONF='{"spark.comet.exec.enabled": "false"}'
    conf |= json.loads(os.environ.get("DFBENCH_SPARK_CONF", "{}"))
    return conf


class SparkEngine(Engine):
    """Spark in local mode against the Iceberg REST catalog."""

    dialect = "spark"

    def __init__(self, settings: Settings, comet: bool = False) -> None:
        from pyspark.sql import SparkSession

        if "JAVA_HOME" not in os.environ and Path(_BREW_JDK).exists():
            os.environ["JAVA_HOME"] = _BREW_JDK
        self.settings = settings
        self.comet = comet
        self.name = "comet" if comet else "spark"
        builder = SparkSession.builder
        for k, v in spark_conf(settings, comet).items():
            builder = builder.config(k, v)
        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("WARN")
        for ns in ("raw", "models", "marts"):
            self.spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")

    def _tag(self, label: str) -> None:
        self.spark.sparkContext.setJobGroup(label, label, interruptOnCancel=True)

    def query(self, sql: str, label: str) -> pa.Table:
        """See :meth:`Engine.query`."""
        self._tag(label)
        df = self.spark.sql(sql)
        if hasattr(df, "toArrow"):  # Spark >= 4.0
            return df.toArrow()
        # Spark 3.5: Arrow collect without the pandas round-trip.
        batches = df._collect_as_arrow()
        if batches:
            return pa.Table.from_batches(batches)
        return pa.Table.from_pylist([], schema=_arrow_schema(df))

    def create_table_as(self, identifier: str, sql: str, label: str) -> int:
        """See :meth:`Engine.create_table_as`."""
        self._tag(label)
        self.spark.sql(f"DROP TABLE IF EXISTS lake.{identifier} PURGE")
        self.spark.sql(f"CREATE TABLE lake.{identifier} USING iceberg AS {sql}")
        # Row count from snapshot metadata, so no extra scan is timed.
        self._tag(f"{label}#meta")
        row = self.spark.sql(
            f"SELECT summary['total-records'] FROM lake.{identifier}.snapshots "
            "ORDER BY committed_at DESC LIMIT 1"
        ).first()
        return int(row[0]) if row and row[0] is not None else 0

    def shuffle_bytes(self, label: str) -> int | None:
        """Sum ``shuffleWriteBytes`` over every stage of the jobs in job group ``label``.

        Uses the Spark UI REST API. Stage metrics are published asynchronously, so we retry
        briefly until all stages of the group report as finished.

        Args:
            label: Job group set before running the work.

        Returns:
            Total shuffle bytes written, or ``None`` if the UI is unavailable.
        """
        sc = self.spark.sparkContext
        base = sc.uiWebUrl
        if not base:
            return None
        api = f"{base}/api/v1/applications/{sc.applicationId}"
        for _ in range(20):
            jobs = _get_json(f"{api}/jobs")
            stage_ids = [
                sid for j in jobs if j.get("jobGroup") == label for sid in j.get("stageIds", [])
            ]
            total, done = 0, True
            for sid in stage_ids:
                for attempt in _get_json(f"{api}/stages/{sid}"):
                    if attempt.get("status") in ("ACTIVE", "PENDING"):
                        done = False
                    total += int(attempt.get("shuffleWriteBytes", 0))
            if done:
                return total
            time.sleep(0.25)
        return total

    def explain(self, sql: str) -> str:
        """See :meth:`Engine.explain`."""
        rows = self.spark.sql(f"EXPLAIN FORMATTED {sql}").collect()
        return "\n".join(r[0] for r in rows)

    def close(self) -> None:
        """Stop the Spark session (and its JVM)."""
        self.spark.stop()


def _get_json(url: str) -> list[dict]:
    """GET a JSON list from the Spark REST API.

    Args:
        url: Endpoint URL.

    Returns:
        Decoded JSON (empty list for 404 on skipped stages).
    """
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:  # noqa: S310 - localhost only
            return json.loads(resp.read())
    except urllib.error.HTTPError:
        return []


def _arrow_schema(df) -> pa.Schema:  # noqa: ANN001 - pyspark DataFrame
    """Arrow schema of a Spark DataFrame (used for empty results).

    Args:
        df: PySpark DataFrame.

    Returns:
        Equivalent Arrow schema.
    """
    from pyspark.sql.pandas.types import to_arrow_schema

    return to_arrow_schema(df.schema)
