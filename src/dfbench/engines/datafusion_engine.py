"""DataFusion engine (datafusion-python) reading Iceberg through pyiceberg-core.

Reads go through ``iceberg-datafusion`` (the Rust Iceberg TableProvider exposed by
pyiceberg-core). Writes stream DataFusion's Arrow output in chunks to a thread pool that
turns each chunk into Iceberg Parquet data files (pyarrow writer, GIL released), then commit
all files in a single fast-append snapshot to the REST catalog.
"""

from __future__ import annotations

import itertools
import uuid
from concurrent.futures import Future, ThreadPoolExecutor

import pyarrow as pa
from datafusion import RuntimeEnvBuilder, SessionConfig, SessionContext
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.manifest import DataFile
from pyiceberg.table import Table
from pyiceberg_core.datafusion import IcebergDataFusionTable

from dfbench.catalog import create_table, ensure_namespaces, get_catalog, normalize_schema
from dfbench.config import NAMESPACES, Settings
from dfbench.engines.base import Engine

# Rows per chunk handed to a writer thread, and max chunks in flight (bounds writer memory).
_WRITE_CHUNK_ROWS = 2_000_000
_MAX_IN_FLIGHT = 4


class DataFusionEngine(Engine):
    """DataFusion in-process engine with a fair spill memory pool."""

    name = "datafusion"
    dialect = "datafusion"

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.catalog = get_catalog(settings)
        ensure_namespaces(self.catalog)

        settings.spill_dir.mkdir(parents=True, exist_ok=True)
        runtime = (
            RuntimeEnvBuilder()
            .with_fair_spill_pool(int(settings.memory_limit_gb * 1024**3))
            .with_disk_manager_specified(str(settings.spill_dir))
        )
        config = (
            SessionConfig()
            .with_target_partitions(settings.threads)
            .with_information_schema(True)
            .set("datafusion.execution.batch_size", "8192")
        )
        self.ctx = SessionContext(config, runtime)
        for ns in NAMESPACES:
            self.ctx.sql(f"CREATE SCHEMA IF NOT EXISTS {ns}").collect()
        self.refresh()

    def refresh(self) -> None:
        """(Re-)register every Iceberg table of the catalog in the session."""
        for ns in NAMESPACES:
            for ident in self.catalog.list_tables(ns):
                self._register(f"{ident[0]}.{ident[1]}")

    def _register(self, identifier: str) -> None:
        try:
            self.ctx.deregister_table(identifier)
        except Exception:  # noqa: BLE001 - not registered yet
            pass
        table = self.catalog.load_table(identifier)
        # Build the iceberg-rust provider directly: pyiceberg's REST FileIO properties contain a
        # non-string auth-manager object that the Rust side cannot accept.
        props = {k: v for k, v in table.io.properties.items() if isinstance(v, str)}
        provider = IcebergDataFusionTable(
            identifier=table.name(),
            metadata_location=table.metadata_location,
            file_io_properties=props,
        )
        self.ctx.register_table(identifier, provider)

    def query(self, sql: str, label: str) -> pa.Table:
        """See :meth:`Engine.query`."""
        return self.ctx.sql(sql).to_arrow_table()

    def create_table_as(self, identifier: str, sql: str, label: str) -> int:
        """See :meth:`Engine.create_table_as`."""
        df = self.ctx.sql(sql)
        schema = normalize_schema(df.schema())
        table = create_table(self.catalog, identifier, schema)

        write_uuid, counter = uuid.uuid4(), itertools.count(0)
        workers = max(1, min(_MAX_IN_FLIGHT, self.settings.threads // 2))

        def write(chunk: pa.Table) -> list[DataFile]:
            return list(
                _dataframe_to_data_files(
                    table.metadata, chunk, table.io, write_uuid=write_uuid, counter=counter
                )
            )

        rows = 0
        files: list[DataFile] = []
        futures: list[Future[list[DataFile]]] = []
        pending: list[pa.RecordBatch] = []
        pending_rows = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for batch in pa.RecordBatchReader.from_stream(df):
                if batch.num_rows == 0:
                    continue
                pending.append(batch)
                pending_rows += batch.num_rows
                if pending_rows >= _WRITE_CHUNK_ROWS:
                    if len(futures) >= _MAX_IN_FLIGHT:  # back-pressure
                        files += futures.pop(0).result()
                    futures.append(pool.submit(write, _to_table(pending, schema)))
                    rows += pending_rows
                    pending, pending_rows = [], 0
            if pending:
                futures.append(pool.submit(write, _to_table(pending, schema)))
                rows += pending_rows
            for f in futures:
                files += f.result()
        _commit(table, files)
        self._register(identifier)
        return rows

    def explain(self, sql: str) -> str:
        """See :meth:`Engine.explain`."""
        out = self.ctx.sql(f"EXPLAIN {sql}").to_arrow_table().to_pydict()
        return "\n\n".join(f"{t}:\n{p}" for t, p in zip(out["plan_type"], out["plan"], strict=True))


def _to_table(batches: list[pa.RecordBatch], schema: pa.Schema) -> pa.Table:
    """Concatenate batches and cast them to the Iceberg-compatible schema.

    Args:
        batches: Record batches produced by DataFusion.
        schema: Normalized target schema.

    Returns:
        A single Arrow table matching ``schema``.
    """
    table = pa.Table.from_batches(batches)
    return table.cast(schema)


def _commit(table: Table, files: list[DataFile]) -> None:
    """Commit data files to the table in one fast-append snapshot.

    Args:
        table: Target Iceberg table.
        files: Data files already written to the table location.
    """
    with table.transaction() as tx, tx.update_snapshot().fast_append() as append:
        for f in files:
            append.append_data_file(f)
