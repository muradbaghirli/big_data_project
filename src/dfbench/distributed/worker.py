"""Worker-side task execution (runs inside a child process)."""

from __future__ import annotations

import os
import tempfile

import pyarrow as pa
import pyarrow.compute as pc
from datafusion import SessionConfig, SessionContext


def to_ipc(table: pa.Table) -> bytes:
    """Serialize an Arrow table to the Arrow IPC stream format.

    Args:
        table: Table to serialize.

    Returns:
        IPC bytes (what a real engine would send over Arrow Flight).
    """
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as w:
        w.write_table(table)
    return sink.getvalue().to_pybytes()


def from_ipc(data: bytes) -> pa.Table:
    """Deserialize Arrow IPC stream bytes.

    Args:
        data: IPC bytes.

    Returns:
        The decoded table.
    """
    return pa.ipc.open_stream(data).read_all()


def scan_task(
    files: list[str],
    table: str,
    sql: str,
    shuffle_key: str | None,
    buckets: int,
    threads: int,
) -> list[bytes]:
    """Stage 1: run ``sql`` over this worker's file split, then hash-partition the output.

    Args:
        files: Local Parquet data files assigned to this worker.
        table: Name the files are registered under in ``sql``.
        sql: Partial (map-side) query.
        shuffle_key: Integer column to hash-partition on, or ``None`` to gather everything.
        buckets: Number of output partitions (= number of stage-2 tasks).
        threads: DataFusion target partitions inside this worker.

    Returns:
        One IPC payload per bucket (a single payload if ``shuffle_key`` is ``None``).
    """
    ctx = SessionContext(SessionConfig().with_target_partitions(threads))
    with tempfile.TemporaryDirectory() as d:
        # A directory of symlinks lets DataFusion treat an arbitrary file list as one table.
        for i, f in enumerate(files):
            os.symlink(f, os.path.join(d, f"part-{i:05d}.parquet"))
        ctx.register_parquet(table, d)
        partial = ctx.sql(sql).to_arrow_table()

    if shuffle_key is None:
        return [to_ipc(partial)]
    bucket_of = pc.remainder(pc.abs(partial[shuffle_key]), buckets)  # (rows,)
    return [to_ipc(partial.filter(pc.equal(bucket_of, b))) for b in range(buckets)]


def merge_task(payloads: list[bytes], sql: str, threads: int) -> bytes:
    """Stage 2: combine the partial results routed to this task and finalize them.

    Args:
        payloads: IPC payloads from every stage-1 task for this bucket.
        sql: Final (reduce-side) query over a table named ``partials``.
        threads: DataFusion target partitions inside this worker.

    Returns:
        IPC payload of the final result for this bucket.
    """
    tables = [from_ipc(p) for p in payloads]
    combined = pa.concat_tables(tables)
    ctx = SessionContext(SessionConfig().with_target_partitions(threads))
    ctx.register_record_batches("partials", [combined.to_batches() or []])
    return to_ipc(ctx.sql(sql).to_arrow_table())
