"""Coordinator: plans stages, assigns file splits to worker processes, moves shuffle data."""

from __future__ import annotations

import logging
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from multiprocessing import get_context
from urllib.parse import urlparse

import pyarrow as pa

from dfbench.catalog import get_catalog
from dfbench.config import Settings
from dfbench.distributed.worker import from_ipc, merge_task, scan_task

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class TwoStageQuery:
    """A query split into a map-side partial plan and a reduce-side final plan.

    Attributes:
        name: Query name.
        table: Iceberg table scanned in stage 1 (``namespace.table``).
        partial_sql: Stage-1 SQL over the worker's split, registered as ``table``'s short name.
        final_sql: Stage-2 SQL over ``partials``.
        shuffle_key: Hash-partitioning column between stages (``None`` = gather to one task).
        reference_sql: Equivalent single-node SQL, used for timing and correctness.
    """

    name: str
    table: str
    partial_sql: str
    final_sql: str
    shuffle_key: str | None
    reference_sql: str


Q1_FILTER = "l_shipdate <= date '1998-09-02'"
QUERIES = (
    TwoStageQuery(
        name="tpch_q1",
        table="raw.lineitem",
        partial_sql=f"""
            select l_returnflag, l_linestatus,
                sum(l_quantity) as sum_qty, sum(l_extendedprice) as sum_base_price,
                sum(l_extendedprice * (1 - l_discount)) as sum_disc_price,
                sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) as sum_charge,
                sum(l_discount) as sum_disc, count(*) as cnt
            from lineitem where {Q1_FILTER}
            group by l_returnflag, l_linestatus""",
        final_sql="""
            select l_returnflag, l_linestatus,
                sum(sum_qty) as sum_qty, sum(sum_base_price) as sum_base_price,
                sum(sum_disc_price) as sum_disc_price, sum(sum_charge) as sum_charge,
                sum(sum_qty) / sum(cnt) as avg_qty, sum(sum_base_price) / sum(cnt) as avg_price,
                sum(sum_disc) / sum(cnt) as avg_disc, sum(cnt) as count_order
            from partials group by l_returnflag, l_linestatus
            order by l_returnflag, l_linestatus""",
        shuffle_key=None,
        reference_sql=f"""
            select l_returnflag, l_linestatus,
                sum(l_quantity) as sum_qty, sum(l_extendedprice) as sum_base_price,
                sum(l_extendedprice * (1 - l_discount)) as sum_disc_price,
                sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) as sum_charge,
                avg(l_quantity) as avg_qty, avg(l_extendedprice) as avg_price,
                avg(l_discount) as avg_disc, count(*) as count_order
            from raw.lineitem where {Q1_FILTER}
            group by l_returnflag, l_linestatus order by l_returnflag, l_linestatus""",
    ),
    TwoStageQuery(
        # Inner block of TPC-H Q18: high-cardinality group-by that needs a real shuffle.
        name="large_orders",
        table="raw.lineitem",
        partial_sql="""
            select l_orderkey, sum(l_quantity) as qty from lineitem group by l_orderkey""",
        final_sql="""
            select l_orderkey, sum(qty) as qty from partials
            group by l_orderkey having sum(qty) > 300""",
        shuffle_key="l_orderkey",
        reference_sql="""
            select l_orderkey, sum(l_quantity) as qty from raw.lineitem
            group by l_orderkey having sum(l_quantity) > 300""",
    ),
)


def data_files(settings: Settings, identifier: str) -> list[str]:
    """Local paths of the data files in a table's current Iceberg snapshot.

    Args:
        settings: Benchmark settings.
        identifier: ``namespace.table``.

    Returns:
        Absolute file paths.
    """
    table = get_catalog(settings).load_table(identifier)
    return [urlparse(t.file.file_path).path for t in table.scan().plan_files()]


def split(items: list[str], n: int) -> list[list[str]]:
    """Round-robin split of a list into ``n`` non-empty-if-possible groups.

    Args:
        items: Items to split.
        n: Number of groups.

    Returns:
        ``n`` lists.
    """
    return [items[i::n] for i in range(n)]


def run_distributed(settings: Settings, q: TwoStageQuery, workers: int) -> tuple[pa.Table, dict]:
    """Execute a two-stage query on a pool of worker processes.

    Args:
        settings: Benchmark settings.
        q: Query plan.
        workers: Number of worker processes.

    Returns:
        ``(result, stats)`` where stats holds per-stage times and shuffle volume.
    """
    files = data_files(settings, q.table)
    short = q.table.split(".")[-1]
    threads = max(1, settings.threads // workers)
    splits = [s for s in split(files, workers) if s]
    buckets = workers if q.shuffle_key else 1

    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        # Warm the pool so process start-up is not counted as query time.
        list(pool.map(int, range(workers)))
        t0 = time.perf_counter()
        stage1 = list(
            pool.map(
                scan_task,
                splits,
                [short] * len(splits),
                [q.partial_sql] * len(splits),
                [q.shuffle_key] * len(splits),
                [buckets] * len(splits),
                [threads] * len(splits),
            )
        )
        t1 = time.perf_counter()
        shuffle_bytes = sum(len(p) for out in stage1 for p in out)
        # Route bucket b of every stage-1 output to stage-2 task b (the "shuffle").
        routed = [[out[b] for out in stage1] for b in range(buckets)]
        stage2 = list(
            pool.map(
                merge_task,
                routed,
                [q.final_sql] * buckets,
                [threads] * buckets,
            )
        )
        t2 = time.perf_counter()

    result = pa.concat_tables([from_ipc(p) for p in stage2])
    stats = {
        "files": len(files),
        "workers": len(splits),
        "buckets": buckets,
        "stage1_s": t1 - t0,
        "stage2_s": t2 - t1,
        "total_s": t2 - t0,
        "shuffle_mb": shuffle_bytes / 1024**2,
    }
    return result, stats


def run_demo(settings: Settings, workers: int = 4) -> None:
    """Run each prototype query distributed and single-node, and compare results and time.

    Args:
        settings: Benchmark settings.
        workers: Number of worker processes.
    """
    from dfbench.engines.datafusion_engine import DataFusionEngine
    from dfbench.validate import compare, normalize

    single = DataFusionEngine(settings)
    for q in QUERIES:
        dist, stats = run_distributed(settings, q, workers)
        t = time.perf_counter()
        ref = single.query(q.reference_sql, q.name)
        single_s = time.perf_counter() - t
        diff = compare(normalize(ref.to_pandas()), normalize(dist.to_pandas()))
        print(
            f"{q.name:14s} rows={dist.num_rows:<8d} distributed={stats['total_s']:.3f}s "
            f"(stage1 {stats['stage1_s']:.3f}s, stage2 {stats['stage2_s']:.3f}s, "
            f"shuffle {stats['shuffle_mb']:.1f} MB, {stats['workers']} workers) "
            f"single-node={single_s:.3f}s  result={'match' if diff is None else diff}"
        )
