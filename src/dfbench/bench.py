"""Benchmark runners: the 22 TPC-H queries and the lakehouse build."""

from __future__ import annotations

import csv
import logging
import platform
import time
from dataclasses import asdict, dataclass, fields
from pathlib import Path

import psutil
import pyarrow.parquet as pq

from dfbench.config import MARTS, MODELS, Settings
from dfbench.engines import make_engine
from dfbench.engines.base import Engine
from dfbench.monitor import PeakMemory, Timer, memory_metric
from dfbench.sql import load_sql, tpch_query_names

log = logging.getLogger(__name__)


@dataclass
class Measurement:
    """One timed execution of a query or a table build."""

    workload: str
    engine: str
    scale_factor: int
    item: str
    run: int
    is_warmup: bool
    status: str
    elapsed_s: float
    rows: int
    peak_rss_bytes: int
    baseline_rss_bytes: int
    shuffle_bytes: int | None
    error: str
    started_at: float


def _append_csv(path: Path, m: Measurement) -> None:
    """Append one measurement to a CSV file, writing the header if new.

    Args:
        path: CSV path.
        m: Measurement to write.
    """
    new = not path.exists()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=[f.name for f in fields(Measurement)])
        if new:
            w.writeheader()
        w.writerow(asdict(m))


def _environment(settings: Settings) -> str:
    """Describe the machine and settings (written next to the results).

    Args:
        settings: Benchmark settings.

    Returns:
        Human-readable environment summary.
    """
    vm = psutil.virtual_memory()
    return (
        f"machine={platform.machine()} os={platform.platform()} "
        f"cpus={psutil.cpu_count()} ram_gb={vm.total / 1024**3:.1f} "
        f"threads={settings.threads} memory_limit_gb={settings.memory_limit_gb} "
        f"comet_offheap_gb={settings.spark_offheap_gb} sf={settings.scale_factor} "
        f"memory_metric={memory_metric()}\n"
    )


def _measure(engine: Engine, label: str, fn) -> tuple[str, float, int, PeakMemory, str]:  # noqa: ANN001
    """Run ``fn`` under the timer and memory sampler, capturing failures.

    Args:
        engine: Engine (unused, kept for symmetry/logging).
        label: Work label.
        fn: Zero-arg callable returning a row count.

    Returns:
        ``(status, elapsed_s, rows, memory, error)``.
    """
    rows, status, error = 0, "ok", ""
    with PeakMemory() as mem, Timer() as t:
        try:
            rows = fn()
        except Exception as exc:  # noqa: BLE001 - record and continue with the next item
            status, error = "error", f"{type(exc).__name__}: {exc}"[:500]
            log.exception("%s failed on %s", label, engine.name)
    return status, t.elapsed_s, rows, mem, error


def run_tpch(
    settings: Settings,
    engine_name: str,
    runs: int = 3,
    warmup: int = 1,
    queries: list[str] | None = None,
    save_answers: bool = True,
) -> Path:
    """Run the TPC-H queries on one engine.

    Each query is run ``warmup`` times untimed-for-analysis (still recorded, flagged as
    warm-up) and then ``runs`` times. The first result of every query is saved as Parquet so
    the engines' answers can be compared with ``dfbench validate``.

    Args:
        settings: Benchmark settings.
        engine_name: ``datafusion``, ``spark`` or ``comet``.
        runs: Measured repetitions per query.
        warmup: Warm-up repetitions per query.
        queries: Subset of query names (default: all 22).
        save_answers: Save each query's result for validation.

    Returns:
        Path of the results CSV.
    """
    out_csv = settings.results_dir / f"tpch_{engine_name}_sf{settings.scale_factor}.csv"
    answers = settings.results_dir / "answers" / f"sf{settings.scale_factor}" / engine_name
    (settings.results_dir / f"env_{engine_name}_sf{settings.scale_factor}.txt").write_text(
        _environment(settings)
    )
    engine = make_engine(engine_name, settings)
    plans = settings.results_dir / "plans" / f"sf{settings.scale_factor}" / engine_name
    plans.mkdir(parents=True, exist_ok=True)
    try:
        for q in queries or tpch_query_names():
            sql = load_sql(settings.sql_dir / "tpch", q, engine.dialect, settings.scale_factor)
            try:
                (plans / f"{q}.txt").write_text(engine.explain(sql))
            except Exception as exc:  # noqa: BLE001
                log.warning("explain %s failed: %s", q, exc)
            for i in range(warmup + runs):
                label = f"tpch-{q}-r{i}"
                result: dict[str, object] = {}

                def go(sql: str = sql, label: str = label, result: dict = result) -> int:
                    table = engine.query(sql, label)
                    result["table"] = table
                    return table.num_rows

                started = time.time()
                status, elapsed, rows, mem, error = _measure(engine, label, go)
                if save_answers and i == 0 and "table" in result:
                    answers.mkdir(parents=True, exist_ok=True)
                    pq.write_table(result["table"], answers / f"{q}.parquet")
                m = Measurement(
                    "tpch",
                    engine.name,
                    settings.scale_factor,
                    q,
                    i,
                    i < warmup,
                    status,
                    elapsed,
                    rows,
                    mem.peak_bytes,
                    mem.baseline_bytes,
                    _safe_shuffle(engine, label),
                    error,
                    started,
                )
                _append_csv(out_csv, m)
                log.info(
                    "%s %s run %d: %s %.2fs peak=%.2fGB",
                    engine.name,
                    q,
                    i,
                    status,
                    elapsed,
                    mem.peak_bytes / 1024**3,
                )
    finally:
        try:
            engine.close()
        except Exception:  # noqa: BLE001 - engine may already be dead
            pass
    return out_csv


def run_lakehouse(
    settings: Settings,
    engine_name: str,
    runs: int = 3,
    items: list[str] | None = None,
) -> Path:
    """Rebuild every model and mart from scratch, timing each table.

    One run = the full build in dependency order (models, then marts). Tables are dropped
    and re-created with CREATE TABLE AS SELECT each time.

    Args:
        settings: Benchmark settings.
        engine_name: ``datafusion``, ``spark`` or ``comet``.
        runs: Number of full rebuilds.
        items: Subset of tables to build (dependencies must already exist).

    Returns:
        Path of the results CSV.
    """
    out_csv = settings.results_dir / f"lakehouse_{engine_name}_sf{settings.scale_factor}.csv"
    plan = [("models", m) for m in MODELS] + [("marts", m) for m in MARTS]
    if items:
        plan = [(ns, t) for ns, t in plan if t in items]
    engine = make_engine(engine_name, settings)
    try:
        for i in range(runs):
            for ns, table in plan:
                sql = load_sql(settings.sql_dir / ns, table, engine.dialect, settings.scale_factor)
                label = f"lake-{table}-r{i}"

                def go(
                    ns: str = ns,
                    table: str = table,
                    sql: str = sql,
                    label: str = label,
                    eng: Engine = engine,
                ) -> int:
                    return eng.create_table_as(f"{ns}.{table}", sql, label)

                started = time.time()
                status, elapsed, rows, mem, error = _measure(engine, label, go)
                m = Measurement(
                    "lakehouse",
                    engine.name,
                    settings.scale_factor,
                    table,
                    i,
                    False,
                    status,
                    elapsed,
                    rows,
                    mem.peak_bytes,
                    mem.baseline_bytes,
                    _safe_shuffle(engine, label),
                    error,
                    started,
                )
                _append_csv(out_csv, m)
                if status != "ok" and not _alive(engine):
                    # The engine process died (e.g. the JVM was OOM-killed): record it and start
                    # a fresh engine so the remaining tables and rebuilds still run.
                    log.warning("%s died during %s; restarting engine", engine.name, label)
                    try:
                        engine.close()
                    except Exception:  # noqa: BLE001
                        pass
                    engine = make_engine(engine_name, settings)
                log.info(
                    "%s %s.%s run %d: %s %.2fs rows=%d peak=%.2fGB",
                    engine.name,
                    ns,
                    table,
                    i,
                    status,
                    elapsed,
                    rows,
                    mem.peak_bytes / 1024**3,
                )
    finally:
        try:
            engine.close()
        except Exception:  # noqa: BLE001 - engine may already be dead
            pass
    return out_csv


def _safe_shuffle(engine: Engine, label: str) -> int | None:
    """Shuffle bytes for ``label``, or ``None`` if the engine cannot report them.

    Args:
        engine: Engine that ran the work.
        label: Work label.

    Returns:
        Shuffle bytes or ``None``.
    """
    try:
        return engine.shuffle_bytes(label)
    except Exception:  # noqa: BLE001 - a dead engine must not abort the benchmark
        return None


def _alive(engine: Engine) -> bool:
    """Check that an engine can still execute a trivial query.

    Args:
        engine: Engine to probe.

    Returns:
        ``True`` if ``SELECT 1`` succeeds.
    """
    try:
        engine.query("SELECT 1", "health-check")
        return True
    except Exception:  # noqa: BLE001
        return False
