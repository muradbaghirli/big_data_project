"""Background sampler for peak memory (container cgroup, or process-tree RSS on a host)."""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from types import TracebackType

import psutil


def tree_rss(root: psutil.Process) -> int:
    """Sum the resident set size of a process and all of its descendants.

    Args:
        root: Root process (the Python driver; the Spark JVM is its child).

    Returns:
        Total RSS in bytes.
    """
    total = 0
    for p in [root, *root.children(recursive=True)]:
        try:
            # A child with the same program name as its parent is a transient fork (e.g. Hadoop's
            # local filesystem forking the JVM to run chmod/stat). Before exec it reports the
            # parent's whole RSS, which would double-count the JVM.
            if p.pid != root.pid and p.name() == psutil.Process(p.ppid()).name():
                continue
            total += p.memory_info().rss
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return total


_CGROUP_STAT = Path("/sys/fs/cgroup/memory.stat")


def cgroup_anon() -> int | None:
    """Anonymous memory of this container's cgroup (cgroup v2), counted once per page.

    Inside Docker this is the preferred metric: it covers the Python driver, the JVM heap and
    native/off-heap allocations, excludes the page cache, and is not inflated by forked
    children sharing their parent's pages.

    Returns:
        Bytes of anonymous memory, or ``None`` outside a cgroup-v2 container.
    """
    try:
        for line in _CGROUP_STAT.read_text().splitlines():
            key, value = line.split()
            if key == "anon":
                return int(value)
    except (OSError, ValueError):
        return None
    return None


def memory_metric() -> str:
    """Name of the memory metric used by :class:`PeakMemory` in this environment.

    Returns:
        ``"cgroup_anon"`` in a container, else ``"tree_rss"``.
    """
    return "cgroup_anon" if cgroup_anon() is not None else "tree_rss"


class PeakMemory:
    """Context manager that samples tree RSS and records baseline and peak.

    Example:
        >>> with PeakMemory() as mem:
        ...     run_query()
        >>> mem.peak_bytes
    """

    def __init__(self, pid: int | None = None, interval_s: float = 0.05) -> None:
        self._proc = psutil.Process(pid or os.getpid())
        self._interval = interval_s
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.baseline_bytes = 0
        self.peak_bytes = 0

    def _sample(self) -> int:
        anon = cgroup_anon()
        return anon if anon is not None else tree_rss(self._proc)

    def _run(self) -> None:
        while not self._stop.is_set():
            self.peak_bytes = max(self.peak_bytes, self._sample())
            self._stop.wait(self._interval)

    def __enter__(self) -> PeakMemory:
        self.baseline_bytes = self._sample()
        self.peak_bytes = self.baseline_bytes
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        self.peak_bytes = max(self.peak_bytes, self._sample())


class Timer:
    """Wall-clock timer context manager (``time.perf_counter``)."""

    def __enter__(self) -> Timer:
        self.start = time.perf_counter()
        self.elapsed_s = 0.0
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.elapsed_s = time.perf_counter() - self.start
