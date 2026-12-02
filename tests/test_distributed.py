"""Tests for the distributed prototype's worker tasks (no catalog needed)."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from dfbench.distributed.coordinator import split
from dfbench.distributed.worker import from_ipc, merge_task, scan_task


def test_split_round_robin() -> None:
    """Files are spread round-robin across workers."""
    assert split(["a", "b", "c", "d", "e"], 2) == [["a", "c", "e"], ["b", "d"]]


def test_two_stage_shuffle_aggregation(tmp_path: Path) -> None:
    """Partial aggregates hashed into buckets, then merged, equal the single-node answer."""
    files = []
    for i in range(3):
        f = tmp_path / f"p{i}.parquet"
        pq.write_table(pa.table({"k": [1, 2, 3, 1], "v": [i, i, i, 10]}), f)
        files.append(str(f))
    partial = "select k, sum(v) as v from t group by k"
    final = "select k, sum(v) as v from partials group by k"
    stage1 = [scan_task([f], "t", partial, "k", 2, 1) for f in files]
    assert all(len(out) == 2 for out in stage1)
    results = [from_ipc(merge_task([o[b] for o in stage1], final, 1)) for b in range(2)]
    merged = pa.concat_tables(results).to_pydict()
    got = dict(zip(merged["k"], merged["v"], strict=True))
    assert got == {1: 0 + 1 + 2 + 30, 2: 3, 3: 3}
