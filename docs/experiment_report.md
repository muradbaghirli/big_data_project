# Experiment report: DataFusion vs Spark vs Spark + Comet (TPC-H SF10)

*Run on 2026-11-27. All numbers come from files in `results/`.*

## 1. Setup

| | |
|---|---|
| Machine | MacBook M5 Pro, 15 cores, 24 GB RAM, plugged in, High Power Mode |
| Environment | All engines in one `linux/arm64` Docker container (Docker VM: 15 CPUs, 19.5 GB) |
| Data | TPC-H **SF10** (`lineitem` 59,986,052 rows, `orders` 15M), ZSTD Parquet in Iceberg tables |
| Catalog | Iceberg REST catalog (`apache/iceberg-rest-fixture`) shared by all engines |
| Engines | DataFusion 54.1 (Python bindings, Iceberg via iceberg-rust) · Spark 3.5.10 + Iceberg 1.12 · Spark 3.5.10 + Comet 1.2.0 |
| Equal settings | 15 threads per engine, 14 GB memory budget per engine (Comet: 4 GB heap + 10 GB off-heap), spill on a container volume |
| Repetitions | TPC-H: 1 warm-up + 3 measured runs per query; lakehouse: 3 full rebuilds. Reported value = **median** |
| Memory metric | Container memory (`cgroup memory.stat anon`), sampled every 50 ms |

Machine details for each engine are in `results/env_<engine>_sf10.txt`.

## 2. What was run

| Step | Command (`docker compose run --rm bench --sf 10 …`) | Code / SQL used | Output |
|---|---|---|---|
| Generate data | `datagen` | `src/dfbench/setup.py` → `tpchgen-cli` | `data/sf10/` |
| Load raw layer | `load-raw` | `src/dfbench/setup.py` (pyiceberg) | `warehouse/raw/*` (8 Iceberg tables) |
| TPC-H, 3 engines | `tpch --engine {datafusion,spark,comet} --runs 3 --warmup 1` | `sql/tpch/q01–q22.sql`, `src/dfbench/bench.py`, `src/dfbench/engines/*` | `results/tpch_<engine>_sf10.csv`, `results/plans/sf10/`, `results/answers/sf10/` |
| Correctness | `validate` | `src/dfbench/validate.py` | log: **44/44 answers match** |
| Lakehouse, 3 engines | `lakehouse --engine {…} --runs 3` | `sql/models/*.sql` (7), `sql/marts/*.sql` (5) | `results/lakehouse_<engine>_sf10.csv`, `warehouse/models/*`, `warehouse/marts/*` |
| Distributed prototype | `distributed --workers 4` | `src/dfbench/distributed/*` | `results/distributed_sf10.txt` |
| Scan test (extra) | `python scripts/scan_test.py` | DataFusion: Iceberg connector vs plain Parquet, same files | `results/scan_test_sf10.txt` |
| Summary and charts | `report` | `src/dfbench/analyze.py` | `results/summary_sf10.md`, `results/figures/*_sf10.png` |

Full logs: `results/run_sf10*.log` (the final measurements are in `run_sf10_final.log`).

## 3. Results

### 3.1 TPC-H (22 queries)

| | DataFusion | Spark | Spark + Comet |
|---|---|---|---|
| **Total of median times** | 76.5 s | 83.1 s | **35.8 s** |
| Faster than Spark on | 13 / 22 queries | – | 21 / 22 queries |
| Median per-query peak memory | **3.1 GB** | 12.5 GB | 12.1 GB |
| Errors | 0 | 0 | 0 |

* **Comet is the clear winner**: 2.3× faster than Spark overall, up to 8.3× (Q1). Every
  query ran fully native, from the Iceberg scan through joins, aggregates and shuffle
  (`results/plans/sf10/comet/`).
* **DataFusion is only 8% faster than Spark overall.** It wins clearly on join-heavy queries
  (Q17 2.9×, Q13 1.7×, Q5 1.5×, Q9 1.4×) but loses badly on scan-and-filter queries over
  `lineitem` (Q19 0.12×, Q14 0.30×, Q12 0.31×, Q6 0.39×).
* **DataFusion uses far less memory**: a median 3.1 GB per query against about 12 GB for both
  Spark variants (DataFusion's maximum was 14.3 GB, on Q18).

Charts: `results/figures/tpch_runtime_sf10.png` and `tpch_memory_sf10.png`.

### 3.2 Why DataFusion was slow: the Iceberg connector (extra test)

DataFusion's query plans show the Iceberg scan arriving as **a single stream**
(`input_partitions=1`), so one thread reads and decodes all the data while the other 14 wait.
The connector also gives DataFusion no table statistics. To isolate this, the same 22 queries
were run in DataFusion on **the exact same Iceberg data files**, read directly as Parquet:

| | DataFusion via Iceberg connector | DataFusion via Parquet (same files) | Spark | Spark + Comet |
|---|---|---|---|---|
| Total of median times | 77.8 s | **8.7 s** | 83.1 s | 35.8 s |

* With the Iceberg connector out of the way, DataFusion is **9× faster** than through it, and
  **faster than both Spark and Comet on all 22 queries** (median 9.2× faster than Spark).
* So the slow DataFusion results come from the current DataFusion–Iceberg integration
  (pyiceberg-core 0.11), **not from DataFusion's execution engine**.

### 3.3 Prediction check

The proposal predicted that DataFusion would be faster than Spark, use less peak memory, and
have its biggest advantage on shuffle-heavy (join-heavy) queries.

| Part of the prediction | Result |
|---|---|
| Faster than Spark | **Through Iceberg: barely** (8% overall, slower on 9 queries). **Engine itself (Parquet path): yes, clearly** (about 9.5× in total) |
| Lower peak memory | **Yes**: a median of 3.1 GB vs 12.5 GB |
| Gap grows with Spark shuffle volume | **Partly**: Spearman ρ = 0.41 (Iceberg path) and 0.49 (Parquet path). The highest-shuffle queries (Q9 2.0 GB, Q17 1.3 GB, Q21 1.2 GB) are among DataFusion's wins, but the scan bottleneck adds noise |

Chart: `results/figures/tpch_shuffle_vs_speedup_sf10.png`.

### 3.4 Lakehouse build (7 models + 5 marts, CREATE TABLE AS SELECT)

| | DataFusion | Spark | Spark + Comet |
|---|---|---|---|
| Total (all 12 tables) | 69.8 s | 137.1 s | n/a (one table failed) |
| Total without `mart_part_affinity` | 49.5 s | 118.8 s | 55.5 s |
| `fact_lineitem` (60M-row join + write) | **22.0 s** | 34.7 s | 30.6 s |
| `mart_supplier_performance` (exact percentiles) | 4.7 s | 27.9 s | **3.6 s** |
| `mart_part_affinity` (self-join, about 120M pairs) | 20.2 s | **18.4 s** | **failed**: killed for running out of memory |

* For building the lakehouse, **DataFusion is about 2× faster than Spark** in total. Comet is
  close to DataFusion and fastest on several marts.
* **Comet could not build `mart_part_affinity`**. Its native memory use grew beyond the budget
  until the operating system killed the JVM (the container reached 20 GB). Spark (which spills
  to disk) and DataFusion (which spilled its aggregation) both finished it.
* All engines produced identical row counts for every table.

Charts: `results/figures/lakehouse_runtime_sf10.png` and `lakehouse_memory_sf10.png`.

### 3.5 Distributed prototype (4 worker processes)

| Query | Distributed | Single-node DataFusion | Shuffle | Result |
|---|---|---|---|---|
| TPC-H Q1 | 0.70 s | 4.54 s | 0 MB | matches |
| Large group-by (inner part of Q18) | 1.46 s | 1.38 s | 345 MB | matches |

Q1 is faster distributed because the workers read Parquet directly, avoiding the
single-stream Iceberg scan, the same effect as in §3.2. The shuffle-heavy query is no faster
than single-node: moving 345 MB between processes costs as much as it saves. That is the
cost the proposal attributes to Spark's shuffle.

## 4. Problems found during the run and how they were fixed

| Problem | Fix |
|---|---|
| Comet's published jar has no macOS native library, so on macOS it silently ran as plain Spark | All engines run in a Linux arm64 container |
| DataFusion ran out of memory building `fact_lineitem`: without statistics it built its hash table on `lineitem` (60M rows), and DataFusion hash joins cannot spill | Lakehouse SQL puts the smaller table first in each join (Spark ignores written join order). TPC-H SQL unchanged |
| Comet failed `fact_lineitem` with 6 GB off-heap memory (`ExternalSorterMerge` allocation failed) | Comet memory split changed to 4 GB heap + 10 GB off-heap (same 14 GB total), as Comet's documentation recommends |
| Memory sampler double-counted forked JVM processes (31 GB peaks on a 19.5 GB VM) | Switched to the container's own memory counter |
| Power mode switched mid-run | All final measurements were re-run in High Power Mode |

## 5. Caveats for the final report

1. DataFusion writes Iceberg tables through pyiceberg/pyarrow (Python), and Spark/Comet through
   Spark's Java writer, so lakehouse times include different writers.
2. The Spark JVM keeps its heap once grown, so Spark memory numbers reflect the configured
   heap more than what each query actually needed.
3. `mart_part_affinity` writes only pairs bought together more than once. The full join and
   aggregation still run.
4. Comet's lakehouse medians use 3 rebuilds for 11 tables. `mart_part_affinity` had 1
   (failed) attempt. After the JVM was killed, rebuilds 2–3 were run separately.
5. One machine, one scale factor (SF10). The SF100 stretch goal was not attempted.
6. The DataFusion-on-Parquet numbers (§3.2) come from a separate script (`scripts/scan_test.py`,
   median of 3 after 1 warm-up) without memory measurement.

## 6. Conclusion

* **DataFusion's engine is the fastest and most memory-efficient** of the three: through plain
  Parquet it beat Spark by about 9× and Comet on every query, and it needed a quarter of
  Spark's memory.
* **Its Iceberg integration is the bottleneck.** Through Iceberg, DataFusion was barely faster
  than Spark on TPC-H, though still 2× faster on the lakehouse build.
* **Comet is the most effective drop-in upgrade for Spark** (2.3× on TPC-H), but it fails on
  the most memory-hungry workload, where plain Spark survives by spilling.
