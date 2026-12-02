# Benchmark methodology

## Environment

* One machine: Apple M5 Pro, 15 cores, 24 GB RAM. All engines run inside the same
  `linux/arm64` Docker container (Debian bookworm, Python 3.12, OpenJDK 17).
* Each engine run writes `results/env_<engine>_sf<N>.txt` (OS, cores, RAM visible to the
  container, thread count, memory limits). Only compare results whose env lines agree.
* Engines run **one at a time**, each in a fresh process (a fresh JVM for Spark).

## Data

* TPC-H generated with `tpchgen-cli` as ZSTD Parquet, split into `max(1, SF)` files per table.
* Loaded into unpartitioned Iceberg v2 tables (`raw.*`) with pyiceberg, an engine-neutral
  loader, so every engine reads byte-identical data files.
* Catalog: `apache/iceberg-rest-fixture` (JDBC/SQLite backend). The warehouse is a host
  directory mounted at the same absolute path in every container.

## Equal resources

| Setting            | DataFusion                          | Spark / Spark + Comet                      |
|--------------------|-------------------------------------|--------------------------------------------|
| Parallelism        | `target_partitions = N`             | `local[N]`, `shuffle.partitions = 2N`, AQE  |
| Memory budget      | fair spill pool = `DFBENCH_MEMORY_GB` | driver heap = budget (Spark); heap + off-heap = budget (Comet) |
| Spill / shuffle    | `/spill` (container volume)          | `spark.local.dir = /spill`                  |

## Workloads

1. **TPC-H**: all 22 queries against `raw.*`, with the spec's validation parameters. Interval
   arithmetic is replaced by pre-computed date literals and Q15's view by a CTE, so one SQL
   text runs on both dialects. Q11's fraction is `0.0001 / SF`.
2. **Lakehouse build**: 7 models, then 5 marts, each rebuilt from scratch with
   `DROP TABLE` followed by `CREATE TABLE ... AS SELECT`, timed per table. No UPDATE or
   MERGE.

SQL is shared across engines. The one dialect difference (whole days between two dates) is
a macro, `{{days_between(a, b)}}`. Spark gets `datediff`; DataFusion gets date subtraction.

## Measurements

| Metric          | How                                                                                  |
|-----------------|--------------------------------------------------------------------------------------|
| Wall time       | `time.perf_counter()` around the full query including result collection (TPC-H), or the full CTAS including the Iceberg commit (lakehouse) |
| Peak memory     | Background thread sampling RSS of the process tree (Python + JVM child) every 50 ms |
| Spark shuffle   | Sum of `shuffleWriteBytes` over all stages of the query's job group (Spark REST API) |
| Plans           | `EXPLAIN` output saved in `results/plans/` (checks that Comet is really native)     |

* 1 warm-up and 3 measured runs per TPC-H query; the report uses the **median** of the
  measured runs. The warm-up row is kept in the CSV (`is_warmup=True`) for a cold-cache view.
* The lakehouse build is repeated 3 times; each repetition rebuilds every table.

## Correctness

`dfbench validate` compares each engine's first TPC-H answer with Spark's after
normalization (column order kept, names ignored, rows sorted, numbers rounded to 2 decimals).
At SF1 the row counts also match the official TPC-H answer set. For the lakehouse, row counts
per table are recorded and should be identical across engines.

## Known caveats (state these in the report)

1. **DataFusion's Iceberg write path is pyiceberg.** DataFusion computes the result in
   Rust, but the Parquet files are written by pyarrow (in parallel threads) and committed by
   pyiceberg. Spark uses its own JVM Iceberg writer. Lakehouse write-heavy tables
   (`fact_lineitem`) therefore partly measure the writer, not just the engine.
2. **Comet writes through Spark's writer.** `spark.comet.write.iceberg.enabled` is off by
   default, so Spark + Comet differs from Spark only in scans, operators and shuffle.
3. **JVM RSS does not shrink after GC.** Spark's per-query peak is close to a running
   maximum. Report `peak_delta_gb` (peak minus the baseline at query start) next to the
   absolute peak.
4. **`mart_part_affinity` keeps pairs bought together more than once.** The self-join and
   the ~120M-group aggregation still run in full. Only the output written is small.
5. **Bind-mount I/O.** Data is read through Docker Desktop's file sharing. This is the same
   for every engine, but absolute times are slower than on bare metal.
6. **Prediction test.** The proposal predicts that DataFusion's advantage grows with Spark's
   shuffle volume. The report gives the Spearman rank correlation between per-query Spark
   shuffle GB and DataFusion speed-up, along with a scatter plot.
