# Apache DataFusion vs. Apache Spark: final report

*Murad Baghirli*

> Skeleton. Every `TODO` is filled from `results/summary_sf10.md` (and `summary_sf1.md`)
> after running `scripts/run_experiment.sh`. Do not enter numbers that are not in those files.

## 1. Introduction

Goal, systems compared (DataFusion, Spark, Spark + Comet) and the prediction from the
proposal: on a single machine DataFusion finishes TPC-H faster and with lower peak memory
than Spark, with the largest gap on join- and shuffle-heavy queries.

## 2. Systems

### 2.1 Apache Arrow
Columnar in-memory format: record batches, buffers and validity bitmaps; why vectorized
operators benefit from it.

### 2.2 DataFusion
SQL parser → logical plan → optimizer rules → physical plan → streaming execution of Arrow
batches; partitions and `RepartitionExec`; memory pool and spilling.
Include one `EXPLAIN` from `results/plans/sf10/datafusion/q18.txt`.

### 2.3 Spark and Comet
Stages and shuffle boundaries; how Comet replaces Spark operators with native DataFusion
ones (show `CometIcebergNativeScan`, `CometHashAggregate` and `CometExchange` in
`results/plans/sf10/comet/q01.txt`), and the cases where it falls back to Spark.

### 2.4 Iceberg
REST catalog, snapshots, data files; `iceberg-datafusion` (iceberg-rust) on the DataFusion
side and Comet's native Iceberg reader.

### 2.5 Distributed execution
Summary of [ballista.md](ballista.md) and of the prototype, with its results from
`results/distributed_sf10.txt`.

## 3. Lakehouse design
Raw → models → marts; the table of models and the table of marts (from the proposal), with
row counts at SF10. Note the `mart_part_affinity` `HAVING count(*) > 1` change.

## 4. Methodology
Short version of [methodology.md](methodology.md): hardware, container, equal threads and
memory, warm-up and repetitions, metrics, validation.

## 5. Results

### 5.1 TPC-H at SF10
* Runtime figure `results/figures/tpch_runtime_sf10.png`, memory figure
  `results/figures/tpch_memory_sf10.png`.
* Total time per engine: TODO.
* Queries where DataFusion is fastest/slowest relative to Spark: TODO.
* Comet speed-up over Spark: TODO.

### 5.2 Prediction check
* Scatter `results/figures/tpch_shuffle_vs_speedup_sf10.png`, Spearman ρ = TODO.
* Do the join-heavy queries (Q5, Q7, Q8, Q9, Q18, Q21) show the largest gap? TODO.

### 5.3 Lakehouse build
* Per-table runtime and memory figures. Which marts stress which engine. Failures or
  spilling (especially `mart_part_affinity`): TODO.

### 5.4 Correctness
`dfbench validate`: TODO / 44 answers match.

## 6. Discussion
Was the prediction right, and why (in-memory repartition vs disk shuffle, JVM and GC,
Arrow batches)? Where Spark or Comet did better and why. Threats to validity: the caveats in
methodology.md.

## 7. Conclusion
