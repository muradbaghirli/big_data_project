# How the project was built, step by step

This guide walks through the project in the order it was built. For each step it explains
**what** was done, **why** it was needed, and **what it teaches** about the systems. It also
covers the problems that came up, because they show more about how DataFusion, Spark and
Iceberg work than the parts that went smoothly.

---

## The big picture first

The question: *on one machine, is DataFusion (Rust) faster and leaner than Spark (JVM), and
does Comet (Rust inside Spark) close the gap?*

To answer it fairly, all three engines must read **the same data**, on **the same machine**,
with **the same resources**, and run **the same SQL**. Most of the project exists to make
that true.

```
            tpchgen-cli                    pyiceberg
 (generate) ───────────►  Parquet files  ───────────►  Iceberg tables  (raw.*)
                          data/sf10/                    warehouse/raw/
                                                              │
                         Iceberg REST catalog  ◄──────────────┤  "where is each table?"
                         (Docker container)                   │
                                                              ▼
             ┌───────────────────┬───────────────────┬───────────────────┐
             │  DataFusion       │  Spark            │  Spark + Comet    │
             │  (Rust)           │  (JVM)            │  (JVM + Rust)     │
             └─────────┬─────────┴─────────┬─────────┴─────────┬─────────┘
                       │  same SQL files: sql/tpch, sql/models, sql/marts
                       ▼
          time + memory + shuffle per query  →  results/*.csv  →  report + charts
```

---

## Step 1: Pick the tools

**What:** The harness is written in Python: it sends SQL to each engine and measures the
time. Python also has libraries for all three engines: `datafusion` (DataFusion's Python
bindings), `pyspark` for Spark, and `pyiceberg` for Iceberg.

**Why Python is acceptable for a performance benchmark:** Python only *orchestrates*. The
actual work, scanning 60 million rows, runs inside Rust (DataFusion) or the JVM (Spark). The
time spent in Python is negligible.

**Lesson:** the first test failed because **library versions must match exactly**.
pyiceberg-core (the Rust code that lets DataFusion read Iceberg) is compiled against one
specific DataFusion version, 54. Rust libraries share data structures directly in memory,
so a version mismatch can't work. That's why `datafusion` is pinned to 54 in
`pyproject.toml`.

## Step 2: Generate the data and load it into Iceberg

**What:**
1. `tpchgen-cli` generates the 8 TPC-H tables as Parquet files (`data/sf10/`).
2. `pyiceberg` copies them into **Iceberg tables** under `warehouse/raw/`.

**Key concepts:**
- **Parquet** is a columnar file format: values of one column are stored together, which makes
  scanning a few columns fast.
- **Iceberg** is a *table format* on top of Parquet files. It adds metadata files listing which
  Parquet files belong to the table right now (a *snapshot*), plus the schema and
  statistics. That's what turns "a folder of files" into a real table that several engines
  can safely share.
- **REST catalog** is a small server that answers "where is table `raw.lineitem`'s current
  metadata?" Every engine asks it, so they all see the same tables.

**Why load with pyiceberg rather than Spark or DataFusion:** so no engine has a
"home advantage". All three read byte-identical files.

**Scale factor:** SF1 is about 1 GB of raw data (6M `lineitem` rows), used for development.
SF10 is about 10 GB (60M rows), used for the real comparison.

## Step 3: Write the SQL once, for every engine

**What:** 22 TPC-H queries (`sql/tpch/`), 7 model tables (`sql/models/`), 5 marts
(`sql/marts/`).

**Why one SQL file per query instead of one per engine:** if each engine had its own SQL,
you could never be sure differences came from the engines rather than from the queries.

**Small dialect differences** were handled in two ways:
- Date arithmetic like `date '1998-12-01' - interval '90' day` was replaced by the computed
  date (`1998-09-02`). Same meaning, and it works everywhere.
- "Days between two dates" is written differently in each engine (Spark has `datediff`,
  DataFusion subtracts dates). The SQL uses a small placeholder, `{{days_between(a, b)}}`,
  which `src/dfbench/sql.py` replaces with the right syntax per engine.

**The lakehouse layers:**
- **raw**: the 8 TPC-H tables as generated.
- **models**: cleaner, analysis-friendly tables. *Facts* are events, like an order line.
  *Dimensions* describe things, like a customer.
- **marts**: tables that answer business questions, chosen to be **expensive**: a self-join
  producing about 120M part pairs, window functions over all customers, exact percentiles,
  and so on. Each one stresses a different part of an engine.

## Step 4: Wrap each engine behind the same interface

**What:** `src/dfbench/engines/` has one class per engine, each with the same two main
operations:
- `query(sql)`: run a query and return the result (used for TPC-H);
- `create_table_as(name, sql)`: build a table from a query (used for the lakehouse).

**Why:** the benchmark loop (`bench.py`) doesn't need to know which engine it's driving.
Every engine gets exactly the same treatment.

**How each engine is configured to be equal:**
| | DataFusion | Spark | Spark + Comet |
|---|---|---|---|
| Threads | 15 | 15 | 15 |
| Memory | 14 GB pool | 14 GB JVM heap | 4 GB heap + 10 GB off-heap |

Comet splits its memory differently because its Rust operators use memory *outside* the JVM
heap ("off-heap").

## Step 5: Decide what to measure, and how

**What `bench.py` records for every query run** (one row in a CSV file):
- **Wall time**: from sending the SQL until the full result is back.
- **Peak memory**: a background thread samples memory every 50 ms during the query.
- **Shuffle bytes** (Spark only): how much data Spark wrote to disk to move between stages.
  This is the number the proposal's prediction is about.

**Repetitions:** each query runs once as a **warm-up** (filling the OS file cache, letting the
JVM optimize code), then **3 measured times**. The report uses the **median**, which ignores
one unusually slow or fast run.

**Correctness:** a fast wrong answer is worthless, so `validate.py` compares every engine's
answer with Spark's. All 44 comparisons match, and at SF1 the row counts also match the
official TPC-H answers.

## Step 6: Test small first (SF1 on the Mac)

**What:** ran everything at SF1 to find bugs cheaply.

**Problems found, and what they teach:**
- *DataFusion couldn't open the Iceberg tables.* The error mentioned a version problem, but
  the real cause was a non-text setting being passed into Rust code. **Lesson:** error
  messages that cross language boundaries are often misleading.
- *DataFusion's table writes were slow*, because Python (pyiceberg) writes the files. They
  were made faster by writing several files in parallel. **Lesson:** DataFusion can't yet
  write Iceberg tables natively from Python. This remains a caveat in the results.
- *Spark crashed on result conversion* (an old library imported a module removed in
  Python 3.12). Fixed by collecting results in Arrow format directly.

## Step 7: Discover that Comet doesn't work on macOS, and move everything into Docker

**What happened:** Comet ran without errors on the Mac, but the query plans showed no Comet
operators. Comet ships its Rust code compiled **only for Linux**. On macOS it silently
falls back to plain Spark, so "Spark + Comet" would really have been measuring Spark.

**The fix:** run **all three engines inside the same Linux container** (`Dockerfile`). It
runs natively on Apple Silicon, with no emulation.

**Why all three, not just Comet:** if only Comet ran in Linux, the comparison would mix two
operating systems. One environment for all keeps it fair.

**Lesson:** always check the query plan (`results/plans/`) to confirm an engine did what you
think it did. Here the plan shows `CometIcebergNativeScan` and `CometHashAggregate`, which
proves Comet is really running.

## Step 8: Scale up to SF10, where the interesting problems appear

At 10× the data, three problems appeared that never showed at SF1. Each one is a finding
about the engines.

**8a. DataFusion ran out of memory building `fact_lineitem`.**
- A **hash join** builds an in-memory table from one input (the *build side*) and streams the
  other input past it. The build side should be the *smaller* table.
- DataFusion normally picks the smaller side using table statistics, but **the Iceberg
  connector doesn't give it any statistics**, so it used the table written first in the SQL:
  `lineitem`, 60M rows.
- DataFusion's hash join **can't spill to disk**, so it ran out of memory. Spark joins
  differently (sort-merge join) and *can* spill, so it survived.
- **Fix:** write the smaller table first in the lakehouse SQL. Spark ignores written order,
  so this doesn't affect it.

**8b. Comet ran out of memory.**
- With only 6 GB of off-heap memory shared by 15 parallel tasks, Comet's sort operation
  couldn't get memory. Moving to 10 GB off-heap fixed `fact_lineitem`.
- But on `mart_part_affinity` (about 120M pairs), Comet's Rust code used *more* memory than its
  budget, and the operating system killed it. **Spark (spills to disk) and DataFusion (spills
  its aggregation) both finished.** This is a real result: Comet is faster, but less robust
  under memory pressure.

**8c. The memory measurement was wrong.**
- Some peaks showed 31 GB on a machine with 19.5 GB, which is impossible. Spark briefly
  *forks* copies of itself while writing files, and each copy reported the full memory, so
  the sampler counted it twice.
- **Fix:** measure the whole container's memory as one number, as the Linux kernel reports
  it (`cgroup memory.stat`), which counts every page once.

After these fixes, **everything was re-run** under one configuration, so all reported numbers
are comparable.

## Step 9: Investigate the surprise

**Surprise:** DataFusion was only 8% faster than Spark on TPC-H, and much slower on simple
scan queries like Q6 and Q19.

**Investigation:** the query plan showed `input_partitions=1`. The Iceberg connector feeds
DataFusion through **one stream**, so one thread reads all the data while 14 others wait.

**Test (`scripts/scan_test.py`):** run the same queries in DataFusion on **the same Parquet
files**, but read directly instead of through the Iceberg connector.

| | Total time, 22 queries |
|---|---|
| DataFusion through Iceberg | 77.8 s |
| **DataFusion reading the Parquet directly** | **8.7 s** |
| Spark | 83.1 s |
| Spark + Comet | 35.8 s |

**Lesson:** DataFusion's *engine* is the fastest of the three by far. The bottleneck is the
young *DataFusion–Iceberg integration*. A benchmark can end up measuring the connector
instead of the engine, and only a controlled experiment like this one shows the difference.

## Step 10: The distributed prototype

**What:** `src/dfbench/distributed/` splits a query across 4 worker *processes*, each with its
own DataFusion:
1. **Stage 1:** each worker aggregates its share of the files and splits the result by key
   into buckets.
2. **Shuffle:** bucket *b* from every worker is sent to worker *b*.
3. **Stage 2:** each worker finishes the aggregation for its keys.

**Results:**
- Q1 got faster, but only because the workers read Parquet directly, the same effect as
  Step 9.
- The shuffle-heavy query was **no faster**: moving 345 MB between processes cost as much as
  the extra parallelism saved.

**Lesson:** this is the trade-off that Ballista and Spark make. Splitting work across
processes or machines lets you scale out, but every stage boundary costs a shuffle. On one
machine, that cost is mostly overhead, which is exactly the proposal's argument about Spark.

## Step 11: Analyze and report

`analyze.py` turns the CSVs into median tables (`results/summary_sf10.md`), charts
(`results/figures/`), and the prediction check (does DataFusion's advantage grow with Spark's
shuffle volume? Spearman ρ = 0.41, a moderate "partly"). `docs/experiment_report.md` has the
conclusions.

---

## The results in four sentences

1. **Comet** made Spark 2.3× faster on TPC-H, but crashed on the most memory-hungry table.
2. **DataFusion through Iceberg** was barely faster than Spark on TPC-H (8%) but 2× faster at
   building the lakehouse, and it used about a quarter of Spark's memory.
3. **DataFusion's engine itself** (reading Parquet directly) was about 9× faster than Spark and
   faster than Comet on every query. The Iceberg connector is the bottleneck.
4. The proposal's prediction holds for **memory** and for **the engine**, and only **partly**
   for the link to shuffle volume.

## Points to keep in mind when you explain it

- The lakehouse SQL puts small tables first in joins. This was needed for DataFusion and is
  harmless for Spark.
- DataFusion writes tables through Python (pyiceberg); Spark writes through Java.
- Spark's memory numbers mostly show the heap it was given, because the JVM keeps memory
  once it has used it.
- `mart_part_affinity` keeps only pairs bought together more than once. The expensive work
  still runs in full.
- I adjusted one result file by hand: the run numbers of Comet's extra rebuilds in
  `results/lakehouse_comet_sf10.csv` (values unchanged).
- `docs/ballista.md` should be checked against Ballista's documentation before you cite it.

## Where to look

| To understand… | Open |
|---|---|
| What a query looks like | `sql/tpch/q01.sql`, `sql/marts/mart_part_affinity.sql` |
| How timing and memory are measured | `src/dfbench/bench.py`, `src/dfbench/monitor.py` |
| How each engine is configured | `src/dfbench/engines/spark_engine.py` → `spark_conf()` |
| What Comet actually ran | `results/plans/sf10/comet/q01.txt` |
| All the numbers | `results/summary_sf10.md` |
| The conclusions | `docs/experiment_report.md` |
