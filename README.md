# Apache DataFusion vs. Apache Spark (+ Comet)

Single-machine comparison of three engines on the 22 TPC-H queries and on a three-layer
Apache Iceberg lakehouse build:

| Engine key   | What it is                                                               |
|--------------|--------------------------------------------------------------------------|
| `datafusion` | DataFusion 54 (datafusion-python), reading Iceberg via iceberg-rust       |
| `spark`      | Apache Spark 3.5 local mode, Iceberg Spark runtime                        |
| `comet`      | Spark 3.5 + DataFusion Comet plugin (native Iceberg scan, native shuffle) |

All engines share one Iceberg REST catalog and the same Parquet data files.

## Layout

```
sql/tpch/        22 TPC-H queries (validation parameters, dates pre-computed)
sql/models/      dimensional model: 3 facts + 4 dimensions
sql/marts/       5 computation-heavy marts
src/dfbench/     engines, runners, monitor, validation, analysis, distributed prototype
docs/            methodology, Ballista overview, report skeleton
scripts/         run_experiment.sh (the whole pipeline)
results/         CSVs, saved answers, query plans, figures, summary_sf*.md
```

## Quick start

Requirements: Docker Desktop (memory ≥ 20 GB for SF10, Settings → Resources) and `uv`.

```bash
scripts/run_experiment.sh 1      # development / correctness run (minutes)
scripts/run_experiment.sh 10     # main comparison
```

This starts the REST catalog, builds the runner image, downloads the Iceberg and Comet
jars, generates TPC-H data, loads `raw.*`, runs both workloads on every engine, checks
answers across engines and writes `results/summary_sf<N>.md` with figures.

### Why everything runs in Docker

Comet publishes native libraries only for Linux (`linux/amd64`, `linux/aarch64`). On macOS
Comet silently falls back to plain Spark. To compare the engines fairly, all three run in the
same `linux/arm64` container, which runs natively on Apple Silicon with no emulation.

### Individual steps

```bash
docker compose up -d --wait iceberg-rest
docker compose run --rm bench --sf 10 datagen
docker compose run --rm bench --sf 10 load-raw
docker compose run --rm bench --sf 10 tpch --engine comet --runs 3 --warmup 1
docker compose run --rm bench --sf 10 tpch --engine datafusion --queries q09 q18 q21
docker compose run --rm bench --sf 10 lakehouse --engine spark --only fact_lineitem mart_part_affinity
docker compose run --rm bench --sf 10 validate
docker compose run --rm bench --sf 10 distributed --workers 4
docker compose run --rm bench --sf 10 report
```

For local development on the host (DataFusion and plain Spark only, with Java 17 from
`brew install openjdk@17`), run `uv sync`, then `uv run dfbench --sf 1 ...`.

### Configuration (environment variables)

| Variable                   | Default                 | Meaning                                    |
|----------------------------|-------------------------|--------------------------------------------|
| `DFBENCH_MEMORY_GB`        | 14                      | Memory budget per engine (DF pool / Spark) |
| `DFBENCH_COMET_OFFHEAP_GB` | 10                      | Part of that budget moved off-heap (Comet) |
| `DFBENCH_THREADS`          | all cores               | DataFusion partitions = Spark `local[N]`   |
| `DFBENCH_SPARK_CONF`       | `{}`                    | JSON of extra Spark confs                  |
| `DFBENCH_COMET_VERSION`    | 1.2.0                   | Comet jar version                          |
| `DFBENCH_ICEBERG_VERSION`  | 1.12.0                  | Iceberg Spark runtime version              |

## Tests and linting

```bash
uv run pytest
uv run ruff format && uv run ruff check
```

See [docs/methodology.md](docs/methodology.md) for how measurements are taken and what to
watch out for when interpreting them.
