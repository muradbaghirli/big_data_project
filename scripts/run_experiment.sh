#!/usr/bin/env bash
# Full experiment, everything inside the Linux container so all engines share one environment.
#
#   scripts/run_experiment.sh 10          # SF10, 3 measured runs + 1 warm-up
#   RUNS=5 scripts/run_experiment.sh 1
#
# Before SF10: Docker Desktop -> Settings -> Resources -> Memory >= 20 GB.
set -euo pipefail
cd "$(dirname "$0")/.."

SF="${1:-1}"
RUNS="${RUNS:-3}"
ENGINES=(datafusion spark comet)
bench() { docker compose run --rm bench --sf "$SF" "$@"; }

docker compose up -d --wait iceberg-rest
docker compose build bench

# One-time setup (idempotent).
[ -f jars/comet-spark-spark3.5_2.12-*.jar ] 2>/dev/null || bench setup-jars
bench datagen
bench load-raw

# Workload 1: TPC-H. One engine at a time; each run is a fresh process (fresh JVM for Spark).
for e in "${ENGINES[@]}"; do
  bench tpch --engine "$e" --runs "$RUNS" --warmup 1
done
bench validate

# Workload 2: lakehouse build (models + marts from scratch).
for e in "${ENGINES[@]}"; do
  bench lakehouse --engine "$e" --runs "$RUNS"
done

# Distributed prototype (DataFusion workers).
bench distributed --workers 4 | tee "results/distributed_sf${SF}.txt"

bench report
echo "done -> results/summary_sf${SF}.md"
