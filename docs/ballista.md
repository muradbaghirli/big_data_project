# Apache DataFusion Ballista: design overview

*Background only: Ballista was not run or benchmarked in this project.*

## Why it exists

DataFusion runs a query inside one process. Its physical plan is a tree of operators that
stream Arrow `RecordBatch`es, and when data has to be redistributed (for a hash join or a
grouped aggregation) a `RepartitionExec` operator moves batches between threads **in
memory**. That is fast, but limited to one machine's cores and RAM. Ballista adds what is
needed to run the same plans across many machines.

## Components

| Component     | Role                                                                                 |
|---------------|--------------------------------------------------------------------------------------|
| **Client**    | A normal DataFusion `SessionContext` configured to connect to a remote scheduler (`df://host:50050`). SQL and DataFrame APIs are unchanged. |
| **Scheduler** | Receives a plan over gRPC, splits it into stages, tracks job and stage state, assigns tasks to executors, and serves results and metadata. |
| **Executors** | Long-running processes, each with a DataFusion runtime. They run tasks, write shuffle output, and serve it to other executors through **Arrow Flight**. |

Plans travel between processes as protobuf, using DataFusion's `datafusion-proto`
serialization. This is why custom operators or UDFs must have codecs to run distributed.

## From one plan to many stages

1. The client produces a DataFusion **physical plan** and submits it.
2. The scheduler's distributed planner cuts the plan wherever DataFusion would repartition
   data. Each cut becomes a **stage boundary**:
   * the upstream side ends in a `ShuffleWriterExec`, which hash-partitions its output and
     writes each partition as Arrow IPC files on the executor's local disk;
   * the downstream side starts with a `ShuffleReaderExec` (an "unresolved" placeholder until
     the upstream stage finishes), which fetches those partitions from whichever executors
     produced them, using Arrow Flight.
3. Each stage has one **task per input partition**. The scheduler keeps an execution graph,
   and a stage becomes runnable once all the stages it depends on have completed.
4. Executors either poll the scheduler for work (pull) or are sent tasks directly (push).
   They report task status and the locations of their shuffle files back to the scheduler.
5. The final stage's output is fetched by the client.

## Comparison with the engines we benchmarked

| | DataFusion (single node) | Ballista | Spark |
|---|---|---|---|
| Unit of execution | Partitions of one plan, threads in one process | Tasks of stages on executors | Tasks of stages on executors |
| Data exchange | `RepartitionExec`, in memory | Shuffle files on disk + Arrow Flight | Shuffle files on disk + block manager |
| Data format | Arrow batches | Arrow batches / Arrow IPC | JVM `InternalRow` / columnar via plugins |
| Fault tolerance | None (query fails) | Re-run failed tasks/stages | Lineage-based stage recomputation |

Ballista keeps DataFusion's vectorized Arrow execution inside each task, but it brings back
Spark's **stage + disk shuffle** model at stage boundaries. Our proposal predicts that this
model is the main single-machine overhead of Spark. So, on one machine, we would expect
Ballista to fall between DataFusion and Spark. Its advantage only shows up when data or
compute exceeds one machine.

## Relation to our prototype

`src/dfbench/distributed/` is a much smaller version of the same idea:

* the coordinator splits a table's Iceberg data files across worker **processes**;
* stage 1 runs a partial aggregate in each worker's own DataFusion session and
  hash-partitions the output (the shuffle write);
* the coordinator routes bucket *b* of every worker's output to stage-2 task *b* (the shuffle
  read), which runs the final aggregate;
* data moves between processes as **Arrow IPC** bytes, the format Ballista sends over
  Flight.

What it lacks compared with Ballista: a general plan splitter (stages are written by hand,
per query), network transport (data passes through the coordinator), spill-to-disk
shuffle, scheduling across machines, and any fault tolerance.
