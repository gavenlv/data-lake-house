# Lesson 04: The Batch Layer — Dataproc Serverless + PySpark + Iceberg + Cloud Workflows

> **Course positioning**: This is the batch-processing volume of the "Data Lakehouse on GCP" training series. It goes from zero to expert and is built around the real, runnable chain in the [data-lake-house](../../../README.md) repository: **GCS bronze Parquet → Dataproc Serverless PySpark → BigLake Iceberg REST Catalog → GCS Warehouse**.
>
> **Tech stack**: Dataproc Serverless runtime `2.3` (Spark 4.0 / Scala 2.13), Apache Iceberg `1.10.1` (`iceberg-spark-runtime-4.0_2.13` + `iceberg-gcp-bundle`), BigLake Metastore Iceberg REST Catalog (`https://biglake.googleapis.com/iceberg/v1/restcatalog`), Cloud Workflows, Cloud Scheduler, Terraform.
>
> **Suggested duration**: 4 hours theory + 3 hours labs + 2 hours advanced topics. Recommended path: §1–§4 for foundations → §5–§7 mapped to repository code → §8–§9 for production and expert depth → §10 hands-on labs → §11 self-test and cheat sheet.
>
> **Conventions**: "Implemented in this repo" means you can find the behavior in the repository's own code/config. "Generic capability" means the feature exists in Spark / Iceberg / GCP services but the repository scaffold does not currently use or wrap it — included so you can extend the design when needed.

---

## Table of Contents

- §0 Course Guide and File Map
- §1 Batch Fundamentals and Lakehouse Batch Architecture
- §2 Spark Core Principles
- §3 Production-Grade PySpark Coding
- §4 Dataproc Serverless Deep Dive and Deployment Architecture
- §5 Orchestration on GCP: Cloud Scheduler + Cloud Workflows + Terraform
- §6 Line-by-Line Walkthrough of Repository Jobs
- §7 Performance Tuning
- §8 Production Operations
- §9 Expert Topics
- §10 Hands-On Labs (7 labs)
- §11 Self-Test Questions and Answers, Cheat Sheet, Glossary, Official Links

---

## §0 Course Guide and File Map

### 0.1 What You Will Learn

After completing this course, you should be able to:

1. Explain bronze / silver / gold layering, idempotency, incremental vs full processing, late-arriving data, and lookback windows, and draw both the batch data-flow diagram and the orchestration sequence diagram.
2. Describe Spark's Driver/Executor model, Jobs/Stages/Tasks, DAG, lazy evaluation, narrow vs wide dependencies, Shuffle, AQE, Catalyst, Tungsten, and the memory model.
3. Write PySpark jobs with explicit schemas that are testable, rerunnable, and guarded by data-quality gates.
4. Submit and troubleshoot Dataproc Serverless batches independently: understand `pysparkBatch`, `runtimeConfig`, `environmentConfig`, service accounts and IAM, networking, logs, quotas, and the cost model.
5. Read and modify the orchestration parameters in `infra/workflows/submit_batch.yaml`, `infra/orchestration.tf`, and `Makefile`, then trigger and trace an execution manually.
6. Explain `bronze_to_iceberg.py` and `iceberg_maintenance.py` line by line, and describe how the upstream `ingest.py` schema contract constrains downstream processing.
7. Perform Iceberg file compaction, snapshot expiration, metadata inspection, rollback/recomputation, and locate performance bottlenecks using a tuning checklist.
8. Build a failure taxonomy and runbooks, and review a runtime ↔ Spark ↔ Scala ↔ Iceberg jar version upgrade matrix.

### 0.2 Prerequisites

- Basic SQL (JOIN, GROUP BY, window functions) and Python 3 (argparse, exceptions, try/finally).
- Familiarity with GCS, IAM service accounts, and basic Terraform syntax.
- Nice to have: Lesson 03 (Streaming Layer) if present, or the "Architecture" and "Data Contract" sections of the [README](../../../README.md).

### 0.3 Where This Lesson Sits in the Overall Architecture

The repository's data flow contains a **hot path** (Pub/Sub → Dataflow → bronze Parquet + ClickHouse) and a **batch path** (this lesson). The batch path consumes the bronze Parquet written by the streaming layer and produces the Iceberg silver table `lakehouse.silver.events`, which can later serve as the source of truth for gold-layer aggregates and ClickHouse backfills. See the [README architecture section](../../../README.md).

```mermaid
flowchart LR
    subgraph S1["Upstream: streaming ingestion"]
        PS["Pub/Sub<br/>events-raw"] --> DF["Dataflow<br/>pipelines/streaming/ingest.py"]
        DF -->|"60s window Zstd Parquet"| BR[("GCS bronze<br/>gs://bucket/bronze/events/")]
        DF -->|"4s micro-batches"| CH[("ClickHouse<br/>lakehouse.events")]
        DF -->|"parse failures"| DL[("GCS deadletter<br/>gs://bucket/deadletter/events/")]
    end
    subgraph S2["This lesson: batch jobs and maintenance"]
        SCH["Cloud Scheduler"] --> WF["Cloud Workflows<br/>submit_batch.yaml"]
        WF -->|"batches.create"| DP["Dataproc Serverless<br/>PySpark runtime 2.3"]
        DP -->|"read lookback window"| BR
        DP -->|"MERGE INTO / CALL procedures"| CAT["BigLake Iceberg<br/>REST Catalog"]
    end
    subgraph S3["Lake storage"]
        WH[("GCS warehouse<br/>gs://bucket/lakehouse/")]
        ICE["lakehouse.silver.events<br/>Iceberg v2 / days(ts) partitions"]
        CAT --- WH
        ICE --- CAT
    end
    DP -->|"writes data / manifest / metadata"| WH
    ICE -.->|"evolution (gold layer / backfill)"| CH
```

### 0.4 Repository File Map

| File | Role | Lessons |
| --- | --- | --- |
| [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) | Daily incremental job: bronze Parquet → Iceberg silver MERGE | §3, §6 |
| [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) | Weekly maintenance: `rewrite_data_files` + `expire_snapshots` | §6, §9 |
| [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) | Upstream bronze writer; defines the `EVENTS_SCHEMA` contract | §6.4 |
| [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) | Generic batch workflow (reused by daily load and weekly maintenance) | §5 |
| [infra/orchestration.tf](../../../infra/orchestration.tf) | Workflow, two Scheduler jobs, `batch_properties` / `batch_args` assembly | §5.4 |
| [infra/variables.tf](../../../infra/variables.tf) | Runtime version, Iceberg jar coordinates, cron schedules, lookback hours | §4.2, §8.5 |
| [infra/iam.tf](../../../infra/iam.tf) | Least-privilege IAM for `lakehouse-batch`, `lakehouse-orchestrator`, `lakehouse-scheduler` | §4.4, §5.3 |
| [infra/network.tf](../../../infra/network.tf) | VPC, subnet (Private Google Access), Cloud NAT | §4.5 |
| [infra/outputs.tf](../../../infra/outputs.tf) | Outputs `workflow_name`, `batch_service_account`, `catalog_warehouse` | §5.1 |
| [Makefile](../../../Makefile) | `publish-batch`, `batch-run`, `maintenance-run`, manual submission JSON | §5.5, §10 |
| [scripts/bootstrap.sh](../../../scripts/bootstrap.sh) | Creates the BigLake catalog, generates secrets, publishes scripts to GCS | §6.5 |
| [docs/operations.md](../../../docs/operations.md) | Production inspection, alerting, backup/restore, batch failure playbooks | §8 |
| [docs/security.md](../../../docs/security.md) | IAM matrix, CVE governance, dependency upgrade principles | §4.9, §8.6 |

### 0.5 Terminology

- **batch**: one stateless run of a Spark application created through the Dataproc Serverless `Batches` API, identified by a unique operation/batch resource name.
- **runtime SA**: the service account the Spark application uses while running; in this repository it is `lakehouse-batch@<project>.iam.gserviceaccount.com`.
- **orchestrator SA**: the service account Cloud Workflows runs as; in this repository it is `lakehouse-orchestrator@...`.
- **lookback**: the time window of bronze files re-scanned by each batch run, controlled by `--lookback-hours` (default 24).
- **MERGE**: Spark/Iceberg row-level DML that updates or inserts target rows based on a match condition; used here for idempotent upsert by `event_id`.

---

## §1 Batch Fundamentals and Lakehouse Batch Architecture

### 1.1 What Batch Processing Is and When to Use It

Batch processing operates on **bounded data**: offline computation triggered on a schedule or manually, where the input is a finite set (the files in a directory, a time window, a table snapshot) and the output is complete once the job finishes.

| Dimension | Batch | Streaming (this repo's Dataflow path) |
| --- | --- | --- |
| Input | Bounded: files already on GCS / Iceberg snapshots | Unbounded: continuous Pub/Sub messages |
| Latency | Minutes to hours (set by the schedule) | Seconds (4s window + 2s buffer here) |
| Computation | Global sorts, large JOINs, windowed dedupe, MERGE | Bounded by windows/state; incremental aggregates and simple transforms |
| Cost shape | Pay per run (Serverless) | Long-running workers billed hourly |
| Failure recovery | Rerun the whole batch (requires idempotency) | Checkpoint/auto-restart + downstream idempotency |
| Role here | Turn bronze into a queryable silver source of truth; maintain table health | Low-latency writes to bronze and ClickHouse |

**Why does a lakehouse need batch?** To achieve low latency, streaming writes many small files, does no global dedupe, and only guarantees at-least-once delivery. The batch layer **converges** this raw data into a clean, deduplicated, replayable open table format (Iceberg) and performs table maintenance (compaction, snapshot expiration). This "stream + batch, lake storage as source of truth" combination is the core design of this repository.

### 1.2 Layering: raw → bronze → silver → gold

```mermaid
flowchart TD
    RAW["Raw<br/>Pub/Sub JSON messages"] -->|"Dataflow parse/validate"| B["Bronze<br/>gs://bucket/bronze/events/<br/>Zstd Parquet, raw event grain, append-only"]
    B -->|"Daily Dataproc Serverless<br/>dedupe + MERGE"| S["Silver<br/>lakehouse.silver.events<br/>Iceberg v2, days(ts) partitions, unique by event_id"]
    S -->|"Downstream aggregates/wide tables"| G["Gold<br/>BI-oriented metrics / wide tables"]
    S -.->|"backfill / rebuild"| CH["ClickHouse serving layer"]
```

| Layer | Location in this repo | Format | Writer | Responsibility |
| --- | --- | --- | --- | --- |
| Raw | Pub/Sub `lakehouse-<env>-events-raw` | JSON | Business systems | Original event payload; 7-day retention (Pub/Sub default) |
| Bronze | `gs://<bucket>/bronze/events/` | Parquet + Zstd, files rolled per 60s window | [ingest.py](../../../pipelines/streaming/ingest.py) | Source of truth, recomputable; lifecycle to Nearline at 30 days, Coldline at 90 days |
| Silver | `lakehouse.silver.events` (BigLake catalog `lakehouse`) | Iceberg v2, Parquet + Zstd, `PARTITIONED BY (days(ts))` | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) | Deduplicated, queryable, idempotent updates by `event_id` |
| Gold | Not defined in the repo yet | — | — | Room to evolve: DAU, funnels, sessions, etc. |
| Serving | ClickHouse `lakehouse.events` | `ReplicatedReplacingMergeTree`, 90-day TTL | [ingest.py](../../../pipelines/streaming/ingest.py) | Sub-second queries; derived and rebuildable |

Data contract (see the [README data contract](../../../README.md)): `event_id`, `event_type`, and `ts` are required; `payload` is a JSON string (≤1 MB). Both bronze and silver keep the same five columns: `event_id STRING`, `event_type STRING`, `ts TIMESTAMP`, `source STRING`, `payload STRING`.

### 1.3 Idempotency: The First Principle of Batch Processing

**Idempotency** means running the same job on the same logical input once or N times produces the same final result. Batch jobs must be idempotent because schedulers retry, operators rerun, and failures require backfills.

This repository implements near-exactly-once results through three mechanisms:

1. **Deterministic in-batch dedupe**: group by `event_id`, order by `ts` descending, keep the first row (`row_number() == 1`) — only the newest version of an event survives within a batch.
2. **Deterministic MERGE**: `MERGE INTO ... ON target.event_id = source.event_id`; when matched, only update if `source.ts >= target.ts`, otherwise ignore; when not matched, `INSERT *`. Rerunning the same input yields the same table contents.
3. **Conditional protection**: `source.ts >= target.ts` prevents out-of-order or rerun data from regressing newer records.

> **Note**: Strictly speaking this is **result idempotency**, not exactly-once execution. If a job crashes after committing an Iceberg snapshot but before returning, a rerun executes the MERGE again and the result is still identical — that is the value of result idempotency. Iceberg's atomic snapshot commit guarantees the table always exposes a complete, consistent state.

```mermaid
flowchart LR
    T0["now - lookback_hours"] --> W["Scan bronze Parquet whose mtime falls in<br/>[now-24h, now+5min)"]
    W --> R["spark.read.parquet(*files)"]
    R --> D["dedupe_batch:<br/>Window.partitionBy(event_id)<br/>orderBy(ts desc) + row_number()=1"]
    D --> M{"MERGE INTO<br/>event_id matched?"}
    M -->|"not matched"| I["INSERT *"]
    M -->|"matched and source.ts >= target.ts"| U["UPDATE SET *"]
    M -->|"matched but source.ts earlier than target.ts"| K["Ignore (keep target version)"]
    I --> C["Iceberg commits a new snapshot"]
    U --> C
    K --> C2["No row changes (no-op / empty commit)"]
```

### 1.4 Incremental vs Full, Lookback Windows, and Late-Arriving Data

| Strategy | Approach | Pros | Cons | This repo |
| --- | --- | --- | --- | --- |
| Full refresh | Read all bronze and rewrite the target table each run | Simple logic, self-healing | Slows linearly with data volume; expensive rewrites | Not used daily |
| Incremental | Process only files after a stored watermark | Low cost, bounded latency | Depends on watermark correctness/file naming; hard to detect missed files | Uses "time window + idempotent MERGE" |
| Lookback window | Read files modified in the last N hours; absorb duplicates via idempotent MERGE | Tolerates delay and out-of-order; no exact watermark; reruns are safe | Files in the window are re-read (~2× overlap for 24h with a daily schedule) | ✅ `--lookback-hours`, default 24 |

**Why use file modification time (mtime) instead of event time?**

- Bronze files are written by Dataflow per 60s processing window; the `ts` inside is the event occurrence time (possibly earlier than write time), while `mtime` is the object's last-modified time and reflects files that just landed on GCS.
- Late events (e.g., upstream replay delayed by 6 hours) have old `ts` but fresh `mtime`, so batch still captures them in the lookback window. Partitioning only by event time would miss them.
- The trade-off is relying on GCS object mtime accuracy; object creation/overwrite updates mtime, which is usually reliable.

**Handling late-arriving data**:

1. Bronze is append-only and never drops late events;
2. The lookback window automatically covers files that landed in the last 24 hours;
3. If upstream delay exceeds 24 hours, increase `batch_lookback_hours` in [infra/variables.tf](../../../infra/variables.tf); the cost is scanning more files per run;
4. Extreme cases require a one-off backfill (see §8.3).

**Lookback window boundaries** (see [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)):

```python
now = datetime.now(timezone.utc)
start_ms = int((now - timedelta(hours=args.lookback_hours)).timestamp() * 1000)
end_ms = int((now + timedelta(minutes=5)).timestamp() * 1000)
```

- The interval is half-open: `[start_ms, end_ms)`;
- `end_ms` adds a 5-minute tolerance so files landing exactly as the job starts are not missed due to clock skew between the batch machine and GCS; together with idempotent MERGE, reading a few extra minutes cannot create duplicates.

### 1.5 Batch Architecture Diagram (Dedicated)

The diagram below shows the **batch data path**: GCS bronze → Dataproc Serverless → BigLake Iceberg REST Catalog → GCS warehouse.

```mermaid
flowchart LR
    subgraph P1["1. Input"]
        BR[("GCS bronze<br/>Parquet files (per window)")]
    end
    subgraph P2["2. Compute (Dataproc Serverless Batch)"]
        DRV["Driver JVM<br/>PySpark script"]
        EXE["Executors<br/>dynamically allocated"]
        DRV --> EXE
        EXE --> DRV
    end
    subgraph P3["3. Metadata control plane"]
        RC["BigLake Iceberg<br/>REST Catalog"]
        MET[("Metastore<br/>table defs / snapshots / manifest list pointers")]
        RC --- MET
    end
    subgraph P4["4. Storage"]
        WH[("GCS warehouse<br/>gs://bucket/lakehouse/<br/>data/ + metadata/")]
    end
    BR -->|"list files in mtime window<br/>spark.read.parquet"| DRV
    DRV -->|"loadTable / commitTable<br/>HTTP + OAuth"| RC
    DRV -->|"GCSFileIO writes"| WH
    EXE -->|"read splits"| BR
    EXE -->|"write data files"| WH
    RC -.->|"returns metadata location and credentials"| DRV
```

### 1.6 Orchestration Sequence Diagram (Dedicated)

The diagram below shows the full sequence Cloud Scheduler → Cloud Workflows → Dataproc Batches API → operation polling → Spark runtime → GCS/Catalog (matching [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) and [infra/orchestration.tf](../../../infra/orchestration.tf)).

```mermaid
sequenceDiagram
    autonumber
    participant SCH as Cloud Scheduler
    participant WF as Cloud Workflows
    participant API as Dataproc Batches API
    participant RT as Serverless Spark Driver/Executors
    participant GCS as GCS
    participant RC as BigLake REST Catalog
    SCH->>WF: POST /executions (OAuth token = scheduler SA)<br/>body.argument = JSON parameters
    WF->>API: googleapis.dataproc.v1.projects.locations.batches.create
    API-->>WF: operation (done=false)
    API->>RT: start batch (runtime SA = lakehouse-batch)
    loop poll every 30 seconds (sys.sleep)
        WF->>API: operations.get(name=operation.name)
        API-->>WF: op (done / error)
    end
    RT->>GCS: listStatus(bronze/events) filtered by mtime
    RT->>GCS: spark.read.parquet(*files)
    RT->>RC: CREATE NAMESPACE/TABLE IF NOT EXISTS
    RT->>GCS: write data and metadata files
    RT->>RC: MERGE commits a new snapshot (commitTable)
    API-->>WF: op.done=true, op.error=null
    WF-->>SCH: return "Dataproc batch finished: " + operation.name
    Note over WF,SCH: If op.error is non-null: raise op.error, execution marked FAILED
```

### 1.7 Summary and Checkpoints

- The four keywords of batch processing: **bounded input, scheduled trigger, idempotent result, rerunnable**.
- The repository achieves watermark-free incremental idempotency via "lookback window + in-batch dedupe + conditional MERGE".
- Bronze is the source of truth, silver is the queryable open table format, and ClickHouse is a rebuildable derived serving layer.
- Remember two chains: the **data chain** (bronze → Serverless → REST Catalog → GCS warehouse) and the **orchestration chain** (Scheduler → Workflows → Batches API → operation polling).

---

## §2 Spark Core Principles

> This chapter explains how Spark turns a DataFrame/SQL into distributed tasks. Once these principles are clear, the coding rules in §3 and the tuning advice in §7 stop being memorized trivia.

### 2.1 Driver / Executor and Runtime Structure

```mermaid
flowchart TB
    subgraph D["Driver (one JVM running your main())"]
        MAIN["PySpark user code<br/>SparkSession.builder.getOrCreate()"] --> CAT["Catalyst<br/>parse → analyze → optimize → physical plan"]
        CAT --> DAGS["DAGScheduler<br/>splits Stages at shuffle boundaries"]
        DAGS --> TS["TaskScheduler<br/>dispatches Tasks to Executors"]
    end
    subgraph E["Executors (JVM processes, dynamically scaled)"]
        T1["Task (one per partition)<br/>Execution memory"]
        T2["Task (one per partition)"]
        SM[("BlockManager<br/>cache / Shuffle reads")]
    end
    TS -->|"serialized Task + closure"| T1
    TS -->|"serialized Task + closure"| T2
    T1 -->|"Shuffle Write to disk"| SH[("Shuffle data<br/>local disk / remote shuffle service")]
    SH -->|"Shuffle Read"| T2
    D -->|"reads/writes via GCSFileIO / Hadoop FS"| GCS["GCS object storage"]
    D -->|"REST calls loadTable / commitTable"| RC["BigLake REST Catalog"]
```

- **Driver**: runs your Python code (talking to the JVM over Py4J), builds logical plans, schedules tasks, and commits Iceberg transactions. `collect()`, `count()`, and `show()` pull results back to the Driver and can exhaust Driver memory on large data.
- **Executor**: the JVM that executes Tasks — reading input splits, computing, writing shuffle and output files.
- **On Dataproc Serverless**: Driver and Executors are managed by the service. You only submit `pysparkBatch` plus configuration; Executor count and sizing are handled dynamically by the service (see §4.7).

### 2.2 Lazy Evaluation, Transformations vs Actions, and the DAG

Spark's DataFrame API is **lazy**: defining a transformation only builds a logical plan; nothing executes until an action is called.

| Category | Examples | Behavior |
| --- | --- | --- |
| Narrow transformation | `select`, `filter`, `withColumn`, `drop` | Each input partition maps to one output partition; can pipeline without shuffle |
| Wide transformation | `groupBy().agg()`, non-broadcast `join`, `distinct()`, `orderBy()`, `Window.partitionBy` (when not already partitioned by the key) | Requires cross-partition redistribution — a shuffle |
| Action | `count()`, `collect()`, `show()`, `write`, row-level DML inside `spark.sql("MERGE ...")` | Triggers Job execution |

```python
# Lazy: none of the three lines reads data immediately
df = spark.read.parquet("gs://bucket/bronze/events/part-*.parquet")     # define read
staged = df.filter("event_type <> ''").withColumn("y", F.year("ts"))    # transformation
# Action: only now is a Job created and executed
staged.writeTo("lakehouse.silver.events").append()
```

**DAG (directed acyclic graph)**: Spark compiles the transformation chain into a DAG and slices it. The DAG enables: (1) global optimization (predicate pushdown, column pruning, merging adjacent narrow transforms); (2) recomputing only lost partitions on failure; (3) pipelining within a Stage across wide boundaries.

### 2.3 Job / Stage / Task and Shuffle

- **Job**: each action triggers a Job (some SQL commands such as `MERGE` trigger multiple internal Jobs).
- **Stage**: a Job is split into Stages at shuffle boundaries; a Stage is a pipeline of narrow transformations.
- **Task**: within a Stage, each input partition becomes one Task; task count ≈ the number of partitions at the end of that Stage. Parallelism is driven by `spark.default.parallelism`, `spark.sql.shuffle.partitions`, and input file splitting.

```mermaid
flowchart LR
    subgraph N["Narrow dependencies (no Shuffle, pipelined within one Stage)"]
        A1["Partition 0"] --> B1["filter → map"]
        A2["Partition 1"] --> B2["filter → map"]
    end
    subgraph W["Wide dependencies (Shuffle, creates a Stage boundary)"]
        B1 --> X["Shuffle Write<br/>partition by key to disk"]
        B2 --> X
        X --> Y1["Shuffle Read → aggregate<br/>output partition 0"]
        X --> Y2["Shuffle Read → aggregate<br/>output partition 1"]
    end
    subgraph S["Stage boundary"]
        S0["Stage 0 (read + narrow transforms)"] --> S1["Stage 1 (aggregate/sort)"]
    end
```

**Why is Shuffle expensive?** Intermediate data must be serialized, written to disk, transferred over the network, and deserialized — with potential small-file pressure and GC overhead. Tuning is fundamentally: **eliminate unnecessary shuffles, control shuffle partition counts, avoid data skew**.

### 2.4 Partitions and Parallelism

- **A partition is the unit of parallelism**: one Task processes one partition.
- Input partition count is determined by file size and `spark.sql.files.maxPartitionBytes` (default 128 MB), plus whether files are splittable.
- Bronze files are produced per 60s window, so there are many small files. Readers coalesce them into task splits, so it is not literally "one file = one task forever", but file listing (`listStatus`) and metadata overhead grow with file count.
- Output partition count determines output file count: `df.repartition(n)` shuffles; `df.coalesce(n)` avoids shuffle but can only reduce partitions.

### 2.5 Catalyst Optimizer and Tungsten / Whole-Stage Codegen

**Catalyst**, Spark SQL's rule- and cost-based optimizer, runs:

1. **Parse**: SQL/DataFrame → unresolved logical plan.
2. **Analyze**: resolve table names, column types, and schemas against the catalog (Iceberg metadata is read here).
3. **Optimize**: predicate pushdown, column pruning, constant folding, partition pruning, null propagation, join reordering.
4. **Plan**: choose physical operators (BroadcastHashJoin vs SortMergeJoin, HashAggregate, etc.).
5. **Codegen**: Tungsten fuses operators into generated Java bytecode, reducing virtual calls and intermediate object allocation.

**Tungsten** also includes off-heap memory management, binary layout (`UnsafeRow`), and cache-sensitive sorting. The practical takeaway: **prefer DataFrame/SQL built-in expressions over hand-written Python UDFs**. Python UDFs serialize data between the JVM and Python workers and usually run much slower than built-ins, especially row-by-row UDFs.

```sql
-- Inspect the optimized plan (works in an interactive shell or inside a job)
EXPLAIN FORMATTED
SELECT event_type, count(*) FROM lakehouse.silver.events GROUP BY event_type;
```

### 2.6 AQE (Adaptive Query Execution)

AQE adjusts the physical plan at runtime based on **actual Stage statistics** (real data volume and partition sizes). It is enabled by default since Spark 3.2 and remains the default in Spark 4.0.

```mermaid
flowchart LR
    P1["Initial physical plan<br/>shuffle partitions = 200"] --> E1["Execute map-side Stage"]
    E1 --> S["Collect runtime statistics<br/>actual size per partition"]
    S --> D{"AQE decisions"}
    D -->|"merge small partitions"| C1["Coalesce shuffle partitions<br/>e.g. 200 → 8"]
    D -->|"detect skewed partitions"| C2["Skew Join splitting<br/>split large partition into sub-partitions"]
    D -->|"table is actually small"| C3["Convert SortMergeJoin to BroadcastJoin"]
    C1 --> E2["Execute reduce-side Stage"]
    C2 --> E2
    C3 --> E2
```

Key properties (generic Spark config; not set explicitly in this repo, so runtime defaults apply):

| Config | Default (Spark 4.0) | Purpose |
| --- | --- | --- |
| `spark.sql.adaptive.enabled` | `true` | Master switch |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | Merge adjacent small shuffle partitions |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | Split skewed join partitions |
| `spark.sql.adaptive.autoBroadcastJoinThreshold` | same as `autoBroadcastJoinThreshold` (≈10 MB) | Runtime broadcast threshold |
| `spark.sql.adaptive.localShuffleReader.enabled` | `true` | Use local shuffle reader after coalescing |

### 2.7 Memory Model

```mermaid
flowchart TD
    TOT["Executor total memory =<br/>spark.executor.memory + memoryOverhead + offHeap"] --> HEAP["JVM heap (spark.executor.memory)"]
    TOT --> OVER["Overhead (spark.executor.memoryOverhead)<br/>JVM internals, Python workers, NIO, etc."]
    TOT --> OFF["Off-heap (spark.memory.offHeap.enabled/size)<br/>disabled by default"]
    HEAP --> UM["User Memory (about 40%)<br/>user data structures / UDF objects / metadata"]
    HEAP --> SM["Spark Memory (about 60%, spark.memory.fraction=0.6)"]
    SM --> EX["Execution Memory<br/>join / sort / aggregate / shuffle"]
    SM --> ST["Storage Memory<br/>cache / broadcast<br/>(storageFraction default 0.5)"]
    EX <-->|"borrow from each other; spill to disk"| ST
```

- **Typical out-of-memory symptoms**: `Container killed by YARN/GC overhead`, `FetchFailed`, repeated task retries, surging spill, `OutOfMemoryError`.
- **Common misconception**: bigger `spark.executor.memory` is always better. Oversized Executors cause long GC pauses and reduce scheduling elasticity; on Serverless the Executor sizing is managed by the service, so reduce shuffle, control partitioning, avoid skew, and avoid `collect` instead.
- **Python-side memory**: PySpark Python worker processes live outside the JVM heap and count toward container overhead; be careful when using `mapInPandas`/`applyInPandas` with large pandas chunks.

### 2.8 Caching, Broadcast, and Checkpointing

```python
from pyspark import StorageLevel

# Cache when the same DataFrame is consumed by multiple actions (cost: Storage Memory)
events = spark.table("lakehouse.silver.events").where("event_type = 'page_view'")
events.cache()          # or persist(StorageLevel.MEMORY_AND_DISK)
events.count()          # triggers cache population
events.groupBy("source").count().show()
events.unpersist()      # release explicitly

# Broadcast: replicate a small table to every Executor to avoid shuffling the big side
small = spark.table("lakehouse.silver.dim_source")   # generic example; table not in repo
df.join(F.broadcast(small), "source", "left")
```

- **Broadcast cost**: the broadcast variable is collected on the Driver and distributed to Executors; too large a table causes Driver OOM or network pressure. Do not broadcast big tables casually.
- **Checkpoint**: truncates lineage and materializes data to reliable storage; useful for iterative algorithms or very long lineages, generally unnecessary for plain ETL.

### 2.9 Fault Tolerance and Lineage

- Spark provides **lineage-based fault tolerance**: every RDD/DataFrame records its parent partitions and transformation logic; a lost partition is recomputed on demand.
- Shuffle files are a fault-tolerance boundary: if shuffle data is lost, upstream Stages rerun to regenerate it.
- **Output fault tolerance**: plain file writes (`append`) are not transactional; retries can leave partial or duplicate files. The repository therefore does not rely on "exactly-once file writes"; it relies on **Iceberg atomic snapshot commits + idempotent MERGE** for correctness.
- On Dataproc Serverless, failed Executors are retried by the service; a Driver failure fails the batch, which surfaces through Workflows and is recovered by rerun/backfill.

### 2.10 DataFrame / SQL Quick Reference

| Need | DataFrame API | SQL |
| --- | --- | --- |
| Read Parquet | `spark.read.parquet(*paths)` | `SELECT * FROM parquet.\`gs://...\`` |
| Read Iceberg table | `spark.table("lakehouse.silver.events")` | `SELECT * FROM lakehouse.silver.events` |
| Parse JSON with an explicit schema | `F.from_json(col, schema)` | `from_json(payload, '...')` |
| Latest row per group | `F.row_number().over(w) == 1` | `ROW_NUMBER() OVER (...) = 1` |
| Row with max sort value | `F.max_by("ts", "ts")` | `max_by(ts, ts)` |
| Dedupe (whole row or subset) | `df.dropDuplicates(["event_id"])` | `SELECT DISTINCT ...` / window |
| Row-level upsert | — | `MERGE INTO ...` |
| View the plan | `df.explain("formatted")` | `EXPLAIN FORMATTED ...` |

---

## §3 Production-Grade PySpark Coding

### 3.1 Production Job Skeleton

A rerunnable, testable, debuggable PySpark batch job usually follows a fixed pipeline:

```mermaid
flowchart TD
    A["1. parse_args()<br/>explicit args, clear defaults"] --> B["2. Validate args<br/>3-part table name / catalog consistency"]
    B --> C["3. build_spark()<br/>catalog, IO, default catalog configs"]
    C --> D["4. Discover input<br/>filter files by lookback window"]
    D --> E{"Input empty?"}
    E -->|"yes"| F["Log and return (exit code 0)"]
    E -->|"no"| G["5. Read + explicit schema handling"]
    G --> H["6. Pure transformations<br/>dedupe / normalize / mask"]
    H --> I["7. Data-quality gate<br/>assertions / quarantine bad rows (recommended extension)"]
    I -->|"fail"| X["Raise exception → non-zero exit<br/>Workflows raises op.error"]
    I -->|"pass"| J["8. Idempotent write<br/>MERGE INTO / overwritePartitions"]
    J --> K["9. Emit metrics logs<br/>row counts / file counts / timing"]
    K --> L["finally: spark.stop()"]
    F --> L
```

In [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) this maps to `parse_args` → table-name validation → `build_spark` → `list_recent_parquet` → `ensure_table` → `dedupe_batch` → `MERGE INTO` → `count()` → `finally: spark.stop()`. Step 7 (data-quality gate) is a **recommended extension** not present in the current repository version; a reference implementation is given below.

### 3.2 Explicit Schemas and JSON Handling

**Why must schemas be explicit?**

- `spark.read.parquet()` infers schema from footers quickly, but if upstream changes a field type (e.g., `ts` from epoch millis to string), inference can silently produce `null` or incompatible types.
- Calling `from_json` without a schema yields unexpected `STRING`/`STRUCT<value: STRING>` results; an explicit `StructType` is the only reliable approach.
- An explicit schema codifies the upstream/downstream **contract in code** and becomes the target of unit-test assertions.

The repository's upstream bronze schema is defined in [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py):

```python
EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("ts", pa.timestamp("ms", tz="UTC"), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
    ]
)
```

The corresponding PySpark/Iceberg schema (see `ensure_table` DDL): `event_id STRING NOT NULL, event_type STRING NOT NULL, ts TIMESTAMP NOT NULL, source STRING NOT NULL, payload STRING NOT NULL`. Note that Parquet `timestamp("ms", tz="UTC")` reads as Spark `TimestampType` (session time zone normally UTC), aligned with the Iceberg `TIMESTAMP` column under UTC semantics.

**Parsing `payload` (arbitrary JSON stored as a string)**:

```python
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType

payload_schema = StructType([
    StructField("url", StringType()),
    StructField("referrer", StringType()),
    StructField("duration_ms", LongType()),
])

events = spark.table("lakehouse.silver.events")
parsed = (
    events
    .withColumn("p", F.from_json("payload", payload_schema))
    .select("event_id", "event_type", "ts", "source", "p.url", "p.referrer", "p.duration_ms")
)
```

**Serializing back**: `F.to_json(F.struct("url", "referrer"))` compresses structured fields back into a JSON string (useful when normalizing payload before writing to ClickHouse). By default `from_json` returns a `null` struct on malformed JSON; modes are `PERMISSIVE` (default), `FAILFAST`, `DROPMALFORMED`. In production, parse first, then route rows whose parsed struct is `null` to a quarantine area instead of dropping them.

### 3.3 Window Functions and Dedupe Patterns

**Scenario**: the same `event_id` may appear multiple times due to upstream retries or at-least-once streaming delivery. Keep the row with the latest `ts` (ties may keep any row; add a stable tie-breaker if deterministic results matter).

**Pattern A: `row_number()` — the repository's `dedupe_batch` (implemented in this repo)**

```python
def dedupe_batch(raw_df):
    window = Window.partitionBy("event_id").orderBy(F.col("ts").desc())
    return (
        raw_df.select("event_id", "event_type", "ts", "source", "payload")
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
```

- `Window.partitionBy("event_id")` shuffles rows with the same `event_id` to one partition (wide dependency); `orderBy(ts desc)` sorts within each partition.
- On ties (same `event_id` and `ts`) `row_number()` may be non-deterministic; if tied rows differ, append a stable sort key (e.g., `payload` or input file name) to guarantee rerun determinism.
- This function is a **pure DataFrame transformation** that does not depend on external state, so it is easy to unit test (§3.7).

**Pattern B: `dropDuplicates` — simpler, but ignores time**

```python
# Dedupe whole rows or a column subset; does not guarantee keeping the latest ts
deduped = raw_df.dropDuplicates(["event_id"])
```

Use only when duplicate rows are completely identical (or any copy is equivalent). Since events can be updated in this repository, it uses `row_number()` instead.

**Pattern C: `max_by` / aggregate (`argMax` equivalent)**

```python
# Keep the full row with the max ts per event_id (Spark 3.0+ max_by)
latest = raw_df.groupBy("event_id").agg(
    F.max_by(F.struct("event_type", "ts", "source", "payload"), "ts").alias("latest")
).select("event_id", "latest.*")
```

`max_by(x, y)` returns the `x` associated with the maximum `y`, equivalent to ClickHouse `argMax(x, y)`. Compared with `row_number()`, it aggregates without a global sort and can be more memory-friendly for some distributions; however, tie behavior still depends on the implementation, and it is less flexible than window functions for complex ordering logic.

**Other common windows**:

| Window | Use | Note |
| --- | --- | --- |
| `Window.partitionBy("event_id").orderBy(F.col("ts").desc())` | Latest per group | Hot `event_id`s can skew the shuffle |
| `Window.orderBy("ts")` (no partitionBy) | Global row number/running totals | All data goes to very few partitions — **never use on large tables** |
| `Window.partitionBy("source").orderBy("ts").rowsBetween(-9, 0)` | Sliding-window stats | Buffers partition data in memory |
| `F.lag` / `F.lead` | Inter-event gaps / sessionization | Depends on stable window ordering |

### 3.4 Joins, Data Skew, and Mitigation Strategies

**Join strategy selection** (Spark decides automatically; hints can override):

| Strategy | Trigger (simplified) | Good for | Risk |
| --- | --- | --- | --- |
| Broadcast Hash Join | One side below `spark.sql.autoBroadcastJoinThreshold` or explicit `F.broadcast` | Dimension/small tables | Broadcasting large tables causes Driver/Executor OOM |
| Sort Merge Join | Both sides large, equi-join | Default large-table join | Two-sided shuffle + sort |
| Shuffle Hash Join | One side smaller than broadcast threshold but memory fits | Sufficient memory | Oversized partitions OOM |
| Broadcast Nested Loop | Non-equi join | Tiny tables | Expensive; avoid |

**Data skew**: a few keys have far more rows than others, making individual Tasks extremely slow or fail.

```mermaid
flowchart LR
    A["Join input hash-partitioned by key"] --> B["Partition 0: 1M rows"]
    A --> C["Partition 1: 1K rows"]
    A --> D["Partition 2: 1K rows"]
    B --> E["Task 0 runs long<br/>Stage is dragged down"]
    C --> F["Task 1 finishes fast"]
    D --> F
    E --> G["Diagnose: Spark UI task-duration distribution<br/>or AQE skew events"]
    G --> H["Mitigate: AQE skewJoin split / filter hot keys / salting / broadcast small side / pre-aggregate"]
```

**Mitigation options**:

1. **Let AQE split automatically**: `spark.sql.adaptive.skewJoin.enabled=true` (default); tune `skewedPartitionFactor` / `skewedPartitionThresholdInBytes`.
2. **Turn a large-table join into a broadcast**: if one side is a dimension table (e.g., a `source` mapping), `F.broadcast` it or rely on auto-broadcast, avoiding the big-side shuffle and skew entirely.
3. **Handle hot keys separately**: filter out an abnormally frequent `event_id`, join it separately, then `union` the rest.
4. **Salting**: add a random prefix `0..N-1` to the big-table key and replicate the small side N times, turning one partition into N. Generic technique; amplifies the other side, so use carefully.
5. **Pre-aggregate**: aggregate before joining when possible.
6. **Separate null keys**: huge numbers of `null` keys concentrate in one shuffle partition; filter or randomize null keys in join conditions.

**Join correctness reminder**: confirm join key uniqueness before joining; non-unique keys cause Cartesian amplification. For `left` joins, filtering on right-side columns after the join changes semantics (`WHERE right.col IS NULL` behaves like an anti-join; distinguish it from `left_anti`).

### 3.5 Idempotent Writes: Iceberg MERGE INTO and Overwrites

**Pattern 1: MERGE INTO (used by the daily job)**

```sql
MERGE INTO lakehouse.silver.events AS target
USING staged_events AS source
ON target.event_id = source.event_id
WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

Key points:

- **The source must be unique on the match key**: the repository dedupes the whole batch first, preventing the same `event_id` from appearing twice in source (Iceberg requires source uniqueness on the ON condition; otherwise it may error or have undefined behavior).
- **Extra predicates on matched clauses**: `WHEN MATCHED AND source.ts >= target.ts` stops older data from overwriting newer data.
- **`UPDATE SET *` / `INSERT *`**: match by column name (requires source and target column sets to match; explicit column lists are safer if schema drift is possible).
- **Atomicity**: Spark + Iceberg commit MERGE as one Iceberg snapshot; failures leave no half-written state.
- The repository relies on `spark.sql.extensions=...IcebergSparkSessionExtensions` injected through submission properties (see [infra/orchestration.tf](../../../infra/orchestration.tf) and `WORKFLOW_PROPERTIES` in [Makefile](../../../Makefile)); Spark 4.0 also supports MERGE row-level DML natively.

**Pattern 2: Dynamic partition overwrite (`overwritePartitions` / `replaceWhere`, generic capability)**

Suited to full-recompute jobs that rebuild a day/hour partition:

```python
# Overwrite only partitions with ts on a specific day (if the table is partitioned by days(ts))
day = "2026-12-19"
(
    spark.table("lakehouse.silver.events")
    .where(F.to_date("ts") == day)
    .writeTo("lakehouse.silver.staging_example")
    .overwritePartitions()
)
```

```sql
-- Replace a specific partition precisely with a SQL hint
INSERT OVERWRITE TABLE lakehouse.silver.events
REPLACE WHERE days(ts) = date('2026-12-19')
SELECT ...;
```

> `replaceWhere` requires the partition expression to match the table's partition spec. The repository does not currently use this pattern (MERGE already provides incremental idempotency). For large historical backfills, partition overwrite is more efficient than row-level MERGE.

**Pattern 3: `append` only for immutable append-only tables** such as log archives or event tables without updates. This events table has update semantics, so `append` is not used.

### 3.6 CLI Arguments, Logging, and Exit Codes

**Argument parsing**: use `argparse`, mark required flags with `required=True`, and give sensible defaults (`--rest-uri`, `--lookback-hours`).

```python
def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="bronze Parquet -> Iceberg silver")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--bronze-path", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    parser.add_argument("--lookback-hours", type=int, default=24)
    return parser.parse_args(argv)
```

**Failure semantics**:

| Situation | Behavior | Exit code / result | Orchestration view |
| --- | --- | --- | --- |
| Missing argument | `argparse` prints usage to stderr | Non-zero process exit | Batch FAILED, Workflows `raise op.error` |
| Business validation failure (table not 3-part, catalog mismatch) | `raise SystemExit("...")` | Non-zero | Same as above |
| Empty input | Log and return normally | 0 | Batch SUCCEEDED, log "lookback files: 0" |
| Spark/SQL exception | Uncaught exception propagates | Non-zero, full stack trace in driver logs | Batch FAILED, Workflows fails |
| Iceberg commit failure / unsupported procedure | Exception | Non-zero | Same; troubleshoot per §8.2 |

**Logging conventions**:

- Use `print(..., flush=True)` or `logging` with a prefix and key metrics so Cloud Logging is searchable. The repository uses `[bronze-to-iceberg] ...` and `[maintenance] ...` prefixes:
  - `lookback files: <N>`: number of input files (0 means no new files in the window — normal);
  - `merged into <table>, total rows: <N>`: total rows after commit (a full-table `count()` is expensive on large tables; production could use Iceberg snapshot summary or drop it);
  - `rewrite_data_files: <rows>` / `expire_snapshots: <rows>`: result rows returned by the procedures.
- Avoid logging per-record data on the Driver (slow and costly at volume); never log sensitive payloads.
- `spark.sparkContext.setLogLevel("WARN")` reduces Spark's INFO noise but hides some diagnostics; temporarily switch to INFO while troubleshooting.

**Exception-handling principles**:

- **Never swallow exceptions**: re-raise or exit non-zero, otherwise the orchestration layer reports success while data was not written.
- **`finally: spark.stop()`**: always stop the SparkSession; both repository scripts wrap their logic in `try/finally`.
- When cleanup or failure metrics are needed, log in `except` and then `raise`.

### 3.7 Testable Transformations

Separating **pure transformations** (DataFrame → DataFrame, args → result) from **I/O and SparkSession construction** is the key to unit-testing PySpark jobs.

```python
# Recommended structure (example):
def transform(raw_df):            # pure function: no I/O, no global SparkSession dependency
    return dedupe_batch(raw_df)

def main(argv=None):
    args = parse_args(argv)
    spark = build_spark(args)
    try:
        files = list_recent_parquet(spark, ...)
        if files:
            ensure_table(spark, ...)
            staged = transform(spark.read.parquet(*files))
            write_merge(spark, staged, args.table)
    finally:
        spark.stop()
```

**Local Spark unit-test approach** (requires local `pyspark` and a matching Java; in CI `pip install pyspark==<matching version>`):

```python
import unittest
from pyspark.sql import SparkSession
from bronze_to_iceberg import dedupe_batch  # ensure the module is importable

class DedupeBatchTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("dedupe-test")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_keeps_latest_ts_per_event(self):
        raw = self.spark.createDataFrame(
            [
                ("e1", "view", "2026-12-19T01:00:00Z", "web", "{}"),
                ("e1", "view", "2026-12-19T02:00:00Z", "web", '{"v":2}'),
                ("e2", "click", "2026-12-19T03:00:00Z", "app", "{}"),
            ],
            "event_id STRING, event_type STRING, ts TIMESTAMP, source STRING, payload STRING",
        )
        out = {r["event_id"]: r["payload"] for r in dedupe_batch(raw).collect()}
        self.assertEqual(out, {"e1": '{"v":2}', "e2": "{}"})
```

The repository's current tests ([tests/test_scripts.py](../../../tests/test_scripts.py), [tests/test_transforms.py](../../../tests/test_transforms.py)) cover streaming transforms and script gates; **there are no local PySpark unit tests yet**. The example above is a starting point for CI. See [.github/workflows/ci.yml](../../../.github/workflows/ci.yml).

**Integration-test approach** (costlier, closer to reality): run a minimal `bronze_to_iceberg.py` in an isolated test project/bucket (few Parquet files → test catalog/table) to verify DDL, MERGE semantics, jar coordinates, and IAM; use it as the acceptance gate for runtime/Iceberg upgrades.

### 3.8 Data-Quality Assertions and Gates

Batch processing is the last gate before data enters silver. Add cheap, fast assertions before MERGE (**recommended extension, not implemented in this repo**):

```python
from pyspark.sql import functions as F

def assert_quality(staged_df):
    """Gate before MERGE; raise to fail the batch."""
    total = staged_df.count()
    bad = staged_df.filter(
        F.col("event_id").isNull()
        | (F.trim("event_id") == "")
        | F.col("event_type").isNull()
        | F.col("ts").isNull()
        | (F.length("payload") > 1_000_000)
    ).count()
    if total > 0 and bad / total > 0.001:      # e.g. fail when bad rows exceed 0.1%
        raise ValueError(f"quality gate failed: {bad}/{total} invalid rows")
    # Primary key uniqueness (should be 0 after dedupe)
    dup = staged_df.groupBy("event_id").count().filter("count > 1").count()
    if dup:
        raise ValueError(f"quality gate failed: {dup} duplicated event_id")
    return total
```

**Gate design principles**:

- **Threshold rather than zero tolerance**: real-world data always has dirty records; use ratios/counts so one bad row does not stop the pipeline.
- **Distinguish blocking vs alerting**: missing required columns or duplicate primary keys block; minor anomaly rates alert and quarantine.
- **Emit metrics**: row counts, bad-row counts, duplicate rates, min/max `ts` for reconciliation and monitoring (§8.7).

### 3.9 Quarantine / Dead-Letter Patterns

```mermaid
flowchart TD
    IN["Input (bronze files / batch to merge)"] --> SP["Parse + validate"]
    SP -->|"valid"| OK["Valid rows → dedupe → MERGE into silver"]
    SP -->|"invalid (missing fields/too long/unparseable/quality anomaly)"| Q["Quarantine<br/>gs://bucket/quarantine/<br/>or separate Iceberg table silver.events_quarantine"]
    Q --> FIX["Manual/rule-based repair"]
    FIX -->|"fixed and re-ingested (write to bronze or rerun)"| IN
    OK --> MON["Metrics & alerts: bad-row rate / quarantine volume"]
    Q --> MON
```

- **Upstream Dataflow already has dead-lettering**: parse failures go to `gs://<bucket>/deadletter/events/` (see [ingest.py](../../../pipelines/streaming/ingest.py) and [docs/operations.md](../../../docs/operations.md) §7.1). Batch usually need not re-parse JSON (payload is already a string) but should still gate structured columns.
- **Batch-side quarantine**: do not drop bad rows silently or fail the entire MERGE; `filter` them into a quarantine path/table (with error reason and source file) and MERGE the good rows.
- **Replay**: after fixing upstream or rules, re-publish quarantined data to bronze or rerun the backfill pipeline (idempotent MERGE makes duplicates safe).

### 3.10 Chapter Summary

- A production PySpark job = **explicit args and validation + explicit schema + pure transforms + quality gate + idempotent writes + clear logs/exit codes + finally cleanup**.
- Dedupe with window `row_number()` ordered by time; use `dropDuplicates` only for fully equivalent duplicates; `max_by` is the `argMax` equivalent.
- MERGE is the primary idempotent upsert on Iceberg; partition overwrite suits partition-level recomputation.
- Pure transformations make local Spark unit testing possible.

---

## §4 Dataproc Serverless Deep Dive and Deployment Architecture

> Note: Google has recently rebranded the product as **Managed Service for Apache Spark**, and some documentation paths moved to `cloud.google.com/managed-spark/docs`. `Dataproc Serverless`, `gcloud dataproc batches`, and the Batches API are still in use, and the repository's code/REST paths all refer to Dataproc. This lesson uses "Dataproc Serverless" throughout.

### 4.1 Batches API vs Long-Running Clusters

| Dimension | Dataproc Serverless (Batches API) | Dataproc Cluster |
| --- | --- | --- |
| Operations | No cluster; submit a batch, service manages Driver/Executors | Create/configure/upgrade/scale clusters with masters and workers |
| Startup latency | Cold start (tens of seconds to minutes depending on runtime/dependencies) | Zero if always-on, but the cluster carries baseline cost |
| Workloads | Scheduled ETL, one-off batches, Spark SQL, maintenance | Interactive notebooks/Presto/Hive, custom components, very long jobs |
| Billing | DCU-seconds + shuffle storage; stops when done | Node-hours + management fee even when idle |
| Customization | Limited: `runtimeConfig.properties`, jars/packages, restricted init | Custom components, init actions (with performance/security trade-offs) |
| Metadata/history | Spark UI not retained long-term by default; Persistent History Server available (generic) | Can host History Server / Hive Metastore |
| This repo | ✅ batch jobs and maintenance | ❌ not used |

```mermaid
flowchart TD
    Q1{"Need a long-running cluster / interactive development / custom components?"} -->|"yes"| CL["Dataproc Cluster"]
    Q1 -->|"no"| Q2{"Mostly standard SQL with little Spark-ecosystem dependency?"}
    Q2 -->|"yes"| BQ["Evaluate BigQuery / managed SQL first"]
    Q2 -->|"no, need PySpark + Iceberg writes and procedures"| Q3{"Periodic, cold start acceptable, zero ops?"}
    Q3 -->|"yes"| SL["Dataproc Serverless Batches (this repo)"]
    Q3 -->|"no, need always-on low latency"| CL
```

### 4.2 Runtime Versions and Component Compatibility Matrix

Dataproc Serverless binds Spark / Scala / Python / built-in libraries through a **runtime version**. This repository uses `2.3`:

| Runtime | Spark | Scala | Notes |
| --- | --- | --- | --- |
| 2.0 | 3.1 | 2.12 | Older |
| 2.1 | 3.3 | 2.12 | |
| 2.2 | 3.5 | 2.12 | |
| **2.3** | **4.0** | **2.13** | Repository `dataproc_runtime_version = "2.3"` |

> Exact minor versions and lifecycle (which runtimes are EOL) follow the official "Runtime version list / release notes". Always check before upgrading.

**Iceberg jars must match the Spark major.minor and Scala version exactly**:

| Component | Coordinate in this repo | Notes |
| --- | --- | --- |
| `iceberg_spark_runtime` | `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1` | `4.0` = Spark major.minor, `2.13` = Scala; both must match runtime 2.3 |
| `iceberg_gcp_bundle` | `org.apache.iceberg:iceberg-gcp-bundle:1.10.1` | Provides `org.apache.iceberg.gcp.gcs.GCSFileIO` and GCP auth (ADC / service account) |
| `spark.sql.extensions` | `org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions` | Registers Iceberg SQL extensions and procedures (Spark 4.0 supports procedures natively, but the config is kept for compatibility) |

**Version upgrade checklist** (the repo already hints at this in [README known limitations](../../../README.md) and [infra/variables.tf](../../../infra/variables.tf)):

1. `infra/variables.tf`: update `dataproc_runtime_version`, `iceberg_spark_runtime`, `iceberg_gcp_bundle` together;
2. `Makefile`: update the hardcoded `"runtime_version":"2.3"` in `WORKFLOW_COMMON` and the jar coordinates in `WORKFLOW_PROPERTIES` (⚠️ this is a **duplicated configuration point**, the easiest place to forget during upgrades; consider reading from Terraform outputs or extracting variables);
3. Validate with `make publish-batch && make batch-run && make maintenance-run` in a sandbox;
4. Verify BigLake REST Catalog compatibility with the new Iceberg metadata protocol and procedures.

### 4.3 Anatomy of a Batch Submission Request

Cloud Workflows' `submit_batch.yaml` ultimately calls `batches.create`. The request body has three blocks:

| Field | Purpose | Repository value |
| --- | --- | --- |
| `pysparkBatch.mainPythonFileUri` | Entry Python file location | `gs://<bucket>/pipelines/bronze_to_iceberg.py` or `iceberg_maintenance.py` |
| `pysparkBatch.args` | CLI args passed to the script | `local.batch_args` / `local.maintenance_args` assembled by Terraform |
| `runtimeConfig.version` | Dataproc runtime version | `var.dataproc_runtime_version` (default `2.3`) |
| `runtimeConfig.properties` | Spark configuration key-values (incl. `spark.jars.packages`, catalog config) | `local.batch_properties` |
| `environmentConfig.execution.serviceAccount` | Runtime service account for the job | `lakehouse-batch@<project>.iam.gserviceaccount.com` |

Equivalent `gcloud` command (for manual submissions and labs):

```bash
gcloud dataproc batches submit pyspark \
  "gs://${BUCKET}/pipelines/bronze_to_iceberg.py" \
  --region="${REGION}" \
  --version="2.3" \
  --service-account="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com" \
  --properties="spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1" \
  --properties="spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions" \
  --properties="spark.sql.defaultCatalog=lakehouse" \
  --properties="spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog" \
  --properties="spark.sql.catalog.lakehouse.type=rest" \
  --properties="spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog" \
  --properties="spark.sql.catalog.lakehouse.warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse" \
  --properties="spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO" \
  --properties="spark.sql.catalog.lakehouse.header.x-goog-user-project=${PROJECT_ID}" \
  -- \
  --catalog=lakehouse \
  --warehouse="bl://projects/${PROJECT_ID}/catalogs/lakehouse" \
  --project="${PROJECT_ID}" \
  --bronze-path="gs://${BUCKET}/bronze/events" \
  --table="lakehouse.silver.events" \
  --lookback-hours=24
```

> Tip: passing `--properties=K=V` repeatedly avoids conflicts between commas inside values (e.g., `spark.jars.packages`) and gcloud's list delimiter. Everything after `--` is passed to the main Python file.

**Why is the catalog config both in Terraform properties and in `build_spark()`?**

- `spark.jars.packages` and `spark.sql.extensions` must take effect before the SparkSession is created, so submitting them as runtime properties is the most reliable route;
- `build_spark()` also explicitly sets `spark.sql.catalog.*`, so the script works locally or via hand-written `spark-submit`;
- Both are consistent; duplicate settings are harmless (later `builder.config` calls override earlier ones).

### 4.4 Service Accounts and IAM

The repository assigns three service accounts to the batch path (see [infra/iam.tf](../../../infra/iam.tf) and [docs/security.md](../../../docs/security.md) §5):

| Service account | Roles | Purpose |
| --- | --- | --- |
| `lakehouse-batch` (runtime SA) | `roles/dataproc.worker` | Allows serving as a Serverless batch runtime identity |
| | `roles/biglake.editor` | Read/write BigLake Iceberg REST Catalog (including vended credentials) |
| | lake bucket `roles/storage.objectAdmin` | Read bronze, read/write Iceberg warehouse, read `pipelines/` scripts |
| `lakehouse-orchestrator` (Workflows SA) | `roles/dataproc.editor` | Submit batches and query operations |
| | lake bucket `roles/storage.objectViewer` | Validate `mainPythonFileUri` readability at submission |
| | `roles/iam.serviceAccountUser` on `lakehouse-batch` | Act as the batch SA to start the runtime |
| `lakehouse-scheduler` (Scheduler SA) | `roles/workflows.invoker` | Call the Workflows Executions API |
| | `roles/iam.serviceAccountUser` on `lakehouse-orchestrator` | Execute the workflow as orchestrator (actAs) |

```mermaid
flowchart LR
    SCH["Cloud Scheduler<br/>SA: lakehouse-scheduler"] -->|"roles/workflows.invoker"| WF["Cloud Workflows<br/>SA: lakehouse-orchestrator"]
    SCH -.->|"roles/iam.serviceAccountUser<br/>on orchestrator"| WF
    WF -->|"roles/dataproc.editor"| API["Dataproc Batches API"]
    WF -->|"roles/storage.objectViewer<br/>validate script path"| GCS[("GCS lake bucket")]
    WF -.->|"roles/iam.serviceAccountUser<br/>on batch SA"| BSA["Runtime SA: lakehouse-batch"]
    BSA -->|"roles/dataproc.worker"| RUN["Batch Driver / Executors"]
    BSA -->|"roles/biglake.editor"| CAT["BigLake REST Catalog"]
    BSA -->|"bucket storage.objectAdmin"| GCS
```

**Troubleshooting**:

- If `batches.create` returns `PERMISSION_DENIED`, check first whether the orchestrator lacks `dataproc.editor` or `serviceAccountUser` on the batch SA (errors usually mention `iam.serviceAccounts.actAs`).
- If the batch starts but the script cannot read/write, check runtime SA `storage.objectAdmin` and `biglake.editor`, and ensure `header.x-goog-user-project` points to the project where BigLake API is enabled ([infra/main.tf](../../../infra/main.tf) `required_apis` includes `biglake.googleapis.com` and `dataproc.googleapis.com`).
- Follow least privilege: never grant `roles/editor` or `roles/owner` to the batch SA; restricting to the required prefixes in the lake bucket (current implementation is bucket-level `objectAdmin`) is a further hardening option.

### 4.5 Networking: Subnets, Private IP, and Egress

The repository's VPC design ([infra/network.tf](../../../infra/network.tf)):

- VPC `lakehouse-<env>-vpc`, subnet `lakehouse-<env>-subnet` (default `10.10.0.0/20`), `private_ip_google_access = true` — instances without external IPs can still reach Google APIs (GCS, BigLake, Logging).
- Cloud Router + Cloud NAT (`AUTO_ONLY`, applied to all subnet ranges) — only for traffic that needs the public internet (image pulls, etc.).

**Dataproc Serverless networking behavior and caveats**:

- The repository's [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) **does not explicitly set a network/subnet**, so batches use the project's default VPC (which may fail if deleted or restricted by org policy). To pin batches to `lakehouse-<env>-subnet` in production, add `subnetworkUri` under `environmentConfig.execution` in the workflow body (or use `gcloud dataproc batches submit pyspark --subnet=<subnetwork>`; a generic capability to validate against the actual API fields and org policy).
- **Downloading Maven dependencies requires egress**: `spark.jars.packages` resolves and downloads Iceberg jars from Maven Central at startup. Without public egress via Cloud NAT (or an internal repository), jar downloads time out and surface as startup failures or `ClassNotFoundException`. The repository's Cloud NAT exists for exactly this kind of egress.
- **A more controllable alternative (generic capability)**: pre-upload `iceberg-spark-runtime` and `iceberg-gcp-bundle` jars to GCS (or an Artifact Registry Maven repo) and use `spark.jars=gs://.../iceberg-spark-runtime.jar,gs://.../iceberg-gcp-bundle.jar` instead of `spark.jars.packages`; this removes Maven resolution at startup, cutting cold-start time and external dependency risk. Not implemented in the repo today.
- `private_ip_google_access` only covers Google APIs, not public hosts like Maven Central; public dependencies must go through Cloud NAT or an internal mirror.

### 4.6 Logs, Metrics, and Observability

**Inspecting batch state and logs**:

```bash
# List recent batches
gcloud dataproc batches list --region="${REGION}" --limit=10

# Describe one batch (state / stateMessage / runtimeInfo / diagnostic output path, etc.)
gcloud dataproc batches describe <BATCH_ID> --region="${REGION}"

# Cloud Logging: driver/executor logs (the filter used in the repo's operations.md)
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50

# Search application-level log prefixes
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"[bronze-to-iceberg]"' --limit=50
```

- Batch `state` values include `PENDING` → `RUNNING` → `SUCCEEDED` / `FAILED` / `CANCELLED`; `stateMessage` often summarizes failure causes.
- `runtimeInfo.diagnosticOutputUri` (when present) points to Driver output (e.g., under `gs://...`), useful for post-mortem root-cause analysis; exact fields may vary by service version — trust the actual `describe` output.
- **Workflows logs**: `gcloud workflows executions describe <EXECUTION_ID> --workflow=... --location=...` shows each step's state, parameters, and errors; `raise op.error` records the Dataproc error object in the execution.
- **Spark UI / History Server**: Serverless batches do not expose a long-lived Spark UI by default. For troubleshooting, analyze event logs/diagnostic output from logs, or deploy a **Persistent History Server (PHS)** (a long-running Dataproc cluster; generic capability) and reference it from batches via `environmentConfig.peripheralsConfig.sparkHistoryServerConfig.dataprocCluster` to retain Spark UI after completion. The repository does not deploy a PHS.
- **Key metrics**: batch duration (create → SUCCEEDED), input file count, bytes read, output rows, output file count (via the Iceberg `files` metadata table), job failure rate, estimated DCU usage (usage info in `describe`/API where available).

### 4.7 Quotas, Startup Latency, Autoscaling, and Shuffle

- **Quotas**: Dataproc Serverless enforces regional limits on concurrent batches, DCU usage, vCPUs, etc. Exhausted quotas cause submission failures or throttling. Monitor quota usage and request increases in advance.
- **Startup latency**: includes scheduling, container/resource preparation, Maven jar resolution, and Python environment setup — cold starts typically range from tens of seconds to minutes. Optimizations: reduce dependency resolution (pre-staged jars), trim initialization, shrink input volume per run, and avoid massive `listStatus` on the Driver.
- **Autoscaling**: the service scales Executors up/down based on running Stages; you do not manage clusters. You can influence parallelism via Spark configs (`spark.sql.shuffle.partitions`, `spark.default.parallelism`), but not every Spark property is permitted or effective on Serverless — check the official "Batch properties" docs.
- **Shuffle**: Serverless uses a managed remote shuffle service (shuffle storage) billed by usage. More shuffle means more time and cost; reducing shuffle (broadcast small tables, pre-aggregate, predicate pushdown, avoiding unnecessary `repartition`/`orderBy`) is the most effective optimization.

### 4.8 Cost Model

| Billing dimension | Description | Optimization |
| --- | --- | --- |
| DCU usage | Packaged compute metering (units such as `milliDcuSeconds`), accumulated per batch runtime | Shorten runtime: less shuffle, fewer input files, avoid full-table `count()`, right-size lookback |
| Shuffle storage | Remote shuffle data metered in GB·seconds | Reduce shuffle volume, avoid unnecessary wide dependencies, filter before join |
| GCS storage & operations | bronze/warehouse storage, lifecycle transitions, request counts | Lifecycle (Nearline/Coldline already configured), fewer small files (`rewrite_data_files`), compact metadata |
| BigLake / network, etc. | Catalog API calls, egress traffic | Avoid redundant metadata calls, use internal dependency repos |

> Unit prices vary by region — refer to the official pricing page. Engineering practice: set budget alerts on the project, review estimated batch usage regularly in test environments, and treat "cumulative daily DCU-seconds" and "output file count" as leading indicators for cost and health.

**Cost–performance intuition**:

- More `spark.sql.shuffle.partitions` → more parallelism but more small tasks/metadata overhead;
- Frequent `rewrite_data_files` → faster reads, higher write/maintenance cost; long intervals → slower queries and bigger one-off merge costs;
- Larger lookback → better late-data tolerance but scans more bronze files per run;
- Full-table `count()` (the repository currently does this after MERGE) → significant cost on large tables; replace with snapshot summary metrics or remove.

### 4.9 Security, Limits, and Known Constraints

**Security best practices (implemented or partially implemented here)**:

- Independent least-privilege service accounts per component, no static keys (runtime authenticates via service account ADC; [docs/security.md](../../../docs/security.md)).
- Bucket has Uniform Bucket-Level Access, enforced Public Access Prevention, and versioning ([infra/storage.tf](../../../infra/storage.tf)).
- Dependency pinning and CVE governance: Iceberg jar versions centralized in Terraform variables; validate in a sandbox before upgrades ([docs/security.md](../../../docs/security.md) §2.3).
- Further recommendations: VPC Service Controls perimeter, CMEK, prefix-level bucket IAM tightening, enabling data-access audit logs (see [docs/security.md](../../../docs/security.md) §6).

**Known limits and caveats**:

- **Procedure support depends on the catalog**: BigLake REST Catalog support for `rewrite_data_files`, `expire_snapshots`, etc. must be verified in practice; if unsupported, the maintenance job fails with a non-zero exit code (explicitly noted in the docstring of [iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py)).
- **Serverless does not allow arbitrary cluster-level customization**: no system packages, arbitrary init actions, or long-running services; use Dataproc Cluster or custom containers when required (generic capability; check official support).
- **Python dependencies**: the main Python file and any local imports must be shipped (via `--py-files`/archives on GCS). The two repository batch scripts use only PySpark and the standard library, so uploading a single `.py` suffices.
- **Cold start and interactivity**: unsuitable for millisecond/second interactive queries (use ClickHouse, BigQuery, or Dataproc Cluster).
- **Network config not pinned in the repository workflow**: see §4.5.
- **Repository known limitations**: the [README known limitations](../../../README.md) state the repo has not been `terraform apply`/`helm install`ed in a real GCP project; first deployment must verify the BigLake catalog creation command and procedure support. All labs here assume infrastructure is deployed and `make bootstrap` succeeded.

### 4.10 Chapter Summary

- Serverless Batch replaces long-running clusters with "submit once, run on demand, stop when done" — ideal for scheduled batch; the price is cold start and limited customization.
- Three submission elements: `pysparkBatch` (code and args), `runtimeConfig` (version and properties), `environmentConfig` (runtime SA, etc.).
- IAM chain: Scheduler → Workflows → Dataproc API → runtime SA; every hop needs `roles/iam.serviceAccountUser` for impersonation.
- Networking: default network vs custom subnet; `private_ip_google_access` handles Google APIs, Maven dependencies need Cloud NAT or pre-staged jars.
- Troubleshooting entry points: `gcloud dataproc batches describe`, Cloud Logging `resource.type="dataproc_batch"`, and Workflows execution details.

---

## §5 Orchestration on GCP: Cloud Scheduler + Cloud Workflows + Terraform

### 5.1 Orchestration Overview: One Workflow, Two Schedules

[infra/orchestration.tf](../../../infra/orchestration.tf) defines three resources:

| Resource | Terraform name | Actual name (default `environment=dev`) | Purpose |
| --- | --- | --- | --- |
| Workflow | `google_workflows_workflow.spark_batch` | `lakehouse-dev-spark-batch` | Generic batch submission and polling ([submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)) |
| Scheduler | `google_cloud_scheduler_job.daily_batch` | `lakehouse-dev-daily-batch` | Daily at 02:15 UTC (`15 2 * * *`) triggering `bronze_to_iceberg.py` |
| Scheduler | `google_cloud_scheduler_job.weekly_maintenance` | `lakehouse-dev-iceberg-maintenance` | Sundays at 03:00 UTC (`0 3 * * 0`) triggering `iceberg_maintenance.py` |

The workflow name is exposed via the `workflow_name` output in [infra/outputs.tf](../../../infra/outputs.tf); `WORKFLOW_NAME := lakehouse-$(ENVIRONMENT)-spark-batch` in the `Makefile` must match (manual `make batch-run` relies on this naming convention).

```mermaid
flowchart LR
    subgraph TF["Terraform locals (orchestration.tf)"]
        BP["batch_properties<br/>spark.jars.packages / catalog.*"]
        BA["batch_args / maintenance_args"]
        J1["batch_workflow_args (JSON string)"]
        J2["maintenance_workflow_args (JSON string)"]
    end
    subgraph SCH["Cloud Scheduler (UTC)"]
        D["daily-batch<br/>15 2 * * *"]
        W["iceberg-maintenance<br/>0 3 * * 0"]
    end
    subgraph WF["google_workflows_workflow.spark_batch"]
        Y["submit_batch.yaml<br/>main(params:[args])"]
    end
    J1 --> D
    J2 --> W
    D -->|"POST /executions<br/>body={argument: (JSON string)}"| Y
    W -->|"POST /executions<br/>body={argument: (JSON string)}"| Y
    MK["Makefile: make batch-run / maintenance-run<br/>gcloud workflows run --data=JSON object"] --> Y
    BP --> J1
    BP --> J2
    BA --> J1
    BA --> J2
    Y --> DP["Dataproc Serverless Batch"]
```

### 5.2 Walkthrough of `submit_batch.yaml`

Full file ([infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)):

```yaml
main:
  params: [args]
  steps:
    - init:
        assign:
          - project_id: ${args.project_id}
          - region: ${args.region}
          - runtime_version: ${args.runtime_version}
          - runtime_service_account: ${args.runtime_service_account}
          - main_python_file_uri: ${args.main_python_file_uri}
          - batch_args: ${default(args.batch_args, [])}
          - properties: ${default(args.properties, {})}
    - submit_batch:
        call: googleapis.dataproc.v1.projects.locations.batches.create
        args:
          parent: ${"projects/" + project_id + "/locations/" + region}
          body:
            pysparkBatch:
              mainPythonFileUri: ${main_python_file_uri}
              args: ${batch_args}
            runtimeConfig:
              version: ${runtime_version}
              properties: ${properties}
            environmentConfig:
              execution:
                serviceAccount: ${runtime_service_account}
        result: operation
    - poll_operation:
        call: googleapis.dataproc.v1.projects.locations.operations.get
        args:
          name: ${operation.name}
        result: op
    - is_done:
        switch:
          - condition: ${default(op.done, false)}
            next: check_error
        next: wait
    - wait:
        call: sys.sleep
        args:
          seconds: 30
        next: poll_operation
    - check_error:
        switch:
          - condition: ${default(op.error, null) != null}
            raise: ${op.error}
        next: succeeded
    - succeeded:
        return: ${"Dataproc batch finished: " + operation.name}
```

| Step | Semantics | Key points |
| --- | --- | --- |
| `main.params: [args]` | Entry point receives one parameter `args` (an object) | Supplied by API `execution.argument` or `gcloud workflows run --data` |
| `init.assign` | Destructure parameters into local variables with defaults | `default(args.batch_args, [])`, `default(args.properties, {})` make them optional; required fields (project/region/script) fail expression evaluation if absent |
| `submit_batch.call` | Calls the built-in Google API connector `googleapis.dataproc.v1.projects.locations.batches.create` | `parent` must be `projects/<p>/locations/<r>`; `result: operation` stores the long-running operation |
| `poll_operation` | Calls `operations.get` | Stored in `op`; the Batches API returns an operation named like `projects/.../locations/.../operations/<uuid>` |
| `is_done.switch` | Checks `op.done` | Uses `default(op.done, false)` to avoid evaluation errors when the field is absent; `false` → `wait`, `true` → `check_error` |
| `wait` | `sys.sleep` 30 seconds then back to `poll_operation` | Fixed 30s polling balances state latency against API calls; consumes no compute resources |
| `check_error.switch` | Checks `op.error` | When `default(op.error, null) != null`, `raise: ${op.error}` fails the execution with the Dataproc error object |
| `succeeded.return` | Returns success message | Returns `"Dataproc batch finished: <operation.name>"` in the execution `result` |

**Cloud Workflows language notes**:

- **`${...}` expressions**: Workflows supports its own expression subset — string concatenation, field access, comparisons, function calls (`default`, `len`, `map`, etc.). Do not write arbitrary Python inside.
- **`call` connectors**: `googleapis.<service>.<version>.<resource>.<method>` are built-in Google API connectors authenticated as the **workflow's service account**; no manual OAuth needed.
- **`result` / `assign`**: `result` saves a call's return value; `assign` sets/modifies multiple variables.
- **`switch`**: conditional jumps; each condition has `next` or `raise`; a condition-less `next` is the default branch.
- **`sys.sleep`**: standard library function that pauses N seconds; pairs naturally with polling loops.
- **Error handling (generic capability)**: Workflows supports `try` / `except` and `retry` on steps (`predicate`, `max_retries`, `backoff`). This YAML **does not** configure `retry` for `batches.create` / `operations.get`, so transient API errors fail the execution; add retry policies per official syntax if needed. Recovery after failure is via Scheduler retry (HTTP enqueue only, §5.3), manual `make batch-run`, or replaying the execution.
- **Limits**: the polling loop runs inside the workflows engine, not on Dataproc; Workflows has quotas for execution duration, step count, and concurrency. Long-running backfills should consider execution timeouts and quota configuration (generic capability).

### 5.3 Cloud Scheduler: HTTP Target, OAuth, and base64 Parameters

Daily schedule example ([infra/orchestration.tf](../../../infra/orchestration.tf)):

```hcl
resource "google_cloud_scheduler_job" "daily_batch" {
  name      = "${local.name_prefix}-daily-batch"
  schedule  = var.batch_schedule        # default "15 2 * * *"
  time_zone = "Etc/UTC"

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"
    headers     = { "Content-Type" = "application/json" }
    body = base64encode(jsonencode({
      argument = local.batch_workflow_args   # note: batch_workflow_args is itself a JSON string
    }))
    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }

  retry_config {
    retry_count          = 1
    max_retry_duration   = "300s"
    min_backoff_duration = "30s"
    max_backoff_duration = "120s"
  }
}
```

Key points:

1. **HTTP target**: Scheduler directly calls the Workflows Executions API (`POST .../executions`). The body is `{"argument": "<string>"}` because the Workflows API `argument` field is a **string** (containing JSON or YAML text), not a JSON object.
2. **`base64encode`**: Cloud Scheduler's Terraform requires `body` to be base64-encoded; Scheduler decodes it to the raw JSON when sending.
3. **OAuth token**: `oauth_token.service_account_email = lakehouse-scheduler@...`; Scheduler obtains an access token for that SA. The scheduler SA needs `roles/workflows.invoker` and, because the workflow is bound to the orchestrator SA, `roles/iam.serviceAccountUser` on the orchestrator.
4. **What `retry_config` really means**: it retries the **HTTP request from Scheduler to the Workflows API** (e.g., API unavailable, network error), **not** the workflow or a failed Dataproc batch. Therefore:
   - Once `executions.create` succeeds (returns an execution resource), Scheduler considers the trigger done; the workflow continues in the background, possibly for minutes.
   - If the workflow execution fails, Scheduler will not re-trigger it; recovery relies on the next scheduled run + idempotent MERGE, or a manual rerun/backfill (§8.3).
5. **Time zone**: both schedules use `Etc/UTC`. `batch_schedule` default `15 2 * * *` is 02:15 UTC, avoiding streaming windows and the maintenance window (Sunday 03:00 UTC).
6. **Cron semantics**: standard 5-field cron (minute hour day-of-month month day-of-week); `0 3 * * 0` is every Sunday at 03:00 UTC.

Both Scheduler jobs share the same `uri` (the same workflow); they differ only in `body.argument` (one points to `bronze_to_iceberg.py`, the other to `iceberg_maintenance.py`) and in `schedule`.

### 5.4 Terraform Assembly: `batch_properties`, `batch_args`, `batch_workflow_args`

The `locals` in [infra/orchestration.tf](../../../infra/orchestration.tf) are the single source of truth for parameters across the chain:

```hcl
locals {
  catalog_warehouse = "bl://projects/${var.project_id}/catalogs/${var.catalog_id}"

  batch_properties = {
    "spark.jars.packages"                                            = "${var.iceberg_spark_runtime},${var.iceberg_gcp_bundle}"
    "spark.sql.extensions"                                           = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "spark.sql.defaultCatalog"                                       = var.catalog_id
    "spark.sql.catalog.${var.catalog_id}"                            = "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.${var.catalog_id}.type"                       = "rest"
    "spark.sql.catalog.${var.catalog_id}.uri"                        = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
    "spark.sql.catalog.${var.catalog_id}.warehouse"                  = local.catalog_warehouse
    "spark.sql.catalog.${var.catalog_id}.io-impl"                    = "org.apache.iceberg.gcp.gcs.GCSFileIO"
    "spark.sql.catalog.${var.catalog_id}.header.x-goog-user-project" = var.project_id
  }

  common_batch_args = [
    "--catalog=${var.catalog_id}",
    "--warehouse=${local.catalog_warehouse}",
    "--project=${var.project_id}",
    "--table=${var.catalog_id}.silver.events",
  ]

  batch_args = concat(local.common_batch_args, [
    "--bronze-path=gs://${google_storage_bucket.lake.name}/bronze/events",
    "--lookback-hours=${var.batch_lookback_hours}",
  ])

  maintenance_args = concat(local.common_batch_args, [
    "--retain-days=${var.iceberg_retain_days}",
    "--retain-last-snapshots=${var.iceberg_retain_last_snapshots}",
  ])
}
```

| Terraform construct | Destination | Script arg / Spark config |
| --- | --- | --- |
| `batch_properties["spark.jars.packages"]` | `runtimeConfig.properties` | Downloads Iceberg runtime and GCP bundle jars at startup |
| `batch_properties["spark.sql.extensions"]` | `runtimeConfig.properties` | Enables Iceberg SQL extensions/procedures (`CALL`) |
| `batch_properties["spark.sql.defaultCatalog"]` | `runtimeConfig.properties` | Default catalog is `lakehouse` |
| `batch_properties["spark.sql.catalog.lakehouse*"]` | `runtimeConfig.properties` | REST catalog type, URI, warehouse, `GCSFileIO`, `x-goog-user-project` |
| `common_batch_args` | `batch_args` (shared by both jobs) | `--catalog`, `--warehouse`, `--project`, `--table` |
| Extra `batch_args` entries | Daily job `pysparkBatch.args` | `--bronze-path`, `--lookback-hours` |
| Extra `maintenance_args` entries | Weekly job `pysparkBatch.args` | `--retain-days`, `--retain-last-snapshots` |
| `batch_workflow_args = jsonencode({...})` | Scheduler `body.argument` | `args` passed to the workflow (JSON string) |
| `maintenance_workflow_args = jsonencode({...})` | Other Scheduler `body.argument` | Same, with a different script and args |

Fields in `batch_workflow_args` (same structure for both jobs): `project_id`, `region`, `runtime_version`, `runtime_service_account`, `main_python_file_uri`, `batch_args` (list), `properties` (object). Field names must match `args.<field>` in `submit_batch.yaml`; change both sides together.

> **Note**: `maintenance_args` omits `--min-input-files` and `--target-file-size-bytes`, so the maintenance job uses `iceberg_maintenance.py` defaults (5 and 134217728 bytes = 128 MiB). Both jobs also use the script default for `--rest-uri`. To change these, modify Terraform `maintenance_args` or the script defaults.

### 5.5 Manual Runs: `make batch-run` and `gcloud workflows run --data`

The `Makefile` assembles the same parameters into JSON:

```makefile
WORKFLOW_NAME := lakehouse-$(ENVIRONMENT)-spark-batch

WORKFLOW_COMMON := "project_id":"$(PROJECT_ID)","region":"$(REGION)","runtime_version":"2.3","runtime_service_account":"lakehouse-batch@$(PROJECT_ID).iam.gserviceaccount.com"
WORKFLOW_PROPERTIES := "spark.jars.packages":"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1", ...
BATCH_ARGS := "--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","--project=$(PROJECT_ID)","--bronze-path=gs://$(BUCKET)/bronze/events","--table=$(CATALOG_ID).silver.events","--lookback-hours=24"
BATCH_WORKFLOW_DATA := {$(WORKFLOW_COMMON),"main_python_file_uri":"gs://$(BUCKET)/pipelines/bronze_to_iceberg.py","batch_args":[$(BATCH_ARGS)],"properties":{$(WORKFLOW_PROPERTIES)}}

batch-run: ## Manually trigger the daily batch workflow (bronze → Iceberg)
	gcloud workflows run $(WORKFLOW_NAME) --location=$(REGION) --project=$(PROJECT_ID) --data='$(BATCH_WORKFLOW_DATA)'
```

Differences and caveats:

| Entry point | Parameter form passed to workflow | Notes |
| --- | --- | --- |
| Cloud Scheduler | `body.argument = "<JSON string>"` (base64-encoded) | Workflows API requires `argument` to be a string; Terraform `jsonencode`s `batch_workflow_args` |
| `gcloud workflows run` | `--data='{"project_id":...}'` (JSON object directly) | gcloud sends `--data` as the `argument` string; do **not** wrap it in `{"argument": ...}` again |

Other useful commands:

```bash
# Manual triggers (equivalent to make batch-run)
make batch-run
make maintenance-run

# Override any Makefile variable from the command line
make batch-run PROJECT_ID=my-proj REGION=asia-east1 ENVIRONMENT=dev BUCKET=my-proj-dev-lakehouse CATALOG_ID=lakehouse

# List/describe workflow executions
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=5
gcloud workflows executions describe <EXECUTION_ID> --workflow=lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION"

# Run with data from a file and wait for completion
gcloud workflows run lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" \
  --data="$(cat /tmp/batch-data.json)"
```

> `gcloud workflows run` waits for the execution to finish by default (handy locally to see results/errors); the exit code reflects success/failure. For asynchronous triggering, use `gcloud workflows executions create`/the API or let Cloud Scheduler be the trigger. Check `gcloud workflows --help` for the exact subcommands on your SDK version.

### 5.6 Reusing the Same Workflow for Maintenance

Reuse points:

1. **One workflow resource** (`google_workflows_workflow.spark_batch`); both Scheduler jobs point to the same `uri`.
2. **Script and args are fully driven by `argument`**: `main_python_file_uri` selects `bronze_to_iceberg.py` or `iceberg_maintenance.py`; `batch_args` carries business args; `properties` are identical.
3. **Same runtime contract**: both need the Iceberg catalog properties and `spark.sql.extensions` (the maintenance script uses `CALL ...rewrite_data_files` and `CALL ...expire_snapshots`).

This "thin workflow + heavy parameters" design means adding a batch job (e.g., a future gold aggregate) only requires: a new script, publishing to `gs://<bucket>/pipelines/`, a new args list, and a new Scheduler passing a different `argument` — no changes to `submit_batch.yaml`.

### 5.7 Common Orchestration Pitfalls

| Symptom | Cause | Fix |
| --- | --- | --- |
| Workflow reports missing params / null expression errors | `--data` fields do not match `args.<field>` in YAML, or Scheduler body wraps the wrong layer | Follow §5.5; inspect per-step variables with `gcloud workflows executions describe` |
| Scheduler job fails but no workflow is created | Scheduler SA lacks `workflows.invoker` or `serviceAccountUser` on orchestrator | Grant IAM ([infra/iam.tf](../../../infra/iam.tf)) and retry |
| Workflow submits successfully but Dataproc reports permission errors | Orchestrator lacks `dataproc.editor`/`serviceAccountUser` on batch SA, or batch SA lacks `biglake.editor`/`storage.objectAdmin` | Verify per §4.4 |
| `make batch-run` cannot find the workflow | `WORKFLOW_NAME` mismatch with Terraform name (`lakehouse-<env>-spark-batch`) or wrong `REGION`/`PROJECT_ID` | Check Makefile variables and `gcloud workflows list --location` |
| Workflow stays RUNNING forever | Dataproc batch runs long or hangs in PENDING (quota/network/Maven download) | `gcloud dataproc batches list/describe`; check quotas and Cloud NAT |

---

## §6 Line-by-Line Walkthrough of Repository Jobs

### 6.1 `bronze_to_iceberg.py` Overview

File: [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) (~140 lines).

Input → processing → output:

```mermaid
sequenceDiagram
    autonumber
    participant M as main
    participant S as SparkSession
    participant FS as Hadoop FileSystem (JVM)
    participant GCS as GCS bronze
    participant T as Iceberg table
    M->>M: parse_args() + 3-part table check / catalog consistency check
    M->>S: build_spark(args)
    M->>FS: Path(bronze_path).getFileSystem(conf)
    M->>FS: listStatus(path)
    FS-->>M: filter mtime in [start_ms, end_ms) and .parquet
    alt files empty
        M->>M: print and return (no table creation, batch succeeds)
    else files present
        M->>S: CREATE NAMESPACE IF NOT EXISTS / CREATE TABLE IF NOT EXISTS
        M->>GCS: spark.read.parquet(*files)
        M->>M: dedupe_batch(raw_df): row_number() over (event_id order by ts desc)
        M->>S: createOrReplaceTempView("staged_events")
        M->>T: MERGE INTO ... WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET * / WHEN NOT MATCHED THEN INSERT *
        T-->>M: new snapshot committed
        M->>T: spark.table(table).count()
    end
    M->>S: finally: spark.stop()
```

**CLI arguments** (`parse_args`):

| Argument | Required | Default | Notes |
| --- | --- | --- | --- |
| `--catalog` | ✅ | — | Iceberg REST catalog name (repo default `lakehouse`) |
| `--warehouse` | ✅ | — | `bl://projects/<project>/catalogs/<catalog>` |
| `--project` | ✅ | — | GCP project ID used for the REST catalog `x-goog-user-project` header |
| `--bronze-path` | ✅ | — | `gs://<bucket>/bronze/events` |
| `--table` | ✅ | — | `<catalog>.<namespace>.<table>`, must be 3 parts and match `--catalog` |
| `--rest-uri` | ❌ | `https://biglake.googleapis.com/iceberg/v1/restcatalog` | REST Catalog endpoint |
| `--lookback-hours` | ❌ | `24` | Lookback window in hours |

### 6.2 Section-by-Section Code Explanation

**(1) `build_spark(args)`: build a SparkSession with the Iceberg REST Catalog**

```python
def build_spark(args) -> SparkSession:
    return (
        SparkSession.builder.appName("lakehouse-bronze-to-iceberg")
        .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
        .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
        .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
        .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
        .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
        .config("spark.sql.defaultCatalog", args.catalog)
        .getOrCreate()
    )
```

- `spark.sql.catalog.lakehouse = org.apache.iceberg.spark.SparkCatalog`: registers the `lakehouse` Spark catalog using Iceberg's SparkCatalog.
- `.type = rest`: that SparkCatalog talks to a REST Catalog.
- `.uri = https://biglake.googleapis.com/iceberg/v1/restcatalog`: the BigLake-managed Iceberg REST endpoint.
- `.warehouse = bl://projects/<project>/catalogs/<catalog>`: BigLake warehouse identifier (`bl://` scheme; REST Catalog resolves it to the real GCS location). The repo's BigLake catalog default location is `gs://<bucket>/lakehouse` (see [scripts/bootstrap.sh](../../../scripts/bootstrap.sh)).
- `.io-impl = org.apache.iceberg.gcp.gcs.GCSFileIO`: uses the GCP bundle's `GCSFileIO` to read/write GCS with the runtime service account's credentials (no Hadoop connector keys needed).
- `.header.x-goog-user-project = <project>`: adds the quota/billing project header on REST requests, avoiding 403/quota errors when the default project is missing.
- `spark.sql.defaultCatalog`: lets SQL use unqualified names; the script still writes fully qualified `lakehouse.silver.events` — more explicit.
- Note that `spark.jars.packages` (cannot be changed at runtime) and `spark.sql.extensions` are **not** set here — they are injected via submission properties (see [infra/orchestration.tf](../../../infra/orchestration.tf)). MERGE itself is Spark SQL, while Iceberg extensions enable the fuller SQL surface/procedures.
- `.getOrCreate()`: reuses an existing SparkSession in the JVM if present, otherwise creates one. Each Serverless batch is a fresh process, so it normally creates a new session.

**(2) `list_recent_parquet()`: list files through the Hadoop FileSystem JVM bridge**

```python
def list_recent_parquet(spark: SparkSession, path: str, start_ms: int, end_ms: int) -> list[str]:
    """列出修改时间落在 [start_ms, end_ms) 的 Parquet 文件。"""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(hadoop_conf)

    files = []
    for status in fs.listStatus(fs_path):
        if not status.isFile():
            continue
        modified_ms = status.getModificationTime()
        name = status.getPath().getName()
        if start_ms <= modified_ms < end_ms and name.endswith(".parquet"):
            files.append(status.getPath().toString())
    return files
```

- `spark._jvm` / `spark._jsc.hadoopConfiguration()`: PySpark accesses the JVM via Py4J and uses the Hadoop `Configuration` (GCS is supported by the connector bundled in Dataproc Serverless images).
- `Path(path).getFileSystem(conf)`: resolves the `gs://` scheme and returns a `FileSystem`.
- `fs.listStatus(fs_path)`: **non-recursive** listing of direct children. Dataflow's `WriteToParquet` writes with prefix `gs://<bucket>/bronze/events/events` (see [ingest.py](../../../pipelines/streaming/ingest.py)), so files sit directly under `bronze/events/`; single-level `listStatus` is sufficient. If bronze ever switches to date subdirectories (`bronze/events/dt=.../`), you must use `listFiles(..., recursive=True)` or recurse.
- `status.isFile()`: skips directories/prefix placeholder objects.
- `status.getModificationTime()`: object modification time (millis), compared against `[start_ms, end_ms)`.
- `name.endswith(".parquet")`: only Parquet files; ignores anything else.
- Returns full `gs://...` paths, passed straight to `spark.read.parquet(*files)`.
- **Performance/scale note**: `listStatus` on the Driver is O(file count) RPCs. Bronze produces one file per 60s per shard: ~1440 files/shard/day, ~10k/week — manageable. At millions of files, consider date/bucket directories, manifest files, or SQL reads with partition filters (generic optimization).
- **With `spark.read.parquet(*files)`**: passing explicit file lists avoids reading the whole directory; `*files` expands into multiple path arguments.

**(3) `ensure_table()`: idempotent namespace/table DDL**

```python
def ensure_table(spark: SparkSession, catalog: str, namespace: str, qualified_table: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qualified_table} (
            event_id STRING NOT NULL,
            event_type STRING NOT NULL,
            ts TIMESTAMP NOT NULL,
            source STRING NOT NULL,
            payload STRING NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(ts))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )
```

- `CREATE NAMESPACE IF NOT EXISTS lakehouse.silver`: creates the `silver` namespace under the catalog (an Iceberg namespace in BigLake).
- Columns match upstream `EVENTS_SCHEMA` with `NOT NULL` (Iceberg v2 supports column-level non-null constraints; writing null fails — the first data-quality guard).
- `PARTITIONED BY (days(ts))`: hidden daily partitioning by Iceberg partition transform `days`; no extra column; files are organized per day and `ts` filters can prune partitions.
- `'format-version' = '2'`: Iceberg v2 (row-level updates/deletes, merge-on-read capability, richer metadata).
- `'write.format.default' = 'parquet'`, `'write.parquet.compression-codec' = 'zstd'`: Parquet + Zstd — good compression and fast reads, consistent with bronze.
- Idempotent: `IF NOT EXISTS` makes repeated runs safe; if the table exists with a different schema, it will not auto-evolve (needs explicit `ALTER TABLE`/schema evolution).

**(4) `dedupe_batch()`: in-batch deduplication**

```python
def dedupe_batch(raw_df):
    window = Window.partitionBy("event_id").orderBy(F.col("ts").desc())
    return (
        raw_df.select("event_id", "event_type", "ts", "source", "payload")
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
```

- `select(...)`: explicit projection of 5 columns, dropping any extra columns in Parquet; prevents `INSERT *`/`UPDATE SET *` column-count mismatches.
- `Window.partitionBy("event_id").orderBy(F.col("ts").desc())`: gather the same `event_id` and order by `ts` descending.
- `row_number()`: numbers rows 1..n per partition; filtering `_rn == 1` keeps the newest per group.
- `drop("_rn")`: removes the helper column so output schema matches the target table.
- Column names `event_id` / `ts` are tied to the table schema; keep them in sync if the schema changes.

**(5) `main()`: main flow**

```python
def main(argv=None):
    args = parse_args(argv)

    table_parts = args.table.split(".")
    if len(table_parts) != 3:
        raise SystemExit(f"--table 必须是 <catalog>.<namespace>.<table>，当前为 {args.table}")
    catalog, namespace, _ = table_parts
    if catalog != args.catalog:
        raise SystemExit(f"--table 的 catalog ({catalog}) 与 --catalog ({args.catalog}) 不一致")

    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")

    try:
        now = datetime.now(timezone.utc)
        start_ms = int((now - timedelta(hours=args.lookback_hours)).timestamp() * 1000)
        end_ms = int((now + timedelta(minutes=5)).timestamp() * 1000)

        files = list_recent_parquet(spark, args.bronze_path.rstrip("/"), start_ms, end_ms)
        print(f"[bronze-to-iceberg] lookback files: {len(files)}", flush=True)
        if not files:
            return

        ensure_table(spark, catalog, namespace, args.table)

        raw_df = spark.read.parquet(*files)
        staged_df = dedupe_batch(raw_df)
        staged_df.createOrReplaceTempView("staged_events")

        # 只有来源记录更新（ts 不早于目标）才覆盖，避免并发/重跑把新数据回退成旧数据
        spark.sql(
            f"""
            MERGE INTO {args.table} AS target
            USING staged_events AS source
            ON target.event_id = source.event_id
            WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        total = spark.table(args.table).count()
        print(f"[bronze-to-iceberg] merged into {args.table}, total rows: {total}", flush=True)
    finally:
        spark.stop()
```

Line-by-line highlights:

- **`raise SystemExit(...)`**: semantic argument errors fail immediately without allocating Spark resources; the message lands in driver logs.
- **`now = datetime.now(timezone.utc)`**: UTC avoids dependence on the machine's local time zone when comparing with GCS mtimes (millisecond epoch).
- **`end_ms` + 5 minutes**: clock-skew tolerance (§1.4).
- **`args.bronze_path.rstrip("/")`**: strips trailing slash to avoid Hadoop Path trailing-slash differences.
- **`if not files: return`**: no new files → no table creation and no MERGE; returns successfully (yet `finally` still stops Spark). Side effect: on a fresh deployment with no files in the window, `lakehouse.silver.events` is not created until data arrives or someone creates it manually.
- **`spark.read.parquet(*files)`**: reads multiple files at once; schema is inferred from footers, so files must share a schema (guaranteed by the upstream fixed schema).
- **`createOrReplaceTempView("staged_events")`**: session-scoped temp view letting the SQL reference the DataFrame. It is not a global view.
- **MERGE semantics**: match on `event_id` (globally unique); update only when `source.ts >= target.ts` (equal also updates, idempotent); insert otherwise. `UPDATE SET *` maps all source columns by name; because source was projected to the same 5 columns, mapping is correct.
- **`total = spark.table(args.table).count()`**: full-table scan each run to print total rows. Expensive and slow on large tables; production could replace it with Iceberg metadata (e.g., `snapshots` summary or `files` `record_count` sum) or remove it. The repo keeps it so labs/demos can confirm data landed.
- **`finally: spark.stop()`**: stops Spark on success or failure, also helping the Serverless batch exit promptly.
- **Execution order**: MERGE is the last step; everything before it is lazy read/transform. Only `spark.sql(MERGE)` and `count()` are actions, so read/dedupe logic bugs usually surface at the MERGE step.

### 6.3 `iceberg_maintenance.py` Walkthrough

File: [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) (~90 lines).

**CLI arguments**:

| Argument | Default | Notes |
| --- | --- | --- |
| `--catalog`, `--warehouse`, `--project`, `--table` | required | Same as the daily job; also validates 3-part table name and catalog consistency |
| `--rest-uri` | REST Catalog default endpoint | Same as the daily job |
| `--retain-days` | `7` | Days for `expire_snapshots` `older_than` |
| `--retain-last-snapshots` | `5` | Minimum number of recent snapshots kept per table |
| `--min-input-files` | `5` | `rewrite_data_files` only merges a file group when candidates ≥ 5 |
| `--target-file-size-bytes` | `134217728` (128 MiB) | Target merged file size |

**Spark session**: `build_spark` is identical to the daily job except `appName`; it likewise depends on `spark.jars.packages` and `spark.sql.extensions` from submission properties.

**Main flow and procedures**:

```python
qualified = f"{namespace}.{table_name}"   # e.g. silver.events
...
rewrite_sql = f"""
    CALL {catalog}.system.rewrite_data_files(
        table => '{qualified}',
        strategy => 'binpack',
        options => map(
            'min-input-files', '{args.min_input_files}',
            'target-file-size-bytes', '{args.target_file_size_bytes}',
            'partial-progress.enabled', 'true',
            'max-concurrent-file-group-rewrites', '4'
        )
    )
"""
rewrite_result = spark.sql(rewrite_sql).collect()

expire_sql = f"""
    CALL {catalog}.system.expire_snapshots(
        table => '{qualified}',
        older_than => TIMESTAMPADD(DAY, -{args.retain_days}, current_timestamp()),
        retain_last => {args.retain_last_snapshots}
    )
"""
expire_result = spark.sql(expire_sql).collect()
```

**`rewrite_data_files` options**:

| Option | Value (repo) | Meaning |
| --- | --- | --- |
| `strategy` | `'binpack'` | Pack small files by size without sort redistribution; suited to streaming-produced small files |
| `min-input-files` | 5 (default) | Do not rewrite a group with fewer than 5 candidates; avoids write amplification for tiny merges |
| `target-file-size-bytes` | 128 MiB (default) | Target output file size; too small → too many files; too large → lower parallelism/slower single-file reads |
| `partial-progress.enabled` | `true` | Commit progress per finished file group; a failed long run does not waste completed groups |
| `max-concurrent-file-group-rewrites` | `4` | Cap concurrent file-group rewrites to control concurrency and memory/object-store pressure |

**`expire_snapshots` parameters**:

- `older_than => TIMESTAMPADD(DAY, -retain_days, current_timestamp())`: removes snapshots older than 7 days and data/metadata files no longer referenced;
- `retain_last => 5`: keeps at least the 5 most recent snapshots regardless of age, preserving a time-travel/rollback window;
- Both conditions determine the deletable snapshot set (typically older than `older_than` AND not among the last `retain_last`).

**Result output and failure behavior**:

- `spark.sql(...).collect()` pulls procedure result rows to the Driver and prints them. Result columns usually include rewritten/deleted file counts, bytes, durations, etc. (exact columns vary by Iceberg version; trust actual output).
- The repo does not catch SQL exceptions: if the REST Catalog does not support a procedure, `spark.sql` throws → non-zero exit → Dataproc batch FAILED → Workflows `raise op.error` → schedule failure. The script docstring already explains this and suggests temporarily commenting out the unsupported step.
- The two operations are **not transactional together**: if `rewrite_data_files` succeeds and `expire_snapshots` fails, a rerun usually does not re-merge already compacted files (binpack checks sizes/counts), and `expire_snapshots` is idempotent (no-op when nothing to expire). Overall safe to rerun.

**Lab hint**: on a small dataset right after `batch-run`, `rewrite_data_files` may report no file groups need rewriting (candidates < 5 or files already at target size) — normal. `expire_snapshots` may delete 0 snapshots (all within 7 days or not exceeding 5) — also normal.

### 6.4 Upstream Contract: The Bronze Schema in `pipelines/streaming/ingest.py`

How upstream ([pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)) writes bronze:

- `ReadFromPubSub` reads the `events-stream` subscription;
- `ParseFn` parses JSON; valid events go to the main output, invalid ones go to `gs://<bucket>/deadletter/events/` as `{"error": ..., "raw": ...}` JSONL (1 shard);
- Valid events are windowed by `FixedWindows(bronze_window_seconds=60)` and written by `WriteToParquet`:
  - `file_path_prefix = gs://<bucket>/bronze/events/events`
  - `schema = EVENTS_SCHEMA` (5 columns, all `nullable=False`)
  - `file_name_suffix = .parquet`, `codec = zstd`, `num_shards = 1` (default)
- Beam naming includes window information; files land directly under `bronze/events/`, which is exactly what the batch `listStatus` sees.
- The same events also flow through the ClickHouse branch (4s window + `GroupIntoBatches`, `insert_distributed_sync=1`) into `lakehouse.events`, in parallel with the batch path.

**Upstream/downstream contract table**:

| Column | Pub/Sub JSON | bronze Parquet (PyArrow) | silver Iceberg | ClickHouse `events_local` |
| --- | --- | --- | --- | --- |
| `event_id` | required, ≤256 | `string` NOT NULL | `STRING NOT NULL` | `String` |
| `event_type` | required, ≤128 | `string` NOT NULL | `STRING NOT NULL` | `LowCardinality(String)` |
| `ts` | required; epoch seconds/millis or ISO-8601 (UTC if no zone) | `timestamp[ms, UTC]` NOT NULL | `TIMESTAMP NOT NULL`, `days(ts)` partition | `DateTime64(3, 'UTC')` |
| `source` | required, ≤64 | `string` NOT NULL | `STRING NOT NULL` | `LowCardinality(String)` |
| `payload` | arbitrary JSON, ≤1MB, normalized to compact string | `string` NOT NULL | `STRING NOT NULL` | `String` |
| Dedupe semantics | — | none (at-least-once) | unique by `event_id`, latest `ts` | `ReplacingMergeTree(ingested_at)`, query with `FINAL` |
| Partition/TTL | — | flat directory + lifecycle cooling | daily partitions + snapshot expiration | `toYYYYMM(ts)` partition + 90-day TTL |

**Contract change process** (e.g., adding an `ingest_time` column): add column in upstream `EVENTS_SCHEMA` → add column in batch `ensure_table` DDL with schema evolution (or new table) → add column to `dedupe_batch` `select` → add column to ClickHouse DDL → regression tests. Missing any step causes `INSERT *` column mismatches or data loss.

### 6.5 `make bootstrap` and `make publish-batch`

[scripts/bootstrap.sh](../../../scripts/bootstrap.sh) is an idempotent one-off initialization script (called by `make bootstrap`):

1. **Create the BigLake Iceberg REST Catalog**:
   ```bash
   gcloud biglake iceberg catalogs create "${CATALOG_ID}" \
     --project "${PROJECT_ID}" \
     --catalog-type biglake \
     --default-location "gs://${BUCKET}/lakehouse" \
     --credential-mode vended-credentials
   ```
   Skips if it already exists (greps `already exists`). In `vended-credentials` mode, the catalog issues short-lived credentials to clients for GCS access (requiring the batch SA's `biglake.editor`).
2. **Create ClickHouse credential secret versions** if none exist: `python -c 'import secrets; print(secrets.token_urlsafe(24), end="")'` → `gcloud secrets versions add ...`.
3. **Publish batch scripts**:
   ```bash
   gcloud storage cp "${PIPELINES_DIR}/batch/bronze_to_iceberg.py" \
     "gs://${BUCKET}/pipelines/bronze_to_iceberg.py"
   gcloud storage cp "${PIPELINES_DIR}/batch/iceberg_maintenance.py" \
     "gs://${BUCKET}/pipelines/iceberg_maintenance.py"
   ```

The `publish-batch` Make target does step 3 only, for day-to-day code updates:

```makefile
publish-batch: ## Publish batch and maintenance code to GCS
	gcloud storage cp pipelines/batch/bronze_to_iceberg.py gs://$(BUCKET)/pipelines/bronze_to_iceberg.py
	gcloud storage cp pipelines/batch/iceberg_maintenance.py gs://$(BUCKET)/pipelines/iceberg_maintenance.py
```

- **Publish location** matches `main_python_file_uri` in Terraform: `gs://<bucket>/pipelines/bronze_to_iceberg.py` / `iceberg_maintenance.py`.
- Publishing takes effect immediately: the next Workflow/Scheduler trigger reads the new script; running/created batches are unaffected.
- **Rollback**: the repo has no versioned script management (the GCS bucket has versioning; you can fetch an older generation with `gcloud storage cp gs://.../bronze_to_iceberg.py#<generation> ...` and republish). Production should add versioned script paths or rely on git tags + CI publishing (generic improvement).
- **Permissions**: whoever runs `make bootstrap`/`publish-batch` needs write access to the lake bucket; the orchestrator SA only needs read (`storage.objectViewer`) to validate `mainPythonFileUri`.

---

## §7 Performance Tuning

### 7.1 File Sizing and Compaction

**Root causes**: streaming writes one bronze file every 60 seconds; each MERGE on silver produces new data/delete files (copy-on-write rewrites affected files). Unchecked file growth causes:

- Higher planning and manifest/listing overhead;
- Tiny files fragment read parallelism and hurt compression/IO efficiency;
- Manifest metadata bloat.

**Mitigation table**:

| Layer | Current state | Optimization | Notes |
| --- | --- | --- | --- |
| bronze | 60s small files, lifecycle cooling | Increase `--bronze_window_seconds` (restart/update Dataflow) to reduce file count | See [docs/operations.md](../../../docs/operations.md) §6 |
| silver | Weekly `rewrite_data_files` (binpack, 128 MiB, `min-input-files=5`) | At TB scale, move to daily or per-partition maintenance (`where` option) | See [iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| silver layout | No sort/cluster configured | Use `rewrite_data_files` with `strategy => 'sort'` + `sort_order` (e.g. by `event_type, ts`) to improve filters and merge reads | Generic capability, not implemented |
| snapshots/metadata | `expire_snapshots` (7 days / at least 5) | Balance retention against query/rollback needs; inspect metadata tables regularly | See §9.2 |

**Spark SQL to inspect file health (Iceberg metadata tables, generic capability)**:

```sql
-- File count and average size
SELECT count(*) AS files, sum(record_count) AS rows,
       round(avg(file_size_in_bytes) / 1024 / 1024, 2) AS avg_mb,
       round(max(file_size_in_bytes) / 1024 / 1024, 2) AS max_mb
FROM lakehouse.silver.events.files;

-- Per-partition view
SELECT partition, record_count, file_count, total_data_file_size_in_bytes
FROM lakehouse.silver.events.partitions
ORDER BY record_count DESC;

-- Recent snapshots
SELECT snapshot_id, committed_at, operation, summary
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at DESC
LIMIT 10;
```

### 7.2 Partition Pruning

- The table is partitioned by `days(ts)`; range predicates on `ts` (e.g. `WHERE ts >= '2026-12-01' AND ts < '2026-12-02'`) let Iceberg prune irrelevant partitions during planning, reading only matching files.
- **Avoid wrapping the filter column in functions**: expressions such as `WHERE date_format(ts, 'yyyy-MM-dd') = '2026-12-19'` may prevent Spark from pushing predicates down to the `days(ts)` partition transform; prefer `ts >= TIMESTAMP '2026-12-19 00:00:00' AND ts < TIMESTAMP '2026-12-20 00:00:00'`.
- Use `EXPLAIN FORMATTED` and Spark read metrics (files/bytes scanned) to verify pruning.
- The repository's `MERGE INTO ... ON target.event_id = source.event_id` **has no partition filter**, so each MERGE may scan the whole target table (or rely on join-key dynamic pruning) — a cost hotspot in the current design (see §9.3).

### 7.3 Data Layout and Sorting

- **Sorting** (`sort` rewrite) stores similar `event_type`/`ts` values contiguously within partitions, improving Parquet min/max stats filtering and compression; the price is one full shuffle+sort (more shuffle on Serverless).
- **Z-order / multi-dimensional clustering**: Iceberg supports `zorder` sorting (generic capability); not configured here.
- **Partition key choice**: `days(ts)` fits time-range queries and lifecycle management; if queries often filter by `event_type` with moderate cardinality, consider adding `bucket(event_type, N)` partitioning or sorting, but weigh the increase in small partitions.

### 7.4 Shuffle and Parallelism Tuning

| Config | Default (Serverless/runtime) | Guidance |
| --- | --- | --- |
| `spark.sql.shuffle.partitions` | Typically 200 (runtime may differ) | Reduce to 16–64 for small data to cut small-task/metadata overhead; keep higher for large data and rely on AQE coalescing |
| `spark.default.parallelism` | Determined by resources/partitions | Mostly affects the RDD API; DataFrame workloads center on `shuffle.partitions` |
| `spark.sql.adaptive.enabled` | `true` (Spark 4.0) | Keep on; toggling can help isolate issues |
| `spark.sql.adaptive.coalescePartitions.enabled` | `true` | Keep on for automatic small-partition coalescing |
| `spark.sql.adaptive.skewJoin.enabled` | `true` | Keep on; tune `skewedPartitionFactor` / `skewedPartitionThresholdInBytes` for severe skew |
| `spark.sql.files.maxPartitionBytes` | 128MB | Input split cap; lower it when parallelism is insufficient |
| `spark.sql.files.openCostInBytes` | 4MB | Small-file open cost; helps coalesce small splits when bronze has many files |

> Serverless permits a subset of Spark properties; check the official "Batch properties" docs for allowlists/limits. Validate tuning advice on real data.

### 7.5 Executor Sizing and Dynamic Allocation on Serverless

- On Serverless, Executor sizing and count are managed by the service — **you do not (and cannot) pin them like a cluster**. Focus on data and SQL-level improvements.
- Generic capability (Dataproc clusters, or where Serverless exposes behavior): dynamic allocation configs `spark.dynamicAllocation.enabled`, `minExecutors`/`maxExecutors`, `shuffleTracking`; Serverless usually manages these and may ignore the properties.
- Small jobs: with few files, the default 200 shuffle partitions may create 200 empty tasks; lowering `spark.sql.shuffle.partitions` reduces startup/scheduling overhead.

### 7.6 Join and Skew Tuning

- **Broadcast small tables**: when one join input is a dimension (source mapping, allowlist), use `F.broadcast(small_df)` to avoid shuffling the big side; watch thresholds (oversized broadcasts OOM, §3.4).
- **Skew detection**: Spark UI Stage page task-duration distribution (max far above median → skew), or very uneven Iceberg output file sizes; AQE skew-join handling events in logs.
- **Salting / hot-key splitting**: hot keys slow the whole Stage; the most robust fix is reducing hotness in the business layer (`event_id` should not repeat heavily; dedupe by `event_id` is usually uniform).
- **MERGE join skew**: concentrated target files for some `event_id`s or source hotspots can skew the MERGE join; AQE mitigates; partitioning/sorting target data on `event_id` can help (design carefully).

### 7.7 Iterative Profiling Loop

```mermaid
flowchart LR
    P["Locate bottleneck<br/>Spark UI / logs / metadata tables"] --> H["Form a hypothesis<br/>shuffle? skew? small files? cold start?"]
    H --> E["Small experiment<br/>change one config or SQL fragment"]
    E --> M["Measure<br/>duration / DCU / bytes scanned / output files / rows"]
    M --> D{"Meet SLA and cost targets?"}
    D -->|"no"| P
    D -->|"yes"| R["Bake into Terraform / scripts and regression-test"]
```

**Tools**:

1. **Spark UI (via PHS)**: Stage task counts, Shuffle Read/Write bytes, Spill, GC time, task-duration distribution; on Serverless, enable a Persistent History Server (§4.6, generic) to inspect after runs.
2. **Logs**: Spark startup time, `lookback files: N`, MERGE and count durations (add timestamps in scripts; the repo does not print timings yet).
3. **Iceberg metadata tables**: `files`, `partitions`, `snapshots` (§7.1 SQL) for file counts, average file size, per-partition distribution.
4. **Cloud Logging / Monitoring**: batch failure rate, duration, quota usage.
5. **Controlled experiments**: change one variable at a time (e.g., only `spark.sql.shuffle.partitions`), record input size and duration.

### 7.8 Tuning Checklist

- [ ] Input: is `lookback files` growing abnormally? Reduce via larger bronze windows or cleanup?
- [ ] Read: are only needed columns projected (no unnecessary wide `SELECT *` before MERGE)? Is Parquet predicate pushdown effective?
- [ ] Dedupe: is `event_id` skewed? Is the window sort expensive?
- [ ] MERGE: is the target too large, causing full-table join? Could partition overwrite or narrowing by time/partition help?
- [ ] Output: is file count growing after MERGE? Is maintenance running on schedule?
- [ ] Config: does `spark.sql.shuffle.partitions` match data volume? Is AQE enabled (default on)?
- [ ] Code: redundant actions (full-table `count()` after MERGE), `collect()` to Driver?
- [ ] Cost: per-batch DCU usage and duration within budget? Can frequency be reduced (skip when bronze increment is empty)?

---

## §8 Production Operations

### 8.1 Schedules, SLAs, and Expectations

| Job | Trigger (UTC) | Expected runtime (small data) | Key output | Failure impact |
| --- | --- | --- | --- | --- |
| Daily load `bronze_to_iceberg.py` | Daily 02:15 | Cold start 1–3 min + compute (seconds to minutes) | `lakehouse.silver.events` updated | New events missing from silver that day (bronze is safe; rerun recovers) |
| Weekly maintenance `iceberg_maintenance.py` | Sundays 03:00 | Cold start + rewrite/expire time (depends on file volume) | Small files compacted, snapshots expired | Slower reads, metadata/storage growth; no correctness impact |

**Suggested SLA definitions**:

- **Freshness**: difference between now and the latest silver event `ts` / latest snapshot `committed_at` ≤ schedule period + tolerance (e.g., 02:15 schedule, allow up to 1 hour → data available by 03:15 UTC).
- **Success rate**: Workflow execution success over the past 7 days ≥ 99% (or zero consecutive failures).
- **Completeness**: reconcile bronze vs silver (daily distinct `event_id` counts; alert when silver lags).
- **Freshness alerting**: if a day's batch fails, the next run still covers the last 24 hours; only consecutive failures exceeding the lookback window (24h) lose data (requires backfill). Therefore **alert immediately on a single failure**.

### 8.2 Failure Taxonomy and Runbooks

```mermaid
flowchart TD
    F["Batch / maintenance failure"] --> W{"Where to look"}
    W -->|"Workflow execution FAILED"| D["gcloud workflows executions describe<br/>inspect steps and the raised op.error"]
    W -->|"Workflow stuck RUNNING"| P["Check batch state / quotas / network"]
    D --> L["gcloud dataproc batches describe + Cloud Logging"]
    L --> C{"Log keywords / symptoms"}
    C -->|"ClassNotFoundException / NoSuchMethodError / NoSuchFieldError"| J["jar vs runtime/Spark/Scala version mismatch"]
    C -->|"PERMISSION_DENIED / 403 / insufficient permission"| I["IAM or x-goog-user-project misconfiguration"]
    C -->|"Procedure not found / UnsupportedOperationException"| S["REST Catalog does not support the procedure"]
    C -->|"FileNotFoundException / 404 / AccessDenied on gs://"| G["Script not published / bucket permissions / wrong path"]
    C -->|"MERGE conflict / CommitFailedException / ValidationException"| M["Concurrent commit conflict; retry or stagger"]
    C -->|"Maven download timeout / UnknownHost / startup timeout"| N["Egress restricted: Cloud NAT or pre-staged jars"]
    J --> FIX["Fix and republish / rerun (idempotent)"]
    I --> FIX
    G --> FIX
    M --> FIX
    N --> FIX
    S --> ALT["Split steps: keep expire_snapshots only, or run another way"]
    P --> Q["Check quotas and concurrency; inspect PENDING reason"]
```

**Detailed runbooks**:

| # | Symptom | Likely cause | Diagnostics | Resolution |
| --- | --- | --- | --- | --- |
| 1 | jar/version mismatch: `ClassNotFoundException: org.apache.iceberg...`, `NoSuchMethodError`, `NoSuchFieldError` | Runtime mismatch with `iceberg-spark-runtime-4.0_2.13:1.10.1`; jar coordinates not updated in Makefile/Terraform after runtime upgrade; Maven download failure | `gcloud workflows executions describe ...`, `gcloud dataproc batches describe ...`, search Cloud Logging for `ClassNotFound`; compare [infra/variables.tf](../../../infra/variables.tf) and `Makefile` coordinates | Fix runtime and jar coordinates per §4.2 matrix; `make tf-apply`, then verify via `make batch-run`; republish scripts if needed |
| 2 | IAM / BigLake errors: `PERMISSION_DENIED`, `403 biglake.googleapis.com`, `caller does not have permission`, vended credentials failure | Orchestrator missing `dataproc.editor`/`serviceAccountUser`; batch SA missing `biglake.editor`/`storage.objectAdmin`/`dataproc.worker`; BigLake API not enabled; `header.x-goog-user-project` differs from catalog project | Compare with [infra/iam.tf](../../../infra/iam.tf) and [docs/security.md](../../../docs/security.md) §5; check [infra/main.tf](../../../infra/main.tf) API list; check `project_id`/`catalog_id` | Add missing bindings; ensure batch SA object admin on bucket; enable APIs; audit with `gcloud projects get-iam-policy` |
| 3 | GCS read failures: `FileNotFoundException`, `AccessDeniedException`, script 404 | `make publish-batch`/`make bootstrap` not run; bucket name/`BUCKET` mismatch with Terraform outputs; object deleted by lifecycle (the `temp/` 7-day delete rule does not cover `pipelines/`); prefix typo | `gcloud storage ls gs://$BUCKET/pipelines/`; `gcloud storage ls gs://$BUCKET/bronze/events/ \| head`; compare with `terraform -chdir=infra output workflow_name` | Re-run `make publish-batch`; verify `PROJECT_ID`/`ENVIRONMENT`/`BUCKET`; confirm lifecycle does not delete `pipelines/` |
| 4 | Procedure unsupported: `Procedure not found`, `UnsupportedOperationException`, `rewrite_data_files` fails | BigLake REST Catalog does not support the procedure or an option | Workflow error → SQL exception stack in batch logs; verify with a minimal ad-hoc batch running a single `CALL` | Temporarily split maintenance (keep `expire_snapshots` only), remove unsupported options, or use alternatives; record in the upgrade verification checklist |
| 5 | MERGE conflict / commit failure: `CommitFailedException`, `ValidationException: Cannot commit` | Daily job and maintenance overlapping, two manual `batch-run`s overlapping, or another writer to the same table | Workflow execution timeline, batch list times | Retry (idempotent, usually succeeds); avoid concurrent triggers on the same table; keep maintenance and daily windows apart (repo defaults 02:15 and Sunday 03:00) |
| 6 | Maven dependency download failure / cold-start timeout | Subnet has no public egress/Cloud NAT; Maven Central throttling; nonexistent jar coordinate | Search batch logs for `Maven`, `UnknownHost`, `Could not resolve`; check Cloud NAT and routes | Verify Cloud NAT ([infra/network.tf](../../../infra/network.tf)); validate jar coordinates; long-term: pre-stage jars to GCS and use `spark.jars` (generic) |
| 7 | Batch PENDING for a long time | Regional quota exhaustion, concurrent batch limit, service-side capacity | `stateMessage` in `gcloud dataproc batches describe`; check quotas page | Wait/retry, reduce concurrency/stagger, request quota increase |
| 8 | Job appears skipped (`lookback files: 0`) | No new bronze files in window; upstream Dataflow stopped; lookback too small | `gcloud dataflow jobs list`; `gcloud storage ls gs://$BUCKET/bronze/events/`; check execution results | Restore upstream; raise `batch_lookback_hours` or backfill manually |

### 8.3 Rerun and Backfill Strategies

- **Rerun**: just run `make batch-run` or replay an execution with the same parameters. MERGE is idempotent — safe to repeat (row counts unchanged, data never regresses). You can also replay a failed execution or use `gcloud workflows executions` commands.
- **Window recompute (backfill last N hours)**: `make batch-run` hardcodes `--lookback-hours=24` (Makefile `BATCH_ARGS`). To backfill a longer window:

  **Option A: run `gcloud workflows run` with custom JSON** (no code change):

  ```bash
  gcloud workflows run "lakehouse-${ENVIRONMENT}-spark-batch" \
    --location="${REGION}" --project="${PROJECT_ID}" \
    --data="$(cat <<EOF
  {
    "project_id": "${PROJECT_ID}",
    "region": "${REGION}",
    "runtime_version": "2.3",
    "runtime_service_account": "lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com",
    "main_python_file_uri": "gs://${BUCKET}/pipelines/bronze_to_iceberg.py",
    "batch_args": [
      "--catalog=lakehouse",
      "--warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse",
      "--project=${PROJECT_ID}",
      "--bronze-path=gs://${BUCKET}/bronze/events",
      "--table=lakehouse.silver.events",
      "--lookback-hours=168"
    ],
    "properties": {
      "spark.jars.packages": "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1",
      "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
      "spark.sql.defaultCatalog": "lakehouse",
      "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.lakehouse.type": "rest",
      "spark.sql.catalog.lakehouse.uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
      "spark.sql.catalog.lakehouse.warehouse": "bl://projects/${PROJECT_ID}/catalogs/lakehouse",
      "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
      "spark.sql.catalog.lakehouse.header.x-goog-user-project": "${PROJECT_ID}"
    }
  }
  EOF
  )"
  ```

  **Option B: generate `properties`/args from a script or CI**, or temporarily edit Makefile variables (not recommended for long-lived divergence).

- **Backfill limitation (important)**: the repository selects files by **GCS mtime**, not event time. Old bronze files older than N days have mtimes far outside any lookback window, so increasing `--lookback-hours` **cannot** recompute ancient history. Real historical backfill requires:
  1. A one-off ad-hoc PySpark script that reads `spark.read.parquet("gs://<bucket>/bronze/events/")` (all or a chosen file list, filtered by event time if needed) and applies the same `dedupe_batch` + `MERGE` logic in batches;
  2. Or copying the needed old files to a new prefix (new objects get current mtime) and pointing the existing job at it via `--bronze-path` — costing extra storage and copies;
  3. Before backfill, inspect current state with Iceberg snapshot time travel; after backfill, reconcile daily distinct `event_id` counts.
- **Rollback of bad writes**: if erroneous data was merged, locate it with `SELECT count(*) FROM lakehouse.silver.events WHERE ...`, then fix upstream and rerun correct data. To revert to an older snapshot, inspect via time travel `SELECT * FROM lakehouse.silver.events VERSION AS OF <snapshot-id>` and then `CALL lakehouse.system.rollback_to_snapshot(...)` (if the catalog supports it — generic capability; see [docs/operations.md](../../../docs/operations.md) §3). Remember to reapply subsequent correct data after rollback.

### 8.4 Tuning Lookback

| `--lookback-hours` | Pros | Cons | When |
| --- | --- | --- | --- |
| 12 | Fewer files scanned | Low late-data tolerance; may miss if schedule interval > 12h | Stable upstream, strictly on time |
| **24 (default)** | Covers one schedule overlap + some late tolerance; matches daily schedule | Files in window read roughly twice | Default, matches daily `batch_schedule` |
| 48–72 | Tolerates upstream delays / occasional missed runs | More files scanned per run, larger dedupe/MERGE input | Occasional upstream delay; one missed day self-heals |
| 168 | Tolerates a week of delay and consecutive failures | Significantly higher scan/compute cost, close to full refresh | Temporary backfill/incident recovery (revert after) |

Tuning steps: measure upstream-to-bronze write delay distribution (`ts` vs file mtime, or Dataflow metrics) → choose a window ≥ schedule period + P99 delay → evaluate cost in test → apply via `batch_lookback_hours` in [infra/variables.tf](../../../infra/variables.tf) or Makefile args.

### 8.5 Maintenance Cadence and Version Upgrade Matrix

**Maintenance cadence**:

- **Default**: weekly `rewrite_data_files` + `expire_snapshots`, Sundays 03:00 UTC, spaced away from the daily 02:15 job.
- **As data grows**: move to daily (especially if daily MERGE creates many new/delete files), or maintain large tables by partition (`where` option in `rewrite_data_files`). Track each maintenance run's duration and DCU cost.
- **Snapshot retention**: `iceberg_retain_days=7`, `iceberg_retain_last_snapshots=5` define the time-travel/rollback window. Increase `retain_days` for compliance needs at the cost of storage/metadata growth. Never set `retain_last` to 0 or too small, or you lose rollback capability.

**Version upgrade matrix**:

| Upgrade item | Location | Must check together | Verification |
| --- | --- | --- | --- |
| Dataproc runtime (e.g., 2.3 → newer) | `infra/variables.tf` → `dataproc_runtime_version`; **and** `Makefile` → `WORKFLOW_COMMON` `"runtime_version"` | New runtime's Spark/Scala versions; runtime still supported | `make tf-apply` → `make publish-batch` → `make batch-run` → `make maintenance-run` |
| Iceberg Spark runtime jar | `infra/variables.tf` → `iceberg_spark_runtime`; **and** `Makefile` → `WORKFLOW_PROPERTIES` `spark.jars.packages` | Artifact must be `iceberg-spark-runtime-<SparkMajor.Minor>_<Scala>:<version>` matching runtime Spark/Scala | Sandbox daily + maintenance; verify MERGE and `CALL` procedures; check catalog protocol compatibility |
| Iceberg GCP bundle | `infra/variables.tf` → `iceberg_gcp_bundle`; **and** `Makefile` → `WORKFLOW_PROPERTIES` | Same version as `iceberg_spark_runtime` (both 1.10.1 here) | Same; emphasize `GCSFileIO` and auth |
| Job code | `pipelines/batch/*.py` | Compatible with table schema, Terraform args, upstream contract | `make publish-batch`; test env before prod; keep previous script version for rollback |
| Schedules/windows | `infra/variables.tf` → `batch_schedule`, `weekly_maintenance_schedule`, `batch_lookback_hours` | No overlap with streaming/maintenance windows; lookback ≥ schedule interval | `make tf-plan` review → `make tf-apply` |

> **Duplicated configuration risk**: `Makefile` and Terraform each maintain runtime version and jar coordinates. Always update both, or change the Makefile to read from `terraform output`/environment variables to prevent drift (recommended improvement).

### 8.6 CI / Testing Strategy

Current CI ([.github/workflows/ci.yml](../../../.github/workflows/ci.yml)):

- `python -m unittest discover -s tests -v`: existing 24 cases (streaming transform boundaries + script gates; see [tests/test_scripts.py](../../../tests/test_scripts.py), [tests/test_transforms.py](../../../tests/test_transforms.py));
- `pip-audit -r pipelines/streaming/requirements.txt`: streaming dependency CVE gate;
- `terraform fmt -check -recursive infra` and `terraform validate`;
- `helm lint` / `helm template` (default + prod) and `scripts/check-images.py`.

**Recommended batch testing layers** (generic improvements, not implemented yet):

| Layer | Content | Tooling |
| --- | --- | --- |
| Static checks | Python lint (`ruff`/`flake8`), YAML lint for workflows, Terraform fmt/validate (exists), `python -m py_compile pipelines/batch/*.py` | CI steps |
| Unit tests | Pure transforms (`dedupe_batch`) on local Spark (`master=local[2]`): dedupe, empty input, tie behavior | Local PySpark tests (§3.7); CI needs `pyspark` + Java |
| Contract tests | Upstream `EVENTS_SCHEMA` columns/types match `ensure_table` DDL and `dedupe_batch` select | Pure Python assertions / schema comparison |
| Integration/smoke | Run `batch-run`, `maintenance-run`, ad-hoc metadata queries in an isolated test project/table | Manual or scheduled CI (needs GCP creds + cost control); upgrade gate |
| Workflow validation | Run in test env via `gcloud workflows run` or lint YAML structure / parameter names against Terraform `jsonencode` fields | Test-env smoke + code review |

### 8.7 Observability and Alerting

- **Current state**: `infra/monitoring.tf` only creates streaming DLQ and subscription backlog alerts (see [docs/operations.md](../../../docs/operations.md) §2). **There is no dedicated batch-failure alert**; failures are discovered by inspecting Workflow executions/logs.
- **Recommended additions (generic capability)**:
  - Log-based alerting on `resource.type="dataproc_batch" AND severity>=ERROR` or workflow execution failures;
  - Cloud Monitoring alerts on Workflows execution failures (available metrics or log-based metrics) and Dataproc batch failures;
  - Freshness monitoring: periodically query latest `ts`/snapshot time of `lakehouse.silver.events` (a small batch job or a BigQuery/ClickHouse query) and alert when stale beyond threshold;
  - Dashboard: batch duration, success/failure counts, output file counts, estimated DCU usage.
- **Log retention and cost**: Cloud Logging default retention is limited; export key job logs to GCS/BigQuery via log sinks for long-term retention per compliance needs.

### 8.8 Capacity and Cost Management

- **Quotas**: watch regional Serverless concurrent batch and DCU/vCPU quotas; request headroom for production; stagger ad-hoc backfills and daily jobs.
- **Cost control**:
  - Budgets and alerts (Billing Budgets);
  - Monitor per-batch usage (`milliDcuSeconds`, `shuffleStorageGbSeconds`, etc., depending on API output);
  - Reducing shuffle (broadcast, pre-aggregate, filter) is the most direct cost lever;
  - Control output file count (maintenance) to reduce GCS requests and metadata overhead;
  - Avoid meaningless full-table `count()` on large tables (the repo's post-MERGE count is an optional optimization);
  - Destroy non-production GCP resources when idle (lake bucket `force_destroy=false` protects data).
- **Capacity planning**: estimate GCS storage and daily DCU from "daily bronze increment × file count", "daily silver rows × row size × compression ratio", and "MERGE rewrite amplification"; review maintenance windows and lookback params quarterly.

### 8.9 Release and Rollback (Batch Jobs)

| Change | Release steps | Rollback |
| --- | --- | --- |
| Job scripts | Local/CI tests → `make publish-batch` (overwrites `gs://<bucket>/pipelines/*.py`) | Copy the previous GCS generation back (`gcloud storage cp gs://<bucket>/pipelines/bronze_to_iceberg.py#<generation> pipelines/batch/...` then `publish-batch`), or `git checkout` the old version and republish |
| Terraform (runtime/jar/schedule/IAM) | PR → `make tf-plan` review → `make tf-apply` | `git revert` then `make tf-plan`/`tf-apply` (note irreversible GCP resource changes) |
| Schedule only | Edit `batch_schedule` / `weekly_maintenance_schedule` in `terraform.tfvars` → `make tf-apply` | Revert and apply |
| Bad data | Fix upstream/code → rerun (idempotent) or backfill per §8.3; snapshot rollback if needed | Confirm via time travel first, then rerun correct data |

---

## §9 Expert Topics

### 9.1 Deeper Spark Internals

**AQE Query Stages**: AQE splits the physical plan at shuffle boundaries into Query Stages, executes upstream stages, collects per-partition sizes, then decides downstream plans at runtime. Logs often show `AdaptiveSparkPlan isFinalPlan=false` then `isFinalPlan=true`; the same logical query can have multiple plan versions.

**DPP (Dynamic Partition Pruning)**: in star/snowflake joins where one side is the fact table's partition column and the other is a filtered dimension, DPP computes matching partition values at runtime and pushes them into the fact scan, avoiding full partition scans. Enabled by default (`spark.sql.optimizer.dynamicPartitionPruning.enabled=true`). For this repo: the MERGE ON key is `event_id`, not the partition column `ts`, so it cannot use static `days(ts)` partition pruning; options include pre-filtering target by time partition before MERGE (generic optimization) or switching to time-partition + partition-level overwrite.

**Whole-stage codegen and Tungsten**: fuses operators into one Java method, avoiding intermediate row materialization; `EXPLAIN FORMATTED` shows `WholeStageCodegen` nodes. Tungsten's `UnsafeRow` stores rows in a compact off-heap-style binary layout, lowering GC cost. Python UDFs break codegen and add Python↔JVM serialization; prefer built-in functions.

**Memory management and spill**: Execution Memory buffers join/sort/aggregate/shuffle intermediates; when full it borrows from Storage Memory, and if still insufficient it **spills to disk** (sort spills, `UnsafeExternalSorter`). Symptoms: large Spill (Memory)/(Disk), long GC, slower tasks. Remedies: more memory (limited on Serverless), smaller per-partition data (more partitions/filtering/pre-aggregation), avoid overly wide rows/large objects, fix skew, avoid `collect`.

**GC**: a mix of long-lived cached objects and many short-lived shuffle objects grows the old generation and causes Full GC. Reduce caching, use serialized storage levels, and avoid large Driver-side collections.

### 9.2 Iceberg Write Path, Snapshots, and Concurrency

**Table structure hierarchy**:

```mermaid
flowchart TB
    META["metadata.json<br/>schema / partition spec / properties / snapshot list / current snapshot pointer"] --> ML["manifest list (one per snapshot)"]
    ML --> MAN["manifest files (list data/delete files with partition stats)"]
    MAN --> DATA["data files (Parquet)<br/>+ delete files (merge-on-read)"]
    DATA --> GCS[("GCS warehouse")]
```

**Commit sequence (optimistic concurrency)**:

```mermaid
sequenceDiagram
    autonumber
    participant SP as Spark Driver (Iceberg)
    participant GCS as GCS Warehouse
    participant RC as BigLake REST Catalog
    SP->>RC: loadTable(lakehouse.ns.table)
    RC-->>SP: current metadata pointer + baseSnapshotId
    SP->>GCS: write new data files / delete files
    SP->>GCS: write manifest / manifest list
    SP->>RC: commitTable(requirements=baseSnapshotId, new metadata)
    alt no concurrent commit
        RC-->>SP: success, atomic switch of current snapshot
    else another job already updated the table
        RC-->>SP: conflict (409 / validation failed)
        SP->>RC: reload latest metadata and retry commit (or rerun write)
    end
```

- **Where atomicity comes from**: atomic pointer switching of `metadata.json` on the catalog side. Readers see either the old or the new snapshot, never half-written files.
- **Optimistic concurrency**: commits carry validations (e.g., current snapshot unchanged). With concurrent writers, one succeeds and the other conflicts and may retry. Iceberg has conflict-resolution rules by operation (appends can often retry and merge; OVERWRITE/MERGE conflicts may fail), depending on the Spark writer and catalog. On failure, rerun the job — which is why the repo's idempotent design exists.
- **Snapshots and metadata tables**: `snapshots`, `manifests`, `files`, `partitions`, `history`, `refs`, `metadata_log_entries`, `all_data_files` are read-only metadata tables for auditing, tuning, and reconciliation (§7.1, Lab 4).
- **Time travel and rollback**: query with `VERSION AS OF <snapshot-id>` or `TIMESTAMP AS OF '<ts>'` (generic); `CALL catalog.system.rollback_to_snapshot(table => ..., snapshot_id => ...)` if the catalog supports it.
- **Expiration (`expire_snapshots`)**: deletes old snapshot metadata and files no longer referenced by retained snapshots; keeps recent N and snapshots within the age window; file deletion is physical (GCS object deletion), so retention policy is the key trade-off between data safety and cost.

### 9.3 MERGE Physical Plan and Rewrite Strategies

**Logical to physical**: `MERGE INTO target USING source ON target.event_id = source.event_id WHEN MATCHED ... UPDATE ... WHEN NOT MATCHED ... INSERT` is a row-level DML logical plan in Spark. For Iceberg v2 tables, Iceberg's Spark extension/native implementation translates it into:

1. Read target data files (pruned by columns/partitions usable by the ON condition);
2. Join with source (full outer or suitable join) to classify matched and not-matched rows per ON + condition;
3. Rewrite affected target files (copy-on-write, default) applying updates/deletes;
4. Write new data files for unmatched source rows;
5. Generate new manifests and atomically commit a new snapshot via the catalog.

**COW vs MOR**:

| Mode | Config (generic capability) | Behavior | When |
| --- | --- | --- | --- |
| Copy-on-Write (default) | `write.update.mode` / `write.merge.mode` / `write.delete.mode` = `copy-on-write` | Rewrites affected data files; fast read path | Read-heavy, concentrated updates |
| Merge-on-Read | Set to `merge-on-read` (v2, requires delete-file support) | Writes delete files, merges at read time; faster writes, slower reads; needs maintenance | Frequent updates / large tables with small batches |

The repository does not configure these, so Iceberg defaults (copy-on-write) apply.

**Cost profile of this repository's MERGE**:

- ON key is `event_id`, not the partition column `ts`; the target is partitioned by `days(ts)` → **no partition pruning for target scans**. MERGE reads all existing target data files (or relies on Iceberg join-key filtering and Spark optimization) and joins them with source; cost grows linearly with history.
- Source is the deduped incremental of the 24h window (relatively small); target is the whole table → a typical "small source × large target" join, possibly SortMergeJoin/skew when target is large.
- `WHEN MATCHED AND source.ts >= target.ts`: Spark must fetch both target `ts` and source `ts` after the join to filter; matched rows failing the condition are untouched.
- `UPDATE SET *` rewrites all columns (files rewritten under copy-on-write; impossible to modify a single column in Parquet) — the normal cost of columnar storage.

**Further optimization directions (generic capability, evaluate as needed)**:

1. **Incremental partition-level merge**: first filter target and source by `ts` dates (if business guarantees late data stays within lookback and old-partition updates are handled separately), turning MERGE into "day partition ± lookback days", greatly reducing target scans.
2. **Bucket partitioning or sorting by `event_id`**: `PARTITIONED BY (bucket(event_id, N))` or sort rewrites localize the join key; changes layout/maintenance, so plan migrations carefully.
3. **Merge-on-Read**: when update volume is large and slightly slower reads are acceptable, MoR writes faster; pair with periodic `rewrite_data_files` and delete-file merging.
4. **Two-stage staging**: first write source to a temporary Iceberg table (avoid re-scanning Parquet), then MERGE (cost: an extra write/commit).
5. If updates are mostly appends and old records need not be updated, consider append-only + a query-side dedupe view (`QUALIFY`/window) — not applicable here because the table must hold the latest version.

### 9.4 Procedure Execution Model on REST Catalogs

- Iceberg Spark procedures (`CALL catalog.system.<proc>(...)`) are registered by Iceberg Spark extensions (`IcebergSparkSessionExtensions`), or natively supported in Spark 4.0 for some procedures (native Spark 4.0 procedure names are **case-sensitive**; the repo scripts use lowercase names, which is safe).
- Procedures run on the **Driver**: parse arguments → plan Spark jobs (read metadata, scan/rewrite files) → commit via the catalog. They are therefore bounded by Driver memory, Executor resources, and catalog API capabilities.
- **REST Catalog limits**: clients load tables and commit through REST (`loadTable`, `commitTable`); some procedure capabilities (post-rewrite commits, scanning metadata tables, specific options) depend on catalog implementation support. BigLake REST Catalog support varies by version and must be tested in the target environment; unsupported cases appear as `Procedure not found` or runtime exceptions (see §8.2 #4).
- **`partial-progress.enabled`**: commits after each file group rewrite, reducing retry cost, at the price of possibly multiple intermediate snapshots (cleaned by `expire_snapshots`).

### 9.5 Multi-Job Concurrency

- **Concurrent MERGEs on the same table**: optimistic concurrency; on conflict one side fails and retries; expect `CommitFailedException`/validation failures. Avoid concurrent writers on one table by design; for parallelism, split by partition into separate jobs (each writing its own partitions) or serialize.
- **MERGE vs maintenance concurrency**: `rewrite_data_files` rewrites files based on an old snapshot and may conflict with a MERGE commit at validation time. The repo schedules maintenance Sundays 03:00 UTC and daily jobs 02:15, normally separated; if the daily job overruns past 03:00, conflicts are possible — another reason to leave ample SLA/schedule headroom.
- **Reads are unaffected**: Iceberg snapshot isolation lets queries read a complete snapshot without being blocked by concurrent commits (unless the catalog metadata service itself throttles).

### 9.6 Cost–Performance Pareto Analysis

| Lever | Performance impact | Cost impact | Risks/notes |
| --- | --- | --- | --- |
| Larger lookback | Tolerates lateness, fewer missed records | Scans more files → higher DCU | Too large reprocesses data |
| Higher `shuffle.partitions` | More parallelism, less per-partition memory | More task overhead, possibly more small files | AQE coalesces; both extremes are suboptimal |
| Sort rewrite | Better filtering/compression | One-off high shuffle cost | Expensive on large tables |
| More frequent compaction | Faster queries, fewer files | Higher maintenance DCU | Conflicts with writes; stagger |
| Shorter snapshot retention | Less metadata | Lower storage | Lose rollback/time travel |
| Pre-staged jars (vs Maven) | Lower cold start and external dependency | Maintain GCS/repo | Changes upgrade process |
| Merge-on-Read | Faster writes | Reads need merging; more maintenance | Some queries slower |
| Remove full-table `count()` | Saves time each run | Lower DCU | Need alternative reconciliation metrics |
| Move to BigQuery / managed SQL | Depends on query pattern | Different scan/storage billing | Evaluate migration and Iceberg interop |

**Pareto approach**: fix the SLA first (e.g., daily data queryable before 03:15 UTC, query P95 meets target), then minimize DCU/GCS cost within constraints. Usually "reduce shuffle, remove pointless full scans, control file count" improves both performance and cost and should be done first; "more parallelism, more frequent maintenance" tends to trade cost for performance.

### 9.7 Serverless vs Dataproc Cluster vs BigQuery

| Dimension | Dataproc Serverless (this repo) | Dataproc Cluster | BigQuery (Iceberg external/managed tables) |
| --- | --- | --- | --- |
| Ops burden | Lowest (no cluster) | Medium (cluster lifecycle) | Lowest (fully managed SQL) |
| Programming model | PySpark/Scala/Java/Spark SQL | Same + cluster customization | SQL + UDFs/scripts |
| Startup latency | Cold start tens of seconds to minutes | Zero when always-on | Seconds per query |
| Iceberg writes/row-level DML | Full (MERGE, procedures, catalog-dependent) | Full | Per BigQuery's official support matrix for Iceberg DML |
| Interactive/always-on | Not suitable | Suitable | Suitable for queries |
| Cost shape | DCU-seconds + shuffle | Node-hours + management fee | Bytes scanned / slots / storage |
| Typical use | Scheduled ETL, maintenance | Interactive analytics, custom deps, always-on services | Analytical SQL, BI, lakehouse federated queries |

**Recommendation**: this repo's daily dedupe MERGE + weekly maintenance is a classic "periodic, no always-on need, PySpark + Iceberg procedures" workload — Serverless fits well. If most future queries are SQL, evaluate BigQuery querying BigLake/Iceberg tables directly while keeping Serverless for batch writes (or migrate to BigQuery managed tables after evaluating DML and cost).

### 9.8 Expert Self-Check

- [ ] Can draw how AQE changes physical plans for joins/aggregates and explain `isFinalPlan`.
- [ ] Can explain which files a MERGE produces on Iceberg (data/manifest/manifest list/metadata) and how snapshots switch atomically.
- [ ] Understands REST Catalog optimistic concurrency validation and conflict retry, and can state the triage order for a `CommitFailedException`.
- [ ] Can explain why the current MERGE cannot prune by `days(ts)` and two ways to reduce scan cost.
- [ ] Can design a safe historical backfill and explain why raising `--lookback-hours` alone cannot backfill old data.

---

## §10 Hands-On Labs (7)

> **Common prerequisites**: complete steps 0–1 of the [README quick start](../../../README.md) (`make tf-apply`, `make bootstrap`) plus `make pin-images`/`make helm-install`/`make ddl`/`make stream-deploy` (Labs 1/4/5/7 need the streaming layer to have written bronze data). Run commands in bash/zsh (Cloud Shell or Linux/macOS); on Windows use WSL/Git Bash. Each lab lists **expected observations** and **common issues**.
>
> Initialize environment variables (matching Makefile default naming):

```bash
export PROJECT_ID="$(gcloud config get-value project)"
export REGION="asia-east1"
export ZONE="asia-east1-a"
export ENVIRONMENT="dev"
export BUCKET="${PROJECT_ID}-lakehouse-${ENVIRONMENT}"
export CATALOG_ID="lakehouse"
export WORKFLOW_NAME="lakehouse-${ENVIRONMENT}-spark-batch"
export BATCH_SA="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com"
```

### Lab 1: Publish Code and Trigger the Daily Batch (`make publish-batch` + `make batch-run`)

**Goal**: complete an end-to-end bronze → silver load and understand how publishing relates to triggering.

**Steps**:

```bash
# 1) Confirm infrastructure and catalog are ready
gcloud storage ls "gs://${BUCKET}/bronze/" || echo "bronze prefix does not exist yet"
gcloud workflows list --location="${REGION}" --filter="name~${WORKFLOW_NAME}" --limit=5

# 2) Publish the latest PySpark scripts to gs://<bucket>/pipelines/
make publish-batch
gcloud storage ls "gs://${BUCKET}/pipelines/"

# 3) If there is no bronze data yet, send a smoke event and wait for the streaming window (about 60–90s)
make smoke
# Confirm .parquet files appear under bronze (file names include window info)
gcloud storage ls "gs://${BUCKET}/bronze/events/" | tail -5

# 4) Trigger the daily batch manually (waits for workflow completion in the foreground)
make batch-run
```

**Expected observations**:

- `gcloud storage ls gs://${BUCKET}/pipelines/` lists `bronze_to_iceberg.py` and `iceberg_maintenance.py`.
- `make batch-run` builds `--data=...` (§5.5), triggers `lakehouse-dev-spark-batch` and waits. On success the output includes `"result": "Dataproc batch finished: projects/.../locations/.../operations/..."` (exact gcloud output fields may vary) with exit code 0.
- Dataproc driver logs (see Lab 3) show:
  - `[bronze-to-iceberg] lookback files: <N>` (N ≥ 1)
  - `[bronze-to-iceberg] merged into lakehouse.silver.events, total rows: <M>`
- If no files are in the window: log shows `lookback files: 0`, the batch SUCCEEDS, but the table may not exist yet (no error).

**Common issues**: `PERMISSION_DENIED` → check §4.4 IAM; `ClassNotFoundException` → check §4.2/§8.2 #1; `workflow not found` → `WORKFLOW_NAME` in `make batch-run` must match Terraform's name.

### Lab 2: Follow Workflow Executions (`gcloud workflows executions list/describe`)

**Goal**: learn to trace from workflow execution details to the Dataproc operation and each step's state.

**Steps**:

```bash
# 1) List recent executions (newest first; note the ID in the latest name)
gcloud workflows executions list "${WORKFLOW_NAME}" --location="${REGION}" --limit=5

# 2) Describe the latest execution (replace <EXECUTION_ID> with the last segment of the name)
gcloud workflows executions describe "<EXECUTION_ID>" \
  --workflow="${WORKFLOW_NAME}" --location="${REGION}"

# 3) Inspect state, argument, result, error, and steps
gcloud workflows executions describe "<EXECUTION_ID>" \
  --workflow="${WORKFLOW_NAME}" --location="${REGION}" --format="yaml(state,argument,result,error,steps)"
```

**Expected observations**:

- `state` is `SUCCEEDED` or `FAILED`; on failure the `error` field contains the Dataproc error object raised by `raise: ${op.error}`.
- `steps` shows execution records/outputs for `init`, `submit_batch`, `poll_operation`, `is_done`, `wait` (repeated), `check_error`, `succeeded`.
- `result` is `"Dataproc batch finished: <operation.name>"`; `argument` is the full JSON parameter object.
- Compare with Lab 6: a validation failure yields `state=FAILED`, with `error` pointing to the failure, and `steps` showing `submit_batch` returning the operation, polling until done, and `check_error` raising.

### Lab 3: List Dataproc Batches and View Logs

**Goal**: master batch state, describe output, and Cloud Logging queries.

**Steps**:

```bash
# 1) List recent batches
gcloud dataproc batches list --region="${REGION}" --limit=10

# 2) Grab the latest batch ID and describe it
BATCH_ID="$(gcloud dataproc batches list --region="${REGION}" --limit=1 --format='value(name)' | awk -F/ '{print $NF}')"
echo "BATCH_ID=${BATCH_ID}"
gcloud dataproc batches describe "${BATCH_ID}" --region="${REGION}"

# 3) View driver/executor error logs
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --project="${PROJECT_ID}" --limit=50

# 4) Search application log prefixes from this job
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"[bronze-to-iceberg]"' \
  --project="${PROJECT_ID}" --limit=50 --format='value(timestamp,textPayload)'
```

**Expected observations**:

- `describe` shows `state` (e.g., `SUCCEEDED`), `createTime`, `runtimeConfig`, `environmentConfig`, etc.; when `runtimeInfo` is present, note `diagnosticOutputUri` and usage info (fields may vary by service version).
- Logs show `lookback files: <N>` and `merged into ... total rows: ...`; failures show Python tracebacks, `ClassNotFoundException`, `PERMISSION_DENIED`, etc.
- If log queries return nothing: verify `PROJECT_ID` and log retention; driver logs may be retained for a limited time, so inspect failures promptly.

### Lab 4: Ad-Hoc PySpark Submission — Query Iceberg Metadata/Snapshots/Files Tables

**Goal**: submit a one-off PySpark script directly (bypassing the regular jobs) to read the `snapshots`, `files`, and `partitions` metadata tables and see how catalog config is injected per batch.

**Steps**:

```bash
# 1) Create a temporary local script (not committed to the repo)
cat > /tmp/adhoc_iceberg_metadata.py <<'PY'
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("adhoc-iceberg-metadata").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
tbl = "lakehouse.silver.events"

print("=== snapshots ===", flush=True)
spark.sql(f"""
    SELECT snapshot_id, committed_at, operation, summary
    FROM {tbl}.snapshots ORDER BY committed_at DESC LIMIT 10
""").show(truncate=60)

print("=== files summary ===", flush=True)
spark.sql(f"""
    SELECT count(*) AS file_count,
           sum(record_count) AS total_records,
           round(avg(file_size_in_bytes) / 1024 / 1024, 2) AS avg_mb,
           round(max(file_size_in_bytes) / 1024 / 1024, 2) AS max_mb
    FROM {tbl}.files
""").show(truncate=False)

print("=== partitions ===", flush=True)
spark.sql(f"""
    SELECT partition, record_count, file_count
    FROM {tbl}.partitions ORDER BY record_count DESC LIMIT 20
""").show(truncate=60)

spark.stop()
PY

# 2) Publish to GCS (the Dataproc main file must be readable by the runtime SA)
gcloud storage cp /tmp/adhoc_iceberg_metadata.py "gs://${BUCKET}/pipelines/adhoc_iceberg_metadata.py"

# 3) Assemble properties (repeat --properties to avoid comma conflicts inside values)
PROPS=(
  "spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1"
  "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
  "spark.sql.defaultCatalog=lakehouse"
  "spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog"
  "spark.sql.catalog.lakehouse.type=rest"
  "spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog"
  "spark.sql.catalog.lakehouse.warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse"
  "spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO"
  "spark.sql.catalog.lakehouse.header.x-goog-user-project=${PROJECT_ID}"
)
PROP_FLAGS=()
for p in "${PROPS[@]}"; do PROP_FLAGS+=(--properties="$p"); done

# 4) Submit the Dataproc Serverless batch
gcloud dataproc batches submit pyspark "gs://${BUCKET}/pipelines/adhoc_iceberg_metadata.py" \
  --region="${REGION}" --version="2.3" \
  --service-account="${BATCH_SA}" \
  "${PROP_FLAGS[@]}"
```

> If your gcloud version rejects repeated `--properties`, try the custom delimiter form: `--properties="^|^spark.jars.packages=...,...|spark.sql.extensions=..."` (see `gcloud dataproc batches submit pyspark --help`).

**Expected observations**:

- Batch SUCCEEDS; driver prints three tables: `snapshots` has at least one row (`operation` may be `append`/`overwrite`/`delete`, etc.), `files summary` shows file count and average size (right after ingestion files are small, matching the §7.1 need for compaction), `partitions` shows daily partitions and row counts.
- If there is no data/table: check Lab 1 succeeded; a missing table reports `Table or view not found` — finish Lab 1 first.
- Use the fully qualified table name `lakehouse.silver.events` (even with `spark.sql.defaultCatalog` set, fully qualified names are safest for metadata tables).

### Lab 5: Trigger Iceberg Maintenance (`make maintenance-run`) and Verify

**Goal**: run `rewrite_data_files` and `expire_snapshots`, understand result output and idempotency.

**Steps**:

```bash
# 1) Trigger the weekly maintenance workflow (waits in the foreground)
make maintenance-run

# 2) Check the latest execution states
gcloud workflows executions list "${WORKFLOW_NAME}" --location="${REGION}" --limit=3

# 3) View the two maintenance log lines
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"[maintenance]"' \
  --project="${PROJECT_ID}" --limit=50 --format='value(timestamp,textPayload)'

# 4) Optional: rerun the Lab 4 ad-hoc metadata script and compare files/partitions
```

**Expected observations**:

- Workflow succeeds; logs show `[maintenance] rewrite_data_files: [...]` and `[maintenance] expire_snapshots: [...]`, where the arrays are result rows returned by the procedures (rewritten/deleted file counts, bytes, etc.; column names vary slightly by Iceberg version).
- On a very small dataset (a few small files), `rewrite_data_files` may return empty or 0 rewritten files (candidates below `min-input-files=5` or too few files), and `expire_snapshots` may delete 0 snapshots (all within 7 days / ≤ 5). This is **normal by design**.
- Run `make maintenance-run` multiple times: idempotent (no side effects when nothing to compact/expire).
- If it fails with `Procedure not found` / `UnsupportedOperationException`: see §8.2 #4 to confirm BigLake REST Catalog support for the procedure.

### Lab 6: Simulate Failure and Verify Rerun Idempotency

**Goal**: observe how failure propagates through the Workflow and verify MERGE reruns produce identical results.

**Steps**:

```bash
# 1) Record the current silver row count (via the Lab 4 ad-hoc approach, or the total rows in Lab 1 logs)
#    Here we run make batch-run twice and compare the total rows in logs:
make batch-run
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"total rows"' \
  --project="${PROJECT_ID}" --limit=2 --format='value(textPayload)'

make batch-run
gcloud logging read 'resource.type="dataproc_batch" AND textPayload:"total rows"' \
  --project="${PROJECT_ID}" --limit=4 --format='value(textPayload)'
```

**Simulate a failure (no side effects)**: pass a two-part table name to trigger argument validation:

```bash
# 2) Trigger the workflow with custom data, intentionally passing --table=lakehouse.silver (missing table)
gcloud workflows run "${WORKFLOW_NAME}" \
  --location="${REGION}" --project="${PROJECT_ID}" \
  --data="$(cat <<EOF
{
  "project_id": "${PROJECT_ID}",
  "region": "${REGION}",
  "runtime_version": "2.3",
  "runtime_service_account": "${BATCH_SA}",
  "main_python_file_uri": "gs://${BUCKET}/pipelines/bronze_to_iceberg.py",
  "batch_args": [
    "--catalog=lakehouse",
    "--warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse",
    "--project=${PROJECT_ID}",
    "--bronze-path=gs://${BUCKET}/bronze/events",
    "--table=lakehouse.silver",
    "--lookback-hours=24"
  ],
  "properties": {
    "spark.jars.packages": "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.defaultCatalog": "lakehouse",
    "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lakehouse.type": "rest",
    "spark.sql.catalog.lakehouse.uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
    "spark.sql.catalog.lakehouse.warehouse": "bl://projects/${PROJECT_ID}/catalogs/lakehouse",
    "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    "spark.sql.catalog.lakehouse.header.x-goog-user-project": "${PROJECT_ID}"
  }
}
EOF
)"
```

**Expected observations**:

- Failure lab: `gcloud workflows run` exits non-zero (or the execution shows FAILED); in `gcloud workflows executions describe <EXECUTION_ID> --workflow=... --location=...`, `state=FAILED` and `error` contains `--table 必须是 <catalog>.<namespace>.<table>，当前为 lakehouse.silver`; a FAILED batch appears in `gcloud dataproc batches list`, with SystemExit/traceback in driver logs; **silver is unmodified**.
- Idempotency lab: both `make batch-run` runs succeed and the logged `total rows` values are equal (if no new files arrive in the window; if new events arrive, the second may legitimately increase). Re-running never creates duplicate `event_id` rows (verify in Lab 7 with `count(*)` vs `count(DISTINCT event_id)`).
- Recovery after failure (or a normal rerun via `make batch-run`) requires no cleanup of partial work (Iceberg atomic commits + idempotent MERGE).

### Lab 7: Inspect Data and Dedupe Correctness with Spark SQL in a Batch

**Goal**: use one Spark SQL batch to check silver data distribution, primary-key uniqueness, time travel, and the idea of bronze/silver reconciliation.

**Steps**:

```bash
# 1) Create a temporary SQL verification script and publish it
cat > /tmp/adhoc_verify_silver.py <<'PY'
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("adhoc-verify-silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
tbl = "lakehouse.silver.events"

print("=== total vs distinct event_id ===", flush=True)
spark.sql(f"""
    SELECT count(*) AS total_rows,
           count(DISTINCT event_id) AS distinct_event_ids
    FROM {tbl}
""").show()

print("=== rows per event_type ===", flush=True)
spark.sql(f"""
    SELECT event_type, count(*) AS rows, min(ts) AS min_ts, max(ts) AS max_ts
    FROM {tbl} GROUP BY event_type ORDER BY rows DESC LIMIT 20
""").show(truncate=False)

print("=== duplicate check (should be empty) ===", flush=True)
spark.sql(f"""
    SELECT event_id, count(*) AS c FROM {tbl}
    GROUP BY event_id HAVING count(*) > 1 LIMIT 20
""").show()

print("=== snapshot time travel (latest snapshot count) ===", flush=True)
snap = spark.sql(f"SELECT snapshot_id FROM {tbl}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
if snap:
    sid = snap[0]["snapshot_id"]
    spark.sql(f"SELECT count(*) AS rows_at_latest_snapshot FROM {tbl} VERSION AS OF {sid}").show()

spark.stop()
PY

gcloud storage cp /tmp/adhoc_verify_silver.py "gs://${BUCKET}/pipelines/adhoc_verify_silver.py"

# 2) Submit, reusing PROPS/PROP_FLAGS from Lab 4
gcloud dataproc batches submit pyspark "gs://${BUCKET}/pipelines/adhoc_verify_silver.py" \
  --region="${REGION}" --version="2.3" \
  --service-account="${BATCH_SA}" \
  "${PROP_FLAGS[@]}"
```

**Expected observations**:

- `total_rows == distinct_event_ids` (MERGE keys on `event_id` and the batch is deduped before write; any mismatch indicates concurrency/backfill anomalies or writes bypassing MERGE).
- `duplicate check` returns an empty result.
- Per-`event_type` counts and time ranges align with the smoke event and events already written by the streaming layer.
- Time-travel query returns the same row count as the current table (absent concurrent writes).
- **Optional cleanup**: ad-hoc scripts can stay in `gs://<bucket>/pipelines/` (no side effects) or be removed with `gcloud storage rm gs://${BUCKET}/pipelines/adhoc_*.py`.

---

## §11 Self-Test Questions and Answers, Cheat Sheet, Glossary, Official Links

### 11.1 Self-Test Questions (answer before reading)

1. Why does the repository's daily batch choose "lookback window + MERGE" instead of storing a watermark of the last processed file?
2. Why does `list_recent_parquet` use `mtime` rather than the `ts` column inside Parquet? What breaks if it filters by `ts`?
3. What is the difference between `row_number()` in `dedupe_batch` and `dropDuplicates(["event_id"])`? When is the latter acceptable?
4. What does `WHEN MATCHED AND source.ts >= target.ts` do in MERGE? What risks arise if it is removed?
5. Which Spark operations trigger a shuffle? List at least three and explain why shuffle is expensive.
6. Which three optimizations can AQE apply at runtime? What information does it rely on?
7. What are the main phases of the Catalyst optimizer? Why should production code avoid Python UDFs?
8. What are the responsibilities of Driver and Executor? Where do `collect()` and `count()` run, and what are the risks?
9. What do `runtimeConfig` and `environmentConfig` carry in Dataproc Serverless? Why can `spark.jars.packages` not live only inside `build_spark()`?
10. Describe the IAM chain `lakehouse-scheduler → lakehouse-orchestrator → lakehouse-batch` and what role each hop needs.
11. Does Cloud Scheduler's `retry_config` retry a failed workflow execution? Why or why not? What is the recovery strategy?
12. Why does `poll_operation` use `default(op.done, false)` and `check_error` test `default(op.error, null) != null`?
13. Which `rewrite_data_files` strategy does `iceberg_maintenance.py` use? What do `min-input-files` and `target-file-size-bytes` do? Why can a small dataset produce "no effect" yet still succeed?
14. When does `CommitFailedException` occur? How can concurrency conflicts be reduced architecturally?
15. You need to backfill data from 30 days ago. Why is changing `--lookback-hours` to 720 insufficient? Give at least two feasible approaches.
16. You plan to upgrade runtime 2.3 to a newer version. List the files/variables to change and the verification steps.

### 11.2 Answers

1. Maintaining an exact watermark requires persisted state coupled to file naming/retry protocols and can miss files; lookback + deterministic MERGE needs no external watermark, tolerates delay/duplicates/reruns naturally, at the cost of re-reading the window.
2. `ts` is event occurrence time; late events have fresh mtime but old ts; filtering by event time misses late replays. mtime reflects landing time and includes recently written (including late) files; the trade-off is dependence on object mtime and limited historical backfill.
3. `row_number()` ordered by `ts` descending deterministically keeps the newest per group (except ties); `dropDuplicates` dedupes by a column subset without time awareness and keeps an arbitrary row. Use `dropDuplicates` only when duplicate rows are fully equivalent.
4. It prevents older source versions from overwriting newer target rows (out-of-order, reruns, source regression); without it, stale data can overwrite newer data, breaking "latest version" semantics.
5. Examples: `groupBy().agg()`, non-broadcast `join`, `distinct()`, `orderBy()`, `Window.partitionBy` when not partitioned by key, `repartition()`. Expensive because intermediate data must be serialized, written/transferred over network, deserialized, and can cause skew and small files.
6. Coalesce small shuffle partitions, split skewed join partitions, convert SortMergeJoin to BroadcastJoin (or shuffled hash join); relies on actual per-partition size statistics after each Query Stage.
7. Parse, analyze (catalog resolution), optimize (predicate pushdown/column pruning/partition pruning rules), physical planning, codegen. Python UDFs serialize data between JVM and Python workers and break whole-stage codegen, usually much slower than built-in expressions.
8. Driver runs user main, builds plans, schedules tasks, commits Iceberg transactions; Executors run Tasks across partitions. `collect()` pulls results to the Driver (OOM risk on large results); `count()` is an action that scans all data (the repo's post-MERGE full count should be optimized away or replaced with snapshot metadata on large tables).
9. `runtimeConfig` carries runtime version and Spark properties (`spark.jars.packages`, `spark.sql.extensions`, catalog config); `environmentConfig` carries execution environment (serviceAccount, network, etc.). `spark.jars.packages` must be injected before the SparkSession is created to download/load jars; by the time `build_spark()` runs, setting it has no effect.
10. Scheduler SA (`lakehouse-scheduler`) needs `roles/workflows.invoker` to call the Executions API and `roles/iam.serviceAccountUser` on the orchestrator SA; orchestrator SA (`lakehouse-orchestrator`) needs `roles/dataproc.editor` to submit/query batches, `roles/iam.serviceAccountUser` on batch SA (actAs), and `roles/storage.objectViewer` on the bucket to validate `mainPythonFileUri`; batch SA (`lakehouse-batch`) needs `roles/dataproc.worker`, `roles/biglake.editor`, and bucket `roles/storage.objectAdmin`.
11. No. `retry_config` retries the Scheduler's HTTP request to the Workflows API (enqueue failures); once `executions.create` returns successfully, Scheduler is done, and a failed workflow execution is not replayed automatically. Recovery: next schedule + idempotent MERGE self-heals (if the failure is within lookback), manual `make batch-run`, or replay the failed execution/custom-arg backfill.
12. `op.done` may be `null`/absent while not done; `default(op.done, false)` avoids expression errors and safely waits. `op.error` may be `null`/absent on success; `default(op.error, null) != null` correctly detects errors and raises, otherwise proceeding to success.
13. `binpack` (pack small files by size without sort redistribution). `min-input-files=5`: do not rewrite candidate groups with fewer than 5 files, avoiding write amplification; `target-file-size-bytes=128MiB`: target size of merged files. On small datasets there may be fewer than 5 candidates or too few files, so nothing is rewritten but the procedure still returns successfully (no error) — by design.
14. When the same table is written concurrently by multiple jobs/commits; optimistic concurrency validation finds the base snapshot changed and the later committer conflicts. Reduce by serializing writers to one table, splitting jobs by partition, staggering maintenance and daily jobs, and retrying failures (idempotent).
15. Because file selection uses GCS object mtime, files from 30 days ago have mtimes far outside the window; raising lookback still cannot select them (it only selects more recent files). Options: write an ad-hoc PySpark script reading `gs://<bucket>/bronze/events/` fully or a chosen file list with the same dedupe+MERGE in batches; copy old files to a new prefix to get fresh mtimes and point the job there; or restore from GCS version history/backups and recompute.
16. Update `dataproc_runtime_version`, `iceberg_spark_runtime`, `iceberg_gcp_bundle` in `infra/variables.tf`, and synchronize `WORKFLOW_COMMON` (`runtime_version`) and `WORKFLOW_PROPERTIES` (`spark.jars.packages` coordinates; artifact names must match the new Spark/Scala) in `Makefile`. Then `make tf-plan`/`make tf-apply` → `make publish-batch` → run `make batch-run` and `make maintenance-run` in test/staging → inspect logs, table metadata, procedure availability → production release. Confirm the new runtime is supported and Iceberg versions are compatible first.

### 11.3 Cheat Sheet

**gcloud: Batch and Workflows**

```bash
# Submit the daily job (the underlying API equivalent of make batch-run)
gcloud dataproc batches submit pyspark gs://$BUCKET/pipelines/bronze_to_iceberg.py \
  --region=$REGION --version=2.3 --service-account=lakehouse-batch@$PROJECT_ID.iam.gserviceaccount.com \
  --properties=spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1 \
  --properties=spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --properties=spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
  --properties=spark.sql.catalog.lakehouse.type=rest \
  --properties=spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog \
  --properties=spark.sql.catalog.lakehouse.warehouse=bl://projects/$PROJECT_ID/catalogs/lakehouse \
  --properties=spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO \
  --properties=spark.sql.catalog.lakehouse.header.x-goog-user-project=$PROJECT_ID \
  -- --catalog=lakehouse --warehouse=bl://projects/$PROJECT_ID/catalogs/lakehouse \
     --project=$PROJECT_ID --bronze-path=gs://$BUCKET/bronze/events \
     --table=lakehouse.silver.events --lookback-hours=24

gcloud dataproc batches list --region=$REGION --limit=10
gcloud dataproc batches describe <BATCH_ID> --region=$REGION

gcloud workflows run lakehouse-$ENVIRONMENT-spark-batch --location=$REGION --data='<JSON>'
gcloud workflows executions list lakehouse-$ENVIRONMENT-spark-batch --location=$REGION --limit=5
gcloud workflows executions describe <EXECUTION_ID> --workflow=lakehouse-$ENVIRONMENT-spark-batch --location=$REGION
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
```

**Spark SQL (Iceberg tables, maintenance, metadata)**

```sql
-- Schema / partition info
DESCRIBE TABLE lakehouse.silver.events;
SHOW TBLPROPERTIES lakehouse.silver.events;

-- Recent snapshots and files
SELECT snapshot_id, committed_at, operation, summary
FROM lakehouse.silver.events.snapshots ORDER BY committed_at DESC LIMIT 10;

SELECT count(*) AS files, sum(record_count) AS rows,
       round(avg(file_size_in_bytes)/1024/1024, 2) AS avg_mb
FROM lakehouse.silver.events.files;

SELECT partition, record_count, file_count
FROM lakehouse.silver.events.partitions ORDER BY record_count DESC;

-- Time travel
SELECT * FROM lakehouse.silver.events VERSION AS OF <snapshot_id>;
SELECT * FROM lakehouse.silver.events TIMESTAMP AS OF '2026-12-19 00:00:00';

-- Maintenance (as called by the script)
CALL lakehouse.system.rewrite_data_files(
  table => 'silver.events', strategy => 'binpack',
  options => map('min-input-files','5','target-file-size-bytes','134217728')
);
CALL lakehouse.system.expire_snapshots(
  table => 'silver.events',
  older_than => TIMESTAMPADD(DAY, -7, current_timestamp()),
  retain_last => 5
);

-- Rollback (if supported by the catalog)
CALL lakehouse.system.rollback_to_snapshot(table => 'silver.events', snapshot_id => <snapshot_id>);

-- Dedupe verification
SELECT count(*) AS total, count(DISTINCT event_id) AS distinct_ids FROM lakehouse.silver.events;
```

**Make targets ([Makefile](../../../Makefile))**

| Target | Purpose |
| --- | --- |
| `make bootstrap` | Create BigLake catalog, generate secret versions, publish batch scripts |
| `make publish-batch` | Publish only the two PySpark scripts to `gs://<bucket>/pipelines/` |
| `make batch-run` | Manually trigger the daily load workflow (with `BATCH_WORKFLOW_DATA`) |
| `make maintenance-run` | Manually trigger the weekly maintenance workflow (with `MAINTENANCE_WORKFLOW_DATA`) |
| `make smoke` | Publish a test event to Pub/Sub |
| `make test` / `make lint` / `make cve` | Unit tests / Terraform+Helm+image checks / pip-audit |

### 11.4 Glossary

| Term | Definition |
| --- | --- |
| AQE (Adaptive Query Execution) | Spark mechanism that adjusts physical plans at runtime using statistics (coalescing partitions, handling skew, optimizing join strategy) |
| Batches API | Dataproc Serverless stateless job submission API (`projects.locations.batches`) |
| BigLake Metastore / REST Catalog | GCP-managed Iceberg REST Catalog service providing metadata and vended credentials |
| Binpack | One of Iceberg's `rewrite_data_files` strategies: pack small files by size without sorting |
| Bronze / Silver / Gold | Lakehouse layering: raw landing / cleansed & deduplicated / consumption-oriented aggregates |
| Catalyst | Spark SQL query optimizer (rule- and cost-based) |
| COW / MOR | Copy-on-Write (rewrite data files on update) / Merge-on-Read (write delete files, merge on read) |
| DCU | Dataproc Compute Unit, the Serverless compute metering unit (accumulated by seconds) |
| DAG | Directed acyclic graph; Spark's representation of computation dependencies |
| DPP | Dynamic Partition Pruning — runtime partition pruning based on the other join side's results |
| Driver / Executor | Spark control process / worker process |
| GCSFileIO | Iceberg GCP bundle's GCS FileIO implementation |
| Idempotency | Property that repeated executions have no additional effect on the final result |
| Lookback | Time window over bronze file mtimes scanned by batch runs |
| MERGE INTO | SQL statement for row-level upsert/update/delete based on a match condition |
| Operation | Google API long-running operation (LRO); Batches API returns one for polling |
| PHS | Persistent History Server — a long-running service retaining Spark UI/event logs |
| Runtime SA | Service account a Dataproc batch runs as (here `lakehouse-batch`) |
| Shuffle | Data redistribution between wide-dependency stages (disk write + network + read) |
| Snapshot | A consistent state of an Iceberg table at a point in time; commits switch snapshots atomically |
| Vended credentials | Mode where BigLake REST Catalog issues short-lived GCS credentials to clients |
| Workflow | A Cloud Workflows step orchestration (YAML); here `submit_batch.yaml` |

### 11.5 Official Links

> Note: the Apache Spark and Apache Iceberg links below were verified online during authoring (latest docs). The Google Cloud documentation site was not directly fetchable in the authoring environment, so those are canonical documentation paths that could not be individually opened for verification. The product has recently been rebranded **Managed Service for Apache Spark**; if `dataproc-serverless` paths redirect, search for the page title on the official docs site or use the equivalent page under `cloud.google.com/managed-spark/docs`.

**Apache Spark**

- Spark SQL performance tuning (AQE, joins, partitions): https://spark.apache.org/docs/latest/sql-performance-tuning.html
- Spark tuning guide (memory, serialization, GC): https://spark.apache.org/docs/latest/tuning.html
- Spark SQL reference (including MERGE INTO): https://spark.apache.org/docs/latest/sql-ref.html
- MERGE INTO syntax: https://spark.apache.org/docs/latest/sql-ref-syntax-dml-merge-into.html
- Spark configuration: https://spark.apache.org/docs/latest/configuration.html

**Google Cloud: Dataproc Serverless / Managed Service for Apache Spark**

- Overview: https://cloud.google.com/dataproc-serverless/docs/overview
- Submit a Spark batch job (Batches): https://cloud.google.com/dataproc-serverless/docs/guides/spark-batch
- Runtime version list: https://cloud.google.com/dataproc-serverless/docs/guides/runtime-version-list
- Batch properties (Spark properties): https://cloud.google.com/dataproc-serverless/docs/guides/batch-properties
- Service accounts and IAM: https://cloud.google.com/dataproc-serverless/docs/concepts/iam
- Pricing: https://cloud.google.com/dataproc-serverless/pricing
- Batches REST API reference: https://cloud.google.com/dataproc/docs/reference/rest/v1/projects.locations.batches
- New brand docs entry (Managed Service for Apache Spark): https://cloud.google.com/managed-spark/docs/overview

**Apache Iceberg**

- Spark procedures (`rewrite_data_files`, `expire_snapshots`, etc.): https://iceberg.apache.org/docs/latest/spark-procedures/
- Spark writes (Write / MERGE / modes): https://iceberg.apache.org/docs/latest/spark-writes/
- Spark configuration (catalog / io-impl): https://iceberg.apache.org/docs/latest/spark-configuration/
- Table maintenance overview: https://iceberg.apache.org/docs/latest/maintenance/

**Google Cloud: BigLake / Lakehouse Iceberg**

- Configure the Iceberg REST Catalog endpoint (Spark config example): https://cloud.google.com/lakehouse/docs/set-up-lakehouse-iceberg-rest-catalog

**Google Cloud: Cloud Workflows and Cloud Scheduler**

- Cloud Workflows docs: https://cloud.google.com/workflows/docs
- Workflows standard library (`sys.sleep`, etc.): https://cloud.google.com/workflows/docs/reference/stdlib/overview
- `sys.sleep`: https://cloud.google.com/workflows/docs/reference/stdlib/sys/sleep
- Workflows Dataproc connector: https://cloud.google.com/workflows/docs/reference/googleapis/dataproc/v1/overview
- Cloud Scheduler docs: https://cloud.google.com/scheduler/docs
- Scheduler HTTP target authentication (OAuth): https://cloud.google.com/scheduler/docs/http-target-auth

**Repository documentation**

- [README](../../../README.md) (architecture, data contract, quick start, known limitations)
- [Production operations manual](../../../docs/operations.md) (inspection, alerting, backup/restore, failure playbooks, cost)
- [Security and CVE governance](../../../docs/security.md) (IAM matrix, dependency governance, go-live checklist)

---

> **Closing note**: The value of the batch layer is not "running a Spark job once" but building a **repeatable, observable, recoverable** data convergence mechanism: anchor on bronze as the source of truth, absorb uncertain arrival timing with lookback + idempotent MERGE, reduce operations cost with managed Serverless and Workflows, and keep tables healthy long-term with Iceberg snapshots and maintenance. After reading this lesson, complete the 7 labs in §10 yourself and try adding the §3.8 quality gate and the §7 metadata inspection script to your own branch as the next step in your evolution.

