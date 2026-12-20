# Apache Iceberg in Practice: From Zero to Production Expert (GCP Lakehouse)

> Course code repository: [data-lake-house](../../../README.md)
> Technical baseline: Apache Iceberg 1.10.1 · Spark 4.0 · Dataproc Serverless runtime 2.3 · Lakehouse Runtime Catalog (formerly BigLake Metastore) Iceberg REST Catalog · Google Cloud Storage
> Document language: English | Chinese version: [zh.md](zh.md)

This course is a **single progressive, lab-driven** Apache Iceberg training curriculum. Every example, command, configuration, and code walkthrough is taken directly from this repository, `data-lake-house`. The course starts with "why a table format is needed", then goes progressively deeper into the metadata hierarchy, the table format specification, Spark read/write engineering, GCP deployment architecture, performance tuning, production operations, and security and governance. It finishes with expert topics such as the REST Catalog protocol and commit conflict retries, and Chapter 10 provides 8 hands-on labs that you can run directly.

---

## About This Course

### Intended Audience and Prerequisites

| Item | Description |
| --- | --- |
| Intended audience | Data platform / data engineering / big data development / SRE engineers who want to master Iceberg systematically and deploy it on a GCP Lakehouse |
| Prerequisites | Basic SQL, the ability to read Python and PySpark, and familiarity with basic GCS and IAM concepts; prior exposure to Iceberg is not required |
| Lab environment | A development environment already deployed following [README.md](../../../README.md): GCP project Owner (or equivalent permissions), a logged-in `gcloud`, and working `make` targets |
| Lab cost | The labs trigger Dataproc Serverless and Dataflow billing; after finishing, stop or destroy resources as described in the "Lab Cleanup" subsection of Chapter 10 |
| Suggested study time | About 4 hours for L1-L2, 6 hours for L3, 4 hours for L4, and about 3 hours for the Chapter 10 labs (which can be split by chapter) |

### Level Legend and Learning Path

| Level | Meaning | Chapters |
| --- | --- | --- |
| L1 Beginner | Build intuition: what the problem is, what Iceberg solves, and which core concepts exist | Chapters 1-2 |
| L2 Intermediate | Understand the table format specification and Spark read/write semantics; write and read read/write code independently | Chapters 3-4 |
| L3 Production | Deploy, tune, operate, backfill, and troubleshoot on GCP | Chapters 5-7 |
| L4 Expert | Master protocol details, concurrency mechanisms, security governance, and multi-engine trade-offs | Chapters 8-9 |

```mermaid
flowchart LR
    L1["L1 Beginner<br/>Chapters 1-2"] --> L2["L2 Intermediate<br/>Chapters 3-4"]
    L2 --> L3["L3 Production<br/>Chapters 5-7"]
    L3 --> L4["L4 Expert<br/>Chapters 8-9"]
    L4 --> LAB["Chapter 10<br/>8 Hands-on Labs"]
    LAB --> L4
```

### Course Map

| Chapter | Topic | Level | Key Deliverables | Related Repository Files |
| --- | --- | --- | --- | --- |
| Chapter 1 | Why a table format: the plight of object storage + Parquet | L1 | Problem list, the three data paths in this repository | [README.md](../../../README.md), [ingest.py](../../../pipelines/streaming/ingest.py) |
| Chapter 2 | Core concepts and the metadata hierarchy | L1-L2 | Metadata ER diagram, read/write sequence diagrams | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) |
| Chapter 3 | Table format deep dive: v1/v2/v3, delete files, hidden partitioning | L2 | Format comparison, pruning pipeline | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) DDL |
| Chapter 4 | Query and write engineering | L2-L3 | Idempotent MERGE design, line-by-line code walkthrough | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py), [iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| Chapter 5 | GCP deployment architecture | L3 | Architecture diagram, authentication sequence, cost model | [orchestration.tf](../../../infra/orchestration.tf), [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml), [iam.tf](../../../infra/iam.tf) |
| Chapter 6 | Performance tuning | L3 | Table health check SQL, compaction parameters | [iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| Chapter 7 | Production operations | L3-L4 | Runbook, backfill, and disaster recovery | [operations.md](../../../docs/operations.md) |
| Chapter 8 | Security and governance | L4 | Least-privilege matrix, PII deletion pattern | [security.md](../../../docs/security.md), [iam.tf](../../../infra/iam.tf) |
| Chapter 9 | Expert topics | L4 | REST protocol, conflict retries, multi-engine integration | [orchestration.tf](../../../infra/orchestration.tf) |
| Chapter 10 | Hands-on labs (8) | All levels | Reproducible lab steps and expected output | All key files |

### Lab Environment Variable Conventions

All commands in the rest of this document assume the following environment variables have been exported (consistent with the repository README):

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
export CATALOG_ID=lakehouse
```

---

## Chapter 1 Why a Table Format: From Object Storage to Lakehouse

> Level: L1 Beginner | Lab: observe the difference between bronze Parquet and Iceberg silver (see Chapter 10, Lab 2)

### 1.1 From Data Warehouse to Lakehouse

The storage forms of data platforms have roughly gone through three stages:

| Stage | Representative form | Storage | Compute | Transactions / semantics | Main pain points |
| --- | --- | --- | --- | --- | --- |
| Data warehouse | Traditional MPP / integrated data warehouse appliance | Proprietary format | Coupled with storage | Strong ACID | High cost, closed format, limited scale-out |
| Data lake | HDFS / object storage + Parquet/ORC | Open file format | Storage-compute separation | No table-level transactions | Concurrent write conflicts, difficult evolution, easily turns into a "data swamp" |
| Lakehouse | Object storage + **open table format** (Iceberg/Hudi/Delta) + multiple engines | Open file format | Storage-compute separation, multiple engines | Table-level ACID, snapshot isolation | Must maintain metadata and file layout |

The core idea of the Lakehouse is: **data is still stored as open columnar files such as Parquet on cheap object storage, but a layer of "table format" metadata is added on top of the files**, turning the fact of "which files belong to which version of the table" from a "directory convention" into "metadata that can be committed transactionally".

Apache Iceberg is one of the open standards for this table format layer. Its official documentation positions it as:

- An open table format for huge analytic datasets;
- Supports reads and writes from multiple engines such as Spark, Trino, PrestoDB, Flink, Hive, and Impala;
- Designed for "eventually consistent object storage", solving correctness problems on object storage.

### 1.2 Six Hard Problems with Object Storage + Parquet

Object storage (such as GCS) is not a file system: objects **can only be written or replaced as a whole**, and bytes cannot be appended or modified in place; `LIST` operations are slow and not snapshot-consistent; multiple writers writing to the same prefix concurrently have no lock and no notion of "commit". In the early days of data lakes, placing Parquet directly into object storage as `dt=2026-12-20/part-xxx.parquet` immediately runs into the following problems:

| # | Problem | Concrete manifestation on GCS + Parquet | Contrast in this repository |
| --- | --- | --- | --- |
| 1 | **No ACID / partial visibility** | A job fails halfway and already-written `part-*` files stay in the directory, so readers see a half-finished result; there is no rollback | The bronze zone only holds append-only raw data and does not directly provide final semantics to BI |
| 2 | **No versions / no time travel** | Once a file is overwritten the old content is lost, so you cannot answer "what was in the table yesterday at 12:00"; accidental deletion is hard to recover from | Iceberg silver uses snapshots to support `VERSION AS OF` and rollback |
| 3 | **No coordination for concurrent writes** | Two jobs writing the same partition overwrite each other, or the "last writer" is decided randomly by object overwrite | Streaming writes to bronze and batch only writes to Iceberg, avoiding double writes to the same table |
| 4 | **Difficult Schema evolution** | Adding a column requires rewriting historical files in full to stay consistent; renames/drops misalign old data | Iceberg metadata-level Schema evolution without rewriting data files |
| 5 | **Difficult partition evolution** | Changing from daily to hourly partitioning requires moving and rewriting historical data; queries must also know how partition directories are laid out | Iceberg hidden partitioning + multiple `spec_id` values coexisting |
| 6 | **Planning and small-file bottlenecks** | With many partitions, `LIST` over tens of thousands of objects is extremely slow; many small files force every query to open each one | Weekly `rewrite_data_files` merges small files |

```mermaid
mindmap
  root((Parquet on GCS))
    No transactions
      Failed jobs leave half-written files
      Readers see partial data
    No time travel
      Old data lost after overwrite
      Accidental deletion hard to undo
    Concurrent writes
      Multiple jobs overwrite each other
      No commit conflict detection
    Hard evolution
      Schema changes require rewriting history
      Partition changes require moving data
    Query planning bottleneck
      Many partitions slow down LIST
      Small files drag down scans
```

**Conclusion**: object storage is excellent for storing "cheap immutable large objects", but it lacks the abstraction of a "table". We need a metadata layer that records "the complete set of files of the table at a point in time" and can update that set atomically — this is the table format (Table Format).

### 1.3 Iceberg's Positioning and Core Promises

Iceberg replaces neither Parquet nor compute engines. It defines a **table metadata specification** that answers four questions:

1. **Which files currently make up this table?** — `metadata.json` -> manifest list -> manifest -> data/delete files.
2. **What are the table structure (Schema) and partition layout?** — numbered schema, partition spec, and sort order that evolve with the metadata.
3. **What is each historical version of the table?** — snapshots form a tree that supports time travel and rollback.
4. **How do multiple writers commit concurrently and correctly?** — optimistic concurrency + atomic replacement of the metadata pointer + conflict retries.

| Original problem | Iceberg's corresponding mechanism | Detailed chapters |
| --- | --- | --- |
| No ACID | A commit generates a new `metadata.json` and atomically replaces the catalog pointer; readers always see a complete snapshot | Chapters 2, 3 |
| No concurrency control | Optimistic concurrency: write files first, then commit metadata; the catalog (Catalog) checks for conflicts and retries | Chapters 3, 9 |
| Schema evolution | Columns are identified by field id; adding, dropping, or changing columns only modifies metadata | Chapters 2, 3, 4 |
| Partition evolution | Partitions are described by a `partition spec` (with a `spec_id`); old files keep being read with the old spec | Chapters 2, 3 |
| No time travel | Snapshot retention + `VERSION AS OF` / `TIMESTAMP AS OF` + rollback stored procedures | Chapters 4, 7 |
| Slow query planning | Three-level pruning: manifest list partition summaries, manifest partition statistics, and file column-level min/max | Chapters 3, 6, 9 |
| Many small files | `rewrite_data_files` compaction, `expire_snapshots` cleanup | Chapters 4, 6 |
| Row-level updates/deletes | v2 delete files (position/equality delete), or Copy-on-Write rewrites | Chapter 3 |

### 1.4 Where Iceberg Fits in This Repository

This repository is a hybrid Lakehouse with "low cost, real-time queryability". Iceberg carries the **silver layer (the cleaned detail layer)** and is one of the trustworthy sources of truth for the data (the other source of truth is the bronze raw Parquet on GCS; ClickHouse is a rebuildable derived serving layer). The architecture has three paths:

- **Hot path (seconds)**: Pub/Sub -> Dataflow (`pipelines/streaming/ingest.py`) -> writes both to GCS bronze (60-second windows, Zstd Parquet) and to ClickHouse (4-second window batched inserts).
- **Batch path (daily, 02:15 UTC)**: Cloud Scheduler -> Cloud Workflows -> Dataproc Serverless runs `pipelines/batch/bronze_to_iceberg.py`, reads bronze Parquet modified within the last `--lookback-hours` (default 24) hours, deduplicates by `event_id` within the batch, and `MERGE INTO`s the Iceberg table `lakehouse.silver.events`.
- **Maintenance path (Sundays, 03:00 UTC)**: the same workflow runs `pipelines/batch/iceberg_maintenance.py`, executing `rewrite_data_files` (merge small files) and `expire_snapshots` (expire old snapshots).

```mermaid
flowchart LR
    subgraph HOT["Hot path: seconds"]
        PS["Pub/Sub events-raw"] --> DF["Dataflow ingest.py"]
        DF -->|"60s windows, Zstd Parquet"| BRONZE[("gs://bucket/bronze/events/")]
        DF -->|"4s windows, batched inserts"| CH[("ClickHouse lakehouse.events")]
    end
    subgraph BATCH["Batch path: daily 02:15 UTC"]
        SCH1["Cloud Scheduler"] --> WF1["Cloud Workflows"]
        WF1 --> J1["Dataproc Serverless<br/>bronze_to_iceberg.py"]
        J1 -->|"MERGE INTO"| SILVER[("Iceberg table<br/>lakehouse.silver.events")]
    end
    BRONZE -->|"24h lookback by file modification time"| J1
    subgraph MAINT["Maintenance path: Sundays 03:00 UTC"]
        SCH2["Cloud Scheduler"] --> WF2["Cloud Workflows"]
        WF2 --> J2["Dataproc Serverless<br/>iceberg_maintenance.py"]
        J2 -->|"rewrite_data_files / expire_snapshots"| SILVER
    end
    SILVER --- CAT["Lakehouse REST Catalog"]
    SILVER --- WH[("gs://bucket/lakehouse/")]
```

**Design points (remember these; they recur throughout the course)**:

1. The streaming pipeline **does not write Iceberg directly**; it writes immutable bronze Parquet, and batch processing merges it into Iceberg with idempotent `MERGE`. This decouples "second-level writes" from "Iceberg commit conflicts" and gives replay/recompute a raw-data safety net.
2. The table `lakehouse.silver.events` uses `format-version=2`, is partitioned by `days(ts)`, and stores Zstd Parquet.
3. Batch processing always looks back 24 hours; **the overlapping window is intentional**: in-batch deduplication + cross-batch idempotent `MERGE INTO` + `source.ts >= target.ts` to prevent rollback keep both reruns and late data safe.

### 1.5 Chapter Lab (Brief Version; See Lab 2 for the Full Version)

Goal: see with your own eyes that bronze is "Parquet files in a directory" while silver is "a table with versions, a Schema, and SQL queryability".

```bash
# 1) Publish a test event (the Dataflow job must already be running via make stream-deploy)
make smoke

# 2) Wait at least 60 seconds for the window to flush a bronze file, then inspect the bronze directory
gcloud storage ls "gs://${BUCKET}/bronze/events/" | head

# 3) Trigger one bronze -> silver batch run
make batch-run

# 4) Check workflow executions and Dataproc batch status
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=3
gcloud dataproc batches list --region="$REGION" --limit=5
```

**Expected observations**:

- `.parquet` files appear under `gs://<bucket>/bronze/events/`; the files are "immutable raw facts" with no table structure registered anywhere;
- The Dataproc driver log triggered by `make batch-run` prints `[bronze-to-iceberg] lookback files: N` and `[bronze-to-iceberg] merged into lakehouse.silver.events, total rows: M`;
- In Iceberg, every write to this table produces a new snapshot, so you can see the version history (Chapter 10, Lab 3 provides a script to query it).

### Chapter Summary and Self-Test Questions

**Summary**: object storage + Parquet lacks table-level transactions, evolution, and planning capabilities; Iceberg fills these gaps with a "metadata-driven" open table format. This repository implements the Lakehouse with a combination of bronze (streaming appends) + Iceberg silver (idempotent batch MERGE) + weekly maintenance (merging small files, expiring snapshots).

1. Why is a directory of Parquet files on GCS "not a table"? List at least three reasons.
2. Why does this repository have Dataflow write bronze Parquet instead of streaming directly into Iceberg?
3. Which problems from Section 1.2 are solved by `days(ts)` partitioning and by "hidden partitioning" respectively?
4. What are the benefits and risks of changing the batch lookback from 24 hours to 1 hour?

---

## Chapter 2 Core Concepts and the Metadata Hierarchy

> Level: L1-L2 | Lab: inspect Iceberg with PySpark metadata tables (see Chapter 10, Lab 3)

### 2.1 A Glossary Map

| Term | Meaning | Instance in this repository |
| --- | --- | --- |
| **Catalog** | The mapping service from table names to "the current metadata location"; manages namespaces, table creation, commit coordination, and permissions | `lakehouse` (REST Catalog, BigLake/Lakehouse API) |
| **Namespace** | A grouping of tables (similar to a database/schema) | `silver` (created by the script via `CREATE NAMESPACE IF NOT EXISTS lakehouse.silver`) |
| **Table** | Fully qualified name `catalog.namespace.table` | `lakehouse.silver.events` |
| **metadata.json** | The table metadata file: schema, partition spec, sort order, snapshot list, current snapshot pointer, etc. | `gs://<bucket>/lakehouse/.../metadata/0000x-<uuid>.metadata.json` |
| **Snapshot** | The complete state of the table at a commit instant, including snapshot-id, parent, sequence-number, manifest-list path, summary | One is created by each `MERGE INTO` / `rewrite_data_files` |
| **Manifest list** | An Avro file listing all manifest files referenced by the snapshot and their partition summaries | `snap-<snapshot-id>-1-<uuid>.avro` |
| **Manifest file** | An Avro file recording, entry by entry, the path, partition, size, column statistics, and status of data files/delete files | Of the form `<uuid>-m0.avro` |
| **Data file** | The columnar file that actually stores data | Parquet (Zstd compressed) |
| **Delete file** | A file recording "which rows are deleted" (v2 position delete / equality delete; v3 deletion vector) | Produced only in Merge-on-Read write mode; this table defaults to Copy-on-Write |
| **Sequence number** | Since v2, each successful commit is assigned an increasing number used to decide which data files a delete file applies to | Present on snapshots and manifest entries |
| **Schema** | A collection of column names, types, field ids, and required flags; multiple versions can coexist | The script's table definition declares 5 `STRING`/`TIMESTAMP` columns, all `NOT NULL` |
| **Partition spec** | Partition field = source column + transform (e.g., `days(ts)`), carrying a `spec_id` | `PARTITIONED BY (days(ts))` |
| **Sort order** | The sort convention within files/partitions, used to improve min/max pruning | Not explicitly set in this repository; unordered by default |

> Path note: when the catalog is created, its default location is set with `--default-location gs://<bucket>/lakehouse`. The concrete table directory names and file names are generated by the catalog and the Iceberg client. The path forms in the table above are Iceberg's general naming conventions; in practice, use the locations reported by the `metadata_log_entries` metadata table.

### 2.2 The Metadata Hierarchy at a Glance

Iceberg metadata is a **hierarchical index** structure: the top-level `metadata.json` is small, each lower level expands on demand, and reads try to open only the layers they need.

```mermaid
erDiagram
    METADATA_JSON ||--o{ SNAPSHOT : "snapshots"
    METADATA_JSON ||--o{ SCHEMA : "schemas"
    METADATA_JSON ||--o{ PARTITION_SPEC : "partition-specs"
    METADATA_JSON ||--o{ SORT_ORDER : "sort-orders"
    SNAPSHOT ||--|| MANIFEST_LIST : "manifest-list"
    MANIFEST_LIST ||--o{ MANIFEST_FILE : "manifest files"
    MANIFEST_FILE ||--o{ DATA_FILE : "content=0 entries"
    MANIFEST_FILE ||--o{ DELETE_FILE : "content=1 entries"

    METADATA_JSON {
        int format_version "2 in this repository"
        string table_uuid
        string location "table root directory"
        int current_schema_id
        int default_spec_id
        long last_sequence_number
        long current_snapshot_id
    }
    SNAPSHOT {
        long snapshot_id
        long parent_snapshot_id
        int sequence_number
        string manifest_list
        string operation "append / overwrite / delete"
    }
    MANIFEST_FILE {
        int content "0=data 1=deletes"
        string path
        int partition_spec_id
        long sequence_number
        long min_sequence_number
    }
    DATA_FILE {
        int content "0=data 1=pos-delete 2=eq-delete"
        string file_path
        string file_format "PARQUET"
        long record_count
        long file_size_in_bytes
        map lower_bounds
        map upper_bounds
        long[] split_offsets
    }
```

The pointer chain involved in a single read can be summarized as:

```mermaid
flowchart TD
    M["metadata.json<br/>current snapshot pointer + historical snapshot list"] --> S["Snapshot<br/>snapshot-id / sequence-number"]
    S --> ML["Manifest list<br/>partition summary per manifest"]
    ML -->|"prune by partition summary first"| MF1["Manifest A<br/>contains data file metadata"]
    ML --> MF2["Manifest B<br/>contains data/delete file metadata"]
    MF1 --> D1["Data files<br/>Parquet objects"]
    MF2 --> D2["Data files + Delete files"]
```

### 2.3 Read Flow: From SQL to File Scans

```mermaid
sequenceDiagram
    autonumber
    participant U as Spark driver and planner
    participant C as REST Catalog
    participant G as GCS metadata objects
    participant E as Spark Executors
    U->>C: GET /v1/config and loadTable(silver.events)
    C-->>U: metadata.json location, table metadata, table config
    U->>G: read metadata.json
    U->>G: read the manifest list of the current snapshot
    U->>G: read only manifest files whose partition summaries match
    U->>E: dispatch FileScanTask (matching data files and delete files)
    E->>G: read Parquet data files in parallel
    E-->>U: return result rows isolated by snapshot
```

Key points:

- **Planning happens on the driver/planner** and reads only metadata (Avro/JSON), never decompressing data files;
- If a query needs only a few partitions, the planning phase prunes the vast majority of manifests and data files (see Section 3.7 for details);
- Reads use the snapshot determined when planning started, so even if a new `MERGE` commits in the meantime, this query's results remain consistent (snapshot isolation).

### 2.4 Write Flow: Write Files First, Then Commit Metadata

```mermaid
sequenceDiagram
    autonumber
    participant S as Spark write job
    participant G as GCS data objects
    participant C as REST Catalog
    S->>G: write new Parquet data files (referenced by no snapshot yet)
    S->>C: POST tables/silver/events (requirements + updates)
    C->>C: verify that requirements still match the current metadata
    alt requirements hold
        C->>G: write the new metadata.json and manifest files
        C-->>S: 200 with the new table metadata
    else requirements fail
        C-->>S: 409 Conflict
        S->>C: reload the table and replay changes on the latest metadata
    end
```

Note that "newly written data files are invisible to readers before commit": only after the catalog accepts the new metadata does the new snapshot become the current snapshot. Orphan files left behind by failed jobs do not corrupt the table, but they consume storage and need cleanup with tools such as `remove_orphan_files` (see Chapters 6 and 9).

### 2.5 Snapshot, Sequence Number, and Snapshot Isolation

- **Snapshot**: every commit (`MERGE INTO`, `INSERT`, `rewrite_data_files`; `expire_snapshots` itself does not create a data snapshot but modifies metadata) creates a snapshot containing `snapshot-id`, `parent-snapshot-id`, `sequence-number` (v2), `manifest-list`, `summary`, and so on.
- **Sequence number**: since v2, each successful commit receives a strictly increasing sequence number; manifests, data files, and delete files inherit the sequence number of the snapshot they belong to. It decides "which data files a delete file applies to" (see Sections 3.2 and 9.3). On commit retries the sequence number is reassigned.
- **Snapshot isolation**: readers always plan and read against one snapshot and never see uncommitted or partially committed data; concurrent writers coordinate through optimistic concurrency (Section 3.6).
- **History and rollback**: snapshots form a chain through `parent-snapshot-id`; `expire_snapshots` deletes old snapshots and their exclusive files that are no longer needed by any reference (current snapshot, branches, tags).

```mermaid
stateDiagram-v2
    [*] --> S1 : first MERGE creates the table
    S1 --> S2 : next-day MERGE
    S2 --> S3 : rewrite_data_files compaction
    S3 --> S4 : another MERGE
    S4 --> S3 : rollback_to_snapshot back to S3
    S1 --> [*] : expire_snapshots removes unreachable snapshots
```

### 2.6 Evolving the Schema and Partition Spec

| Evolution operation | Example | Metadata-only? | Notes |
| --- | --- | --- | --- |
| Add column | `ADD COLUMN device STRING` | Yes | Old files lack the column; it is resolved to `NULL` by field id when read |
| Drop column | `DROP COLUMN source` | Yes | The column is removed from the schema; the physical column remains in historical files, just no longer mapped |
| Rename | `RENAME COLUMN source TO src` | Yes | Columns are tracked by field id, not by name, so historical data is never misaligned |
| Widen type | `INT` -> `BIGINT`, `FLOAT` -> `DOUBLE`, increased `decimal` precision | Yes | Iceberg only allows safe type promotion |
| Add partition field | A new spec adds or changes to `hours(ts)` | Yes | New writes use the new spec; old files keep their old `spec_id` and are interpreted with it on read |
| Drop/replace partition field | Change `days(ts)` to `days(ts), bucket(16, event_id)` | Yes | Creates a new spec_id without rewriting historical files |

**Why does metadata-level evolution work?** Because Iceberg identifies columns by **field id** rather than by column name or position, and each manifest and data file metadata records the schema id and field statistics. A newly added column has no historical statistics, so it naturally reads as `NULL` from old files.

When old and new partition specs coexist, the query planner projects the filter condition into partition predicates separately for each `spec_id`:

```mermaid
flowchart TD
    Q["SELECT ... WHERE ts >= '2026-12-01 00:00:00'"] --> P["Planner groups by spec_id and projects partition predicates"]
    P --> S0["spec 0: days(ts)"]
    P --> S1["spec 1: hours(ts)"]
    S0 --> F0["Keep only manifests whose day partitions intersect the condition"]
    S1 --> F1["Keep only manifests whose hour partitions intersect the condition"]
    F0 --> R["Merge all FileScanTasks"]
    F1 --> R
```

### 2.7 Chapter Lab (Brief Version; See Lab 3 for the Full Version)

Goal: observe all the concepts of Chapter 2 using only Spark SQL **metadata tables**, without writing any Java or low-level API code. Metadata tables are accessed by appending a suffix to the table name, for example `lakehouse.silver.events.snapshots`, `.files`, `.manifests`, `.entries`, `.partitions`, `.history`, `.metadata_log_entries`.

```bash
# Submit directly with the Lab 3 helper script from Chapter 10 (see Lab 3 for the script and full arguments)
gcloud dataproc batches submit pyspark "gs://${BUCKET}/temp/lab/run_sql.py" \
  --region="$REGION" --version=2.3 \
  --service-account="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com" \
  --properties="spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1,spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog,spark.sql.catalog.lakehouse.type=rest,spark.sql.catalog.lakehouse.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog,spark.sql.catalog.lakehouse.warehouse=bl://projects/${PROJECT_ID}/catalogs/lakehouse,spark.sql.catalog.lakehouse.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO,spark.sql.catalog.lakehouse.header.x-goog-user-project=${PROJECT_ID},spark.sql.defaultCatalog=lakehouse" \
  -- \
  --catalog="$CATALOG_ID" \
  --warehouse="bl://projects/${PROJECT_ID}/catalogs/${CATALOG_ID}" \
  --project="$PROJECT_ID" \
  --sql="SELECT snapshot_id, parent_id, operation, committed_at FROM lakehouse.silver.events.snapshots ORDER BY committed_at"
```

**Expected observations**: each `MERGE` in the output corresponds to one snapshot with `operation` = `overwrite` (Iceberg classifies MERGE as an overwrite operation), and `parent_id` forms a chain; in `.files` you can see `content=0` data files with partition values and `record_count`; in `.metadata_log_entries` you can see the `metadata.json` file corresponding to each commit.

### Chapter Summary and Self-Test Questions

**Summary**: the Catalog manages the "table name -> current metadata" mapping; `metadata.json` indexes snapshots, manifest lists, manifests, and data/delete files beneath it. Reads prune metadata first and then scan data; writes write data files first and then commit metadata; snapshots provide isolation and time travel, and field ids and spec_ids enable metadata-level evolution.

1. Which files does a complete snapshot read chain open in order? At which layer can partition pruning happen?
2. Why is `metadata.json` not one big file but split into a manifest list and manifests?
3. After adding a nullable column to a table, why is there no need to rewrite historical Parquet files? What if the new column is `NOT NULL`?
4. When a table has both `spec 0: days(ts)` and `spec 1: hours(ts)`, how does the planner handle a query with `ts >= '2026-12-01'`?

---

## Chapter 3 Iceberg Table Format Deep Dive

> Level: L2 Intermediate | Lab: inspect file statistics and delete files (see Chapter 10, Lab 3 / Lab 6)

### 3.1 Format Versions: v1 / v2 / v3 (and the v4 Direction)

| Version | Key capabilities | Row-level deletes | Notes |
| --- | --- | --- | --- |
| **v1** | Basic analytic table capabilities: snapshots, Schema evolution, partition evolution, hidden partitioning | Not supported | Append-only and whole-partition overwrite |
| **v2** | Row-level deletes (position delete / equality delete files), sequence numbers, delete files included in manifests | Yes | **In this repository `format-version = '2'`**, and it is also the mainstream version supported by most current engines (including BigQuery Iceberg external tables) |
| **v3** | New types: nanosecond timestamps (with and without time zone), `unknown`, `variant`, `geometry`, `geography`; column default values; multi-argument partition/sort transforms; row lineage; binary deletion vectors; table encryption keys | Yes (deletion vectors are more compact) | The specification is published; engine and catalog support must be verified item by item before enabling |
| **v4** (spec draft direction) | Metadata supports relative paths; equality deletes are no longer allowed on write | Yes | For awareness of technical trends only; not for production |

Practical recommendations:

- This repository pins `format-version=2`. **The format version can only be upgraded, never downgraded.** Before upgrading, confirm that the Spark runtime, the catalog (BigLake/Lakehouse REST Catalog), and all reading engines support the target version.
- The table format version and the engine version are two different things: upgrading the Iceberg jar does not automatically upgrade the table's `format-version`; an explicit operation such as `ALTER TABLE ... SET TBLPROPERTIES ('format-version'='3')` is required.

### 3.2 Position Delete and Equality Delete

v2 expresses row-level deletes through delete files:

| Dimension | Position delete | Equality delete |
| --- | --- | --- |
| Record content | Data file path + row position within the file (pos) | A set of values of equality columns (e.g., `event_id = 'e-1'`) |
| Writer | Merge-on-Read updates/deletes in Spark/Trino/Presto/Flink usually generate position deletes | Streaming upsert engines (such as Flink) often generate equality deletes |
| Read cost | Low: skip rows directly by position | High: the equality columns must be read in and matched |
| Storage cost | Proportional to the number of deleted rows | Proportional to the number of deleted keys |
| Applicability rule | Applies when the delete file's sequence number is **greater than or equal to** the data file's sequence number (it can delete rows written in the same commit) | Applies when the delete file's sequence number is **strictly greater than** the data file's sequence number (so it never wrongly deletes rows newly inserted in the same commit) |
| Repository status | This table defaults to Copy-on-Write; `MERGE` rewrites data files directly and produces no delete files | Not used |

Delete files are also tracked by partition and carry their own column statistics, from which the planner can skip irrelevant data files.

```mermaid
flowchart TD
    A["Read data file data.parquet (data sequence number = 5)"] --> B{"Is there a delete file covering it in the same partition of the current snapshot?"}
    B -->|"No"| C["Emit all rows directly"]
    B -->|"Yes: position delete (seq = 7)"| D["Delete rows in data.parquet whose positions match"]
    B -->|"Yes: equality delete (seq = 7)"| E["Match equality column values and delete matching rows"]
    D --> F["Emit the remaining rows"]
    E --> F
```

### 3.3 Copy-on-Write and Merge-on-Read

| Dimension | Copy-on-Write (COW) | Merge-on-Read (MOR) |
| --- | --- | --- |
| Write amplification | High: rewrites affected data files | Low: only appends delete files (or small data files) |
| Read amplification | Low: what you read is the latest data | High: data files and delete files are merged at read time |
| Suitable scenarios | Batch updates, read-heavy/write-light workloads, relatively large update batches | High-frequency small-batch updates/deletes, streaming upserts |
| Maintenance needs | Relatively low | Periodic compaction is mandatory to merge delete files and rewrite data files |
| Spark configuration | `write.delete.mode` / `write.update.mode` / `write.merge.mode` default to `copy-on-write` | Explicitly set to `merge-on-read` |

```mermaid
flowchart LR
    subgraph COW["Copy-on-Write"]
        C1["UPDATE / DELETE / MERGE"] --> C2["Rewrite affected data files"] --> C3["New snapshot references new files; old files retire"]
    end
    subgraph MOR["Merge-on-Read"]
        M1["UPDATE / DELETE / MERGE"] --> M2["Append delete files (or small data files)"]
        M2 --> M3["Merge delete files at read time"]
        M3 --> M4["Periodic rewrite_data_files materializes deletes"]
    end
```

**Choice in this repository**: `silver.events` keeps the default COW. The daily batch performs bulk `MERGE` over a 24-hour window, so readers (BI/downstream) only face clean data files and never have to merge delete files at query time. If the update frequency is later raised to the minute level, evaluate MOR + more frequent compaction instead of unboundedly increasing the batch frequency.

### 3.4 Hidden Partitioning and Partition Transforms

Traditional Hive partitioning exposes partition columns directly as directories; queries must write `WHERE dt = '2026-12-20'` to prune. If users write `WHERE ts >= ...`, the engine cannot prune, resulting in a full-table scan, and results can even be wrong when partition values are inconsistent with the data.

Iceberg's **Hidden Partitioning** defines a partition as "source column + transform". Partition values are computed automatically by the writing engine, and users only write filter conditions on source columns:

| Transform | Input type | Output | Example |
| --- | --- | --- | --- |
| `identity` | Any | Original value | `event_type` |
| `bucket[N]` | int/long/date/time/timestamp/string/... | Hash bucket in 0..N-1 | `bucket(16, event_id)` |
| `truncate[W]` | int/long/string/decimal | Truncated to width W | `truncate(8, event_id)` |
| `year` / `month` / `day` | date/timestamp | Year / month / day number | `day(ts)` |
| `hour` | timestamp | Hour number | `hour(ts)` |
| `void` | Any | Always `null` (used to retire fields) | Used when removing a partition field from an old spec |

In the repository's `PARTITIONED BY (days(ts))`, `ts` is a `TIMESTAMP` column and `days` is Iceberg's day-level transform that produces "days since the Unix epoch". Therefore:

- A query written as `WHERE ts >= current_timestamp() - INTERVAL 1 DAY` is automatically projected into a partition filter without knowing the partition column;
- For `timestamptz`, the day/hour transforms split at UTC boundaries; running batch jobs in a UTC environment keeps them consistent with the repository's `Etc/UTC` schedule and data contract. It is recommended to explicitly pin `spark.sql.session.timeZone=UTC` in the submission properties so the behavior does not depend on the runtime environment's default time zone.

### 3.5 Sort Order

Sort order describes how data is sorted when written into files; the metadata maintains multiple sort order versions and a default sort order id. Its purposes:

- Make min/max statistics within a file more compact, improving intra-file data skipping (together with Parquet row group statistics);
- Let `rewrite_data_files(strategy='sort')` produce large files sorted by the specified columns;
- The repository's table creation DDL sets no sort order, so the table is unordered by default. If equality/range filters on `event_type` or `ts` are frequent, you can try the `sort` strategy in a maintenance task and compare the amount of data read.

### 3.6 Snapshot Isolation, Optimistic Concurrency, and Conflict Detection

Iceberg uses **Optimistic Concurrency**:

1. Writers first write data files independently (without modifying any shared metadata);
2. On commit, they send the catalog "which base snapshot/metadata this is based on + the metadata changes (updates) to apply + the validation conditions (requirements)";
3. The catalog validates the requirements (for example, "the current snapshot is still the one I based on", "the current schema id is unchanged"):
   - All hold: apply the updates, write a new `metadata.json`, and the commit succeeds;
   - Any fails: reject the commit (the client treats this as a conflict); the writer refreshes the metadata, replays the changes, and retries (the number of retries is controlled by parameters such as `commit.retry.num-retries`, default 4).

Typical conflict rules:

| Concurrent combination | Result |
| --- | --- |
| Two jobs each `append` different files | Compatible: the later committer replays on the latest metadata and succeeds; the results of both snapshots are preserved |
| Two jobs modify the same partition (e.g., `MERGE` or `rewrite`) | Depends on updates and requirements: when `rewrite` deletes old files that someone else has already deleted/replaced, it conflicts and retries or fails |
| Schema changes concurrent with other writes | Usually replayable; validates consistency of field ids and schema ids |
| A long-running job discovers at commit time that its base snapshot has already been expired by `expire_snapshots` | Commit fails and the job must be rerun (so the expiration window must be longer than the longest job duration) |

**Relationship to this repository**: the daily batch (starting at 02:15) and the weekly maintenance (starting Sunday 03:00) can overlap in time. Both `MERGE` and `rewrite_data_files` may retry after conflicts, and the maintenance script also enables `partial-progress.enabled` to commit compaction results in batches, which both reduces the conflict window per commit and avoids losing all work when a long task fails (see Sections 4.8, 6.2, and 9.2 for details).

### 3.7 Planning Scalability: Three-Level Pruning

The goal of scan planning is: **produce as few `FileScanTask`s as possible without opening data files**. Iceberg uses three levels of statistics:

| Level | Statistics carried | Pruning effect |
| --- | --- | --- |
| Manifest list | Partition summary of each manifest: `lower_bound`, `upper_bound`, `contains_null`, `contains_nan` for each partition field | Skip an entire manifest |
| Manifest file | Partition value (partition tuple), record count, and file size of each data file | Skip files whose partitions do not match |
| File column statistics | `lower_bounds`, `upper_bounds`, `null_value_counts`, `value_counts`, `nan_value_counts` for each column | Skip files whose column value ranges do not match; inside Parquet, skip further by row group |

The granularity of column statistics is controlled by table properties: `write.metadata.metrics.default` (default `truncate(16)`, string values truncated to the first 16 characters to control metadata size), and per column `write.metadata.metrics.column.<col>` can be set to `none` / `counts` / `truncate(N)` / `full`. The more precise the metrics, the stronger the pruning, but the larger the manifest; the `readable_metrics` column of the `.files` metadata table directly shows each column's statistics.

```mermaid
flowchart TD
    A["Query: WHERE event_type = 'page_view' AND ts >= '2026-12-01'"] --> B["Compute partition predicate from days(ts): day >= 2026-12-01"]
    B --> C["Read the manifest list"]
    C --> D{"Does the manifest partition summary intersect the predicate?"}
    D -->|"No"| X["Skip the entire manifest"]
    D -->|"Yes"| E["Read the manifest file"]
    E --> F{"Does the file partition value match?"}
    F -->|"Yes"| G{"Do column-level min/max intersect the predicate?"}
    G -->|"No"| Z["Skip the file by column statistics"]
    G -->|"Yes"| H["Generate FileScanTasks and scan in parallel"]
```

### 3.8 Mapping Repository Configuration to the Table Format

`ensure_table()` in `pipelines/batch/bronze_to_iceberg.py` fixes the key Chapter 3 decisions once and for all:

```sql
CREATE TABLE IF NOT EXISTS lakehouse.silver.events (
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
```

| DDL fragment | Meaning | Chapter |
| --- | --- | --- |
| `USING iceberg` | Use the Iceberg table implementation (resolved to `SparkCatalog` via the catalog properties) | Chapter 4 |
| `PARTITIONED BY (days(ts))` | Hidden partitioning: split by day (UTC) of the event time | 3.4 |
| `format-version = '2'` | Row-level delete capability, sequence numbers; compatible with mainstream engines | 3.1 |
| `write.format.default = parquet` | Data file format is Parquet (readable as files, but Hive cannot read it directly as a table; must go through Iceberg) | 3.1 |
| `write.parquet.compression-codec = zstd` | Higher compression ratio, balanced read/write performance, lower GCS storage and scan cost | Chapter 6 |
| All columns `NOT NULL` | Reasserts the event contract; Dataflow has already validated field bounds before writing | Chapters 4, 5 |

### 3.9 Chapter Lab (Brief Version; See Lab 6 for the Full Version)

Goal: experience Schema evolution and hidden partitioning on a separate lab table without polluting the production table `silver.events`.

Submit the following SQL through Lab 3's `run_sql.py` (separate multiple statements with semicolons inside one `--sql`):

```sql
CREATE NAMESPACE IF NOT EXISTS lakehouse.sandbox;
CREATE TABLE IF NOT EXISTS lakehouse.sandbox.events_lab (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    ts TIMESTAMP NOT NULL,
    source STRING NOT NULL,
    payload STRING NOT NULL
) USING iceberg PARTITIONED BY (days(ts))
TBLPROPERTIES ('format-version' = '2');

INSERT INTO lakehouse.sandbox.events_lab VALUES
    ('lab-1', 'page_view', TIMESTAMP '2026-12-19 10:00:00', 'web', '{"url":"/home"}'),
    ('lab-2', 'click',     TIMESTAMP '2026-12-20 11:00:00', 'app', '{"btn":"buy"}');

ALTER TABLE lakehouse.sandbox.events_lab ADD COLUMN device STRING;
SELECT event_id, device FROM lakehouse.sandbox.events_lab;

SELECT partition, record_count, file_size_in_bytes
FROM lakehouse.sandbox.events_lab.files;
SELECT * FROM lakehouse.sandbox.events_lab.partitions;
```

**Expected observations**:

- After adding the column, old data is still readable and `device` is `NULL`; the two data files in `.files` fall into two partitions (`days(ts)` = 2026-12-19 and 2026-12-20);
- `.partitions` aggregates record counts by partition; `VERSION AS OF` an old snapshot uses the Schema that existed at snapshot time (Section 4.7).

### Chapter Summary and Self-Test Questions

**Summary**: v2 implements row-level deletes with delete files: position deletes by position and equality deletes by value; COW reads fast and writes slow, while MOR writes fast, reads slow, and requires compaction; hidden partitioning hides partition transforms from queries; sort order and column statistics determine pruning effectiveness; optimistic concurrency lets multiple writers detect conflicts at commit time and retry; manifest list -> manifest -> file statistics form three-level pruning.

1. How do the sequence number applicability boundaries of position delete and equality delete differ? Why can an equality delete not apply to data files written in the same commit?
2. A table that receives 2GB per day and is always queried by day: should it be partitioned by `days(ts)` or `hours(ts)`? What problems would `hours(ts)` introduce?
3. Does the repository's `MERGE INTO` produce delete files by default? Why? How do you switch to Merge-on-Read?
4. What statistics do the manifest list and manifests carry respectively? For a query `WHERE event_type = 'x'`, which level can skip files?

---

## Chapter 4 Query and Write Engineering

> Level: L2-L3 | Lab: run batch processing and maintenance end to end (see Chapter 10, Lab 2 / Lab 4 / Lab 5)

### 4.1 Connecting Spark to Iceberg

The repository injects Iceberg dependencies and REST Catalog configuration through Dataproc Serverless `runtimeConfig.properties` (`local.batch_properties` in `infra/orchestration.tf`); manual jobs must pass the same set of parameters:

```hcl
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
```

| Property | Purpose | Repository value |
| --- | --- | --- |
| `spark.jars.packages` | Load the Iceberg runtime and GCP bundle matching Spark 4.0 / Scala 2.13 | `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1`, `org.apache.iceberg:iceberg-gcp-bundle:1.10.1` |
| `spark.sql.extensions` | Enable Iceberg SQL extensions (syntax extensions such as MERGE/ALTER; in Spark 4.0 stored procedures run natively, but parameter names are case-sensitive) | `IcebergSparkSessionExtensions` |
| `spark.sql.defaultCatalog` | Tables without a catalog prefix default to `lakehouse`, so `silver.events` is equivalent to `lakehouse.silver.events` | `lakehouse` |
| `...catalog.<id>` | Specifies the catalog implementation class | `org.apache.iceberg.spark.SparkCatalog` |
| `...<id>.type` | Use the REST Catalog protocol | `rest` |
| `...<id>.uri` | Remote REST Catalog endpoint | `https://biglake.googleapis.com/iceberg/v1/restcatalog` |
| `...<id>.warehouse` | Logical warehouse identifier of the BigLake catalog | `bl://projects/<project>/catalogs/<catalog>` |
| `...<id>.io-impl` | Use `GCSFileIO` from `iceberg-gcp-bundle` to read and write GCS (supports vended credentials) | `org.apache.iceberg.gcp.gcs.GCSFileIO` |
| `...<id>.header.x-goog-user-project` | Quota/billing project header attached to REST requests | `<project-id>` |

The corresponding Python side is `build_spark()`:

```python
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

> Note: the script itself does not hardcode `spark.jars.packages` or `spark.sql.extensions`; they are injected through submission parameters (see `runtimeConfig.properties` in `infra/workflows/submit_batch.yaml`). Therefore **when submitting any Iceberg SQL script manually, you must include the same properties**; otherwise you will hit a missing `SparkCatalog` class or `MERGE`/`CALL` not being recognized.

### 4.2 Reading: SQL, DataFrames, Time Travel, and Metadata Tables

**Basic SQL** (in a session where `lakehouse` is the default catalog):

```sql
-- Row count for the last day
SELECT count(*) AS rows_24h
FROM lakehouse.silver.events
WHERE ts >= current_timestamp() - INTERVAL 1 DAY;

-- Aggregate by type (triggers column pruning and partition pruning: note the filter is on the source column ts)
SELECT event_type, count(*) AS cnt
FROM lakehouse.silver.events
WHERE ts >= TIMESTAMP '2026-12-01 00:00:00'
GROUP BY event_type
ORDER BY cnt DESC
LIMIT 20;
```

**Time travel** (Spark SQL supports `VERSION AS OF` / `TIMESTAMP AS OF`; Spark 4.0 also supports `FOR SYSTEM_VERSION AS OF` / `FOR SYSTEM_TIME AS OF`):

```sql
-- Go back to a specific snapshot-id
SELECT * FROM lakehouse.silver.events VERSION AS OF 1234567890123456789;

-- Go back to a point in time
SELECT * FROM lakehouse.silver.events TIMESTAMP AS OF '2026-12-19 02:15:00';

-- Time travel uses the Schema at snapshot time; when specifying a branch/tag, the table's current Schema is used
SELECT * FROM lakehouse.silver.events VERSION AS OF 'nightly-backup';
```

**DataFrame reads** (including incremental reads):

```python
# Specific snapshot
spark.read.option("snapshot-id", "1234567890123456789").format("iceberg").load("lakehouse.silver.events")

# Specific point in time (milliseconds)
spark.read.option("as-of-timestamp", "1766000000000").format("iceberg").load("lakehouse.silver.events")

# Incremental read: start is exclusive, end is inclusive; append operations only
spark.read.format("iceberg") \
    .option("start-snapshot-id", "<snapshot-a>") \
    .option("end-snapshot-id", "<snapshot-b>") \
    .load("lakehouse.silver.events")
```

**Metadata tables** at a glance (for inspection and troubleshooting; Chapter 6 provides SQL templates):

| Metadata table | Content | Typical use |
| --- | --- | --- |
| `history` | Records of snapshots becoming current (including `is_current_ancestor`) | Tell whether a rollback has occurred |
| `metadata_log_entries` | Historical `metadata.json` files with their snapshot id, schema id, and sequence number | Track metadata growth, locate old metadata files |
| `snapshots` | All valid snapshots and their `summary` | Inspect write volume and operation types |
| `entries` | Manifest entries of the current snapshot (including `status`, `sequence_number`, `data_file`, `readable_metrics`) | Investigate delete files and sequence numbers |
| `files` | All data/delete files referenced by the current snapshot with statistics | Small-file diagnosis, partition distribution |
| `manifests` | Manifest files of the current snapshot and their partition summaries | Tell whether there are too many manifests |
| `partitions` | Partition-level aggregates (record count, file count, size) | Check partition skew and partition bloat |

### 4.3 Writing: INSERT / INSERT OVERWRITE / MERGE INTO

- `INSERT INTO`: appends new data files and produces an `append` snapshot;
- `INSERT OVERWRITE`: overwrite write, producing an `overwrite` snapshot; the behavior of static overwrite (with a partition condition) and dynamic overwrite (replacing partitions based on input data) is affected by Spark configuration. In production scripts, always specify the partition range to be overwritten to avoid wiping the whole table by mistake;
- `MERGE INTO`: merges source and target by condition and can include clauses such as `WHEN MATCHED ... UPDATE`, `WHEN NOT MATCHED ... INSERT`, and `WHEN MATCHED ... DELETE`. Under the default COW mode, Iceberg rewrites affected data files into new files; under MOR mode it writes delete files and small data files. The snapshot `operation` produced by MERGE is `overwrite`.

The MERGE statement used by the repository (`pipelines/batch/bronze_to_iceberg.py`):

```sql
MERGE INTO lakehouse.silver.events AS target
USING staged_events AS source
ON target.event_id = source.event_id
WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

Semantics breakdown:

| Clause | Behavior | Idempotency implication |
| --- | --- | --- |
| `ON target.event_id = source.event_id` | Joins on the business key `event_id` | Duplicate deliveries of the same event hit the same row |
| `WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *` | Overwrites all columns only when the source record time is not earlier than the target | Prevents old data or out-of-order retries from "rolling back" a newer record to an older one |
| `WHEN NOT MATCHED THEN INSERT *` | Inserts new `event_id`s directly | Re-scanning overlapping windows never creates duplicate rows |

> Engineering trade-off: `>=` allows a record with "the same `ts` but an updated payload" to overwrite the target (for example, upstream re-sends corrected fields within the same millisecond). If you want to strictly reduce rewrites, you can change it to `>`, but you must accept that corrections with the same `ts` no longer take effect. Whether to use `>=` or `>` should be recorded in the data contract review.

### 4.4 The Deduplication Window and Idempotent Batch Design: Walkthrough of `bronze_to_iceberg.py`

**1) Entry point and argument validation**

```python
table_parts = args.table.split(".")
if len(table_parts) != 3:
    raise SystemExit(f"--table must be <catalog>.<namespace>.<table>, got {args.table}")
catalog, namespace, _ = table_parts
if catalog != args.catalog:
    raise SystemExit(...)
```

This enforces that `--table` has three parts and that its catalog matches `--catalog`, preventing accidental writes to a table outside the default catalog.

**2) Compute the lookback window and list recent files**

```python
now = datetime.now(timezone.utc)
start_ms = int((now - timedelta(hours=args.lookback_hours)).timestamp() * 1000)
end_ms = int((now + timedelta(minutes=5)).timestamp() * 1000)

files = list_recent_parquet(spark, args.bronze_path.rstrip("/"), start_ms, end_ms)
print(f"[bronze-to-iceberg] lookback files: {len(files)}", flush=True)
if not files:
    return
```

`list_recent_parquet()` performs a **single-level directory listing** of `--bronze-path` through the Hadoop FileSystem API and keeps only files whose modification time falls in `[now - lookback, now + 5min)` and whose name ends with `.parquet`. The `+5 minutes` leaves headroom for clock skew between clusters; when there are no files it returns immediately (an idempotent no-op that neither creates the table nor commits).

**3) Idempotent table creation**

```python
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
spark.sql(f"CREATE TABLE IF NOT EXISTS {qualified_table} (...) USING iceberg ...")
```

`ensure_table` only runs when bronze files are actually found, so no-op runs do not create empty tables or empty namespaces in the catalog.

**4) Reading and in-batch deduplication**

```python
raw_df = spark.read.parquet(*files)
staged_df = dedupe_batch(raw_df)
staged_df.createOrReplaceTempView("staged_events")
```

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

- `spark.read.parquet(*files)` touches only the files within this window; the scan volume is proportional to the lookback;
- `dedupe_batch` groups by `event_id` and takes the first row ordered by `ts` descending: duplicate deliveries within the same batch keep only the latest record, reducing MERGE update conflicts and write amplification;
- Only the 5 contract columns are selected: `payload` is already a compact JSON string, and column projection lets Parquet read only the columns that are needed.

**5) MERGE and result statistics**

```python
spark.sql(f"""
    MERGE INTO {args.table} AS target
    USING staged_events AS source
    ON target.event_id = source.event_id
    WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
total = spark.table(args.table).count()
print(f"[bronze-to-iceberg] merged into {args.table}, total rows: {total}", flush=True)
```

`spark.table(...).count()` is only for log visibility (note: for large tables this is a full table scan; as the table grows, replace it with a metadata summary query or remove it; see the tuning advice in Chapter 6).

```mermaid
flowchart LR
    A["Cloud Workflows submits the job"] --> B["list_recent_parquet<br/>filter lookback window by file modification time"]
    B -->|"0 files"| Z["Exit immediately (idempotent no-op)"]
    B -->|"N files"| C["ensure_table<br/>CREATE NAMESPACE/TABLE IF NOT EXISTS"]
    C --> D["spark.read.parquet(*files)"]
    D --> E["dedupe_batch<br/>row_number() over event_id order by ts desc"]
    E --> F["createOrReplaceTempView staged_events"]
    F --> G["MERGE INTO lakehouse.silver.events"]
    G --> H["Print total rows log"]
```

**Idempotency analysis: what happens if a rerun occurs after a failure at any step?**

| Failure location | Table state | Rerun result |
| --- | --- | --- |
| Before listing files | Unchanged | Runs normally |
| While reading Parquet | Unchanged (not committed) | Runs normally |
| While MERGE plans/writes data files | Only uncommitted orphan files, invisible to readers | Runs normally; orphan files can later be reclaimed by orphan cleanup |
| While MERGE commits (conflict/timeout) | May or may not have committed | On rerun the same window is deduplicated and merged again: if it committed, it hits `MATCHED` with equal `ts` and does not change the result; if not, it inserts normally |
| While computing total rows | Already committed | Rerun result is unchanged |

### 4.5 Partition Transforms, File Size, and Compression

- **Partitioning**: `days(ts)` is a reasonable choice at the current scale: each batch looks back 24 hours and usually spans only 1-2 day partitions. If a single day's write volume is very small (a few MB), day partitions produce many small files, so consider monthly partitioning or no partitioning for now; if a single day's volume is very large and queries filter by hour, then consider `hours(ts)`.
- **File size**: the repository DDL does not set `write.target-file-size-bytes`, so individual written file sizes follow Iceberg's default target; sporadic data produced by the streaming window may result in small files per partition after MERGE, which is converged by the weekly maintenance job's `target-file-size-bytes=134217728` (128MB).
- **Compression**: both bronze and silver use Zstd. Parquet row groups default to 128MB, and Zstd balances compression ratio and decompression speed well, which suits "store a lot, read a lot" lake storage; CPU-sensitive ad-hoc jobs can switch to `snappy` via `write.parquet.compression-codec`, but the repository uses Zstd uniformly to lower GCS storage and scan costs.

### 4.6 Schema Evolution

Spark SQL syntax examples (safer to run on a lab table):

```sql
-- Add a column (nullable)
ALTER TABLE lakehouse.silver.events ADD COLUMN device STRING;

-- Rename (based on field id; historical files are read under the new name automatically)
ALTER TABLE lakehouse.silver.events RENAME COLUMN source TO src;

-- Widen a type (only safe widening is allowed, such as INT -> BIGINT)
ALTER TABLE lakehouse.silver.events ALTER COLUMN payload TYPE STRING;

-- Drop a column (the physical column stays in historical files, just no longer mapped)
ALTER TABLE lakehouse.silver.events DROP COLUMN device;
```

Production notes:

1. **Adding a `NOT NULL` column** requires a default value, or adding it as nullable first, backfilling, and then tightening it (v3 supports column default values, but this repository pins v2, so "add as nullable" is the safest). 
2. **Writer script and Schema must evolve together**: `dedupe_batch` in `bronze_to_iceberg.py` explicitly `select`s 5 columns, and MERGE uses `INSERT *` / `UPDATE SET *`. If a new column is added to the target table without updating the source view accordingly, Spark's star expansion against the target columns may fail analysis because the source lacks that column; either add a `lit(None).cast(...)` column to the source DataFrame, or change the script first and then publish. Review Schema changes together with batch script changes in the same release.
3. **Impact of renames/drops on downstream**: Iceberg only guarantees that the table can be read; downstream SQL (ClickHouse sync, BI queries) still needs to be updated accordingly. Field ids are never reused, and after dropping a column the old data still remains in historical files; when compliance deletion requirements apply, follow the "physical deletion" procedure in Chapter 8.

### 4.7 Time Travel and Rollback

```sql
-- 1) Inspect snapshots and find the snapshot_id to return to
SELECT snapshot_id, parent_id, operation, committed_at
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- 2) Verify with time travel (read-only, does not modify the table)
SELECT count(*) FROM lakehouse.silver.events VERSION AS OF <snapshot_id>;

-- 3) Roll back to a specific snapshot (stored procedure; parameter names are case-sensitive in Spark 4.0, so write them in lowercase)
CALL lakehouse.system.rollback_to_snapshot(
    table => 'silver.events',
    snapshot_id => <snapshot_id>
);

-- Or roll back to a point in time
CALL lakehouse.system.rollback_to_timestamp(
    table => 'silver.events',
    timestamp => TIMESTAMP '2026-12-19 02:15:00'
);
```

Notes:

- A rollback creates a new metadata state that points the current snapshot pointer back to the target snapshot; the former current snapshot is no longer an ancestor of the current state, and its `is_current_ancestor` becomes `false` in `.history`.
- The repository [operations.md](../../../docs/operations.md) warns that the BigLake/Lakehouse REST Catalog's support for stored procedures must be verified in a real project (the "Known limitations" section in [README.md](../../../README.md) also notes that stored procedure support should be verified on first deployment). If `rollback_to_snapshot` is unavailable, the alternatives are to time-travel export the data and overwrite it back, or to rerun batch processing from bronze (Section 7.4).
- The rollback target snapshot must still be within the retention window: after `expire_snapshots`, you can no longer return to expired snapshots. See Section 7.5 for details.

### 4.8 Walkthrough of `iceberg_maintenance.py`

The maintenance script is likewise submitted by Cloud Workflows with the same `runtimeConfig.properties`. Default argument values: `--retain-days=7`, `--retain-last-snapshots=5`, `--min-input-files=5`, `--target-file-size-bytes=134217728` (128MB).

**1) Spark construction and table name validation**: consistent with the batch script, `--table` must be `<catalog>.<namespace>.<table>`; because the default catalog is set, procedure calls only need `namespace.table` (in the script `qualified = f"{namespace}.{table_name}"`, i.e., `silver.events`).

**2) `rewrite_data_files`: merge small files**

```python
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
print(f"[maintenance] rewrite_data_files: {rewrite_result}", flush=True)
```

| Parameter | Repository value | Meaning |
| --- | --- | --- |
| `strategy` | `binpack` | Only packs small files into large ones without reordering data (there is also a `sort` strategy that rewrites according to the sort order) |
| `min-input-files` | `5` | A file group with fewer than 5 input files is not worth rewriting, avoiding pointless reads and writes |
| `target-file-size-bytes` | `134217728` | Compaction target 128MB/file (Iceberg defaults this option to 512MB; the repository lowers it explicitly to fit the scale) |
| `partial-progress.enabled` | `true` | Commits intermediate results per file group in batches, so a failed long task does not have to start over and the conflict window per commit is reduced |
| `max-concurrent-file-group-rewrites` | `4` | Rewrites at most 4 file groups in parallel, controlling Dataproc resource usage and GCS request pressure |

Other commonly used options (not set by the repository, available for tuning): `max-file-group-size-bytes` (file group upper bound, default 100GB), `partial-progress.max-commits` (maximum intermediate commits, default 10), `rewrite-job-order` (`bytes-asc`/`bytes-desc`/`files-asc`/`files-desc`/`none`), `where` (rewrite only specified partitions), `delete-file-threshold` (default 2147483647, meaning data files with delete files are not included in rewrites by default; for MOR tables it can be lowered to 1 to materialize deletes). See Section 6.2 for details.

**3) `expire_snapshots`: clean up expired snapshots**

```python
expire_sql = f"""
    CALL {catalog}.system.expire_snapshots(
        table => '{qualified}',
        older_than => TIMESTAMPADD(DAY, -{args.retain_days}, current_timestamp()),
        retain_last => {args.retain_last_snapshots}
    )
"""
expire_result = spark.sql(expire_sql).collect()
print(f"[maintenance] expire_snapshots: {expire_result}", flush=True)
```

- Old snapshots that satisfy both "older than 7 days" and "not among the last 5 snapshots" are removed, and their exclusive data files, manifests, and manifest lists are deleted along with them; files still needed by the latest snapshot or any other reference (branch/tag) are never deleted;
- The output includes counts such as `deleted_data_files_count` and `deleted_manifest_files_count`, which can be written to logs for trend monitoring;
- **The order matters**: `rewrite_data_files` comes before `expire_snapshots`, so old small files that were merged away are no longer referenced by any snapshot after the compaction commit and can be cleaned in the same maintenance run; if reversed, the old small files may still be referenced by snapshots from before expiration, forcing another week's wait.

**4) Failure handling**: the script comments explicitly state that if the REST Catalog does not yet support a stored procedure, the job fails with a non-zero exit code and the error is visible in the Workflow execution logs; in that case the steps can be split (for example, running only `expire_snapshots`), following the Runbook in [operations.md](../../../docs/operations.md) Section 7.5.

### 4.9 Common Write Pitfalls

| Pitfall | Symptom | How to avoid |
| --- | --- | --- |
| Over-partitioning | Many files per partition, each very small; the average size in `.files` is far below the target | Choose granularity by data volume; `days` only suits tables with enough daily increment |
| Streaming small files | One Parquet per minute; the file count per partition keeps rising after `MERGE` | Keep the 60s window instead of blindly shrinking it; compact weekly; evaluate moving maintenance to daily as volume grows |
| MERGE write amplification | Under COW every MERGE rewrites the matched files; when the `ON` condition cannot prune, the whole table is scanned | Control the window and in-batch deduplication; large tables can consider MOR + compaction, but evaluate the read side |
| Determinism of duplicate records with the same ts | `row_number()` orders only by `ts desc`; if the same `event_id` has multiple different payloads with the same `ts`, which one is kept is undetermined | If the contract allows same-millisecond corrections, add a deterministic tie-breaker column to the ordering |
| Accidental `INSERT OVERWRITE` | Forgetting the partition condition replaces the whole table | Specify the overwrite scope explicitly; rehearse offline; keep snapshot rollback as a safety net |
| Time zone causing partition drift | A local-time-zone session makes `days(ts)` boundaries inconsistent with UTC | Pin `spark.sql.session.timeZone=UTC` |
| Clock/time zone mismatch between jobs | Lookback misses files or reads them twice | Use UTC uniformly; keep the `+5 minute` headroom; increase the lookback if needed |

### 4.10 Chapter Lab (Brief Version)

```bash
# End to end: send a test event -> ingest into the lake -> maintenance (see Lab 2 and Lab 4 for full steps and expected output)
make smoke
sleep 70   # wait for the Dataflow 60s window to flush to storage
make batch-run
make maintenance-run
```

**Expected observations**: the batch log shows `lookback files: N` and `merged into lakehouse.silver.events, total rows: M`; the maintenance log shows result rows for `rewrite_data_files` and `expire_snapshots`; after running `make batch-run` repeatedly the row count does not grow by duplicates.

### Chapter Summary and Self-Test Questions

**Summary**: all Spark jobs connect to Iceberg through the same set of REST Catalog properties; reads support SQL/DataFrames/time travel/metadata tables; writes center on idempotent MERGE merging; `bronze_to_iceberg.py` achieves rerunnability with "file modification time lookback + in-batch deduplication + `source.ts >= target.ts` MERGE"; `iceberg_maintenance.py` compacts first and then expires snapshots.

1. If `make batch-run` is executed manually twice for the same window, will duplicate `event_id`s appear in the table? Why?
2. `dedupe_batch` uses `row_number() over (partition by event_id order by ts desc)`. What problem does it solve? Under what data could the result be nondeterministic?
3. What benefit does `partial-progress.enabled=true` in `rewrite_data_files` bring to long tasks?
4. Why does the maintenance script run `rewrite_data_files` before `expire_snapshots`? What happens if reversed?
5. If you want to add a `device STRING` column to `silver.events`, what places must be updated in sync?

---

## Chapter 5 Deployment Architecture on GCP

> Level: L3 Production | Lab: catalog and infrastructure pre-checks (see Chapter 10, Lab 1)

### 5.1 Overall Architecture

The Iceberg lake storage in this repository is built from five managed components working together: **GCS (data and metadata objects)**, **Lakehouse Runtime Catalog (formerly BigLake Metastore, providing the Iceberg REST Catalog and metadata storage)**, **Dataproc Serverless (Spark batch processing and maintenance)**, **Dataflow (streaming writes to bronze and ClickHouse)**, and **Cloud Scheduler + Cloud Workflows (orchestration)**. All infrastructure is described by Terraform.

```mermaid
flowchart TB
    subgraph ACCESS["Access layer"]
        UP["Business systems"] -->|"JSON events"| PS["Pub/Sub<br/>lakehouse-dev-events-raw"]
    end
    subgraph STREAM["Streaming: Dataflow"]
        PS --> DF["ingest.py<br/>lakehouse-streaming SA"]
        DF -->|"60s windows, Zstd Parquet"| BZ[("GCS bronze/events")]
        DF -->|"4s window, batched writes"| CH[("ClickHouse on GKE")]
        DF -->|"dead-letter JSONL"| DL[("GCS deadletter/events")]
    end
    subgraph ORCH["Orchestration"]
        CS["Cloud Scheduler<br/>lakehouse-scheduler SA"] --> WF["Cloud Workflows<br/>lakehouse-orchestrator SA"]
        WF -->|"batches.create and poll"| DP["Dataproc Serverless runtime 2.3<br/>lakehouse-batch SA"]
    end
    subgraph LAKE["Iceberg lake storage"]
        CAT["Lakehouse REST Catalog<br/>biglake.googleapis.com/iceberg/v1/restcatalog"]
        WH[("GCS lakehouse/ warehouse")]
        DP -->|"MERGE / stored procedures"| CAT
        CAT -->|"metadata + vended credentials"| WH
    end
    BZ -->|"lookback window read"| DP
    CH -.-> BI["BI / application queries"]
    WH -.->|"external reads"| OTHER["BigQuery / Trino / ClickHouse"]
    TF["Terraform infra/"] -.->|"APIs, IAM, GCS, Scheduler, Workflows"| ORCH
    TF -.-> CAT
```

| Component | Responsibility | Key configuration / files |
| --- | --- | --- |
| GCS bucket `gs://<bucket>/` | Stores raw bronze events, the Iceberg warehouse, batch scripts, and temporary files | [storage.tf](../../../infra/storage.tf): uniform bucket-level access, public access prevention, versioning enabled, lifecycle transition to colder storage |
| Lakehouse REST Catalog `lakehouse` | Table metadata storage and REST protocol access; clients never connect directly to a metadata database | [bootstrap.sh](../../../scripts/bootstrap.sh): `gcloud biglake iceberg catalogs create` |
| Dataproc Serverless | Runs `bronze_to_iceberg.py` and `iceberg_maintenance.py`, billed on demand with no always-on cluster | [orchestration.tf](../../../infra/orchestration.tf): `runtimeConfig.version = 2.3` |
| Cloud Workflows | Calls the Dataproc Batch API to submit jobs and polls the operation every 30 seconds until it completes or fails | [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) |
| Cloud Scheduler | Two cron triggers (daily ingest, weekly maintenance) in the UTC time zone | [orchestration.tf](../../../infra/orchestration.tf): `batch_schedule`, `weekly_maintenance_schedule` |
| Dataflow | Always-on streaming job writing bronze and ClickHouse | [ingest.py](../../../pipelines/streaming/ingest.py), [Makefile](../../../Makefile) `stream-deploy` |

> Product naming note: Google Cloud has renamed BigLake Metastore to **Lakehouse runtime catalog** (the BigLake API and `roles/biglake.editor` etc. remain in use), and has brought Dataproc Serverless under the **Managed Service for Apache Spark** brand; the repository's code and commands (`gcloud biglake ...`, `gcloud dataproc batches submit ...`, `roles/biglake.editor`) remain compatible. See Appendix C for official links.

### 5.2 GCS Repository Layout and Lifecycle

```text
gs://<project>-lakehouse-<env>/
├── bronze/events/            # Raw Parquet written by Dataflow (Zstd, 60s windows)
├── deadletter/events/        # JSONL for parse failures (kept for troubleshooting and replay)
├── lakehouse/                # Default location of the Iceberg warehouse (catalog --default-location)
│   └── ...                   # Per-table metadata/ and data/ directories (generated by Iceberg/catalog)
├── pipelines/                # Batch scripts: bronze_to_iceberg.py, iceberg_maintenance.py
└── temp/                     # Dataflow staging/temp, automatically deleted after 7 days
```

The lifecycle rules in [storage.tf](../../../infra/storage.tf) directly determine cost and recovery windows:

| Rule | Scope | Action | Impact |
| --- | --- | --- | --- |
| `age = 30` with prefix `bronze/` | Raw bronze files | Transition to `NEARLINE` | Raw events older than 30 days have higher read latency/retrieval cost, but backfill is still possible |
| `age = 90` with prefix `bronze/` | Raw bronze files | Transition to `COLDLINE` | Very cold archive, suitable for very long backfill windows |
| `age = 7` with prefix `temp/` | Temporary files | Delete | Dataflow temporary data is cleaned up automatically |
| `num_newer_versions = 3` with `ARCHIVED` | Non-current versions of all objects in the bucket | Delete | Versioning keeps only the 3 most recent non-current versions, controlling versioning cost and also limiting the depth of GCS-level "recover after accidental deletion" |

Note: the `lakehouse/` prefix has **no** cooling-down rules because Iceberg metadata and recent data are accessed frequently; if a long-window backfill is needed after `bronze/` has cooled, the read cost must be budgeted.

### 5.3 Catalog and Warehouse Identifiers

[scripts/bootstrap.sh](../../../scripts/bootstrap.sh) creates the catalog idempotently (skips if it already exists):

```bash
gcloud biglake iceberg catalogs create "${CATALOG_ID}" \
  --project "${PROJECT_ID}" \
  --catalog-type biglake \
  --default-location "gs://${BUCKET}/lakehouse" \
  --credential-mode vended-credentials
```

| Concept | Value | Description |
| --- | --- | --- |
| Catalog name | `lakehouse` (`CATALOG_ID`) | Used as the catalog prefix in Spark |
| REST endpoint | `https://biglake.googleapis.com/iceberg/v1/restcatalog` | All read/write engines go through this endpoint uniformly |
| Logical warehouse identifier | `bl://projects/<project>/catalogs/<catalog>` | Passed as the Spark catalog `warehouse` property; `bl://` is the catalog's namespace identifier, not a regular file URI |
| Default data location | `gs://<bucket>/lakehouse` | If the catalog assigns a table location at creation, it falls under this default location |
| Credential mode | `vended-credentials` | The catalog issues short-lived, table-scoped GCS credentials to clients (see 5.4 and 8.2) |

### 5.4 Authentication and Authorization Flow

```mermaid
sequenceDiagram
    autonumber
    participant DP as Dataproc Serverless runtime<br/>lakehouse-batch SA
    participant CAT as Lakehouse REST Catalog
    participant IAM as Google IAM
    participant GCS as GCS bucket
    DP->>CAT: loadTable request + header x-goog-user-project=project-id
    CAT->>IAM: verify caller identity and roles/biglake.editor
    CAT-->>DP: table metadata + config (including short-lived storage credentials)
    DP->>GCS: use the issued credentials to read/write metadata and data files under the table directory
    CAT->>IAM: verify credential issuance scope (downscoped from the batch SA's permissions)
```

Key points:

1. **Runtime identity**: Dataproc Batch's `environmentConfig.execution.serviceAccount` is set to `lakehouse-batch@<project>.iam.gserviceaccount.com` (see [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)). The Spark driver/executors access Google APIs through this SA's ADC, with no static keys.
2. **`header.x-goog-user-project`**: the quota/billing project header of REST requests; the repository sets it to the project ID. Without it, requests may be rejected because the quota project is missing.
3. **vended credentials**: after verifying that the caller has `roles/biglake.editor`, the catalog returns **table-scoped, short-lived** GCS credentials (downscoped from the caller's bucket permissions). Therefore `lakehouse-batch` needs **both** `roles/biglake.editor` and the bucket's `roles/storage.objectAdmin` (see [iam.tf](../../../infra/iam.tf)).
4. **Access delegation header**: the BigLake/Lakehouse vended-credentials documentation requires clients to carry `X-Iceberg-Access-Delegation: vended-credentials` in REST requests; Iceberg clients can inject it via `spark.sql.catalog.<catalog>.header.X-Iceberg-Access-Delegation=vended-credentials`. The repository's current properties do not set this explicitly; on first verification in a real project, if the config returned by `loadTable` has no `storage-credentials` or GCS 403 errors occur, check/add this property first (consistent with the README "Known limitations").

Key grants in [infra/iam.tf](../../../infra/iam.tf):

| Service account | Key roles | Purpose |
| --- | --- | --- |
| `lakehouse-batch` | `roles/biglake.editor`, `roles/dataproc.worker`, bucket `roles/storage.objectAdmin` | Batch processing reads/writes Iceberg and GCS |
| `lakehouse-orchestrator` | `roles/dataproc.editor`, bucket `roles/storage.objectViewer`, `iam.serviceAccountUser` on `lakehouse-batch` | Submits jobs and verifies that `mainPythonFileUri` is readable |
| `lakehouse-scheduler` | `roles/workflows.invoker`, `iam.serviceAccountUser` on `lakehouse-orchestrator` | Triggers the workflow on schedule |
| `lakehouse-streaming` | `roles/dataflow.worker`, `roles/pubsub.subscriber`, bucket `roles/storage.objectAdmin`, `secretmanager.secretAccessor` for the writer secret | Dataflow writes bronze and ClickHouse |
| `lakehouse-clickhouse` | bucket `roles/storage.objectViewer` + Workload Identity | ClickHouse pods read objects |

### 5.5 Network Paths

```mermaid
flowchart LR
    subgraph VPC["VPC lakehouse-dev-vpc"]
        SUB["Subnet 10.10.0.0/20<br/>private_ip_google_access = true"]
        DFW["Dataflow workers"] --> SUB
        GKE["GKE private nodes"] --> SUB
        SUB -->|"Private Google Access"| API["Google APIs<br/>GCS / Lakehouse Catalog / Pub/Sub / Dataproc"]
        SUB -->|"Cloud NAT on demand"| NET["Public internet (image pulls, etc.)"]
        DFW -->|"intra-VPC private network"| CHLB["ClickHouse Internal LB"]
    end
```

- [network.tf](../../../infra/network.tf): a custom VPC + subnet with `private_ip_google_access` enabled, so private nodes can reach Google APIs without public IPs; Cloud NAT is used only for necessary egress.
- GKE: private nodes, private control plane (`master_authorized_cidrs` allowlist), general node pool using Spot (can be disabled in production), ClickHouse exposed to Dataflow workers in the same VPC through an Internal LoadBalancer, and NetworkPolicy allowing only `10.0.0.0/8` and in-cluster components.
- **Dataproc Serverless network**: currently [orchestration.tf](../../../infra/orchestration.tf) and [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) do not explicitly specify `networkUri` / `subnetworkUri`, so Dataproc Serverless uses the project's default network (the default subnet usually already has Private Google Access enabled). If an enterprise baseline deletes the default network or enables VPC Service Controls, you need to add network parameters to the Batch's `environmentConfig.execution` and confirm that the subnet has a path to Google APIs.

### 5.6 Failure Domain Analysis

| Failure domain | Typical failure | Impact | Existing mitigation/recovery |
| --- | --- | --- | --- |
| GCS single region (same as `REGION`) | Regional outage, accidental object deletion in the bucket | Reads and writes are interrupted at the same time; both bronze and Iceberg are unavailable | Bucket versioning keeps 3 non-current versions; `force_destroy=false` prevents accidental deletion; restore from cross-region backups if necessary (the repository does not configure dual regions; evaluate for production) |
| Lakehouse REST Catalog | Control plane unavailable, quota limits, misconfigured permissions | Spark cannot `loadTable`/commit; batch processing and maintenance fail | Scheduler retries + manual `make batch-run`; jobs are idempotent and rerunnable; IAM changes go through PRs |
| Dataproc Serverless | Regional capacity shortage, quota, image/jar version mismatch | The day's batch processing is delayed; silver data lags | Workflow failures are visible; rerun after fixing; `lookback` covers data during the delay |
| Cloud Scheduler / Workflows | Trigger failure, wrong parameters | The day's task is not triggered | Scheduler `retry_config` (1 retry, up to 300s); host monitoring/logs; manual trigger |
| Dataflow streaming job | Worker failure, ClickHouse unwritable, backlog | bronze delay (Pub/Sub retains 7 days) + ClickHouse delay | Beam retries, at-least-once; ClickHouse `ReplacingMergeTree`; DLQ; redeployment does not lose messages |
| Batch logic defect | Wrong schema, wrong lookback, wrong MERGE condition | Wrong data written to silver | Table snapshots allow confirmation via time travel; roll back or recompute from bronze (Sections 7.4, 7.6) |
| ClickHouse | Pod failure, Keeper unavailable | Real-time queries are interrupted; does not affect lake storage | Multiple replicas + PDB (production overlay); can be backfilled from bronze |

```mermaid
flowchart TD
    A["Failure occurs"] --> B{"Which layer is affected?"}
    B -->|"Streaming writes"| C["Pub/Sub 7-day retention<br/>check Dataflow and the DLQ"]
    B -->|"Batch processing/maintenance"| D["Check Workflow executions and Dataproc logs"]
    B -->|"Iceberg data error"| E["Confirm via time travel -> roll back or recompute from bronze"]
    B -->|"Accidental GCS object deletion"| F["Copy an object's historical version back to the current version"]
    B -->|"Serving layer"| G["Restore ClickHouse replicas / backfill from bronze"]
```

### 5.7 Cost Model

| Cost item | Billing method | Drivers in this repository | Optimization levers |
| --- | --- | --- | --- |
| GCS storage | Storage class x GB-month | bronze (cheaper after cooling), lakehouse metadata and data, versioned non-current versions (3 kept) | Lifecycle cooling, timely `expire_snapshots` to release old data files, compaction to shrink small-file metadata, reasonable retention of non-current versions |
| GCS operations | Class A (writes, listing, etc.) / Class B (reads) | Number and frequency of files read by queries, number of `LIST` calls, number of small files, number of snapshot and metadata files | Compaction to enlarge files, fewer manifest/metadata files, planning pruning, avoiding unfiltered full-table scans |
| Dataproc Serverless | DCU-hours (billed per second, minimum 1 minute) + shuffle storage | Lookback file volume scanned by daily batch; file volume read/written by weekly compaction; MERGE rewrite volume | Reasonable lookback, in-batch deduplication to reduce write amplification, balancing `target-file-size-bytes`/`min-input-files` against compaction cost and benefit, avoiding `SELECT *` and pointless full-table `count()` |
| Dataflow | Worker hours (always-on streaming) + disk | `STREAM_MAX_WORKERS` (default 2), worker machine type | Adjust to throughput; update job parameters when necessary |
| ClickHouse on GKE | Nodes (Spot general pool + dedicated ClickHouse node pool), PVCs | Replica count/shard count, 90-day TTL | Scale replicas on demand in production; single replica in non-production; switching the Internal LB to ClusterIP saves LB cost |
| Network | Cross-zone/cross-region traffic | Bucket location = `REGION`; Dataproc/Dataflow also run in the same region | Keep same-region deployment; avoid cross-region reads |

> Actual unit prices vary by region and time; refer to the official Google Cloud pricing pages (Appendix C). In practice, build a monthly trend dashboard around three metrics: "bytes scanned by queries + number of small files + number of snapshot/metadata objects".

### 5.8 How Terraform / Workflows / Scheduler Fit Together

**Terraform** (excerpt from [orchestration.tf](../../../infra/orchestration.tf)):

```hcl
locals {
  catalog_warehouse = "bl://projects/${var.project_id}/catalogs/${var.catalog_id}"
  batch_properties = {
    "spark.jars.packages"                                          = "${var.iceberg_spark_runtime},${var.iceberg_gcp_bundle}"
    "spark.sql.extensions"                                         = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "spark.sql.defaultCatalog"                                     = var.catalog_id
    "spark.sql.catalog.${var.catalog_id}"                          = "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.${var.catalog_id}.type"                     = "rest"
    "spark.sql.catalog.${var.catalog_id}.uri"                      = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
    "spark.sql.catalog.${var.catalog_id}.warehouse"                = local.catalog_warehouse
    "spark.sql.catalog.${var.catalog_id}.io-impl"                  = "org.apache.iceberg.gcp.gcs.GCSFileIO"
    "spark.sql.catalog.${var.catalog_id}.header.x-goog-user-project" = var.project_id
  }
}

resource "google_cloud_scheduler_job" "daily_batch" {
  name      = "${local.name_prefix}-daily-batch"
  schedule  = var.batch_schedule          # default "15 2 * * *" (daily 02:15 UTC)
  time_zone = "Etc/UTC"
  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"
    body        = base64encode(jsonencode({ argument = local.batch_workflow_args }))
    oauth_token { service_account_email = google_scheduler.email }
  }
  retry_config { retry_count = 1; max_retry_duration = "300s" }
}
```

The other scheduler resource, `weekly_maintenance`, uses `var.weekly_maintenance_schedule` (default `0 3 * * 0`, Sunday 03:00 UTC) and `local.maintenance_workflow_args`. Both schedules point to the same workflow, `lakehouse-<env>-spark-batch`, distinguished by the JSON argument passed in, which selects which script runs and with which arguments and properties.

**Cloud Workflows** (excerpt from [submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)):

```yaml
main:
  params: [args]
  steps:
    - init:
        assign:
          - project_id: ${args.project_id}
          - batch_args: ${default(args.batch_args, [])}
          - properties: ${default(args.properties, {})}
    - submit_batch:
        call: googleapis.dataproc.v1.projects.locations.batches.create
        args:
          parent: ${"projects/" + project_id + "/locations/" + args.region}
          body:
            pysparkBatch:
              mainPythonFileUri: ${args.main_python_file_uri}
              args: ${batch_args}
            runtimeConfig:
              version: ${args.runtime_version}
              properties: ${properties}
            environmentConfig:
              execution:
                serviceAccount: ${args.runtime_service_account}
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

**Manual trigger** ([Makefile](../../../Makefile)): `make batch-run` / `make maintenance-run` assemble the same JSON as Terraform and execute `gcloud workflows run lakehouse-<env>-spark-batch --data='...'`.

```mermaid
gantt
    title Example Lakehouse periodic jobs (UTC timeline)
    dateFormat YYYY-MM-DD HH:mm
    axisFormat %H:%M
    section Daily ingest 02:15
    bronze_to_iceberg  :a1, 2026-12-20 02:15, 45m
    section Weekly maintenance Sun 03:00
    rewrite_data_files :b1, 2026-12-20 03:00, 30m
    expire_snapshots   :b2, after b1, 15m
    section Always-on streaming
    Dataflow streaming :c1, 2026-12-20 00:00, 24h
```

### 5.9 Upgrade Compatibility Matrix

| Component | Current repository value | Location | Compatibility constraint |
| --- | --- | --- | --- |
| Dataproc Serverless runtime | `2.3` (corresponds to Spark 4.0 / Scala 2.13) | [variables.tf](../../../infra/variables.tf) `dataproc_runtime_version`; [orchestration.tf](../../../infra/orchestration.tf); [Makefile](../../../Makefile) `runtime_version` | The runtime determines the Spark/Scala version |
| Iceberg Spark runtime jar | `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1` | [variables.tf](../../../infra/variables.tf) `iceberg_spark_runtime`; [Makefile](../../../Makefile) `WORKFLOW_PROPERTIES` | Must match the Spark major version (`4.0`) and Scala version (`2.13`) |
| Iceberg GCP bundle | `org.apache.iceberg:iceberg-gcp-bundle:1.10.1` | [variables.tf](../../../infra/variables.tf) `iceberg_gcp_bundle`; [Makefile](../../../Makefile) | Must use the same Iceberg version as the spark runtime |
| Table format version | `format-version=2` | [bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) DDL | Can only be upgraded, never downgraded; requires support from the cluster, the catalog, and all reading engines |
| Dataflow dependencies | `apache-beam[gcp]==2.78.0`, `clickhouse-connect==1.14.0` | `pipelines/streaming/requirements.txt` | Exact version pins + CI `pip-audit` |
| ClickHouse / Keeper image | `clickhouse/clickhouse-server:26.3` (tag + digest) | `charts/clickhouse/values.yaml` | `make pin-images` pins the digest |

Upgrade procedure (refer to [security.md](../../../docs/security.md) Section 2.3 and [README.md](../../../README.md)): **modify the runtime version and the Iceberg jar coordinates as a pair** (in both Terraform variables and the Makefile), first run `make tf-plan/tf-apply` in dev -> manually verify with `make maintenance-run`/`make batch-run` -> then roll out. Never change only one place, otherwise you get runtime errors from a Spark/Iceberg version mismatch.

### 5.10 Chapter Lab (Brief Version; See Lab 1 for the Full Version)

```bash
# Check the catalog, bucket layout, and published batch scripts (bootstrap is idempotent and can be rerun)
make bootstrap
gcloud storage ls "gs://${BUCKET}/"
gcloud storage ls "gs://${BUCKET}/pipelines/"
```

**Expected observations**: `make bootstrap` prints steps `[1/4]` through `[4/4]`; if the catalog already exists it prints `catalog already exists, skipping`; the bucket root shows the prefixes `bronze/`, `deadletter/`, `lakehouse/`, `pipelines/`, `temp/`; `pipelines/` contains `bronze_to_iceberg.py` and `iceberg_maintenance.py`.

### Chapter Summary and Self-Test Questions

**Summary**: GCS stores immutable objects, the Lakehouse REST Catalog stores and coordinates table metadata, Dataproc Serverless runs batch processing as the `lakehouse-batch` SA, and Scheduler -> Workflows handles scheduled submission and polling; the network uses a private VPC + Private Google Access; costs mainly come from GCS storage/requests and Dataproc DCUs; runtime, Spark, and Iceberg jars must be upgraded in matched pairs.

1. Why does `lakehouse-batch` need both `roles/biglake.editor` and the bucket's `roles/storage.objectAdmin`?
2. What is the purpose of the `x-goog-user-project` request header? What might happen if it is missing?
3. Why can daily ingest and weekly maintenance reuse the same Cloud Workflows? How are the tasks distinguished?
4. If you upgrade to Dataproc runtime 3.0 (corresponding to a newer Spark version), which places must be updated in sync?
5. Which factors drive up GCS request costs (Class A/B)? How can Iceberg maintenance reduce them?

---

## Chapter 6 Performance Tuning

> Level: L3 Production | Lab: table health inspection and before/after compaction comparison (see Chapter 10, Lab 3 / Lab 4)

### 6.1 Table Health Inspection with Metadata Tables

Measure before tuning. All the following SQL can be executed on Dataproc Serverless through Lab 3's `run_sql.py` (or in any Spark session that has the Iceberg dependencies).

```sql
-- 1) File count, average size, and row count (identify small files and partition skew)
SELECT partition,
       count(*) AS file_count,
       sum(record_count) AS rows,
       round(avg(file_size_in_bytes) / 1048576, 2) AS avg_mb,
       round(max(file_size_in_bytes) / 1048576, 2) AS max_mb
FROM lakehouse.silver.events.files
GROUP BY partition
ORDER BY file_count DESC
LIMIT 20;

-- 2) Data file / delete file composition (content: 0=data, 1=position delete, 2=equality delete)
SELECT content, count(*) AS files, sum(record_count) AS records
FROM lakehouse.silver.events.files
GROUP BY content;

-- 3) Recent snapshots and write volume (summary is map<string,string>)
SELECT snapshot_id, parent_id, operation, committed_at,
       summary['added-records'] AS added_records,
       summary['total-records'] AS total_records,
       summary['total-data-files'] AS total_data_files
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- 4) Metadata file count (locate metadata bloat)
SELECT count(*) AS metadata_versions,
       min(timestamp) AS first_commit,
       max(timestamp) AS last_commit
FROM lakehouse.silver.events.metadata_log_entries;

-- 5) Manifest count (planning overhead)
SELECT count(*) AS manifest_count,
       sum(added_data_files_count) AS added_files,
       sum(existing_data_files_count) AS existing_files
FROM lakehouse.silver.events.manifests;
```

| Metric | Healthy reference | Handling anomalies |
| --- | --- | --- |
| Files per partition | Single digits to a few dozen, with average size close to `target-file-size-bytes` (128MB) | Below 50% of the target and file count > `min-input-files` (5) -> run compaction |
| Delete file count | Should be close to 0 for a COW table | Many delete files appear -> check whether MOR is enabled and schedule a rewrite |
| Snapshot count / metadata versions | Constrained by the retention policy (7 days / last 5) | Keeps growing -> check whether the maintenance job is failing |
| Manifest count | Should not be too large relative to the file count (too many entries per manifest or too many files are both bad) | Many files -> compact first; fragmented manifests -> `rewrite_manifests` |

### 6.2 Compaction: Tuning `rewrite_data_files`

```sql
CALL lakehouse.system.rewrite_data_files(
    table => 'silver.events',
    strategy => 'binpack',
    options => map(
        'min-input-files', '5',
        'target-file-size-bytes', '134217728',
        'partial-progress.enabled', 'true',
        'max-concurrent-file-group-rewrites', '4'
    )
);
```

| Option | Default / repository value | Tuning advice |
| --- | --- | --- |
| `strategy` | `binpack` (default) | Use binpack first to converge file sizes; if filters often hit sorted columns and reads dominate, evaluate `sort` (requires the `sort_order` argument, at the cost of extra sorting) |
| `min-input-files` | repository `5` | Lower it to trigger rewrites more easily (good for very fragmented files); raise it to avoid low-benefit groups |
| `target-file-size-bytes` | repository `134217728` (Iceberg default 512MB) | Match the query pattern and partition size: if a partition's data volume is far below the target, there is no need to chase large files; 128-512MB is a common range |
| `max-file-group-size-bytes` | default 100GB | A single file group that is too large easily causes OOM/long tails; lower it for more balanced parallelism |
| `partial-progress.enabled` | repository `true` | Keep it enabled for long tasks; commits in batches according to `partial-progress.max-commits` (default 10), so completed parts survive failures |
| `max-concurrent-file-group-rewrites` | repository `4` | Lower it when Dataproc resources are limited or OOM occurs; raise it when resources are ample to shorten the window, at the cost of a wider conflict surface |
| `rewrite-job-order` | default `none` | Under data skew, use `bytes-desc` to process large partitions/file groups first |
| `where` | not set | Maintain large tables in batches by partition/date: `where => 'ts >= TIMESTAMP ...'` (paired with the maintenance time window) |
| `delete-file-threshold` | default `2147483647` (i.e., data files with delete files are not rewritten) | For MOR tables that need to materialize deletes, set it to `1` or a small threshold (see Section 8.3 PII deletion and MOR governance) |

```mermaid
flowchart TD
    A["Inspect the files and manifests metadata tables"] --> B{"Average file size per partition < 50% of target and file count > 5?"}
    B -->|"Yes"| C["Run rewrite_data_files binpack"]
    B -->|"No"| D["Skip compaction, record trends only"]
    C --> E["Re-check the files count and snapshot summary"]
    A --> F{"Are there delete files with content=1 or 2?"}
    F -->|"Yes"| G["Evaluate MOR governance: rewrite_data_files with delete-file-threshold, or switch back to COW"]
    A --> H{"Are snapshots / metadata_log_entries / manifests growing too fast?"}
    H -->|"Yes"| I["expire_snapshots + rewrite_manifests + remove_orphan_files"]
```

### 6.3 Snapshot Expiry and Orphan File Cleanup

- **`expire_snapshots`** (run weekly by the repository): removes old snapshots that are older than `older_than` (7 days) and outside the protection of `retain_last` (5 snapshots), deleting data files, delete files, manifests, and manifest lists exclusively referenced by those snapshots. Snapshots referenced by branches/tags never expire, and the `main` branch never expires.
- **Old `metadata.json` files**: every commit adds a new `metadata.json`. You can enable `write.metadata.delete-after-commit.enabled=true` in the table properties together with `write.metadata.previous-versions-max` (default 100) to delete earlier metadata files after commit; the repository does not currently set these two, so the number of metadata files grows linearly with commits (observe via `metadata_log_entries`) and can be enabled as the scale grows.
- **`remove_orphan_files`**: cleans up orphan files located in the table directory but **not referenced by the current metadata or any valid snapshot** (such as data files left by failed jobs, or old metadata files). By default it only cleans files older than 3 days (`older_than` defaults to 3 days) to avoid deleting files currently being written; it is recommended to inspect the list first with `dry_run => true`:

```sql
CALL lakehouse.system.remove_orphan_files(
    table => 'silver.events',
    older_than => TIMESTAMPADD(DAY, -3, current_timestamp()),
    dry_run => true
);
```

The repository's maintenance script **does not call** `remove_orphan_files` (it only compacts and expires snapshots); if you confirm that frequent failed retries accumulate orphan files, you can add this step to the maintenance flow (verify that the REST Catalog supports the corresponding stored procedure).

### 6.4 Partition and Sort Tuning

| Daily increment size | Recommended partition granularity | Notes |
| --- | --- | --- |
| < 1GB and queries do not filter by day | No partitioning or monthly | Avoid ending up with only a few small files per partition |
| 1-50GB | `days(ts)` (this repository's choice) | Queries filtering on the source column `ts` are pruned automatically |
| > 50GB or queries often filter by hour | `hours(ts)` + possibly `bucket` | Control the number of partitions to avoid metadata explosion |
| High-cardinality equality filters (such as `event_id`) | `bucket(N, event_id)` or sort order | The bucket count must match the data volume; an oversized N also creates small files |

**Rule of thumb to avoid over-partitioning**: the target data volume per partition should be at least several times the target file size (for example, hundreds of MB up to GBs). Partitions that are too small cause: file count explodes -> manifests grow -> planning slows down -> small-file compaction costs rise -> GCS request fees increase.

**Sort order**: if the main queries are equality/range filters on a column (for example `event_type`, `ts`), you can use `strategy => 'sort'` with a `sort_order` during compaction (because sorting is a global/within-partition reshuffle, it costs more than binpack, so run binpack first and then evaluate); you can also pin the sort order with Spark's `ALTER TABLE ... WRITE ORDERED BY` (requires the Iceberg SQL extensions).

### 6.5 Query and Scan Tuning

```mermaid
mindmap
  root((Slow queries))
    Too much data scanned
      Missing filters on source columns
      Partition granularity too coarse
      Too many small files
      Column statistics pruning not triggered
    Slow planning
      Too many manifests
      Metadata files keep growing
      Catalog cache not used
    Slow compute
      JOIN keys require large shuffles
      Data skew
      SELECT star reads extra columns
      Repeated computation not cached
```

| Area | Practice | Rationale |
| --- | --- | --- |
| Partition pruning | Always put filter conditions on the source column (such as `ts`), not on `days(ts)`; avoid wrapping source columns in functions (such as `date(ts) = ...`) which prevents projection | Inclusive projection of hidden partitioning |
| Column pruning and file-level pruning | Select only needed columns; leverage min/max statistics of columns such as `event_type`; if necessary set frequently filtered columns to `full` metrics | Parquet columnar reads + manifest column statistics |
| Manifest planning | Control file and manifest counts; use `rewrite_manifests` to merge small manifests when needed; watch `.manifests` | Planning only reads metadata; fewer manifests means faster planning |
| Catalog cache | The REST Catalog client caches table metadata by default (based on ETag/`If-None-Match`, degrading automatically when the server does not support it); repeated access to the same table within a short time can reuse it | Fewer repeated `loadTable` calls |
| JOIN strategy | Broadcast small dimension tables (`spark.sql.autoBroadcastJoinThreshold`, default 10MB); equi-join large tables on join keys; adjust join hints if necessary | Reduce shuffles |
| AQE | Spark 4.0 enables `spark.sql.adaptive.enabled` by default, coalescing small partitions and handling skewed joins at runtime; keep the default and tune the starting point via `spark.sql.shuffle.partitions` in combination with AQE | Spark official performance tuning documentation |
| Skew | Check join key distribution (such as hot `event_id`s); AQE skew join can mitigate; if the data itself is severely skewed, redesign the business key or use two-stage aggregation | Avoid long-tail tasks |
| Caching | Use `cache()`/`CACHE TABLE` when the same DataFrame is reused multiple times and its size is manageable; do not cache very large tables or one-off DataFrames | Trade memory for repeated computation |
| MERGE cost | The target table scan scale depends on the `ON` condition and statistics; equi-joins on `event_id` are usually full-table hash joins/shuffles, which get more expensive as the table grows; control the batch window and in-batch deduplication, and avoid frequent small-batch MERGEs | Section 4.4 |

> The `spark.table(args.table).count()` at the end of `bronze_to_iceberg.py` is a real table scan, used only to print the total row count. Once the data reaches the TB level, replace it with printing the snapshot summary of this MERGE (or remove it entirely), so the daily batch does not pay a full-table scan for one log line.

### 6.6 Write Tuning (Spark and Dataproc Side)

- **Write distribution**: when writing partitioned tables, Iceberg supports `write.distribution-mode` (`none` / `hash` / `range`), which controls whether to shuffle before writing so that data of the same partition lands in the same tasks; the repository does not set it explicitly, and the overhead is acceptable for small-batch MERGEs. When large-table MERGEs produce many small files, evaluate `hash`/`range`.
- **Compression and row groups**: `write.parquet.compression-codec=zstd` (repository); `write.parquet.row-group-size-bytes` defaults to 128MB and controls the Parquet row group size and intra-file skipping granularity; generally no change is needed.
- **Dataproc Serverless resources**: Serverless uses dynamic resource allocation; submission properties can tune `spark.dynamicAllocation.minExecutors` / `spark.dynamicAllocation.maxExecutors`, `spark.executor.cores`, `spark.executor.memory`, etc. (allowed keys depend on the runtime documentation). If the maintenance job hits driver OOM, first lower the number of concurrent file-group rewrites or shrink file groups, and only then increase driver memory.
- **Driver-side listing**: `list_recent_parquet` performs one `listStatus` on the bronze directory on the driver and filters file names on the driver; at the current 60s window and single-shard volume this is completely acceptable. If the window is later reduced to seconds or shards are added, consider switching to prefix-based paginated listing via the GCS API or introducing a bronze manifest table.
- **Streaming writes**: `ingest.py` exposes `--bronze_window_seconds` (default 60) and `--bronze_num_shards` (default 1). A larger window/fewer shards reduce the number of bronze files but increase batch latency and single-file size; the repository defaults are already paired with weekly maintenance.

### 6.7 Monitoring Table Health (Inspection Checklist)

| Frequency | Check | Command/SQL | Threshold and action |
| --- | --- | --- | --- |
| Daily | Whether batch processing and maintenance succeeded | `gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location=$REGION --limit=5` | Any FAILED -> follow the Runbook in Section 7.9 |
| Daily | Latest snapshot write volume and row count | Last 10 rows of `.snapshots` | Sudden jump/drop in rows -> check upstream and lookback |
| Weekly | File count and average file size | Aggregation query on `.files` | Average < 50% of target and file count > 5 -> compact |
| Weekly | Delete files | `.files` grouped by `content` | Many delete files on a COW table -> check MOR configuration |
| Weekly | Metadata and manifest counts | `.metadata_log_entries`, `.manifests` | Keeps growing -> check the expiry policy or enable metadata cleanup properties |
| Monthly | GCS capacity and object count | Cloud Monitoring / `gcloud storage du` (or the console) | Compare cost trends and evaluate retention days and cooling effects |
| Monthly | Compaction benefit | Compare `.files` and `.snapshots` before and after compaction | Adjust `min-input-files`, `target-file-size-bytes`, and the schedule |

### 6.8 Chapter Lab (Brief Version; See Lab 3 / Lab 4 for the Full Version)

```bash
# Record the file count before maintenance (use Lab 3's run_sql.py to run the .files aggregation query)
# Run the repository's maintenance job
make maintenance-run

# Check the maintenance job output (workflow logs / Dataproc batch logs)
gcloud dataproc batches list --region="$REGION" --limit=5
# Run the .files query again to compare
```

**Expected observations**: `rewrite_data_files` outputs the number of rewritten files/bytes; `expire_snapshots` outputs deleted file and snapshot counts; after compaction the file count drops and the average file size rises, and the snapshot count is limited to the range determined by `retain_last=5` or `retain_days=7`.

### Chapter Summary and Self-Test Questions

**Summary**: measure first with metadata tables (file count, size, delete files, snapshots, manifests), then tune accordingly: `rewrite_data_files` controls file layout, while `expire_snapshots`/`remove_orphan_files`/metadata cleanup properties control metadata and storage. On the query side, rely on partition pruning, column statistics, JOIN/AQE/caching; avoid over-partitioning and pointless full-table scans.

1. A partition has 800 small files averaging 2MB. Will the repository's maintenance script rewrite them? Which parameters determine the rewrite behavior and output sizes?
2. What do `partial-progress.enabled=true` and `max-concurrent-file-group-rewrites=4` affect respectively?
3. Why might a query `WHERE date(ts) = '2026-12-20'` fail to prune sufficiently? How should it be written?
4. `remove_orphan_files` only deletes files older than 3 days by default; why can't this be set to 0 days?
5. If a COW table inexplicably has many delete files, which configuration should you check first?

---

## Chapter 7 Production Operations

> Level: L3-L4 | Lab: backfill, rollback, and failure drills (see Chapter 10, Lab 5 / Lab 7 / Lab 8)

### 7.1 Scheduling and Run Orchestration

| Task | Trigger | Time (UTC) | What runs | Failure handling |
| --- | --- | --- | --- | --- |
| Daily ingest | Cloud Scheduler `${name_prefix}-daily-batch` | Default `15 2 * * *` (`batch_schedule`) | Workflow submits `bronze_to_iceberg.py` | Scheduler retries once (up to 300s); after fixing, run `make batch-run` |
| Weekly maintenance | Cloud Scheduler `${name_prefix}-iceberg-maintenance` | Default `0 3 * * 0` (`weekly_maintenance_schedule`) | Workflow submits `iceberg_maintenance.py` | Same as above, `make maintenance-run` |
| Always-on streaming | `make stream-deploy` submits Dataflow | 24x7 | Pub/Sub -> bronze + ClickHouse | Resubmission does not lose messages (Pub/Sub retains 7 days) |

Operations commands (excerpted from [operations.md](../../../docs/operations.md)):

```bash
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud workflows executions describe <EXECUTION_ID> \
  --workflow="lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION"
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataproc batches describe <BATCH_ID> --region="$REGION"
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50
```

### 7.2 Lookback and Deduplication Strategy

| Parameter | Repository default | Benefit | Risk/cost |
| --- | --- | --- | --- |
| `batch_lookback_hours` | `24` | Tolerates upstream delays and one failed-retry rerun | Larger -> scans more bronze files each run; smaller -> late files may miss the batch |
| In-batch deduplication | `dedupe_batch` | Reduces MERGE write amplification | When the same `event_id` has multiple records with the same `ts`, which one is kept is undetermined |
| Cross-batch idempotency | `MERGE` + `source.ts >= target.ts` | Overlapping windows can be rerun safely; out-of-order data never rolls back | `>=` still rewrites files when ts is equal (write amplification) |

**Judging late data and missed batches**: batch processing checks whether a file is inside the lookback by its **modification time** (`getModificationTime`), not by event time. Therefore:

- When Dataflow writes an event to a file, that moment becomes the file's modification time; even very old event times are read (for example, the test event in `make smoke` with `ts=1734652800123` is from 2024-12-20, but the file was just written, so it is still ingested);
- If batch processing fails for several consecutive days, old files beyond the lookback window will not be read by the next normal batch run — you must explicitly increase `--lookback-hours` for a backfill (Section 7.4 / Lab 7);
- `end_ms = now + 5 minutes` leaves headroom for clock skew between clusters, preventing "a file that was just written from being excluded because a clock runs slightly fast".

**Recommendation**: set the lookback to the combined value of "schedule period + maximum acceptable delay + one failure retry window". For example, with a daily schedule, up to 3 hours of upstream delay, and one failed run waiting until the next day to rerun -> at least 48 hours is safer; the cost is reading one more day of bronze files each run. The repository default of 24 hours assumes timely manual response each day; production should adjust it based on the actual delay distribution and SLA.

### 7.3 Concurrency and Commit Conflicts

- At any moment there is only one daily batch and one maintenance task (guaranteed by Scheduler); however, **a manual `make batch-run` may overlap with scheduled tasks**, and the Sunday 03:00 maintenance may also overlap with the batch starting at 02:15.
- Result of concurrency: Iceberg's optimistic concurrency + retries resolve the vast majority of conflicts automatically; `partial-progress` makes the maintenance task commit in batches, reducing the probability of conflicts.
- If conflict retries are exhausted and the job fails: the fix is usually just to rerun (MERGE is idempotent; rerunning compaction merely merges again). Do not start multiple large-scope compaction/expiry tasks concurrently.
- Architectural concurrency control: **streaming only writes bronze and never enters Iceberg**, which fundamentally eliminates contention between per-second writes and batch commits; if a second engine writing to Iceberg is introduced later (such as Flink CDC), partition isolation must be designed explicitly or commit retries relied upon, and it must be registered in the multi-engine trade-offs of Section 9.7.

### 7.4 Backfill and Replay from Bronze

Principle ([operations.md](../../../docs/operations.md) Section 3): **the bronze raw Parquet and the Iceberg table are sources of truth; ClickHouse is a derived layer**.

**Scenario A: routine catch-up run (within the window)**

```bash
# Just rerun; it is idempotent and the lookback covers the time range to catch up
make batch-run
```

**Scenario B: missed batches beyond the lookback (need a larger window)**

`make batch-run` always passes `--lookback-hours=24` (see `BATCH_ARGS` in [Makefile](../../../Makefile)). To enlarge the window, pass a custom JSON through Workflows (with the same structure as Terraform's `local.batch_workflow_args`):

```bash
# backfill.json (example: look back 168 hours)
cat > /tmp/backfill.json <<'EOF'
{
  "project_id": "your-gcp-project-id",
  "region": "asia-east1",
  "runtime_version": "2.3",
  "runtime_service_account": "lakehouse-batch@your-gcp-project-id.iam.gserviceaccount.com",
  "main_python_file_uri": "gs://your-gcp-project-id-lakehouse-dev/pipelines/bronze_to_iceberg.py",
  "batch_args": [
    "--catalog=lakehouse",
    "--warehouse=bl://projects/your-gcp-project-id/catalogs/lakehouse",
    "--project=your-gcp-project-id",
    "--bronze-path=gs://your-gcp-project-id-lakehouse-dev/bronze/events",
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
    "spark.sql.catalog.lakehouse.warehouse": "bl://projects/your-gcp-project-id/catalogs/lakehouse",
    "spark.sql.catalog.lakehouse.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    "spark.sql.catalog.lakehouse.header.x-goog-user-project": "your-gcp-project-id"
  }
}
EOF

gcloud workflows run "lakehouse-${ENVIRONMENT}-spark-batch" \
  --location="$REGION" --project="$PROJECT_ID" \
  --data="$(cat /tmp/backfill.json)"
```

> Tip: file names, bucket names, and the project ID must be replaced with actual values; a safer approach is to modify the lookback in the repository based on the `BATCH_WORKFLOW_DATA` variable in [Makefile](../../../Makefile) and run it, avoiding typos in hand-written JSON.

**Scenario C: full rebuild from bronze**: the script looks back by "file modification time" rather than filtering by partition, so a longer lookback scans more files. For ultra-long windows (months) of backfill, it is recommended to:

1. First confirm the read cost and latency caused by the bronze lifecycle (Nearline after 30 days, Coldline after 90 days);
2. Evaluate splitting the backfill into multiple smaller windows executed in batches (for example, one 168h window per week run in order) to reduce the impact of a single run's resources and failures;
3. If a complete rebuild is needed without affecting the online table, point `--table` to a new table (for example `lakehouse.silver.events_rebuild`), switch downstream after the backfill finishes, or verify whether the catalog supports renaming before replacing; [README.md](../../../README.md) already notes that catalog support for relevant operations/stored procedures must be verified on first deployment.

**ClickHouse backfill**: following the approach in [operations.md](../../../docs/operations.md) Section 3, use Dataflow to read bronze in bounded mode, or ClickHouse's `s3` table function (GCS S3 interoperability HMAC) for bulk import.

### 7.5 Snapshot Expiry Policy

Repository configuration: `--retain-days=7`, `--retain-last-snapshots=5` (corresponding to `iceberg_retain_days` / `iceberg_retain_last_snapshots` in [variables.tf](../../../infra/variables.tf)).

| Requirement | Impact | Recommendation |
| --- | --- | --- |
| Support arbitrary time travel/rollback within 7 days | Expiry window >= 7 days | Agree on RPO/rollback SLA with the business; pin key points in time with **tags** (snapshots referenced by tags are never expired) |
| Control storage and metadata cost | A larger window retains more old data files and metadata | Keep only the necessary days; do compaction and expiry in the same maintenance run |
| Avoid impacting long-running jobs and readers | Expiry may delete files exclusive to old snapshots | The expiry window should be clearly longer than the longest query/job duration; `expire_snapshots` never deletes files still referenced by a valid snapshot |
| Audit/accountability | Historical states remain queryable | If specific versions need long-term retention, use `create_tag`/`CREATE TAG` to pin snapshots instead of extending `retain-days` indefinitely |

### 7.6 Disaster Recovery

| Layer | Location | Protection | Recovery method |
| --- | --- | --- | --- |
| bronze raw events | `gs://<bucket>/bronze/events/` | GCS versioning (keeps 3 non-current versions) + lifecycle cooling | Restore from an object's historical version (`gcloud storage objects list --versions`, then `gcloud storage cp` with a specific generation) |
| Iceberg silver | `gs://<bucket>/lakehouse/` + Lakehouse REST Catalog | Snapshots + `expire_snapshots` (7 days / last 5) | Confirm via time travel -> `rollback_to_snapshot` or rerun from bronze (Section 7.4) |
| ClickHouse hot data | StatefulSet with dedicated PVCs | Multiple replicas + PDB in production; 90-day TTL | Replicas catch up automatically; or replay from bronze / `s3` import |
| Lost metadata entry | Table name mapping in the catalog | The underlying `metadata.json` still exists in GCS | If the catalog supports the `register_table` stored procedure, re-register using the latest valid `metadata.json`; otherwise recreate the table and backfill from bronze |

**Example of recovering an accidentally deleted GCS object**:

```bash
# List the historical versions of an object (including generation and non-current markers)
gcloud storage objects list --versions "gs://${BUCKET}/bronze/events/" | head -20

# Copy a specific generation back to the current object
gcloud storage cp \
  "gs://${BUCKET}/bronze/events/<file>.parquet#<GENERATION>" \
  "gs://${BUCKET}/bronze/events/<file>.parquet"
```

Note: versioning keeps only the 3 most recent non-current versions (the `ARCHIVED` deletion rule with `num_newer_versions=3`); if the same object is overwritten many times, earlier versions are cleaned up by the lifecycle rule.

**Recovery procedure for accidental deletion/corruption in Iceberg**:

1. Find the `snapshot_id` from before the mistake in `.snapshots` / `.history`;
2. Confirm the data is correct with a `VERSION AS OF <snapshot_id>` query;
3. Execute `CALL lakehouse.system.rollback_to_snapshot(table => 'silver.events', snapshot_id => <snapshot_id>)` (if the stored procedure is unavailable, export and overwrite back, or recompute from bronze);
4. If the mistake is already outside the retention window, you cannot roll back to an expired snapshot and can only rerun from bronze (increase the lookback or backfill in batches).

It is recommended to run a **recovery drill** before the first go-live in production: simulate an accidental `DELETE`, simulate a rollback failure after snapshot expiry, and simulate GCS object version recovery, recording the actual elapsed time (RTO) and data correctness.

### 7.7 Upgrades and Releases

- **Batch code**: `make publish-batch` (or `make bootstrap`) publishes the latest `pipelines/batch/*.py` to `gs://<bucket>/pipelines/`; the next scheduled or manual trigger takes effect immediately. Code should go through PR review together with Terraform/configuration changes.
- **Terraform**: review with `make tf-plan` -> `make tf-apply`; enable `deletion_protection=true` and remote state in production.
- **Streaming job**: compatible changes with `make stream-update`; incompatible changes: drain and then `make stream-deploy` (no message loss while Pub/Sub retains for 7 days).
- **Iceberg dependency upgrade**: change `dataproc_runtime_version` and `iceberg_spark_runtime` (plus the coordinates in `WORKFLOW_PROPERTIES` in the Makefile) as a pair; verify `batch-run` and `maintenance-run` in dev first (see 5.9).
- **Helm/ClickHouse**: `make pin-images` -> scan -> `helm upgrade`; roll back with `helm rollback clickhouse -n lakehouse`.

### 7.8 Observability

| Observable | Data source | What to watch |
| --- | --- | --- |
| Workflows executions | `gcloud workflows executions list/describe`, Cloud Logging | Failures/timeouts/parameter errors |
| Dataproc batches | `gcloud dataproc batches list/describe`, driver logs | Exit codes, Python exceptions, `[bronze-to-iceberg]`/`[maintenance]` lines in Spark logs |
| Lakehouse Catalog / GCS errors | Cloud Logging (4xx/403/409/5xx) | Permissions, quotas, commit conflicts |
| Table health | `.snapshots`/`.files`/`.metadata_log_entries`/`.manifests` | See the checklist in 6.7 |
| GCS bucket | Cloud Monitoring (object count, bytes, request count) | Small-file growth, storage cost, abnormal LISTs |
| Streaming pipeline | Cloud Monitoring alerts already configured for DLQ and subscription backlog ([monitoring.tf](../../../infra/monitoring.tf)), Dataflow metrics | DLQ messages, System Lag, worker count |
| Batch result trends | Recommended: export `lookback files` and `total rows` from `[bronze-to-iceberg]` log lines to log-based metrics | Sudden row count changes, abnormal file counts |

The existing Cloud Monitoring alerts only cover the DLQ and subscription backlog; the remaining items in the table above require log-based metrics/dashboards to be added as production requirements dictate.

### 7.9 Common Failure Runbook

| # | Symptom | Possible cause | Investigation and handling |
| --- | --- | --- | --- |
| 1 | Batch/maintenance fails immediately on start: `ClassNotFoundException`/`NoClassDefFoundError` (Iceberg/Spark classes) or Spark version incompatibility | runtime and Iceberg jar version mismatch; manual submission missed properties | Check the jar coordinates and runtime in `variables.tf` and `Makefile` (4.0_2.13 <-> runtime 2.3); for manual submissions confirm `--properties` includes `spark.jars.packages`, `spark.sql.extensions`, and all catalog properties; rerun |
| 2 | REST Catalog returns 401/403, `Permission denied` | `lakehouse-batch` lacks `roles/biglake.editor`; lacks bucket `objectAdmin`; `header.x-goog-user-project` not set; vended credentials header missing/unsupported | Check IAM and properties against 5.4; inspect the exact denial message in `gcloud logging read`; add the missing permission or `header.X-Iceberg-Access-Delegation` and rerun |
| 3 | Maintenance job exits non-zero, log says the stored procedure is unsupported/not found | REST Catalog does not yet support `rewrite_data_files` or `expire_snapshots` | Per [operations.md](../../../docs/operations.md) Section 7.5: split the steps and run only the supported procedure; or evaluate upgrading the catalog/engine version, and if necessary compact in batches as a Spark job |
| 4 | `MERGE` commit fails: conflict/retries exhausted | Concurrency with maintenance or other manual jobs; base snapshot expired | Wait for other tasks to finish and rerun (idempotent); avoid overlapping manual jobs; if necessary stagger the maintenance time and set the retention window longer than the longest job; confirm `commit.retry` parameters |
| 5 | Driver log says `lookback files: 0` but upstream really has events | Dataflow job not running/backlogged; wrong `--bronze-path`; lookback too small; files not yet flushed | Check the Dataflow job and subscription backlog; `gcloud storage ls gs://$BUCKET/bronze/events/` to confirm files and modification times; verify the pipeline with `make smoke`; increase the lookback if necessary |
| 6 | Time travel errors: snapshot/file not found | The snapshot has been cleaned up by `expire_snapshots` | Check `.snapshots` for available snapshots; recompute from bronze; if necessary pin key snapshots with tags and extend the retention policy |
| 7 | Maintenance job OOMs or takes extremely long | File groups too large, concurrent rewrites too high, single-partition data skew | Lower `max-concurrent-file-group-rewrites`, reduce `max-file-group-size-bytes`, use `where` to batch; increase driver/executor memory (Serverless properties) |
| 8 | Query planning is very slow, scans many files | Too many small files, too many manifests, missing source-column filters | Run compaction and `rewrite_manifests`; check that queries filter on source columns; inspect `.partitions`/`.files` for skew |
| 9 | Batch analysis fails after adding a new column | `INSERT *`/`UPDATE SET *` does not match source view columns | Update the `dedupe_batch` projection in `bronze_to_iceberg.py` in sync (add the nullable column), `make publish-batch`, and rerun; or revert the Schema change first |
| 10 | GCS read returns 404 | Object manually deleted or version/path mismatch | Restore from the GCS version or backfill from bronze; verify the bucket name/environment variables |

### 7.10 Chapter Lab (Brief Version)

- Backfill: build `backfill.json` as in 7.4 Scenario B, set `--lookback-hours` to 168, and compare `lookback files` and `total rows` in the driver log;
- Rollback: follow the steps in Section 4.7 to return to the previous snapshot and observe the `is_current_ancestor` changes in `.history` (full steps in Lab 5);
- Failure drill: deliberately submit a job with a wrong jar version, observe the error, and fix it per Runbook #1 (full steps in Lab 8).

### Chapter Summary and Self-Test Questions

**Summary**: scheduling consists of Scheduler -> Workflows -> Dataproc; lookback is based on file modification time, and missed batches require a larger window to backfill; optimistic concurrency lets most overlapping tasks succeed on retry; the snapshot retention policy determines the time travel window; bronze + GCS versioning + Iceberg snapshots form three layers of recovery capability; troubleshooting centers on five root-cause categories: version matching, IAM, catalog capabilities, concurrency, and resources.

1. Why can't `make batch-run` directly make up the data after "batches were missed for more than 24 hours"? How do you catch up?
2. With snapshots retained for 7 days and the last 5, if writes are extremely frequent on a given day (20 snapshots a day), what determines the actual rollback time window?
3. What does the GCS versioning lifecycle rule "keep only 3 non-current versions" mean for accidental-deletion recovery?
4. What can happen when the Sunday 03:00 maintenance overlaps with the daily batch? How do you reduce conflicts?

---

## Chapter 8 Security and Governance

> Level: L4 Expert | Lab: IAM boundary verification and deletion pattern validation (see Chapter 10, Lab 8)

### 8.1 Least-Privilege IAM and the Trust Chain

The repository creates an independent service account for each component, grants neither `roles/owner` nor `roles/editor`, and uses no static keys at runtime ([security.md](../../../docs/security.md) Section 5). The trust chain for scheduling and submission is as follows:

```mermaid
flowchart LR
    CS["Cloud Scheduler<br/>lakehouse-scheduler"] -->|"roles/workflows.invoker<br/>+ serviceAccountUser"| WF["Cloud Workflows<br/>lakehouse-orchestrator"]
    WF -->|"roles/dataproc.editor<br/>+ serviceAccountUser on batch SA"| DP["Dataproc Serverless<br/>runtime SA: lakehouse-batch"]
    DP -->|"roles/biglake.editor"| CAT["Lakehouse REST Catalog"]
    DP -->|"bucket objectAdmin"| GCS[("GCS bucket")]
    CAT -->|"vended credentials"| GCS
    DF["Dataflow<br/>lakehouse-streaming"] -->|"bucket objectAdmin<br/>+ Secret Accessor"| GCS
    CH["ClickHouse Pod<br/>lakehouse-clickhouse via WI"] -->|"bucket objectViewer"| GCS
```

Governance points:

- **Separation of submitter and runner**: Scheduler can only invoke Workflows; Workflows submits jobs with `roles/dataproc.editor` and runs as `lakehouse-batch` through `iam.serviceAccountUser`; `lakehouse-batch` only has `dataproc.worker`, `biglake.editor`, and bucket `objectAdmin`.
- **Minimal data-plane permissions**: ClickHouse only has read-only access to the bucket; Dataflow only reads the writer account secret; the only principal that can read the secret is `lakehouse-streaming`, and only the writer account secret.
- **Least privilege does not stop at "good enough"**: Grant Gatekeeper exactly "submit + actAs" permissions; do not hand the `lakehouse-batch` SA to humans for convenience.

### 8.2 Vended Credentials vs. End-User Credentials

| Dimension | vended-credentials (this repository) | end-user credentials (for comparison) |
| --- | --- | --- |
| Credential source | The Catalog returns short-lived, table-scoped `storage-credentials` in the `loadTable` response, downscoped from the caller's GCS permissions | The client accesses GCS directly with the caller's own identity; the Catalog issues no credentials |
| Access control point | The Catalog becomes the single entry point and can be refined by table/scope; clients need not hold long-lived bucket credentials | Access control depends entirely on the caller's IAM on GCS; the Catalog only manages metadata |
| Client requirements | Must support credential issuance and refresh (`GCSFileIO` + `iceberg-gcp-bundle`); requests carry the `X-Iceberg-Access-Delegation: vended-credentials` header; long-running jobs need credential refresh | Engines/clients must bring their own GCS authentication (ADC/Workload Identity); simpler configuration |
| Permission prerequisites | The caller needs both `roles/biglake.editor` and sufficient bucket permissions | The caller needs bucket object read/write permissions (effective directly, no downscoping) |
| Suitable scenarios | Multi-tenancy, centralizing control in the Catalog, temporary jobs accessing storage across boundaries | Trusted analytics environments, clients that do not support credential issuance, debugging and troubleshooting |

Operational notes:

- Credentials expire and long-running jobs need to refresh them: the REST protocol defines a table-level credentials endpoint (`GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials`); whether and how refresh happens depends on the client and catalog configuration. Never write vended credentials to logs or propagate them in error messages.
- If you need to narrow the access scope of a batch job, do not grant permissions to the whole project; instead use a dedicated SA + bucket-level/prefix-level IAM conditions, or have the catalog expose only the scope of that table.
- The repository already specifies `--credential-mode vended-credentials` when creating the catalog; do not change it arbitrarily, otherwise the trust chain and IAM matrix in 5.4 must be re-evaluated.

### 8.3 PII / GDPR Deletion Pattern

**Key insight**: `DELETE FROM`, `UPDATE`, and `MERGE` in Iceberg produce **new snapshots**; old snapshots and their files may still exist during the retention period. Under Merge-on-Read, a delete may only have written a delete file, and the sensitive rows in the original Parquet still sit on disk. Therefore "compliant physical deletion" is not one SQL statement but a combination of operations.

```mermaid
sequenceDiagram
    autonumber
    participant O as Ops/compliance job
    participant SP as Spark on Dataproc
    participant ICE as Iceberg tables and snapshots
    participant GCS as GCS objects and old versions
    O->>SP: DELETE FROM lakehouse.silver.events WHERE ...
    SP->>ICE: New snapshot (COW rewrites files or MOR writes delete files)
    O->>SP: Materialize deletes: COW already rewrote; MOR uses rewrite_data_files with delete-file-threshold=1
    SP->>ICE: Old data files are no longer referenced by the current snapshot
    O->>SP: expire_snapshots removes old snapshots and exclusive files
    SP->>GCS: Delete unreachable data/metadata objects
    O->>SP: remove_orphan_files cleans up leftover orphan files
    O->>GCS: Clean up old object versions containing raw payload and raw bronze files per retention policy
```

The complete deletion checklist for this repository:

| Location | Contains sensitive data? | How to handle |
| --- | --- | --- |
| `lakehouse.silver.events` (Iceberg) | Yes (`payload` is a raw JSON string; other columns may also contain PII) | After `DELETE FROM`, perform materialization + `expire_snapshots` + `remove_orphan_files`; under COW, MERGE/DELETE directly rewrite affected files, but expiring snapshots is still required |
| Iceberg historical snapshots and old metadata | Yes | Cleared by `expire_snapshots`; if tags/branches point to old snapshots containing the data, remove the references first |
| GCS object old versions | Yes (versioning is enabled, keeping 3 non-current versions) | Versioning means overwritten/deleted data files still exist in old versions; clean up by object version or set a shorter retention (the repository currently keeps 3 non-current versions) |
| `bronze/events/` raw Parquet | Yes (`payload` is written to disk verbatim) | bronze is append-only immutable raw data; row-by-row deletion requires rewriting objects or expiring everything via the lifecycle policy. For compliance scenarios, avoid sensitive fields entering the lake at the data contract layer, or use shorter retention/separate encryption keys for bronze |
| `deadletter/events/` JSONL | Possibly (records the raw text that failed parsing) | Clean up per retention policy; avoid writing raw text with sensitive fields to the dead letter queue |
| ClickHouse `lakehouse.events` | Yes (a derived copy, 90-day TTL) | Run `ALTER TABLE ... DELETE WHERE ...` (mutation) or wait for TTL; note that before `ReplacingMergeTree` merges, old versions may still reside in parts |
| Secret Manager / logs | Usually no business PII, but error logs may print raw messages | Review log field redaction and log retention periods |

**Deletion SQL examples**:

```sql
-- 1) Delete specific events (primary-key deletion, suitable for single "right to be forgotten" requests)
DELETE FROM lakehouse.silver.events WHERE event_id = 'e-123';

-- 2) If the table is Merge-on-Read, materialize delete files (write out new data files without the deleted rows)
CALL lakehouse.system.rewrite_data_files(
    table => 'silver.events',
    options => map('min-input-files', '1', 'delete-file-threshold', '1')
);

-- 3) Clean up old snapshots and files no longer referenced (this shortens the time travel window; evaluate per compliance requirements)
CALL lakehouse.system.expire_snapshots(
    table => 'silver.events',
    older_than => TIMESTAMPADD(DAY, -1, current_timestamp()),
    retain_last => 1
);

-- 4) Clean up orphan files (confirm with dry_run first)
CALL lakehouse.system.remove_orphan_files(table => 'silver.events', dry_run => true);
```

> Compliant deletion drastically shortens the time travel window and increases operational cost: it is recommended to separate "routine data deletion" (logically effective or near-real-time, acceptable to the business) from "statutory physical deletion" (which requires a dedicated process, approvals, and audit records). The former uses ordinary DELETE + periodic expiry; the latter uses an independent runbook.

### 8.4 Auditing

- **Control plane and data plane auditing**: Admin Activity in Cloud Audit Logs is enabled by default; GCS Data Access and BigQuery/Lakehouse Data Access logs may not be enabled by default and must be explicitly enabled per compliance requirements, with Log Sinks configured for long-term retention ([security.md](../../../docs/security.md) Section 6).
- **Iceberg data version auditing**: the `summary` of `.snapshots` (such as `spark.app.id`, `added-records`, `total-records`), `.history` (`is_current_ancestor`), and `.metadata_log_entries` can answer "when and by which operation the data changed"; the operator identity must be correlated with Cloud Logging / Dataproc job records.
- **Change auditing**: changes to Terraform, Helm, and batch scripts should all go through PR + CI (unit tests, `pip-audit`, `terraform fmt/validate`, `helm lint`); IAM and network changes require Code Owner review.
- **Minimum disclosure**: when troubleshooting, avoid writing full `payload` or raw events into tickets, screenshots, or logs; `gcloud logging read` results are likewise governed by log access permissions.

### 8.5 CMEK and VPC Service Controls Extensions

| Capability | Current status | Implementation notes |
| --- | --- | --- |
| **CMEK** | Not enabled by default (reserved in [security.md](../../../docs/security.md) Section 6) | Configure Cloud KMS keys for the GCS bucket, Secret Manager, GKE node disks, and ClickHouse PVCs (StorageClass); grant `roles/cloudkms.cryptoKeyEncrypterDecrypter` to the GCS/Compute service agents; rehearse recovery when rotating or disabling keys |
| **VPC Service Controls** | Not enabled by default | Put GCS, Lakehouse/BigLake, Pub/Sub, Dataflow, Dataproc, and Artifact Registry inside a service perimeter; **also** explicitly configure an in-perimeter `networkUri`/`subnetworkUri` for Dataproc Serverless (currently using the default network, see 5.5), and confirm Private Google Access and that the Dataflow subnet is reachable within the perimeter |
| **Binary Authorization** | Optional (`enable_binary_authorization`) | Only allow deployment of GKE images after signing/attestation |
| **Data Access logs** | Enable per compliance | GCS Data Access and BigLake/BigQuery Data Access logs significantly increase log volume; evaluate cost and retention |
| **Network isolation** | Already in place | Private GKE nodes, private control plane, Internal LB, NetworkPolicy, Cloud NAT; ClickHouse currently communicates in plaintext within the VPC — add TLS or PSC before crossing VPCs/hybrid cloud |

### 8.6 Governance Conventions

- **Naming**: catalog `lakehouse`, namespace `silver`, table `events`; lab/temporary data goes into a separate namespace (such as `sandbox`) with an assigned cleanup owner.
- **Table properties are the contract**: `format-version=2`, `write.format.default=parquet`, and `write.parquet.compression-codec=zstd` are written into DDL reviews; changes require compatibility evaluation.
- **Schema change process**: DDL changes, batch scripts (`dedupe_batch` projection), downstream (ClickHouse/BI), and the data contract document are reviewed and released together.
- **Retention policy**: changes to `iceberg_retain_days` and `iceberg_retain_last_snapshots` must state their impact on time travel, compliant deletion, and cost.
- **Column-level security**: Iceberg itself does not provide column-level permission control; fine-grained access control is implemented by the query engine/platform (such as BigQuery row/column access policies, Lakehouse catalog permissions) or by views/masking layers. Do not treat "the table has no sensitive columns" as a governance conclusion — `payload` is an arbitrary JSON string and sensitive data may hide inside it.

### 8.7 Chapter Lab (Brief Version; See Lab 8 for the Full Version)

- Run `DELETE FROM ... WHERE event_id = ...` on the `sandbox` table, then use `.files` and `.snapshots` to observe that the old snapshot still exists and the row count changes; then run `expire_snapshots` and observe `.snapshots` converge.
- Use `gcloud projects get-iam-policy $PROJECT_ID --flatten="bindings[].members" --filter="bindings.members:lakehouse-"` to verify each SA's grants match the table in 5.4.

### Chapter Summary and Self-Test Questions

**Summary**: IaC-managed least-privilege SAs and two-level `serviceAccountUser` delegation form the trust chain; vended credentials make the catalog the access control point, but require the caller to hold both catalog permissions and bucket permissions; lawful/PII deletion must cover Iceberg snapshots, GCS object versions, bronze raw data, and ClickHouse derived copies; auditing requires enabling data access logs and making good use of Iceberg metadata; CMEK/VPC-SC require additional network and key configuration.

1. Why is executing only `DELETE FROM lakehouse.silver.events WHERE event_id = 'e-123'` insufficient for "right to be forgotten" physical deletion requirements?
2. Under vended credentials, why does `lakehouse-batch` still need bucket `objectAdmin` permissions?
3. Before enabling VPC Service Controls, which network configuration risk in this repository must be checked?
4. What data version audit information does Iceberg provide? What is still missing to reconstruct "who did what and when"?

---

## Chapter 9 Expert Topics

> Level: L4 Expert | Lab: REST protocol observation and multi-engine verification (see the `EXPLAIN` and `.manifests` queries in Chapter 10, Lab 3)

### 9.1 REST Catalog Protocol: Endpoints and Call Flow

The value of the REST Catalog is: **putting catalog logic on the server side and exposing any engine through a unified HTTP API**. The server owns the commit logic, which enables server-side conflict resolution, multi-table transactions, credential vending, and remote signing; clients no longer write `metadata.json` themselves and swap pointers. Connection flow (using the Iceberg Java client as an example):

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (Spark / RESTCatalog)
    participant S as REST Catalog server
    participant G as Object storage (GCS)
    C->>S: GET /v1/config?warehouse=...
    S-->>C: defaults / overrides (e.g. prefix) / endpoints
    C->>S: GET /v1/{prefix}/namespaces/silver/tables/events<br/>X-Iceberg-Access-Delegation: vended-credentials
    S-->>C: metadata-location + metadata + config (including storage-credentials)
    C->>G: read metadata.json / manifest list / manifests / data files
    C->>S: POST /v1/{prefix}/namespaces/silver/tables/events (requirements + updates)
    S->>S: validate requirements and apply updates
    S->>G: write the new metadata.json / manifest files
    S-->>C: 200 with the new metadata
```

Common endpoints (full definitions in the REST Catalog OpenAPI):

| Method and path | Purpose |
| --- | --- |
| `GET /v1/config` | Get server defaults, mandatory overrides (such as `prefix`), and the list of supported endpoints |
| `GET /v1/{prefix}/namespaces`, `POST .../namespaces` | List/create namespaces (pagination supported) |
| `GET /v1/{prefix}/namespaces/{namespace}` | Read namespace properties |
| `GET /v1/{prefix}/namespaces/{namespace}/tables`, `POST .../tables` | List/create tables (`stage-create` supports staging) |
| `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}` | `loadTable`: returns the metadata location, metadata, and storage configuration (including vended credentials) |
| `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}` | Commit table changes (requirements + updates) |
| `DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}` | Drop a table (`purgeRequested` controls whether data is cleaned up) |
| `POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics` | Client-reported scan/commit metrics |
| `POST /v1/{prefix}/transactions/commit` | Optional atomic multi-table commit |
| `GET .../tables/{table}/credentials` | Get/refresh table-level short-lived storage credentials (used when credentials expire) |
| `POST /v1/{prefix}/namespaces/{namespace}/register`, `POST /v1/{prefix}/tables/rename` | Register a table from an existing metadata file, rename a table (availability depends on whether the server declares support) |

BigLake/Lakehouse adaptation points: the endpoint is fixed at `https://biglake.googleapis.com/iceberg/v1/restcatalog`; `warehouse` is `bl://projects/<project>/catalogs/<catalog>`; the quota project is specified via `header.x-goog-user-project`; the credential mode is fixed to `vended-credentials` when the catalog is created. Clients can enable server-side scan planning with `scan-planning-mode=server` (requires server support) or use `If-None-Match`/`ETag` to cache table metadata and reduce repeated downloads.

### 9.2 Commit Conflicts and Retry Mechanisms

The two parts of a REST commit ([REST Catalog Protocol](https://iceberg.apache.org/docs/latest/rest-protocol/)):

- **requirements**: preconditions for the commit to hold, such as "the current branch still points to the snapshot-id I read", "the current schema id is unchanged", "the table UUID matches";
- **updates**: the actual changes, such as `add-snapshot`, `set-snapshot-ref`, `add-schema`, `set-current-schema`, `add-spec`, `set-default-spec`, `set-properties`, etc.

The server validates the requirements one by one: if all hold, it applies the updates and writes new metadata; if any fails, it rejects the commit; the client refreshes the table metadata (calls `loadTable` again) and **replays the changes on the latest metadata** before retrying.

```mermaid
sequenceDiagram
    autonumber
    participant A as Writer A (daily batch)
    participant C as REST Catalog
    participant B as Writer B (maintenance compaction)
    B->>C: commit snapshot S2 based on S1
    C-->>B: 200 OK, current snapshot = S2
    A->>C: commit snapshot S1' based on S1 (requirement: current-snapshot-id = S1)
    C-->>A: 409 Conflict (current is not S1)
    A->>C: loadTable, read S2 and the new metadata
    A->>A: replan/replay updates (parent snapshot becomes S2)
    A->>C: commit (requirement: current-snapshot-id = S2)
    C-->>A: 200 OK, current snapshot = S3
```

Retry-related configuration and mechanisms:

- Table properties `commit.retry.num-retries` (default 4), `commit.retry.min-wait-ms` (default 100), `commit.retry.max-wait-ms` (default 60000), and `commit.retry.total-timeout-ms` (default 30 minutes) control client retry backoff; different engines may provide additional engine-side configuration.
- **Idempotent retries**: if a response is lost (network timeout) but the server actually committed, a blind retry may apply the change twice. When the REST protocol declares support on the server side via `idempotency-key-lifetime`, the client attaches an `Idempotency-Key` header to write requests; when retrying with the same key, the server returns the original result instead of applying the change again.
- **Reducing the conflict surface**: `partial-progress.enabled=true` in `rewrite_data_files` splits compaction into multiple small commits, shortening the interval between single commits; avoid starting multiple concurrent compactions/deletions on the same table; stagger the maintenance schedule and batch processing.
- **Failure semantics**: a job whose conflict retries are exhausted fails and exits, but because the data files were written as unreachable orphan files, the table is not corrupted; just rerun (MERGE is idempotent). Orphan files left by failed jobs can be cleaned up with `remove_orphan_files`.

### 9.3 Sequence Numbers and the Order of Delete File Application

- Each successful commit is assigned an increasing sequence number and writes a new snapshot; on commit retries the sequence number is reassigned. Manifests, data files, and delete files **inherit the sequence number of the snapshot they belong to** (new entries are written as `null` and filled in from the manifest's sequence number when read; when existing files are written to a new manifest, the inherited sequence number is made concrete).
- **position delete**: applies to data files whose sequence number is **less than or equal to** its own sequence number (it can delete rows written in the same commit).
- **equality delete**: applies to data files whose sequence number is **strictly less than** its own sequence number (avoiding wrongly deleting rows newly inserted with the same key in the same commit).
- During reads, the planner pairs matching data files with applicable delete files and filters by position/value; the delete file's own column statistics can be used for pruning (for example, an equality delete on `event_id` only applies to files that may contain that value).
- In the `.entries` metadata table you can directly see each manifest entry's `status` (0=existing, 1=added, 2=deleted), `snapshot_id`, `sequence_number`, `file_sequence_number`, and `readable_metrics`, which is a powerful tool for investigating "why was a row deleted / not deleted".

### 9.4 Scan Planning Internals

```mermaid
flowchart TD
    A["loadTable gets the current snapshot and metadata"] --> B["Read the snapshot's manifest list"]
    B --> C["Use each manifest's partition summary for first-level pruning"]
    C --> D["Read matching manifest files in parallel"]
    D --> E["Filter entries by file partition values and status"]
    E --> F["Use column-level min/max/null counts etc. for third-level pruning"]
    F --> G["Resolve delete files and pair them with applicable data files"]
    G --> H["Generate the FileScanTask list, split by split_offsets"]
    H --> I["Spark distributes FileScanTasks to Executors to read Parquet"]
```

- **split_offsets**: row group start offsets recorded when writing Parquet, allowing one file to be split into multiple parallel read tasks (`read.split.open-file-cost`, `read.split.target-size`, and other table properties control splitting cost and target size).
- **Planning parallelism**: manifest files are processed in parallel as planning inputs (on the Spark side this is controlled by thread-pool settings such as `read.planning-thread-pool-size`; the default is fine. Parameter names may change between versions, so rely on the documentation for the version in use).
- **Server-side scan planning**: the REST protocol supports interfaces like `PlanTableScan`, where the server performs planning and returns tasks to the client in batches while the client polls and cancels; it suits scenarios with very large metadata where server-side caching/indexing is desirable, provided the server declares support (see 9.1).
- **`EXPLAIN` verification**: running `EXPLAIN EXTENDED` on a query in Spark shows Iceberg's scan plan (such as the filter, snapshot id, and scanned file statistics in the `BatchScan` node), which is a way to confirm pruning effectiveness without actually reading data.

### 9.5 Format v3 Highlights

| Capability | Description | Implication for this repository |
| --- | --- | --- |
| New data types | Nanosecond timestamps (with/without time zone), `unknown`, `variant` (semi-structured), `geometry`, `geography` | Evaluate when event volume is huge and nanosecond precision or native semi-structured storage is needed; currently `payload` is a JSON string, and `variant` could reduce parsing but requires engine support |
| Column default values | New columns can declare defaults, returned when reading old files | Eases the pain of "adding a `NOT NULL` column requires backfilling"; but requires a v3 table + engine support |
| Multi-argument transforms | Partition and sort transforms can accept multiple arguments | Enables more complex partitioning strategies (requires engine support) |
| Row lineage | Tracks the origin of rows (such as row ID/parent row ID) | More valuable for incremental materialized views, CDC, and auditing scenarios |
| Binary deletion vectors | Deletion sets stored as compact binary structures (replacing/supplementing position delete files) | Lower metadata and scan overhead in MOR scenarios; still requires engine and catalog support |
| Table encryption keys | Table-level encryption metadata | Fine-grained encryption compliance scenarios |

Upgrade caveat: **format versions cannot be downgraded**; before enabling v3, confirm that the Iceberg version on the Dataproc runtime/Spark side, the catalog (whether it allows v3 tables and supports the relevant stored procedures), and all reading engines support it. The repository stays on v2, which is the safe choice that prioritizes "multi-engine compatibility".

### 9.6 Maintenance as a Service

Making maintenance a service means: **not humans connecting to clusters to run SQL, but an automated process with scheduling, observability, idempotency, conflict control, and rollback boundaries**. This repository already has a prototype:

| Capability | Repository status | Evolution direction |
| --- | --- | --- |
| Scheduling | Scheduler triggers Workflows weekly | Shorten to daily or rolling per-table partition maintenance once data reaches the TB level ([operations.md](../../../docs/operations.md) Section 6) |
| Compaction | `rewrite_data_files` binpack 128MB, partial commits | Loop over multiple tables, slice partitions via `where`, set `delete-file-threshold` for MOR tables |
| Expiry | `expire_snapshots` 7 days / 5 snapshots | Protect key versions with tags, configure different retention policies per table, enable metadata cleanup properties |
| Orphan cleanup | Not included | Periodic `remove_orphan_files` (with `dry_run` first) |
| Manifest governance | Not included | `rewrite_manifests` once files stabilize |
| Observability | Driver logs print procedure output | Output JSON metrics to Cloud Logging/Monitoring, alert on file counts/compaction failures |
| Conflict control | Staggered schedules + `partial-progress` + idempotent reruns | Table-level locks/queues (self-built), maintenance window conventions, avoiding concurrent maintenance |

Managed products may offer optimizations such as automatic compaction and automatic expiry; whether to replace the self-built maintenance flow should be based on the product's latest documentation and compatibility. On top of the open Iceberg REST Catalog interface, a self-built maintenance flow can migrate across engines and managed forms — this is why this repository chose "auditable, portable explicit maintenance jobs".

### 9.7 Multi-Engine Integration and Trade-Offs

```mermaid
flowchart LR
    CAT["Lakehouse REST Catalog<br/>single source of metadata"]
    subgraph WRITERS["Writes and maintenance"]
        SP["Spark / Dataproc<br/>MERGE + maintenance jobs"]
        FL["Flink / PyIceberg<br/>optional streaming writes"]
    end
    subgraph READERS["Query engines"]
        BQ["BigQuery<br/>Iceberg external table or managed table"]
        TR["Trino / Presto<br/>Iceberg connector"]
        CHQ["ClickHouse<br/>iceberg table function"]
    end
    SP --> CAT
    FL --> CAT
    BQ --> CAT
    TR --> CAT
    CAT --> GCS[("GCS lakehouse/")]
    CHQ -.->|"reads metadata and data files directly by path"| GCS
```

| Engine | Read | Write/maintenance | Integration points | Trade-offs |
| --- | --- | --- | --- | --- |
| Spark (this repository) | Yes (including time travel, metadata tables, incremental reads) | Yes (MERGE, stored procedures, compaction/expiry) | REST catalog + `iceberg-spark-runtime` + `iceberg-gcp-bundle` | Most complete feature set; the "maintenance workhorse" in a multi-engine architecture; Dataproc Serverless bills on demand |
| BigQuery | Yes | Depends on the table type (Iceberg external tables are read-only; BigQuery managed tables/tables written by BigQuery have other constraints) | Iceberg external tables support the v2 spec (including merge-on-read) with metadata unified through the Lakehouse catalog; or use Lakehouse catalog tables as BigQuery tables | Good for analytics and BI; external tables are read-only, while writes and management stay with Spark/managed table mechanisms; note differences in metadata/permission models |
| Trino / Presto | Yes | Trino supports writes and some maintenance | Iceberg connector; when connecting to the BigLake metastore REST catalog, configure authentication parameters such as `iceberg.rest-catalog.security=GOOGLE` per Trino documentation | Strong for interactive low-latency queries; requires operating a cluster; version support for v3/newer procedures varies |
| ClickHouse | Yes (read-only) | No (the table function is read-only) | The `iceberg`/`icebergS3` table functions read metadata and Parquet directly (GCS requires S3 interoperability HMAC or corresponding storage support); newer versions also evolve catalog integration, so rely on the version in use | The repository already has a ClickHouse serving layer; the table function is useful for reconciliation/sampling; not suitable as the primary write or maintenance engine |
| Flink / PyIceberg | Yes | Yes (capabilities vary by version) | Flink supports MOR/equality deletes; PyIceberg supports the REST catalog | Direct streaming writes introduce continuous commits and delete files, requiring more complex compaction and conflict governance |

**Multi-engine architecture principles**:

1. **Single ownership for writes/maintenance**: assign each table a single "maintenance engine" (Spark batch in this repository); other engines should read only or write agreed partitions, avoiding concurrent rewrites and maintenance conflicts.
2. **Format version is the intersection**: the table format version, types, and delete mode must be supported by all required engines; confirm engine by engine before enabling v3.
3. **Confirm the credential mode per client**: vended credentials, `X-Iceberg-Access-Delegation`, and `x-goog-user-project` are configured differently across clients; during troubleshooting, first distinguish "catalog metadata access failure" from "GCS data access failure".
4. **Reader consistency**: all engines read the same snapshot semantics from the same REST Catalog; however, caching and metadata refresh timing differ between engines, so "write and immediately query across engines" may see a slightly older version (affected by cache/snapshot planning time).

### 9.8 Chapter Lab (Brief Version)

- Protocol observation: when submitting a query/write, inspect requests to `biglake.googleapis.com` in Cloud Logging (if data access logs are enabled) or observe REST requests in driver logs; query `sequence_number` and `file_sequence_number` in `.entries` to verify the rules in 9.3;
- Multi-engine comparison: read the same table with a ClickHouse `iceberg` table function or a BigQuery external table, and compare row counts with Spark query results (when the environment has the corresponding configuration).

### Chapter Summary and Self-Test Questions

**Summary**: the REST Catalog protocol unifies metadata access and commits into an HTTP API; the server validates requirements and writes new metadata, supporting credential vending, idempotent retries, server-side scan planning, and table caching; sequence numbers determine the scope of delete files; v3 introduces new types, defaults, row lineage, and deletion vectors; sharing one table across engines requires unified maintenance ownership, format version, and credential policy.

1. What roles do the `overrides` and `endpoints` returned by `GET /v1/config` play respectively?
2. In a REST commit, what are requirements and updates? What does the client do after the server rejects the commit?
3. Why do position delete and equality delete have different requirements on data file sequence numbers?
4. What is the difference between server-side and client-side scan planning? What are the conditions for enabling it?
5. If you want to introduce Flink real-time writes to Iceberg in this repository, which additional mechanisms must be designed?

---

## Chapter 10 Hands-on Labs

> All labs are executed in **bash / Cloud Shell**; you need to have exported the environment variables from Section 0 and completed `make tf-apply && make bootstrap`. The labs run against real GCP resources, so watch the cost and run "Lab Cleanup" when finished.
>
> The labs use exactly the same Dataproc runtime 2.3 and Iceberg properties as the repository's [orchestration.tf](../../../infra/orchestration.tf).

### 10.0 Lab Prerequisites: Shared Variables and Submission Conventions

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
export CATALOG_ID=lakehouse
export RUNTIME_SA="lakehouse-batch@${PROJECT_ID}.iam.gserviceaccount.com"
export WAREHOUSE="bl://projects/${PROJECT_ID}/catalogs/${CATALOG_ID}"
export PROPS="spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1,spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,spark.sql.defaultCatalog=${CATALOG_ID},spark.sql.catalog.${CATALOG_ID}=org.apache.iceberg.spark.SparkCatalog,spark.sql.catalog.${CATALOG_ID}.type=rest,spark.sql.catalog.${CATALOG_ID}.uri=https://biglake.googleapis.com/iceberg/v1/restcatalog,spark.sql.catalog.${CATALOG_ID}.warehouse=${WAREHOUSE},spark.sql.catalog.${CATALOG_ID}.io-impl=org.apache.iceberg.gcp.gcs.GCSFileIO,spark.sql.catalog.${CATALOG_ID}.header.x-goog-user-project=${PROJECT_ID}"
export LAB_DIR="$HOME/iceberg-lab"
mkdir -p "$LAB_DIR"
```

The submitter identity (the user running `gcloud`) must be able to submit Dataproc Serverless batches and use `$RUNTIME_SA` (`roles/dataproc.editor` + `iam.serviceAccountUser` on `lakehouse-batch`; a project Owner in a dev environment usually already satisfies this).

| Lab | Topic | Main commands/files | Chapter |
| --- | --- | --- | --- |
| Lab 1 | Environment and Catalog pre-check | `make bootstrap`, `gcloud storage ls` | Chapter 5 |
| Lab 2 | bronze -> silver end to end | `make smoke`, `make batch-run` | Chapters 1, 4 |
| Lab 3 | Metadata table inspection (PySpark script) | `run_sql.py` + `gcloud dataproc batches submit pyspark` | Chapters 2, 6 |
| Lab 4 | Maintenance job: compaction + snapshot expiry | `make maintenance-run` | Chapters 4, 6 |
| Lab 5 | Time travel and rollback | `run_sql.py` | Chapters 4, 7 |
| Lab 6 | Schema evolution and hidden partitioning | `run_sql.py` | Chapter 3 |
| Lab 7 | Backfill (enlarging the lookback) | `gcloud workflows run` + custom JSON | Chapter 7 |
| Lab 8 | Failure injection and Runbook drill | `gcloud dataproc batches submit pyspark` | Chapters 7, 8 |

---

### Lab 1 Environment and Catalog Pre-check

**Goal**: confirm that Terraform resources, the catalog, the bucket layout, and batch scripts are ready; understand the idempotent behavior of `make bootstrap`.

```bash
# 1) Run bootstrap idempotently (create the catalog, ensure the ClickHouse password version, publish batch scripts)
make bootstrap

# 2) Inspect the bucket root layout and scripts
gcloud storage ls "gs://${BUCKET}/"
gcloud storage ls "gs://${BUCKET}/pipelines/"

# 3) If your local gcloud supports it, inspect the catalog (otherwise run gcloud components update first, or use Cloud Console)
gcloud biglake iceberg catalogs list --project="$PROJECT_ID"
```

**Expected observations**:

- On the second run of `make bootstrap`, the output says `catalog already exists, skipping` and `secret already has a version, skipping`, and both scripts are uploaded again;
- The bucket root shows `bronze/`, `deadletter/`, `lakehouse/`, `pipelines/`, `temp/` (if the streaming job has already run);
- `pipelines/` contains `bronze_to_iceberg.py` and `iceberg_maintenance.py`;
- If the `gcloud biglake` subcommand does not exist, refer to the "Known limitations" in [README.md](../../../README.md): update the Cloud SDK and then verify the catalog create/describe commands in a real project.

---

### Lab 2 bronze -> silver End to End

**Goal**: walk through "publish an event -> Dataflow writes bronze -> batch MERGE into Iceberg", and verify batch idempotency.

```bash
# 0) Prerequisite: the streaming job is already running; if not, run make stream-deploy (requires local streaming requirements installed)

# 1) Publish a test event (event_id=smoke-1, ts=1734652800123, i.e. 2024-12-20 00:00:00 UTC)
make smoke

# 2) Wait at least 60 seconds (bronze fixed window), then inspect the bronze files
sleep 70
gcloud storage ls "gs://${BUCKET}/bronze/events/" | head

# 3) Trigger the daily ingest (the first run automatically creates the lakehouse.silver namespace and the events table)
make batch-run

# 4) Run it again to verify idempotency
make batch-run

# 5) Inspect execution records
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud dataproc batches list --region="$REGION" --limit=5
```

**Expected observations**:

- Each `make batch-run` produces the following lines in the driver log:
  - `[bronze-to-iceberg] lookback files: N` (N >= 1);
  - `[bronze-to-iceberg] merged into lakehouse.silver.events, total rows: M`;
- After the second run, `total rows` does not double due to duplicate `event_id`s (`event_id=smoke-1` exists in only one row);
- The table is partitioned by `days(ts)`: `smoke-1` has `ts` = 2024-12-20, so it lands in the corresponding day partition, yet because batch processing looks back by **file modification time**, it is still ingested (this is the behavior discussed in Section 7.2);
- Note: LOOKBACK only counts direct child files under `gs://<bucket>/bronze/events/` ending with `.parquet`; when no files exist the log shows `lookback files: 0` and then exits normally.

---

### Lab 3 Metadata Table Inspection (PySpark Script, Submitted to Dataproc Serverless)

**Goal**: write and submit a standalone PySpark script that uses the **same `--properties`** as the repository jobs, to observe snapshots, files, manifests, and the metadata log through metadata tables.

**1) Write the lab helper script `$LAB_DIR/run_sql.py`** (not part of the repository; for lab use only):

```python
"""Helper script for running arbitrary Iceberg SQL on Dataproc Serverless (see Chapter 10 of the course for usage)."""
import argparse

from pyspark.sql import SparkSession


def parse_args():
    parser = argparse.ArgumentParser(description="iceberg lab sql runner")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    parser.add_argument("--sql", required=True, help="Multiple SQL statements separated by semicolons")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = (
        SparkSession.builder.appName("iceberg-lab-sql")
        .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
        .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
        .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
        .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
        .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
        .config("spark.sql.defaultCatalog", args.catalog)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        for stmt in [s.strip() for s in args.sql.split(";") if s.strip()]:
            print(f"\n>>> {stmt}", flush=True)
            result = spark.sql(stmt)
            if result.columns:
                result.show(50, truncate=False)
            else:
                result.collect()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
```

**2) Upload the script and define the submission function**:

```bash
gcloud storage cp "$LAB_DIR/run_sql.py" "gs://${BUCKET}/temp/lab/run_sql.py"

submit_sql() {
  gcloud dataproc batches submit pyspark "gs://${BUCKET}/temp/lab/run_sql.py" \
    --region="$REGION" \
    --version=2.3 \
    --service-account="$RUNTIME_SA" \
    --properties="$PROPS" \
    -- \
    --catalog="$CATALOG_ID" \
    --warehouse="$WAREHOUSE" \
    --project="$PROJECT_ID" \
    --sql="$1"
}
```

**3) Run the inspection SQL**:

```bash
submit_sql "
SELECT snapshot_id, parent_id, operation, committed_at,
       summary['added-records'] AS added_records,
       summary['total-records'] AS total_records,
       summary['total-data-files'] AS total_data_files
FROM lakehouse.silver.events.snapshots
ORDER BY committed_at;

SELECT partition, count(*) AS files, sum(record_count) AS rows,
       round(avg(file_size_in_bytes) / 1048576, 2) AS avg_mb
FROM lakehouse.silver.events.files
GROUP BY partition ORDER BY files DESC;

SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
FROM lakehouse.silver.events.history
ORDER BY made_current_at;

SELECT timestamp, file, latest_snapshot_id, latest_sequence_number
FROM lakehouse.silver.events.metadata_log_entries
ORDER BY timestamp;

SELECT count(*) AS manifests FROM lakehouse.silver.events.manifests;

SELECT status, sequence_number, file_sequence_number
FROM lakehouse.silver.events.entries
LIMIT 20
"
```

**Expected observations**:

- `snapshots`: each `MERGE` from Lab 2 corresponds to one snapshot with `operation = overwrite`, and `parent_id` forms a chain; `summary` includes `added-records`, `total-records`, and `total-data-files`;
- `files`: `content = 0` (data files); each file carries the partition value `{2024-12-20}` (the day of the smoke event) and record count; the average file size may be very small (only one event), exactly the scenario that later compaction addresses;
- `history`: the current snapshot has `is_current_ancestor = true`;
- `metadata_log_entries`: one row per commit, recording the new `metadata.json` path and the latest snapshot id/sequence number at that time;
- `entries`: shows `status`, `sequence_number`, and `file_sequence_number` (useful for understanding 9.3).

---

### Lab 4 Maintenance Job: Compact Small Files + Expire Snapshots

**Goal**: create multiple small files and multiple snapshots, run the repository's maintenance job, and observe the effects of compaction and expiry.

```bash
# 1) Produce several more writes (publish events with unique event_ids each time, wait for bronze to flush, then run batch processing)
for i in 1 2 3; do
  gcloud pubsub topics publish "lakehouse-${ENVIRONMENT}-events-raw" --project="$PROJECT_ID" \
    --message="{\"event_id\":\"lab4-${i}\",\"event_type\":\"page_view\",\"ts\":1734740000000,\"source\":\"lab\",\"payload\":{\"page\":\"/p${i}\"}}"
done
sleep 70
make batch-run

# 2) Inspect before maintenance: file count, snapshot count
submit_sql "SELECT count(*) AS files, round(avg(file_size_in_bytes)/1048576, 3) AS avg_mb FROM lakehouse.silver.events.files; SELECT count(*) AS snapshots FROM lakehouse.silver.events.snapshots;"

# 3) Run the repository maintenance job (rewrite_data_files + expire_snapshots)
make maintenance-run

# 4) Inspect after maintenance
submit_sql "SELECT count(*) AS files, round(avg(file_size_in_bytes)/1048576, 3) AS avg_mb FROM lakehouse.silver.events.files; SELECT count(*) AS snapshots FROM lakehouse.silver.events.snapshots; SELECT snapshot_id, operation, committed_at FROM lakehouse.silver.events.snapshots ORDER BY committed_at;"
```

**Expected observations**:

- The `maintenance-run` driver log prints `[maintenance] rewrite_data_files: [...]` and `[maintenance] expire_snapshots: [...]`, including rewritten/deleted file counts (such as `rewritten_data_files_count`, `deleted_data_files_count`, `deleted_manifest_files_count`; exact fields depend on the current Iceberg version's output);
- If the number of small files satisfies `min-input-files=5` and they are in one file group, the `files` count drops and `avg_mb` rises after compaction (target 128MB, but when the total data volume is tiny, a single file is still far smaller than 128MB);
- Because there are very few snapshots, `expire_snapshots` may not delete any snapshots within the 7 days/last 5 range (`retain_last=5` protects the last 5 snapshots); this is expected behavior;
- If the job fails because a stored procedure is unsupported: record the error and handle it per Runbook #3 in Section 7.9 (you can keep only the supported procedures first, or contact the platform to confirm catalog capabilities).

---

### Lab 5 Time Travel and Rollback

**Goal**: understand snapshot isolation, time travel queries, and how rollback affects `.history`.

```bash
# 1) Inspect the current snapshots and note the latest snapshot_id (call it NEW_ID)
submit_sql "SELECT snapshot_id, parent_id, operation, committed_at FROM lakehouse.silver.events.snapshots ORDER BY committed_at;"

# 2) Write a new payload for the same event_id to produce a new snapshot (smoke-1 gets a larger ts)
gcloud pubsub topics publish "lakehouse-${ENVIRONMENT}-events-raw" --project="$PROJECT_ID" \
  --message='{"event_id":"smoke-1","event_type":"smoke","ts":1734825600123,"source":"lab","payload":{"ok":"updated"}}'
sleep 70
make batch-run

# 3) Inspect the latest snapshot (call it LATEST_ID) and the current data
submit_sql "SELECT snapshot_id, parent_id, operation, summary['added-records'] AS added, summary['total-records'] AS total FROM lakehouse.silver.events.snapshots ORDER BY committed_at; SELECT event_id, payload FROM lakehouse.silver.events WHERE event_id = 'smoke-1';"

# 4) Time-travel to an old snapshot before the rollback (replace <OLD_ID> with an earlier snapshot id from the chain printed in the previous step)
submit_sql "SELECT event_id, payload FROM lakehouse.silver.events VERSION AS OF <OLD_ID> WHERE event_id = 'smoke-1';"

# 5) Roll back to the old snapshot (confirm the catalog supports this stored procedure)
submit_sql "CALL lakehouse.system.rollback_to_snapshot(table => 'silver.events', snapshot_id => <OLD_ID>);"

# 6) Verify the current data and history
submit_sql "SELECT event_id, payload FROM lakehouse.silver.events WHERE event_id = 'smoke-1'; SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor FROM lakehouse.silver.events.history ORDER BY made_current_at;"
```

**Expected observations**:

- The time travel query returns the old payload `{"ok":true}`, while the current table returns the new payload `{"ok":"updated"}`;
- After the rollback, the current table again returns the old payload; the rolled-back snapshot in `history` has `is_current_ancestor = false` (the documentation notes that a rollback leaves two snapshots with the same parent, one of which is not a current ancestor);
- If `rollback_to_snapshot` reports unsupported: record the Runbook and fall back to "read from the old snapshot and overwrite it back" or recompute from bronze; this should be verified before going live in a real project.

---

### Lab 6 Schema Evolution and Hidden Partitioning

**Goal**: verify on a standalone lab table that Schema evolution does not rewrite data and that hidden partitioning splits automatically by `days(ts)`.

```bash
# 1) Create the lab table and write two events on different dates
submit_sql "
CREATE NAMESPACE IF NOT EXISTS lakehouse.sandbox;
CREATE TABLE IF NOT EXISTS lakehouse.sandbox.events_lab (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    ts TIMESTAMP NOT NULL,
    source STRING NOT NULL,
    payload STRING NOT NULL
) USING iceberg PARTITIONED BY (days(ts))
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd');
INSERT INTO lakehouse.sandbox.events_lab VALUES
  ('lab-1', 'page_view', TIMESTAMP '2026-12-19 10:00:00', 'web', '{\"url\":\"/home\"}'),
  ('lab-2', 'click',     TIMESTAMP '2026-12-20 11:00:00', 'app', '{\"btn\":\"buy\"}');
SELECT event_id, ts FROM lakehouse.sandbox.events_lab;
"

# 2) Add a column and write new data, then query the old data (device is NULL for old rows)
submit_sql "
ALTER TABLE lakehouse.sandbox.events_lab ADD COLUMN device STRING;
INSERT INTO lakehouse.sandbox.events_lab VALUES
  ('lab-3', 'click', TIMESTAMP '2026-12-20 12:00:00', 'web', '{\"btn\":\"cart\"}', 'ios');
SELECT event_id, device FROM lakehouse.sandbox.events_lab ORDER BY event_id;
SELECT partition, record_count, file_size_in_bytes FROM lakehouse.sandbox.events_lab.files ORDER BY partition;
SELECT * FROM lakehouse.sandbox.events_lab.partitions;
"

# 3) Demonstrate field id tracking: rename a column (historical files are read under the new column name)
submit_sql "
ALTER TABLE lakehouse.sandbox.events_lab RENAME COLUMN source TO src;
SELECT event_id, src FROM lakehouse.sandbox.events_lab ORDER BY event_id;
"

# 4) Clean up the lab table
submit_sql "DROP TABLE lakehouse.sandbox.events_lab; DROP NAMESPACE IF EXISTS lakehouse.sandbox CASCADE;"
```

**Expected observations**:

- After adding the column, queries work **without** rewriting files, and `device` is `NULL` for `lab-1` and `lab-2`;
- The `partition` column in `files` reflects `days(ts)`: two partitions, 2026-12-19 and 2026-12-20, with the new `lab-3` in the same day partition as `lab-2`;
- The `partitions` metadata table aggregates file count/record count by partition;
- After renaming `source` -> `src`, old data still reads correctly (field id tracking, independent of column names);
- Note: verify whether `DROP TABLE` requires catalog support, and whether objects remain after cleanup (you can check using the `remove_orphan_files` approach).

---

### Lab 7 Backfill (Enlarging the Lookback)

**Goal**: backfill bronze files beyond the default 24-hour window through custom Workflow parameters.

```bash
# 1) Inspect bronze files and modification times to determine the start of the backfill window
gcloud storage ls -l "gs://${BUCKET}/bronze/events/" | head -20

# 2) Generate the backfill JSON (example: look back 168 hours; replace project, bucket, and SA with actual values)
cat > "$LAB_DIR/backfill.json" <<EOF
{
  "project_id": "${PROJECT_ID}",
  "region": "${REGION}",
  "runtime_version": "2.3",
  "runtime_service_account": "${RUNTIME_SA}",
  "main_python_file_uri": "gs://${BUCKET}/pipelines/bronze_to_iceberg.py",
  "batch_args": [
    "--catalog=${CATALOG_ID}",
    "--warehouse=${WAREHOUSE}",
    "--project=${PROJECT_ID}",
    "--bronze-path=gs://${BUCKET}/bronze/events",
    "--table=${CATALOG_ID}.silver.events",
    "--lookback-hours=168"
  ],
  "properties": {
    "spark.jars.packages": "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.defaultCatalog": "${CATALOG_ID}",
    "spark.sql.catalog.${CATALOG_ID}": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.${CATALOG_ID}.type": "rest",
    "spark.sql.catalog.${CATALOG_ID}.uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
    "spark.sql.catalog.${CATALOG_ID}.warehouse": "${WAREHOUSE}",
    "spark.sql.catalog.${CATALOG_ID}.io-impl": "org.apache.iceberg.gcp.gcs.GCSFileIO",
    "spark.sql.catalog.${CATALOG_ID}.header.x-goog-user-project": "${PROJECT_ID}"
  }
}
EOF

# 3) Run the backfill through the workflow (same workflow as make batch-run in the Makefile, just different data)
gcloud workflows run "lakehouse-${ENVIRONMENT}-spark-batch" \
  --location="$REGION" --project="$PROJECT_ID" \
  --data="$(cat "$LAB_DIR/backfill.json")"

# 4) Compare row counts and snapshots after the backfill
submit_sql "SELECT count(*) AS rows FROM lakehouse.silver.events; SELECT snapshot_id, operation, summary['added-records'] AS added, summary['total-records'] AS total FROM lakehouse.silver.events.snapshots ORDER BY committed_at DESC LIMIT 5;"
```

**Expected observations**:

- `lookback files: N` in the backfill job log is larger than usual (because the 168-hour window covers all files under bronze/events modified within 7 days);
- Because `MERGE` is idempotent, `total rows` does not inflate from repeated merging; the snapshot count increases by one `overwrite` snapshot;
- Bronze files older than 7 days may already have been transitioned to Nearline by the lifecycle rule (after 30 days), increasing read time and cost; if the backfill needs to cover earlier data, evaluate whether the data still exists (after 90 days it becomes Coldline, still readable but slower and more expensive);
- Note that the script lists only the single directory level of `bronze/events/` and filters by modification time; if the bronze volume is very large, the backfill window should be processed in batches rather than all at once.

---

### Lab 8 Failure Injection and Runbook Drill (Including Security Boundary Verification)

**Goal**: reproduce two typical failure classes within a controlled scope, practice diagnosis and recovery, and verify least-privilege IAM.

**A. Dependency version mismatch (Runbook #1 drill)**

```bash
# Deliberately use Iceberg runtime coordinates that do not match runtime 2.3 (Spark 4.0 / Scala 2.13)
BAD_PROPS="${PROPS/spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1/spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1}"

gcloud dataproc batches submit pyspark "gs://${BUCKET}/temp/lab/run_sql.py" \
  --region="$REGION" --version=2.3 \
  --service-account="$RUNTIME_SA" \
  --properties="$BAD_PROPS" \
  -- \
  --catalog="$CATALOG_ID" --warehouse="$WAREHOUSE" --project="$PROJECT_ID" \
  --sql="SELECT 1"
```

**Expected observations**: the batch fails, and the driver log shows exceptions such as class-not-found/version incompatibility/Scala binary incompatibility (the exact exception text varies by Spark version). Handling: confirm that the jar coordinates in `variables.tf` and `Makefile` match `dataproc_runtime_version`, and resubmit with the correct `$PROPS` to succeed.

**B. Querying a nonexistent snapshot (diagnostic exercise)**

```bash
submit_sql "SELECT count(*) FROM lakehouse.silver.events VERSION AS OF 1;"
```

**Expected observations**: an error reports that the snapshot cannot be found (similar to `Cannot find snapshot with ID 1`). Handling: query `.snapshots` to find a valid snapshot id; if the needed historical snapshot has already been cleaned up by `expire_snapshots`, you can only recompute from bronze.

**C. Security boundary verification (Chapter 8)**

```bash
gcloud projects get-iam-policy "$PROJECT_ID" \
  --flatten="bindings[].members" \
  --filter="bindings.members:lakehouse-" \
  --format="table(bindings.role,bindings.members)" | sort
```

**Expected observations**: against the matrix in Sections 5.4 / 8.1, confirm that `lakehouse-batch` only has `roles/biglake.editor`, `roles/dataproc.worker`, and bucket-level `storage.objectAdmin`; `lakehouse-scheduler` only has `workflows.invoker` and `serviceAccountUser` on the orchestrator; `lakehouse-clickhouse` only has read-only bucket access and Workload Identity bindings; there are no `roles/owner`/`roles/editor`. If extra permissions are found, record them as remediation items.

**(Optional) D. Compliant deletion drill**: on the `sandbox` table from Lab 6, run `DELETE FROM ... WHERE event_id = ...`, observe the changes in `.snapshots`/`.files`, then run `expire_snapshots` (with `retain_last => 1` and `older_than` set to 1 day ago) and compare; understand the full chain "logical delete -> materialize -> expire -> clean up object versions" (Section 8.3). Never casually run `expire_snapshots` on a production table to shorten the window.

---

### 10.9 Lab Cleanup

```bash
# Check batch and streaming jobs (to avoid ongoing billing)
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataflow jobs list --region="$REGION" --status=active
# If the streaming job is no longer needed:
# gcloud dataflow jobs drain <JOB_ID> --region="$REGION"

# Clean up temporary lab scripts (the 7-day lifecycle rule for temp/ also deletes them automatically)
gcloud storage rm "gs://${BUCKET}/temp/lab/run_sql.py"

# Destroy the entire dev environment (the data bucket has force_destroy=false and will not be deleted)
# make tf-destroy
```

---

### Chapter Summary

The 8 labs cover every critical path of the course: pre-check (Lab 1) -> end-to-end ingest and idempotency (Lab 2) -> metadata table observation (Lab 3) -> maintenance compaction and expiry (Lab 4) -> time travel and rollback (Lab 5) -> Schema evolution and hidden partitioning (Lab 6) -> backfill (Lab 7) -> failures and security boundaries (Lab 8). After completing the labs you should be able to answer on your own: which files currently make up the table, when and how the data changed, how to shorten or extend the recovery window, how to recover from conflicts and failures, and where the boundaries lie when multiple engines share the same table.

---

## Appendix A Answers to Self-Test Questions

**Chapter 1**

1. A directory is not a table: there are no transactions or atomic commits (failures leave half-finished files), no concurrency control for writes, no versions/time travel, Schema and partition evolution require rewrites, and planning relies on inefficient LISTs and small files (any three points count).
2. It decouples second-level writes from Iceberg commit conflicts; bronze enables replay/recompute; idempotent batch processing centralizes deduplication and merging to ensure correctness.
3. Hidden partitioning solves "hard partition evolution and queries having to be aware of partition columns"; `days(ts)` lets day-based queries scan only relevant partitions and, together with maintenance, controls file sizes.
4. Benefits: lower scan volume and cost; risks: if upstream delay or failure reruns exceed the window, data is missed, requiring a backfill with a larger lookback.

**Chapter 2**

1. `metadata.json` -> manifest list -> manifest files -> data/delete files; the manifest list layer prunes by partition summaries, and the manifest layer prunes by file partition values and column statistics.
2. A hierarchical index allows reading only the matching parts; the top level stays small and fast; a single overly large file would become a bottleneck for planning and commits.
3. Columns are identified by field id, so old files lacking the column read as `NULL`; a `NOT NULL` column has no default in v2 and cannot satisfy the constraint from old files directly — you need a nullable column + backfill (or a v3 default).
4. Project partition predicates grouped by `spec_id` separately (`days(ts)` / `hours(ts)`), prune each, and then merge the `FileScanTask`s.

**Chapter 3**

1. position delete applies to data files with `seq <= its own seq`; equality delete only applies to data files with `seq < its own seq`, to avoid wrongly deleting rows with the same key newly inserted in the same commit.
2. `days(ts)`; `hours(ts)` produces about 24x more partitions, each partition's files become very small when the hourly increment is small, file and manifest counts inflate, and planning and small-file problems worsen.
3. No; the repository defaults to `write.merge.mode=copy-on-write`, so MERGE rewrites affected data files. To switch to MOR: set `write.merge.mode`/`write.update.mode`/`write.delete.mode=merge-on-read`.
4. The manifest list only carries manifest-level partition summaries (pruning on partition fields); `event_type` is not a partition column, so pruning mainly relies on manifest/file-level column statistics.

**Chapter 4**

1. No; in-batch deduplication + `MERGE ON event_id` hits existing rows and only overwrites on the same `event_id` when `source.ts >= target.ts`.
2. Duplicate events within the same batch keep only the latest one, reducing write amplification and nondeterminism; the result is nondeterministic when the same `event_id` has multiple different payloads with the same `ts`.
3. Commits intermediate results in batches, preserving progress on failure and reducing rework; it also shortens the conflict window per commit.
4. Compacting first makes the old small files no longer referenced by the new snapshot, so the subsequent expiry can clean them; in reverse, old small files are still referenced by unexpired snapshots and must wait another round.
5. The DDL, the `dedupe_batch` projection (add the nullable new column), downstream consumers (ClickHouse/BI), and the data contract; if it is `NOT NULL`, backfill first.

**Chapter 5**

1. `biglake.editor` is used for catalog metadata access and commits; vended credentials are downscoped from the caller's bucket permissions, and data file reads/writes happen directly on GCS, so bucket `objectAdmin` is also required.
2. It specifies the quota/billing project for REST requests; if missing, requests may be rejected or counted against the wrong quota.
3. The workflow takes the script URI, runtime, arguments, and Spark properties all as input parameters; the two schedules only need to pass different JSON.
4. `dataproc_runtime_version`, `iceberg_spark_runtime`, `iceberg_gcp_bundle`, plus `runtime_version` and jar coordinates in `WORKFLOW_PROPERTIES` in the Makefile; also verify catalog/stored procedure compatibility.
5. Many small files, many snapshot/metadata objects, frequent LISTs, many files scanned; compaction reduces files, expiry cleans old objects, enable metadata cleanup properties, reasonable retention and query pruning.

**Chapter 6**

1. Yes, it triggers (800 > 5); `min-input-files`, `target-file-size-bytes`, `max-file-group-size-bytes`, concurrency, and partial-progress determine the rewrite behavior and output; the premise is that the catalog supports this procedure.
2. partial-progress: commits intermediate results in batches, reducing rework and the conflict window; `max-concurrent-file-group-rewrites`: number of parallel file groups, affecting speed, resources, and conflict surface.
3. Wrapping source columns in functions prevents partition predicate projection; write a range condition such as `ts >= TIMESTAMP '...' AND ts < TIMESTAMP '...'`.
4. To avoid deleting in-flight/uncommitted files; 0 days would treat files currently being written as orphans and delete them, potentially corrupting the table.
5. Check whether the table properties were set to merge-on-read (`write.merge.mode`/`write.update.mode`/`write.delete.mode`) or whether an MOR writer was introduced.

**Chapter 7**

1. lookback filters by file modification time, so old files beyond the window are not selected; backfill by passing a JSON with a larger `--lookback-hours` through Workflows (or backfill in batches).
2. Constrained by both "last 5 snapshots" and "7 days": the last 5 are kept even if older than 7 days, but anything older than 7 days is deleted; with 20 snapshots a day, the last 5 cover only about 6 hours, so the actual rollback window is about 6 hours.
3. Once an object is overwritten more than 3 times, the earliest versions are cleaned up; if not, the 3 most recent old versions are still recoverable; otherwise you can only rebuild from bronze/other backups.
4. Commit conflicts may occur (retry or failure); reduce the impact through staggered schedules, less concurrency, partial-progress, and idempotent reruns after failure.

**Chapter 8**

1. `DELETE` only creates a new snapshot; old snapshots and files remain during the retention period; under MOR the table's data files still retain the original rows (plus delete files); you also need to materialize deletes, expire snapshots, clean GCS old versions, bronze raw data, and ClickHouse copies.
2. Because vended credentials are issued by downscoping the caller's own bucket permissions, the caller itself must first hold the corresponding GCS access permissions.
3. Dataproc Serverless currently does not explicitly set a network and uses the project's default network; before putting it inside a service perimeter, configure an in-perimeter network and confirm Private Google Access.
4. You can inspect `.snapshots` (operation type, summary, spark.app.id), `.history` (whether a current ancestor), and `.metadata_log_entries` (metadata changes); there is no direct record of the operator identity, which must be correlated with Cloud Audit Logs / Dataproc job records.

**Chapter 9**

1. `overrides` are server-mandated overrides of client configuration (such as `prefix` prepended to subsequent paths); `endpoints` tells the client which endpoints/features are supported, and the client enables or disables features accordingly.
2. requirements are precondition checks for the commit to hold (such as current snapshot/schema id/UUID); updates are metadata changes (such as add-snapshot, set-snapshot-ref). After rejection, the client refreshes metadata, replays changes, and retries.
3. position delete can delete rows written in the same commit (`<=`); if equality delete allowed the same commit it would wrongly delete rows with the same key just inserted, so it requires `seq <` the data file's sequence number.
4. Client-side planning has the client read the manifest list/manifests to generate tasks; server-side planning is executed by the server, which returns tasks and can centralize caching/optimization; it requires the server to declare the relevant endpoints and configuring the scan planning mode.
5. Need: Flink's catalog/authentication and vended credentials support, delete files and compaction strategy for continuous writes, ownership and concurrency coordination with batch maintenance, target format version/engine compatibility, and observability and rollback plans.

---

## Appendix B Glossary

| Term | Abbreviation / alias | Definition |
| --- | --- | --- |
| Table Format | - | Open specification defining table metadata, snapshots, and file layout (Iceberg) |
| Catalog | - | Manages the mapping from table names to the current metadata location and coordinates commits |
| Namespace | - | A grouping of tables (like a database) |
| Metadata file | metadata.json | Top-level table metadata: Schema, partitioning, snapshot pointers, properties |
| Snapshot | - | The complete set of files of the table at a commit instant |
| Manifest List | - | Lists the manifests referenced by a snapshot with partition summaries (Avro) |
| Manifest File | - | Records path, partition, statistics, and status of data/delete files (Avro) |
| Data File | - | Columnar data files such as Parquet |
| Delete File | - | position delete / equality delete (v2) |
| Sequence Number | - | Commit-level increasing number determining the scope of delete files |
| Hidden Partitioning | - | Partitions are defined by transforms of source columns; queries filter only source columns |
| Partition Spec | - | Set of partition fields (source column + transform) with a `spec_id` |
| Sort Order | - | Sort convention when writing data, helps pruning |
| Snapshot Isolation | - | Readers always see one consistent snapshot |
| Optimistic Concurrency | - | Write files first, commit metadata later; validate conflicts at commit and retry |
| Copy-on-Write | COW | Rewrites affected data files on update/delete |
| Merge-on-Read | MOR | Appends delete files on update/delete and merges them at read time |
| Compaction | - | Merges small files and materializes deletes via `rewrite_data_files` |
| Snapshot Expiry | - | Removes old snapshots and exclusive files via `expire_snapshots` |
| Orphan File | - | A leftover file not referenced by any metadata/valid snapshot |
| Vended Credentials | - | Catalog issues short-lived, table-scoped storage credentials to clients |
| Service Account | SA | GCP workload identity; one per component in this repository |
| Private Google Access | - | The path for private subnets to reach Google APIs |
| Lakehouse Runtime Catalog | - | Google Cloud's new name for the former BigLake Metastore (REST Catalog endpoint unchanged) |
| Managed Service for Apache Spark | - | The new brand name of the product that includes Dataproc Serverless |

---

## Appendix C Official References and Repository File Index

### C.1 Apache Iceberg

| Topic | Link |
| --- | --- |
| Table specification (v1/v2/v3, sequence numbers, row-level deletes, optimistic concurrency) | <https://iceberg.apache.org/spec/> |
| REST Catalog API specification | <https://iceberg.apache.org/rest-catalog-spec/> |
| REST Catalog protocol (config discovery, commit protocol, credential vending, idempotent retries, server-side scan planning) | <https://iceberg.apache.org/docs/latest/rest-protocol/> |
| REST Catalog OpenAPI YAML | <https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml> |
| Iceberg documentation (1.10.1, matching this repository) | <https://iceberg.apache.org/docs/1.10.1/> |
| Spark queries (time travel, metadata tables, incremental reads) | <https://iceberg.apache.org/docs/1.10.1/spark-queries/> |
| Spark writes (INSERT/OVERWRITE/MERGE INTO) | <https://iceberg.apache.org/docs/latest/spark-writes/> |
| Spark procedures (rewrite_data_files, expire_snapshots, remove_orphan_files, rollback) | <https://iceberg.apache.org/docs/1.10.1/spark-procedures/> |
| Spark configuration | <https://iceberg.apache.org/docs/latest/spark-configuration/> |
| Partitioning and hidden partitioning | <https://iceberg.apache.org/docs/1.10.1/partitioning/> |
| Schema and partition evolution | <https://iceberg.apache.org/docs/1.10.1/evolution/> |
| Reliability and concurrent writes | <https://iceberg.apache.org/docs/1.10.1/reliability/> |
| Performance and scan planning | <https://iceberg.apache.org/docs/1.10.1/performance/> |
| Release notes | <https://iceberg.apache.org/releases/> |

### C.2 Google Cloud

| Topic | Link |
| --- | --- |
| Lakehouse introduction | <https://cloud.google.com/lakehouse/docs/introduction> |
| How Lakehouse works | <https://cloud.google.com/lakehouse/docs/lakehouse-basics> |
| About Lakehouse runtime catalog (formerly BigLake Metastore) | <https://cloud.google.com/lakehouse/docs/about-lakehouse-catalogs> |
| Configuring the Iceberg REST Catalog endpoint and credential vending | <https://cloud.google.com/lakehouse/docs/lakehouse-iceberg-rest-catalog> |
| Using Lakehouse catalogs and BigQuery tables | <https://cloud.google.com/lakehouse/docs/lakehouse-catalog-tables> |
| Managed Service for Apache Spark (Serverless) overview | <https://cloud.google.com/managed-spark/docs/serverless-overview> |
| Submitting Spark batches (`gcloud dataproc batches submit pyspark`) | <https://cloud.google.com/managed-spark/docs/guides/spark-batch> |
| Serverless runtime library versions and upgrades | <https://cloud.google.com/managed-spark/docs/release-notes/serverless-library-upgrades> |
| Managed Service for Apache Spark tiers (DCU billing) | <https://cloud.google.com/managed-spark/docs/tiers> |
| BigQuery Iceberg external tables | <https://cloud.google.com/bigquery/docs/iceberg-external-tables> |
| Cloud Storage storage classes | <https://cloud.google.com/storage/docs/storage-classes> |
| Cloud Storage pricing | <https://cloud.google.com/storage/pricing> |
| Object versioning | <https://cloud.google.com/storage/docs/object-versioning> |
| Object Lifecycle Management | <https://cloud.google.com/storage/docs/lifecycle> |
| Cloud Audit Logs | <https://cloud.google.com/logging/docs/audit> |
| VPC Service Controls overview | <https://cloud.google.com/vpc-service-controls/docs/overview> |

### C.3 Other Engines

| Topic | Link |
| --- | --- |
| Apache Spark 4.0 documentation | <https://spark.apache.org/docs/4.0.0/> |
| Spark SQL performance tuning (including AQE) | <https://spark.apache.org/docs/4.0.0/sql-performance-tuning.html> |
| Trino Iceberg connector | <https://trino.io/docs/current/connector/iceberg.html> |
| Trino metastores (including BigLake metastore configuration) | <https://trino.io/docs/current/object-storage/metastores.html> |
| ClickHouse Iceberg integration | <https://clickhouse.com/docs/en/integrations/iceberg> |
| ClickHouse iceberg table function reference | <https://clickhouse.com/docs/reference/functions/table-functions/iceberg> |

### C.4 Repository File Index

| File | Purpose | Course chapters |
| --- | --- | --- |
| [README.md](../../../README.md) | Architecture, quick start, data contract, known limitations | Chapters 1, 4, 5 |
| [docs/operations.md](../../../docs/operations.md) | Operations manual, backup and recovery, failure playbook, scaling and cost | Chapters 5, 6, 7 |
| [docs/security.md](../../../docs/security.md) | CVE governance, IAM matrix, hardening and go-live checklist | Chapter 8 |
| [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) | Idempotent MERGE from bronze Parquet to Iceberg silver | Chapters 2, 3, 4 |
| [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) | Small-file compaction + snapshot expiry | Chapters 4, 6 |
| [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) | Pub/Sub -> GCS bronze + ClickHouse streaming job | Chapters 1, 5 |
| [infra/orchestration.tf](../../../infra/orchestration.tf) | Iceberg Spark properties, Workflows, Scheduler | Chapters 4, 5 |
| [infra/variables.tf](../../../infra/variables.tf) | Runtime, Iceberg jars, retention policy, schedule times | Chapter 5 |
| [infra/iam.tf](../../../infra/iam.tf) | Least-privilege service accounts and roles | Chapters 5, 8 |
| [infra/storage.tf](../../../infra/storage.tf) | GCS bucket, versioning, lifecycle rules | Chapters 5, 7 |
| [infra/network.tf](../../../infra/network.tf) | VPC, subnets, Private Google Access, Cloud NAT | Chapters 5, 8 |
| [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) | Generic workflow that submits a Dataproc batch and polls it | Chapter 5 |
| [scripts/bootstrap.sh](../../../scripts/bootstrap.sh) | Create the catalog, generate the password, publish scripts | Chapters 5, 10 |
| [Makefile](../../../Makefile) | Entry points for all operations and property assembly | Chapters 4, 5, 10 |
| [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql) | ClickHouse serving-layer DDL (derived layer) | Chapters 1, 8 |

---

> **Closing note**: Iceberg's complexity is not in the API but in the idea of "describing the state of a table with metadata": once you understand the chain `metadata.json -> manifest list -> manifest -> data/delete files`, you can explain almost every behavior and failure. Suggested next steps: run all of the Chapter 10 labs in a real environment of this repository, read the official table specification and the REST Catalog protocol, and compare your team's table maintenance strategy against Chapters 6, 7, and 9 to produce your own Runbook.
