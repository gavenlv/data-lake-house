# ClickHouse in Production: From Zero to Expert (Data Lakehouse on GCP Edition)

> This is **one integrated course** that takes you from the basics to production expertise—not a collection of disconnected modules. Every chapter follows the same rhythm: **concept → internal mechanics → the real configuration in this repository → hands-on lab → production best practices**. All examples are anchored to this repository's ClickHouse deployment (`charts/clickhouse/`, `sql/clickhouse/001_init.sql`, `pipelines/streaming/ingest.py`).
>
> - Component: ClickHouse 26.3 (`clickhouse/clickhouse-server` + `clickhouse/clickhouse-keeper`), Helm release `clickhouse`, namespace `lakehouse`
> - Dev shape: 1 shard × 1 replica + 1 Keeper ([`charts/clickhouse/values.yaml`](../../../charts/clickhouse/values.yaml))
> - Prod shape: 2 shards × 2 replicas + 3 Keepers + PDB + PodMonitoring ([`charts/clickhouse/values-prod.yaml`](../../../charts/clickhouse/values-prod.yaml))
> - Data path: Pub/Sub → Dataflow → ClickHouse (4s windows + 2s buffering, batched, `insert_distributed_sync=1`); `ReplicatedReplacingMergeTree` provides idempotency under at-least-once delivery

---

## 0. Course Guide

### 0.1 Who this is for and what you will be able to do

| Role | Starting point | Outcome |
| --- | --- | --- |
| Data engineer | Knows SQL, new to columnar stores | Design MergeTree tables and materialized views; diagnose ingest and part-explosion issues |
| Platform / SRE | Knows Kubernetes and Helm | Operate the Keeper + ReplicatedMergeTree cluster; handle replication lag, Keeper loss, and rolling upgrades |
| Backend / analytics engineer | Already queries ClickHouse | Write queries that exploit the primary index and partition pruning; judge `FINAL` cost; read `EXPLAIN` and `system.query_log` |
| Security / architecture reviewer | Focused on compliance and exposure | Explain authentication, network isolation, secret flow, and the known gap (plaintext ILB inside the VPC) |

### 0.2 Prerequisites

1. Completed [README](../../../README.md) steps through `make tf-apply`, `make bootstrap`, `make pin-images`, `make helm-install`, `make ddl` (at minimum `make helm-install`, so `kubectl -n lakehouse get pods` works).
2. Local tools: `gcloud` (logged in), `kubectl`, `helm`, `jq` (optional), `curl`.
3. Export these variables; every lab reuses them:

```bash
export PROJECT_ID="$(gcloud config get-value project | tr -d '\r')"
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET="${PROJECT_ID}-lakehouse-${ENVIRONMENT}"
export NAMESPACE=lakehouse

# Writer/ops password (from Secret Manager)
export CH_WRITER_PW="$(gcloud secrets versions access latest \
  --secret lakehouse-${ENVIRONMENT}-clickhouse-password --project "$PROJECT_ID")"
# Read-only password (BI / ad-hoc queries)
export CH_READER_PW="$(gcloud secrets versions access latest \
  --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"

# Helper: run SQL inside clickhouse-server-0 as the writer account
ch() {
  kubectl -n "$NAMESPACE" exec -i clickhouse-server-0 -- \
    clickhouse-client --user lakehouse --password "$CH_WRITER_PW" "$@"
}
# Helper: read-only account
chr() {
  kubectl -n "$NAMESPACE" exec -i clickhouse-server-0 -- \
    clickhouse-client --user reader --password "$CH_READER_PW" "$@"
}
```

> Note: `make ddl` and `ch` use the in-pod `clickhouse-client` over the **native protocol on port 9000** (loopback). Dataflow writes over **HTTP 8123** through the Internal LoadBalancer. Both paths are governed by the Service and NetworkPolicy described in Chapter 4.

### 0.3 Learning path

```mermaid
flowchart LR
    A["Ch1 Foundations<br/>columnar / architecture / types / SQL"] --> B["Ch2 Storage internals<br/>part / index / merge / TTL"]
    B --> C["Ch3 Production modeling<br/>sorting key / partitions / MV / FINAL"]
    C --> D["Ch4 GKE deployment<br/>Keeper / StatefulSet / ILB"]
    D --> E["Ch5 Write path<br/>batching / Distributed / idempotency"]
    E --> F["Ch6 Query optimization<br/>EXPLAIN / PREWHERE / JOIN"]
    F --> G["Ch7 Real-time analytics<br/>order GMV dashboard"]
    G --> H["Ch8 Operations<br/>replication / merges / backup / alerts"]
    H --> I["Ch9 Security<br/>auth / secrets / network"]
    I --> J["Ch10 Expert topics<br/>pipeline / scheduler / capacity math"]
    J --> K["Ch11 Capstone<br/>end-to-end project"]
```

Suggested pace (~5 weeks, 6–8 hours per week, at least half spent on labs):

```mermaid
gantt
    title Recommended schedule
    dateFormat  YYYY-MM-DD
    axisFormat  %m-%d
    section Basics and internals
    Ch1 Foundations and Lab 1        :a1, 2026-01-05, 4d
    Ch2 MergeTree internals and Lab 2:a2, after a1, 4d
    section Modeling and deployment
    Ch3 Data modeling and Lab 3      :b1, after a2, 4d
    Ch4 GKE architecture and Lab 4   :b2, after b1, 5d
    section Ingest and queries
    Ch5 Write path and Lab 5         :c1, after b2, 4d
    Ch6 Query optimization and Lab 6 :c2, after c1, 5d
    section Production
    Ch7 GMV dashboard and Lab 7      :d1, after c2, 3d
    Ch8 Operations and Lab 8         :d2, after d1, 4d
    Ch9 Security and Lab 9           :d3, after d2, 3d
    section Expert and capstone
    Ch10 Expert topics               :e1, after d3, 4d
    Ch11 Capstone project            :e2, after e1, 5d
```

### 0.4 Repository facts referenced throughout the course

| Fact | Value | Source |
| --- | --- | --- |
| ClickHouse version | 26.3 (`appVersion: "26.3"`) | [`Chart.yaml`](../../../charts/clickhouse/Chart.yaml) |
| Images | `clickhouse/clickhouse-server:26.3`, `clickhouse/clickhouse-keeper:26.3`, optional digest | [`values.yaml`](../../../charts/clickhouse/values.yaml) |
| Dev sizing | 1 shard × 1 replica; 1 Keeper; PVC 100Gi; CPU 1–3, memory 4–12Gi | [`values.yaml`](../../../charts/clickhouse/values.yaml) |
| Prod sizing | 2 shards × 2 replicas = 4 Pods; 3 Keepers (20Gi); PVC 500Gi; CPU 2–6, memory 8–24Gi | [`values-prod.yaml`](../../../charts/clickhouse/values-prod.yaml) |
| Business tables | `lakehouse.events_local` (`ReplicatedReplacingMergeTree(ingested_at)`) + `lakehouse.events` (`Distributed ... rand()`) | [`001_init.sql`](../../../sql/clickhouse/001_init.sql) |
| Partition / order / TTL | `PARTITION BY toYYYYMM(ts)`; `ORDER BY (event_type, ts, event_id)`; `TTL toDateTime(ts) + INTERVAL 90 DAY DELETE`; `index_granularity = 8192` | [`001_init.sql`](../../../sql/clickhouse/001_init.sql) |
| Accounts | `lakehouse` (writer, default profile), `reader` (`readonly=1`); `default` locked to `127.0.0.1/::1` | [`configmap-server.yaml`](../../../charts/clickhouse/templates/configmap-server.yaml) |
| Secret flow | Secret Manager → `make secrets` creates K8s Secret `clickhouse-credentials` → container env → XML `from_env` | [`Makefile`](../../../Makefile), [`operations.md`](../../operations.md) §5 |
| Ports | 8123 HTTP, 9000 native, 9009 inter-server replication, 9363 Prometheus `/metrics`, Keeper 9181/9234 | [`server.yaml`](../../../charts/clickhouse/templates/server.yaml), [`keeper.yaml`](../../../charts/clickhouse/templates/keeper.yaml) |
| Network | Internal LoadBalancer Service `clickhouse`; NetworkPolicy allows only same-chart Pods and `10.0.0.0/8`; prod `loadBalancerSourceRanges: 10.0.0.0/8` | [`server.yaml`](../../../charts/clickhouse/templates/server.yaml), [`networkpolicy.yaml`](../../../charts/clickhouse/templates/networkpolicy.yaml) |
| Identity | KSA `lakehouse/clickhouse` bound to GSA `lakehouse-clickhouse@<project>.iam.gserviceaccount.com` (Workload Identity) | [`serviceaccount.yaml`](../../../charts/clickhouse/templates/serviceaccount.yaml), [`iam.tf`](../../../infra/iam.tf) |
| Observability | 9363 `/metrics`; prod overlay enables `PodMonitoring` (30s interval, 10s timeout) | [`podmonitoring.yaml`](../../../charts/clickhouse/templates/podmonitoring.yaml) |

---

## Chapter 1 Foundations: OLAP, Columnar Storage, and ClickHouse Architecture

### 1.1 From row stores to column stores

OLTP databases (PostgreSQL, MySQL) store data **by row**: all columns of a record live together on disk, which suits single-row reads/writes and frequent updates. Analytical queries do the opposite—scanning huge ranges, touching only a few columns, aggregating rather than point-looking-up.

```mermaid
flowchart TB
    subgraph ROW["Row store: contiguous per row (OLTP)"]
        R1["row1: id,user,ts,amount,country"] --> R2["row2: id,user,ts,amount,country"] --> R3["row3: id,user,ts,amount,country"]
    end
    subgraph COL["Column store: contiguous per column (OLAP / ClickHouse)"]
        C1["id column: 1,2,3,..."] --> C2["amount column: 99,120,..."] --> C3["country column (dictionary-encoded LowCardinality)"] --> C4["payload column (read only when needed)"]
    end
    Q1["Query: SELECT country, sum(amount)<br/>WHERE ts >= ... GROUP BY country"] -.->|"row store reads all columns of every row"| ROW
    Q1 -.->|"column store reads only ts + country + amount"| COL
```

| Dimension | Row store (OLTP) | Column store (ClickHouse OLAP) |
| --- | --- | --- |
| Typical query | PK point lookups, transactional updates | Large scans, aggregation, grouping, Top-N |
| I/O amplification | Reads every column of a row | Reads only referenced columns (`payload` untouched if unused) |
| Compression | Low (heterogeneous values in a row) | High (same type per column, dictionary + LZ4/ZSTD, typically 3–10×) |
| Index | B-Tree down to the row | Sparse primary index down to an 8192-row granule, plus data-skipping indexes |
| Update/delete | In-place | Append-only + background merges; updates are asynchronous rewrites (mutations) |
| Single-row insert | Fine | Poor (every INSERT creates a part; batch aggressively) |
| Concurrent point updates | High | Low (not for frequent `UPDATE`/`DELETE`) |

**Bottom line**: ClickHouse is a columnar OLAP engine built for **bulk append writes + wide aggregate reads**. This repository places it as the real-time serving layer: events are queryable within seconds, 90-day TTL, BI queries with a read-only account, while the source of truth stays in GCS bronze/Iceberg.

### 1.2 ClickHouse architecture: one process, two roles, three topology layers

ClickHouse has no central master (Keeper only coordinates metadata). Each `clickhouse-server` process is a peer node. A cluster is logically composed of **shards** (horizontal data partitioning and query parallelism) and **replicas** (HA and read scaling within a shard); **ClickHouse Keeper** coordinates replication metadata and distributed DDL.

```mermaid
flowchart TB
    subgraph CLIENTS["Clients / upstream"]
        DF["Dataflow worker<br/>HTTP 8123"]
        BI["BI / ad-hoc queries<br/>reader account"]
        OPS["Ops / kubectl exec<br/>clickhouse-client native 9000"]
    end

    subgraph K8S["GKE namespace lakehouse"]
        ILB["Service clickhouse<br/>Internal LoadBalancer"]
        HL["Service clickhouse-server-headless<br/>DNS: pod-0..pod-N"]
        subgraph SHARD0["Shard 0"]
            S0R0["clickhouse-server-0<br/>replica 0"]
            S0R1["clickhouse-server-1<br/>replica 1"]
        end
        subgraph SHARD1["Shard 1 (prod only)"]
            S1R0["clickhouse-server-2<br/>replica 0"]
            S1R1["clickhouse-server-3<br/>replica 1"]
        end
        subgraph KEEPERS["Keeper cluster (Raft)"]
            K0["clickhouse-keeper-0"]
            K1["clickhouse-keeper-1"]
            K2["clickhouse-keeper-2"]
        end
    end

    DF --> ILB --> S0R0
    BI --> ILB
    ILB --> S1R0
    OPS --> S0R0
    S0R0 <-->|"replicated data / 9009 inter-server"| S0R1
    S1R0 <-->|"replicated data / 9009"| S1R1
    S0R0 -.->|"Keeper protocol 9181"| KEEPERS
    S0R1 -.-> KEEPERS
    S1R0 -.-> KEEPERS
    S1R1 -.-> KEEPERS
    S0R0 -.->|"Distributed query / 9000"| S1R0
    HL -.-> S0R0
```

Key facts:

- **A single server process** handles local table storage, replication, initiating and receiving distributed queries, the HTTP/native interfaces, and metric exposure. There is no separate routing tier; any node holding a `Distributed` table acts as the query coordinator.
- **Shards do not replicate to each other**: each shard has its own replication group (`server-0`/`server-1` for shard 0, `server-2`/`server-3` for shard 1). Hence "2 shards × 2 replicas" = 2 data partitions × 2 copies = 4 Pods.
- **Keeper stores metadata only**: table schema versions, the replication log, part inventories, and the DDL task queue—never business data.
- **The write entry point is the `Distributed` table `lakehouse.events`**; the local table is `lakehouse.events_local`. INSERTs into `events` are fanned out to one replica per shard and then replicated to the other replica in the same shard (`internal_replication=true`).

### 1.3 When to choose ClickHouse—and when not to

| Good fit | Poor fit |
| --- | --- |
| Second-level real-time dashboards, metric aggregation, funnels/retention, log and event search | High-frequency single-row transactional updates, strict multi-table ACID (use PostgreSQL/Spanner) |
| High ingest throughput, append-only or idempotently replayable event streams | Business databases requiring frequent PK `UPDATE`/`DELETE` |
| Wide aggregate scans, large time-range filters + low-cardinality grouping | Massive concurrent point lookups returning one row each |
| Recomputable/rebuildable derived data | Being the only source of truth for irreproducible ledgers |
| Bounded retention with time-based expiry (TTL) | Random access needing strongly consistent secondary indexes across rows (consider BigQuery/Bigtable/ES) |

In this repository ClickHouse is explicitly a **derived, rebuildable, 90-day-TTL real-time serving layer**; truth lives in GCS bronze Parquet and Iceberg silver. That positioning drives every trade-off later (e.g., we accept eventual dedup via merge and rely on `FINAL`/MVs for precision, and prefer "replay from bronze" over backups).

### 1.4 Data types at a glance

| Type | Use | Notes |
| --- | --- | --- |
| `UInt8/16/32/64`, `Int8..64` | Counters, IDs, small enums | Use the narrowest width that fits; `UInt64` for large unsigned IDs |
| `Float32/64` | Approximate measures | Never use Float for money; use `Decimal(18, 2)` or integer cents |
| `Decimal(P, S)` / `Decimal64(S)` | Money, exact decimals | `Decimal(18, 2)` covers most GMV cases; watch precision/overflow in aggregation |
| `String` | Variable text, raw JSON | This repo stores compact JSON in `payload String` |
| `FixedString(N)` | Fixed-length values (binary UUID, hashes) | Errors if value length disagrees; not for variable text |
| `LowCardinality(String)` | Low-cardinality dimensions (`event_type`, `source`, `country`) | Dictionary encoding reduces memory and I/O; counterproductive for high-cardinality columns like `event_id` |
| `Date` / `Date32` | Dates | Note `toYYYYMM(ts)` returns `UInt32`, not a Date |
| `DateTime` / `DateTime64(3, 'UTC')` | Timestamps | This repo uses `DateTime64(3, 'UTC')` for `ts` and `ingested_at` (millisecond precision) |
| `Enum8/Enum16` | Fixed enumerations | Adding values requires `ALTER`; prefer `LowCardinality(String)` when dimensions evolve |
| `Array(T)`, `Map(K,V)`, `Tuple(...)` | Arrays/maps/tuples | Query with `arrayJoin`, `mapKeys`, tuple dot access |
| `Nullable(T)` | Nullable values | Extra null-map column; queries and compression are more expensive; prefer defaults + flags |
| `AggregateFunction(...)` / `SimpleAggregateFunction(...)` | MV intermediate states | Used with `-State`/`-Merge`; the core of AggregatingMergeTree |
| `UUID`, `IPv4/IPv6` | Native types | 16/4/16 bytes, more compact than strings |
| `JSON` | Semi-structured data | Production-ready in OSS since 25.3; this repo currently uses `String` + JSON functions (see 3.6) |
| `Variant`, `Dynamic` | Multi-type columns | Newer features; evaluate carefully |

### 1.5 SQL dialect basics

ClickHouse SQL closely follows standard `SELECT` with OLAP-style extensions:

```sql
-- 1) Environment: version, current user, cluster topology
SELECT version() AS ver, currentUser() AS who, getSetting('max_threads') AS threads;
SELECT cluster, shard_num, replica_num, host_name, port
FROM system.clusters WHERE cluster = 'lakehouse' ORDER BY shard_num, replica_num;

-- 2) Explore functions: numbers() generates a sequence
SELECT number, number * number AS sq FROM numbers(5);

-- 3) Expand arrays into rows
SELECT arrayJoin([1, 2, 2, 3]) AS x;           -- 4 rows
SELECT arrayJoin(splitByChar(',', 'a,b,c')) AS tag;

-- 4) Conditional aggregation
SELECT count() AS total,
       countIf(event_type = 'purchase') AS purchases,
       sumIf(1, event_type = 'page_view') AS views
FROM lakehouse.events FINAL
WHERE ts >= now() - INTERVAL 1 HOUR;

-- 5) LIMIT BY: top N rows per group
SELECT event_type, ts, event_id
FROM lakehouse.events FINAL
ORDER BY event_type, ts DESC
LIMIT 3 BY event_type;

-- 6) WITH expressions
WITH toStartOfHour(now()) AS hour_start
SELECT count() FROM lakehouse.events FINAL WHERE ts >= hour_start;

-- 7) Output formats
SELECT * FROM system.settings LIMIT 5 FORMAT Vertical;

-- 8) Inspect a setting
SELECT name, value, default, description FROM system.settings WHERE name = 'max_threads';
```

**Basic writes**:

```sql
-- Explicit columns + VALUES for a few test rows
INSERT INTO lakehouse.events (event_id, event_type, ts, source, payload)
VALUES ('demo-1', 'smoke', now64(3), 'cli', '{"ok":true}');

-- Batch file import: JSONEachRow / CSV / Parquet
INSERT INTO lakehouse.events (event_id, event_type, ts, source, payload)
FORMAT JSONEachRow
{"event_id":"demo-2","event_type":"page_view","ts":"2026-01-05T08:00:00Z","source":"web","payload":"{\"url\":\"/home\"}"}
```

> ⚠️ Never do row-by-row `INSERT VALUES` in production: each INSERT creates a new part (see Chapter 5, "too many parts"). Small batches are acceptable only in labs/tests.

### Lab 1: Connect, inspect the environment, practice SQL

```bash
# 1) Pods, Services, PVCs
kubectl -n lakehouse get pods -o wide
kubectl -n lakehouse get svc,pvc

# 2) Version and topology
ch --query "SELECT version() AS ver, currentUser() AS who, timezone() AS tz"
ch --query "SELECT cluster, shard_num, replica_num, host_name, port FROM system.clusters WHERE cluster='lakehouse' ORDER BY shard_num, replica_num FORMAT PrettyCompact"

# 3) Same query with the read-only account
chr --query "SELECT currentUser(), count() FROM lakehouse.events"

# 4) Explore databases and tables
ch --query "SHOW DATABASES"
ch --query "SHOW TABLES FROM lakehouse"
ch --query "SHOW CREATE TABLE lakehouse.events_local FORMAT Vertical"
```

**Expected observations**:

- In dev, `system.clusters` shows one shard and one replica with host `clickhouse-server-0.clickhouse-server-headless.lakehouse.svc.cluster.local`; with the prod overlay it shows 2 shards × 2 replicas = 4 rows.
- `lakehouse.events` is `Distributed`; `lakehouse.events_local` is `ReplicatedReplacingMergeTree`.
- `chr` can `SELECT` as `reader` but an `INSERT` fails (verified in Lab 9).

### Official references

- Documentation home and SQL reference: [ClickHouse Docs](https://clickhouse.com/docs), [SQL Reference](https://clickhouse.com/docs/sql-reference)
- Data types and formats: [Data Types](https://clickhouse.com/docs/sql-reference/data-types), [Input/Output Formats](https://clickhouse.com/docs/sql-reference/formats)
- Architecture and table engines: [Table Engines](https://clickhouse.com/docs/engines/table-engines), [MergeTree Family](https://clickhouse.com/docs/engines/table-engines/mergetree-family)

### Chapter self-check

<details>
<summary>1. Why does this repository use a column store for ClickHouse while transactional order systems use row stores?</summary>

Analytical queries scan many rows but only a few columns; columnar layout skips irrelevant columns and compresses same-type data well. Row stores read every column of a row and suit transactions and point lookups.
</details>

<details>
<summary>2. What is the difference between `lakehouse.events` and `lakehouse.events_local`? Where does data actually live?</summary>

`events` is a `Distributed` table that stores no data; it distributes INSERTs across shards by `rand()` and merges results at query time. `events_local` is the `ReplicatedReplacingMergeTree` local table that physically stores data on each shard and replicates it across replicas via Keeper.
</details>

<details>
<summary>3. How many Pods and how many copies of data does "2 shards × 2 replicas" mean?</summary>

4 Pods (`server-0..3`). There are 2 shards, each holding half the data, and each shard has 2 replicas, so every piece of data is physically stored twice.
</details>

<details>
<summary>4. Why are `event_type` and `source` `LowCardinality(String)`, while `event_id` is not?</summary>

`LowCardinality` dictionary-encodes columns with few distinct values, cutting memory and I/O. `event_id` has cardinality close to the row count, so the dictionary would be pure overhead while comparisons still need the original string semantics.
</details>

---

## Chapter 2 MergeTree Internals: Parts, Partitions, Sparse Index, and Merges

> This chapter is the foundation of the whole course. Once you understand what one INSERT leaves on disk and how background merges transform it, you can diagnose ~90% of ClickHouse ingest and query problems yourself.

### 2.1 What one INSERT writes: anatomy of a part

MergeTree **never updates in place**. Each INSERT (or atomic batch) writes a new immutable set of files for every **partition** it touches—a **part**. Part directories look like `202601_1_1_0`: `202601` is the partition ID, and `1_1_0` encodes min block, max block, and merge level (`0` = produced by an insert; merges increment the level).

```text
/var/lib/clickhouse/store/<uuid-of-table>/
├── 202601_1_1_0/                    # part: 2026-01 partition, first inserted block, level 0
│   ├── columns.txt                  # column list and types
│   ├── count.txt                    # row count
│   ├── primary.idx                  # sparse primary index: one key per 8192 rows (index_granularity=8192)
│   ├── partition.dat  minmax_idx.dat
│   ├── serialization.json
│   ├── event_type.bin  event_type.mrk2   # compressed column data + granule offsets (marks)
│   ├── ts.bin          ts.mrk2
│   ├── event_id.bin    event_id.mrk2
│   ├── payload.bin     payload.mrk2
│   ├── source.bin      source.mrk2
│   ├── ingested_at.bin ingested_at.mrk2
│   └── checksums.txt                # per-file checksums
├── 202601_1_1_1/                    # merged part (level 1)
└── detached/  format_schemas/
```

```mermaid
flowchart LR
    subgraph PART["A part: columnar data + sparse index"]
        PI["primary.idx<br/>1 key per 8192 rows"]
        subgraph COLBIN["Per-column files"]
            EB["event_type.bin<br/>+ .mrk2"]
            TB["ts.bin<br/>+ .mrk2"]
            IB["event_id.bin<br/>+ .mrk2"]
            PB["payload.bin<br/>+ .mrk2"]
        end
        GR["granule = 8192 rows<br/>marks give byte offsets per column"]
        PI --> GR --> COLBIN
    end
    Q["Query: WHERE event_type='purchase'<br/>AND ts BETWEEN ..."] -->|"1. binary search in primary.idx for candidate granules"| PI
    Q -->|"2. read only matching granules for<br/>event_type / ts / needed columns via marks"| COLBIN
```

Core concepts:

| Term | Meaning | Value in this repo |
| --- | --- | --- |
| **Part** | Immutable physical storage unit with column files and metadata | One Dataflow batch in the same month partition → 1 part |
| **Partition** | Logical partition; only parts within the same partition can merge/dedup/aggregate together | `toYYYYMM(ts)` (monthly) |
| **Granule** | Minimal indexing/read unit (row group), not a physical file | `index_granularity = 8192` rows |
| **Primary index** | Sparse index storing one sorting-key value per granule | `ORDER BY (event_type, ts, event_id)` |
| **Mark file (`.mrk2`)** | Records each granule's offset in a `.bin` column file and its compressed block | One per column |
| **Part level** | Merge depth: insert = 0, +1 after each merge; used by the merge scheduler | `1_1_0`, `2_2_1`, `1_4_2` |

> **Intuition for the sparse index**: ClickHouse does not index every row; it records one "landmark" per 8192 rows. A query binary-searches `primary.idx` to bound candidate granules, then scans rows inside them. The index is tiny (about 122 keys per million rows) and stays in memory—which is why lookups stay fast on tables with tens of billions of rows.

### 2.2 Partitions, granules, and index relationships

```mermaid
flowchart TB
    T["Table events_local<br/>ORDER BY (event_type, ts, event_id)"] --> P1["Partition 202512 (toYYYYMM(ts))"]
    T --> P2["Partition 202601"]
    T --> P3["Partition 202602"]
    P2 --> A["Part A (level 0)<br/>granules 0..9"]
    P2 --> B["Part B (level 0)<br/>granules 0..4"]
    P2 --> C["Part C (level 1, merged from A1+A2)<br/>granules 0..11"]
    A --> G["Inside a granule: 8192 rows sorted by sorting key<br/>primary.idx records only the first key"]
```

Three hard rules:

1. **The sorting key (ORDER BY) determines physical order within a part** and thus the sparse index; `PRIMARY KEY` is only a prefix of the sorting key (see 3.1).
2. **Partition pruning happens before reading**: predicates such as `WHERE ts >= '2026-02-01'` that match the partition expression skip entire month partitions.
3. **Partitions are the boundary for merges and dedup**: `ReplacingMergeTree` only deduplicates among parts participating in the same merge; **parts never merge across partitions**. Two rows with the same sorting key in different month partitions are never merged away (in this repo `ts` is part of the sorting key, so the same event always lands in the same month).

### 2.3 The merge process

Merges are why the engine is called MergeTree: background threads repeatedly pick a set of parts in the same partition and merge them into a larger, sorted part—applying dedup (Replacing), aggregation (Aggregating/Summing), and TTL expiry along the way.

```mermaid
flowchart TD
    I1["INSERT batch 1<br/>→ part 202601_1_1_0"] --> M{"Background merge scheduler<br/>picks parts within one partition"}
    I2["INSERT batch 2<br/>→ part 202601_2_2_0"] --> M
    I3["INSERT batch 3<br/>→ part 202601_3_3_0"] --> M
    M -->|"merge 1+2 → 202601_1_2_1"| M1["Read columns, merge-sort,<br/>apply engine semantics (dedup/agg/TTL),<br/>write new part, drop old parts"]
    M1 --> M2["New part 202601_1_2_1 (level 1)"]
    M2 --> M3{"Continue merging"}
    I4["INSERT batch 4"] --> M3
    M3 -->|"merge all → 202601_1_4_2"| M4["Final shape: one part per partition<br/>(transient; new inserts add parts again)"]
    M1 -.->|"During merges, SELECT reads old parts + newly inserted parts"| Q["Queries always see a consistent active part set"]
```

Engineering implications:

- **Merges are background, asynchronous, and unpredictable.** SELECT never waits for them, so `ReplacingMergeTree` dedup is only eventual; exact results require `FINAL` or `argMax` (see 3.8).
- **Merges consume I/O and CPU** and need temporary disk space (the new part is written before old ones are removed). Do not let per-partition part counts grow large (alert at `MaxPartCountForPartition > 300`).
- **Part level increments** after each merge to avoid endlessly re-merging tiny parts. `OPTIMIZE TABLE ... FINAL` forces a partition merge manually (it rewrites data—be careful in production).
- Merge scheduling is governed by MergeTree settings such as `min_bytes_for_wide_part` and `max_bytes_to_merge_at_max_space_in_pool` (compact vs. wide parts, maximum merge size).

```mermaid
stateDiagram-v2
    [*] --> Active: INSERT writes a part (level 0)
    Active --> Active: SELECT reads it (immutable)
    Active --> Merging: picked by merge scheduler
    Merging --> Active: new part committed (level + 1), old parts dropped
    Active --> Outdated: merged away / DROP PARTITION / TTL expiry
    Outdated --> [*]: lazy cleanup (old_parts_lifetime)
    Active --> Detached: corruption detected / manual DETACH
    Detached --> [*]: manual handling
```

### 2.4 The MergeTree family: engine semantics for updates, aggregates, and state

| Engine | What a merge does | Typical use | Caveats |
| --- | --- | --- | --- |
| `MergeTree` | Merge only, no dedup | Logs, events (replayable) | No idempotency |
| `ReplicatedMergeTree` | Same + Keeper-driven replication | HA detail tables | Preferred in production |
| `ReplacingMergeTree([ver])` | Keeps the row with the max `ver` (or last inserted) per sorting key | **This repo's `events_local`**: idempotency under at-least-once | Dedup only on merge; use `FINAL` for exactness; `OPTIMIZE FINAL` is expensive |
| `ReplacingMergeTree(ver, is_deleted)` | Same, plus a delete marker column | CDC with insert-as-tombstone deletes | Physical purge needs `OPTIMIZE ... FINAL CLEANUP` or cleanup settings |
| `SummingMergeTree([cols])` | Sums non-dimension columns for identical sorting keys | Counters, additive aggregates | Only additive measures; widen column types |
| `AggregatingMergeTree` | Merges `AggregateFunction` states via `-Merge` | **MV target tables**: unique counts, averages, funnels, quantiles | Columns must be `AggregateFunction`/`SimpleAggregateFunction`; query with `-MergeState`/`-Merge` |
| `CollapsingMergeTree(sign)` | Cancels rows by `sign` (+1/-1) | Reversible update streams | Requires strict ordering; prefer `ReplacingMergeTree` or `VersionedCollapsingMergeTree` |
| `CoalescingMergeTree` | Keeps the last non-default value per column on merge | Sparse updates (wide tables) | Newer engine; evaluate maturity |
| `GraphiteMergeTree` | Rule-based rollups for time series | Monitoring metrics | Not used here |

**The repository's engine instance** ([`001_init.sql`](../../../sql/clickhouse/001_init.sql)):

```sql
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/lakehouse/events_local',  -- Keeper path; {shard} from macros
    '{replica}',                                          -- replica name; from macros
    ingested_at                                           -- version column: keep max ingested_at
)
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;
```

`ingested_at DEFAULT now64(3)` as the version column means: when the same event is delivered twice, the later insert gets a newer `ingested_at` and wins the merge. If two deliveries happen to share the same `ingested_at`, Replacing falls back to "last inserted wins", which is equally correct.

### 2.5 TTL: automatic expiry

```sql
-- This repo: delete whole rows 90 days after event time
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
```

- `toDateTime(ts)` converts `DateTime64(3,'UTC')` to second-precision `DateTime` for TTL comparison—plenty for a day-level policy.
- TTL is applied **during merges** or by periodic TTL merge tasks, not with second-level precision. To apply immediately in labs use `OPTIMIZE TABLE ... FINAL` or `ALTER TABLE ... MATERIALIZE TTL`.
- Cheaper alternatives: `TTL ... TO DISK 'cold'` for tiered storage (see 10.7), or `TTL ... GROUP BY ... SET ...` to roll up old data.
- TTL pairs with partitions: with monthly partitions and a 90-day TTL, expired partitions are dropped as whole partitions, far cheaper than row-by-row rewrites.

### 2.6 Data-skipping indexes

The primary index only helps **leftmost prefixes of the sorting key**; predicates on other columns (e.g., a field inside `payload`, or `source`) need **data-skipping indexes**, still at granule granularity (`GRANULARITY` blocks):

| Type | Best for | Example |
| --- | --- | --- |
| `minmax` | Numeric/time ranges | `INDEX idx_amount amount TYPE minmax GRANULARITY 1` |
| `set(N)` | Low-cardinality equality | `INDEX idx_source source TYPE set(16) GRANULARITY 1` |
| `bloom_filter([fpp])` | High-cardinality equality | Looking up by `order_id` |
| `ngrambf_v1` / `tokenbf_v1` | Substring/token text search | Keyword or URL inside payload |

```sql
-- Add a skipping index to an existing table (Replicated tables need ON CLUSTER or per-replica DDL)
ALTER TABLE lakehouse.events_local ON CLUSTER lakehouse
  ADD INDEX IF NOT EXISTS idx_source_set source TYPE set(16) GRANULARITY 1;
ALTER TABLE lakehouse.events_local ON CLUSTER lakehouse
  MATERIALIZE INDEX idx_source_set;   -- backfill existing parts
```

> Skipping indexes pay off only when they eliminate enough granules, and they add write/merge cost. `EXPLAIN indexes = 1` shows how many granules each index skips (see 6.3).

### 2.7 Projections: built-in alternative sort orders and rollups

A projection is a hidden copy of the table stored with a different sorting key or pre-aggregation; the optimizer selects it automatically without SQL changes. Unlike materialized views, it is part of the same table (see 10.5 for a comparison). This repo does not use projections.

```sql
ALTER TABLE training.orders_lab
  ADD PROJECTION p_country (SELECT country, sum(amount) GROUP BY country);
ALTER TABLE training.orders_lab MATERIALIZE PROJECTION p_country;
```

### Lab 2: Observe parts, force merges, verify TTL

```bash
# 1) Create a lab database and table (ON CLUSTER fans DDL out to all nodes)
ch --multiquery --query "
CREATE DATABASE IF NOT EXISTS training ON CLUSTER lakehouse;
CREATE TABLE IF NOT EXISTS training.parts_lab ON CLUSTER lakehouse
(
  id UInt64,
  ts DateTime64(3, 'UTC'),
  kind LowCardinality(String),
  val UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (kind, ts, id)
TTL toDateTime(ts) + INTERVAL 1 DAY DELETE
SETTINGS index_granularity = 8192;"

# 2) Three INSERTs of 1000 rows each; watch part counts
ch --query "INSERT INTO training.parts_lab SELECT number, now64(3), 'a', number FROM numbers(1000)"
ch --query "INSERT INTO training.parts_lab SELECT number+1000, now64(3), 'b', number FROM numbers(1000)"
ch --query "INSERT INTO training.parts_lab SELECT number+2000, now64(3), 'c', number FROM numbers(1000)"
ch --query "SELECT partition, name, level, rows, formatReadableSize(bytes_on_disk) AS size
            FROM system.parts WHERE database='training' AND table='parts_lab' AND active ORDER BY name"

# 3) Force a merge and observe again
ch --query "OPTIMIZE TABLE training.parts_lab FINAL"
ch --query "SELECT name, level, rows FROM system.parts WHERE database='training' AND table='parts_lab' AND active ORDER BY name"

# 4) Verify TTL: insert an event 2 days old; it should disappear after a FINAL merge
ch --query "INSERT INTO training.parts_lab VALUES (999999, now64(3) - INTERVAL 2 DAY, 'old', 1)"
ch --query "SELECT count() FROM training.parts_lab WHERE id = 999999"          -- still visible before merge
ch --query "OPTIMIZE TABLE training.parts_lab FINAL"
ch --query "SELECT count() FROM training.parts_lab WHERE id = 999999"          -- 0
```

**Expected observations**: three level-0 parts named like `202601_1_1_0`, `202601_2_2_0`, `202601_3_3_0`; after `OPTIMIZE FINAL` one level-2 part (e.g., `202601_1_3_2`) with 3000 rows; the expired row disappears after `OPTIMIZE FINAL`. `system.part_log` shows `NewPart`/`MergeParts` events.

### Official references

- MergeTree engine and sparse index: [MergeTree engine](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree), [Sparse primary indexes guide](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes)
- Engine family: [ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree), [SummingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/summingmergetree), [AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree), [CollapsingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/collapsingmergetree)
- TTL: [ALTER TTL](https://clickhouse.com/docs/sql-reference/statements/alter/ttl), [Manage Data with TTL](https://clickhouse.com/docs/guides/developer/ttl)
- Projections: [Projections](https://clickhouse.com/docs/sql-reference/statements/alter/projection)
- System tables: [part_log](https://clickhouse.com/docs/operations/system-tables/part_log), [parts](https://clickhouse.com/docs/operations/system-tables/parts)

### Chapter self-check

<details>
<summary>1. One INSERT writes 5000 rows into partition 202601. How many parts are created? And with two INSERTs?</summary>

One INSERT creates one level-0 part per touched partition, so one part; two INSERTs create two parts that background merges later combine.
</details>

<details>
<summary>2. Why can't ReplacingMergeTree guarantee "no duplicates at query time"?</summary>

Dedup happens only during merges, which are asynchronous. Duplicate rows remain visible until a merge processes them, so exact queries need `FINAL`, `argMax`, or `OPTIMIZE`.
</details>

<details>
<summary>3. What does `index_granularity = 8192` mean for queries?</summary>

The primary index records one key per 8192 rows; queries binary-search to candidate granules and filter rows inside them. Larger granules mean a smaller index but more redundant rows read; 8192 is the general-purpose default. Very narrow point lookups may benefit from smaller granularity at the cost of index memory.
</details>

<details>
<summary>4. Is TTL deletion exact to the second?</summary>

No. TTL runs during merges/TTL merge tasks and lags behind scheduling. Whole expired partitions are dropped cheaply; forcing immediate effect requires `OPTIMIZE ... FINAL` or `ALTER TABLE ... MATERIALIZE TTL`.
</details>

<details>
<summary>5. Can data-skipping indexes replace the sorting key?</summary>

No. Skipping indexes make coarse granule-level skip decisions, add write/storage overhead, and are less precise than physical ordering. The sorting key is the primary performance factor; skipping indexes are for auxiliary predicates outside the sorting key.
</details>

---

## Chapter 3 Production Data Modeling: Sorting Keys, Partitions, Types, Materialized Views, and Dedup

> Modeling sets the performance ceiling. Query tuning can only polish a well-modeled table; a wrong sorting key cannot be saved by skipping indexes or settings.

### 3.1 ORDER BY vs PRIMARY KEY

- `ORDER BY` defines the **sorting key**: physical row order inside every part and the basis of the sparse primary index.
- `PRIMARY KEY` (optional) must be a **prefix of the sorting key**. If omitted, `PRIMARY KEY = ORDER BY`. Its purpose is to make the in-memory index shorter than the full sorting key, at the cost of requiring leftmost-prefix filters.
- There is **no uniqueness constraint**; the primary key is an acceleration structure only. Dedup semantics in `ReplacingMergeTree` are determined by `ORDER BY`, not `PRIMARY KEY`.

```sql
-- Common form (this repo): omit PRIMARY KEY; index = full ORDER BY key
ORDER BY (event_type, ts, event_id)

-- Shorter index over a long sorting key:
ORDER BY (tenant_id, ts, event_type, event_id, source)
PRIMARY KEY (tenant_id, ts)
```

Leftmost-prefix behavior for `ORDER BY (event_type, ts, event_id)`:

| WHERE condition | Primary index usable? | Notes |
| --- | --- | --- |
| `event_type = 'purchase'` | ✅ | Binary search on the first column |
| `event_type = 'purchase' AND ts >= ...` | ✅ | Range on first two columns |
| `event_type = 'purchase' AND ts >= ... AND event_id = 'e-1'` | ✅ | Exact lookup on the full key |
| `event_type IN ('purchase','refund') AND ts >= ...` | ✅ | IN expands into multiple prefix ranges |
| `ts >= now() - INTERVAL 15 MINUTE` (no `event_type`) | ❌ | Only partition pruning; scans the month partition |
| `event_id = 'e-1'` | ❌ | Full scan (needs a skipping index/dictionary) |
| `toDate(ts) = ...` | ❌ | Functions on sort columns prevent index use; rewrite as a range |

> **Design insight for this repo**: `events_local` sorts by `event_type` first, which is ideal for "event type + time range" queries (e.g., purchase funnels). A cross-type dashboard over "the last 15 minutes" cannot use the primary index—it only benefits from monthly partition pruning—so Chapter 7 solves it with **materialized-view pre-aggregation** rather than changing the detail table's sorting key.

### 3.2 Types, cardinality, and storage cost

| Decision | Prefer | Avoid | Why |
| --- | --- | --- | --- |
| Low-cardinality dimension | `LowCardinality(String)` (`event_type`, `source`) | Plain `String` | Dictionary storage, faster vectorized comparisons |
| High-cardinality ID | `String` / `FixedString` / `UUID` | `LowCardinality(String)` | Dictionary grows to row count and costs memory |
| Nullable column | Default value + explicit flag | Many `Nullable(T)` | Null map and filter branches hurt compression and speed |
| Money | `Decimal(18,2)` or integer cents | `Float64` | Floating-point aggregation errors are unacceptable for GMV |
| Enums | `Enum8` if fixed; `LowCardinality(String)` if evolving | Frequent `ALTER Enum` | Adding values requires DDL |
| Time | `DateTime64(3, 'UTC')` | Local-time `DateTime` / strings | Avoids DST/cross-zone bugs; millisecond precision matches upstream |
| Compression | Default LZ4; `CODEC(ZSTD(3))` on cold/large text | Blanket ZSTD | ZSTD saves space but costs CPU; keep hot columns on LZ4 |
| Sort key width | Narrow (integers, low-cardinality, time) | Long strings / raw `payload` | Every granule's index key compares sort columns |

### 3.3 Time semantics: `DateTime64(3, 'UTC')` with dual timestamps

- `ts DateTime64(3, 'UTC')`: **event time** supplied by upstream (epoch seconds/ms or ISO-8601, normalized to UTC by [`transforms.py`](../../../pipelines/streaming/transforms.py)). Partitioning, TTL, and sorting use `ts` (business time).
- `ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)`: **ingest time** in ClickHouse; the Replacing version column and the basis for freshness lag `now64(3) - max(ingested_at)`.

Implications: TTL and partitioning follow business time, so late events older than 90 days are dropped at the next merge; bad upstream timestamps should be rejected at the edge. Using `ingested_at` as the version (not `ts`) ensures "last write wins" on redelivery because `ts` is identical for duplicates. `toYYYYMM(ts)` partitions by UTC month; if local months are required, make the timezone explicit and accept shifted boundaries.

### 3.4 Partitioning strategy: partitions are an administrative unit, not a universal accelerator

| Granularity | Data volume (compressed, per replica) | Notes |
| --- | --- | --- |
| `toYYYYMM(ts)` (monthly, this repo) | Tens of GB to TBs per month | Moderate partition count, cheap monthly TTL drops, natural for month/N-day queries |
| `toMonday(ts)` / `toYYYYMMDD(ts)` | Hundreds of GB+ per day | More partitions → more parts, Keeper metadata, cross-partition overhead; useful for per-day backfills |
| `toStartOfHour(ts)` | Only for extreme tables (tens of GB per hour) | Generally discouraged: partition explosion |
| `cityHash64(user_id) % 16` and other high-cardinality keys | ❌ | Millions of partitions → metadata explosion and merge failure |
| No partitioning | Small/dimension tables or pure append | All parts share one partition; relies entirely on the sorting key |

Rules of thumb: keep active partitions in the hundreds to low thousands; partition expressions should match your delete/archive boundary (90-day TTL monthly here); include time in the sorting key for range filters; remember that dedup boundaries equal partitions.

### 3.5 Designing the sorting key from access patterns

Steps: list the top 5 queries → extract equality filters, range filters, group-by columns → default to "equalities first, range after, high-cardinality dedup key last".

**Pattern A: event detail (this repo's `events_local`)**

```sql
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
```

Equality: `event_type`; range: `ts`; uniqueness: `event_id` last so rows within `(event_type, ts)` are ordered and the same event always shares one key. Trade-off: cross-type time scans cannot use the primary index (3.1), mitigated by MV rollups. If redesigning, consider a time-first key such as `(toStartOfInterval(ts, INTERVAL 5 MINUTE), event_type, event_id)` for cross-type time-window dashboards—but benchmark against real queries because it weakens single-type lookups.

**Pattern B: order state (`training.orders_local`, used in Chapter 7)**

Upstream `order_*` event payload:

```json
{"order_id":"o-1001","user_id":"u-42","amount":"128.50","currency":"CNY","country":"CN","status":"paid","sku":"sku-9"}
```

Recommended model—one latest state per order via `ReplacingMergeTree(ingested_at)` keyed by `order_id` and version time:

```sql
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
    order_id    String,
    user_id     String,
    amount      Decimal(18, 2),
    currency    LowCardinality(String),
    country     LowCardinality(String),
    status      LowCardinality(String),
    sku         LowCardinality(String),
    updated_at  DateTime64(3, 'UTC'),
    event_id    String,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);
```

| Access pattern | Sorting-key usage | Recommendation |
| --- | --- | --- |
| Single order lookup `WHERE order_id = ?` | ✅ Prefix lookup | No extra index needed |
| Country GMV per day | ❌ Scans `country` + `updated_at` | Build an `AggregatingMergeTree` MV (7.5) |
| User order list `WHERE user_id = ? ORDER BY updated_at DESC` | ❌ | Secondary table/MV sorted by `(user_id, updated_at, order_id)` |
| Status funnel | ❌ | Event-level funnel or MV `windowFunnel` |

> One detail table serves **one primary access path**. Satisfy other paths with materialized views or derived tables; do not try to please every query with an eight-column sorting key.

### 3.6 JSON fields: String or JSON type?

Upstream `payload` is arbitrary JSON serialized as a compact string by the pipeline (`json.dumps(..., separators=(',', ':'), ensure_ascii=False, sort_keys=True)`) and stored as `String` ([`transforms.py`](../../../pipelines/streaming/transforms.py), [`ingest.py`](../../../pipelines/streaming/ingest.py)). Benefits: schema-agnostic, zero parse on write, compression-friendly; cost: queries must parse explicitly.

```sql
-- Extract paths from String payload (parses only requested fields)
SELECT
    JSONExtractString(payload, 'country')              AS country,
    JSONExtractFloat(payload, 'amount')                AS amount,
    JSONExtractString(payload, 'url')                  AS url,
    toFloat64OrZero(JSONExtractRaw(payload, 'amount')) AS amount_safe
FROM lakehouse.events FINAL
WHERE event_type = 'page_view'
  AND ts >= now() - INTERVAL 1 HOUR
LIMIT 5;

-- Filter by a JSON field (usually cannot skip granules; combine with event_type/ts prefix)
SELECT count()
FROM lakehouse.events FINAL
WHERE event_type = 'purchase'
  AND JSONExtractString(payload, 'country') = 'CN'
  AND ts >= now() - INTERVAL 1 DAY;
```

When to promote fields: if a few fields are filtered/grouped frequently (`country`, `amount`, `status`), extract them into dedicated columns (`LowCardinality(String)`, `Decimal`) at write time (MATERIALIZED columns or stream processing) and index/order on them. ClickHouse 25.3+ makes the `JSON` type production-ready in OSS with sub-columns, `max_dynamic_paths`, type hints, and `SKIP`; evaluate on 26.3 while checking on-disk layout and downgrade compatibility—see [JSON Data Type](https://clickhouse.com/docs/sql-reference/data-types/newjson).

### 3.7 Materialized views: real-time triggers, not refresh caches

A ClickHouse materialized view is **a write trigger**: every INSERT block into the source table also writes the MV's `SELECT` result into the target table. Historical data is not backfilled automatically (use manual `INSERT SELECT`; `POPULATE` has a lost-write window and is discouraged).

```mermaid
flowchart LR
    SRC["Source table<br/>events / events_local<br/>(MergeTree / Replacing)"] -->|"each INSERT block"| MVQ["MV SELECT<br/>filter + extract + pre-aggregate"]
    MVQ -->|"write -State"| TGT["Target table<br/>AggregatingMergeTree<br/>(event_type, minute, country)"]
    TGT -->|"query: -Merge"| DASH["Dashboard queries"]
    SRC -->|"direct query (FINAL)"| ADHOC["Ad-hoc exploration"]
    HIST["Backfill: INSERT INTO target<br/>SELECT ... GROUP BY ..."] -.-> TGT
```

```mermaid
erDiagram
    EVENTS_DIST ||--o{ EVENTS_LOCAL : "Distributed fans out to shards"
    EVENTS_LOCAL ||--o{ MV_EVENT_MINUTE : "INSERT trigger"
    MV_EVENT_MINUTE }o--|| AGG_EVENTS_MINUTE : "writes -State"
    ORDERS_SRC ||--o{ ORDERS_LOCAL : "writes"
    ORDERS_LOCAL ||--o{ MV_ORDER_GMV_1M : "INSERT trigger"
    MV_ORDER_GMV_1M }o--|| AGG_ORDER_GMV_1M : "writes -State"

    EVENTS_LOCAL {
        String event_id "3rd sort key"
        LowCardinality event_type "1st sort key"
        DateTime64 ts "UTC ms, 2nd sort key"
        LowCardinality source
        String payload "compact JSON string"
        DateTime64 ingested_at "version + freshness"
    }
    AGG_ORDER_GMV_1M {
        DateTime minute "sort key"
        LowCardinality country "sort key"
        AggregateFunction sumState_gmv "sumState(Decimal)"
        AggregateFunction uniqState_orders "uniqState(order_id)"
        SimpleAggregateFunction max_ingested_at
    }
```

**Canonical form (TO target table, preferred for reuse and evolution)**:

```sql
-- 1) Target table: AggregatingMergeTree storing AggregateFunction states
CREATE TABLE IF NOT EXISTS training.order_gmv_1m_agg ON CLUSTER lakehouse
(
    minute      DateTime,
    country     LowCardinality(String),
    gmv_state   AggregateFunction(sum, Decimal(18, 2)),
    orders_state AggregateFunction(uniq, String),
    max_ingested_at SimpleAggregateFunction(max, DateTime64(3, 'UTC'))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (minute, country);

-- 2) Materialized view: computed only on INSERT
CREATE MATERIALIZED VIEW IF NOT EXISTS training.order_gmv_1m_mv ON CLUSTER lakehouse
TO training.order_gmv_1m_agg
AS
SELECT
    toStartOfMinute(updated_at)            AS minute,
    country,
    sumState(amount)                       AS gmv_state,
    uniqState(order_id)                    AS orders_state,
    max(ingested_at)                       AS max_ingested_at
FROM training.orders_local
WHERE status = 'paid'
GROUP BY minute, country;

-- 3) Query: merge states with -Merge
SELECT
    minute,
    country,
    sumMerge(gmv_state)   AS gmv,
    uniqMerge(orders_state) AS orders
FROM training.order_gmv_1m_agg
WHERE minute >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;
```

**Production caveats**:

- **If the source is Replacing, the MV sees raw un-deduplicated inserts**: redeliveries would double-add `sumState`. Fixes: (a) store `argMaxState` per order and collapse duplicates (Chapter 7), (b) enforce idempotency at write time, (c) accept minute-level approximation for dashboards and reconcile offline.
- **Backfill**: `INSERT INTO training.order_gmv_1m_agg SELECT ... FROM training.orders_local ... GROUP BY ...` using `-State` functions. Order: create target → backfill → create MV.
- **Writes propagate synchronously**: source INSERT waits for the MV target write; heavy MVs (large JOINs, huge state) slow ingest and replication.

### 3.8 Dedup: FINAL, argMax, and `do_not_merge_across_partitions_select_final`

Under at-least-once delivery, this repo relies on `ReplicatedReplacingMergeTree(ingested_at)` eventually deduplicating on merge; for exact query results there are three tools:

**① `FINAL`: dedup at query time**

```sql
-- Exact dedup (merges all active parts per partition by sorting key)
SELECT count() FROM lakehouse.events FINAL WHERE ts >= now() - INTERVAL 1 HOUR;

-- Per-partition FINAL: partitions processed independently and in parallel
-- Safe only when every version of a logical key lives in the same partition
-- (here ts determines toYYYYMM(ts), so this always holds)
SELECT count()
FROM lakehouse.events FINAL
WHERE ts >= now() - INTERVAL 1 HOUR
SETTINGS do_not_merge_across_partitions_select_final = 1;
```

- `FINAL` on the `Distributed` table pushes down to each shard's local table.
- Cost ≈ merging the sorting key (and selected columns) across all active parts in the scanned partitions. Fewer parts → cheaper `FINAL`.
- `do_not_merge_across_partitions_select_final=1` is safe only when the partition key guarantees a logical key cannot span partitions. Here the sorting key includes `ts` and partitioning is derived solely from `ts`, so it is safe.

**② `argMax`: latest value per key at aggregation time**

```sql
SELECT
    event_id,
    argMax(event_type, ingested_at) AS event_type,
    argMax(ts, ingested_at)         AS ts,
    argMax(payload, ingested_at)    AS payload,
    max(ingested_at)                AS last_ingested_at
FROM lakehouse.events
WHERE ts >= now() - INTERVAL 1 HOUR
GROUP BY event_id;
```

`argMax` supports partial aggregation on shards and a second merge on the coordinator—often cheaper than pulling `FINAL` detail rows.

**③ Write-side dedup (Replicated block-level idempotency)**

Replicated tables deduplicate identical INSERT blocks using block ids recorded in Keeper (`replicated_deduplication_window`, default 100 blocks). See 5.6 and 10.3.

### 3.9 Modeling anti-patterns

| Anti-pattern | Consequence | Correct approach |
| --- | --- | --- |
| Partitioning by user/event ID | Partition explosion, huge Keeper metadata and part counts, merge failure | Time partitions; high-cardinality keys go into sorting key/skipping index |
| Daily partitions + per-minute micro-batches | Many small parts per day, cross-month scans hit too many partitions | Monthly partitions (this repo) or bigger batches/async inserts |
| Sorting key starting with `event_id` | Every time/type query scans everything | Equality dimensions + time first |
| Every column `Nullable` | Slower filters/aggregates, worse compression | Defaults + explicit flags |
| Money as `Float64` | Reconciliation errors | `Decimal` or integer cents |
| Assuming "no duplicates" without `FINAL` | Occasional double counting | `FINAL`/`argMax` or `uniq`/`argMax` states in MVs |
| Heavy `JSONExtract` filters on big String JSON tables | Full scans and parsing, high CPU | Promote fields to columns or pre-aggregate in MV |
| Frequent single-row `UPDATE`/`DELETE` | Mutation backlog, part rewrites | Insert new versions via `ReplacingMergeTree`; bulk deletes via `DROP PARTITION`/lightweight DELETE |
| Many tiny tables/MVs | Metadata and merge overhead | Consolidate; keep only a handful of MVs (<10–20) |
| MVs joining large tables | Every insert triggers JOIN; ingest/replication lag spikes | MVs do lightweight projection/aggregation; JOIN at query time or via dictionaries |

### Lab 3: Modeling—orders table, JSON queries, sorting-key prefix

```bash
# 1) Create orders_local (training table; production should use ReplicatedReplacingMergeTree)
ch --multiquery --query "
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
  order_id String, user_id String, amount Decimal(18,2),
  currency LowCardinality(String), country LowCardinality(String),
  status LowCardinality(String), sku LowCardinality(String),
  updated_at DateTime64(3,'UTC'),
  ingested_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);"

# 2) Insert two versions of one order plus another paid order
ch --query "INSERT INTO training.orders_local (order_id,user_id,amount,currency,country,status,sku,updated_at) VALUES
 ('o-1001','u-42',128.50,'CNY','CN','created','sku-9', now64(3) - INTERVAL 10 MINUTE),
 ('o-1001','u-42',128.50,'CNY','CN','paid','sku-9', now64(3) - INTERVAL 5 MINUTE),
 ('o-1002','u-7',59.90,'USD','US','paid','sku-2', now64(3) - INTERVAL 3 MINUTE)"

# 3) Without FINAL vs with FINAL
ch --query "SELECT order_id, status, amount FROM training.orders_local ORDER BY order_id, updated_at"
ch --query "SELECT order_id, status, amount FROM training.orders_local FINAL ORDER BY order_id"

# 4) Equivalent result with argMax
ch --query "SELECT order_id, argMax(status, ingested_at) AS status, argMax(amount, ingested_at) AS amount
            FROM training.orders_local GROUP BY order_id ORDER BY order_id"

# 5) JSON extraction from lakehouse.events payload
ch --query "SELECT event_type, JSONExtractString(payload,'url') AS url, count()
            FROM lakehouse.events FINAL
            WHERE ts >= now() - INTERVAL 1 DAY
            GROUP BY event_type, url ORDER BY count() DESC LIMIT 5"
```

**Expected**: without `FINAL`, `o-1001` may return two rows depending on whether a background merge has run; with `FINAL` and with `argMax` only the `paid` row returns. After `OPTIMIZE TABLE training.orders_local FINAL`, the plain query also returns one row—but that is luck, not a guarantee.

### Official references

- DDL and sorting keys: [CREATE TABLE](https://clickhouse.com/docs/sql-reference/statements/create/table), [Sparse primary indexes](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes), [Custom Partitioning Key](https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key)
- ReplacingMergeTree guide: [Working with ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree)
- Materialized views and states: [CREATE VIEW](https://clickhouse.com/docs/sql-reference/statements/create/view), [AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree)
- Types and JSON: [LowCardinality](https://clickhouse.com/docs/sql-reference/data-types/lowcardinality), [JSON Data Type](https://clickhouse.com/docs/sql-reference/data-types/newjson)
- Settings: [Session Settings](https://clickhouse.com/docs/operations/settings/settings)

### Chapter self-check

<details>
<summary>1. With `ORDER BY (event_type, ts, event_id)`, can `WHERE ts > now() - INTERVAL 10 MINUTE` use the primary index? How do you optimize it?</summary>

No—the leftmost column `event_type` is missing. Only monthly partition pruning applies, then the month is scanned. Add an `event_type` filter, or build a time-keyed aggregate MV/projection for cross-type dashboards.
</details>

<details>
<summary>2. Why use `ingested_at` rather than `ts` as the ReplacingMergeTree version column?</summary>

Duplicate deliveries share the same business timestamp `ts`, so `ts` cannot distinguish versions. `ingested_at` (`now64(3)`) changes on each insert, so merges keep the latest ingested version; it also measures freshness lag.
</details>

<details>
<summary>3. Do materialized views update on source UPDATEs? What goes wrong when the source is ReplacingMergeTree?</summary>

No. MVs only fire on INSERT; source merges/mutations never recompute them. With a Replacing source, duplicate inserts enter the MV repeatedly and can double count. Use `uniq`/`argMax` states, write-side idempotency, or accept approximation and reconcile offline.
</details>

<details>
<summary>4. What is the precondition for `do_not_merge_across_partitions_select_final=1`? Does this repo's table satisfy it?</summary>

All versions of a logical key must stay in one partition. Here `ts` determines both the partition (`toYYYYMM(ts)`) and the sorting key, so identical keys are always in the same month partition—satisfied.
</details>

<details>
<summary>5. Why shouldn't `country` stay inside the `payload` JSON string for high-frequency dashboard grouping?</summary>

Each query would scan and parse `payload` with no sorting-key or partition help. Promote it to a `LowCardinality(String)` column at write time and use aggregate MVs or sorting keys.
</details>

---

## Chapter 4 GKE Deployment Architecture: Keeper + ReplicatedMergeTree on Kubernetes

> This chapter dissects the Helm chart in [`charts/clickhouse/`](../../../charts/clickhouse) file by file and traces the complete request path from a Dataflow worker to ClickHouse HTTP 8123. By the end you should be able to answer: "What changes to add a shard?", "Why do Pods start in Parallel?", "What happens if Keeper dies?".

### 4.1 Production topology (from `values-prod.yaml`)

```mermaid
flowchart TB
    subgraph GCP["GCP project / VPC (10.0.0.0/8)"]
        DFW["Dataflow worker Pods<br/>(same VPC, port 8123)"]
        BIW["BI / bastion host"]
        subgraph GKE["GKE private cluster lakehouse (Dataplane V2 + Workload Identity + managed Prometheus)"]
            subgraph CHPOOL["Node pool clickhouse (no Spot, taint workload=clickhouse:NoSchedule, SURGE 1/0)"]
                subgraph NS["namespace lakehouse"]
                    ILB["Service clickhouse<br/>type=LoadBalancer, internal<br/>8123 / 9000<br/>loadBalancerSourceRanges: 10.0.0.0/8"]
                    SS["StatefulSet clickhouse-server (replicas=4, Parallel)"]
                    P0["Pod server-0<br/>shard=0 replica=0<br/>PVC 500Gi premium-rwo"]
                    P1["Pod server-1<br/>shard=0 replica=1<br/>PVC 500Gi"]
                    P2["Pod server-2<br/>shard=1 replica=0<br/>PVC 500Gi"]
                    P3["Pod server-3<br/>shard=1 replica=1<br/>PVC 500Gi"]
                    KS["StatefulSet clickhouse-keeper (replicas=3, Parallel)"]
                    K0["keeper-0 server_id=1<br/>PVC 20Gi"]
                    K1["keeper-1 server_id=2<br/>PVC 20Gi"]
                    K2["keeper-2 server_id=3<br/>PVC 20Gi"]
                    CM["ConfigMap server-config<br/>config.xml / users-lakehouse.xml / users-default.xml"]
                    KC["ConfigMap keeper-config<br/>one XML per Pod"]
                    NP["NetworkPolicy server + keeper"]
                    PDB["PDB minAvailable: 2"]
                    PM["PodMonitoring :9363/metrics 30s"]
                    SA["KSA clickhouse -> GSA lakehouse-clickhouse (Workload Identity)"]
                end
            end
        end
    end
    DFW -->|"HTTP 8123 (writes)"| ILB
    BIW -->|"HTTP/native read-only reader"| ILB
    ILB --> P0 & P1 & P2 & P3
    SS --> P0 & P1 & P2 & P3
    KS --> K0 & K1 & K2
    P0 & P1 & P2 & P3 -.->|"Keeper 9181 sessions / metadata and replication log"| K0 & K1 & K2
    K0 <-->|"Raft 9234"| K1 <-->|"Raft 9234"| K2
    P0 <-->|"9009 replication"| P1
    P2 <-->|"9009 replication"| P3
    P0 -.->|"9000 Distributed queries"| P2
    CM -.-> SS
    KC -.-> KS
    PM -.->|"scrape"| P0
    PDB -.-> SS
    SA -.-> P0
```

### 4.2 Pod ordinal → shard/replica mapping

StatefulSet Pod names are `<name>-<ordinal>`. The chart sets replicas to `shards × replicas` and converts the ordinal into ClickHouse `macros` in a wrapper script ([`server.yaml`](../../../charts/clickhouse/templates/server.yaml)):

```yaml
command:
  - bash
  - -c
  - |
    set -euo pipefail
    ORDINAL="${HOSTNAME##*-}"
    export CH_SHARD="$((ORDINAL / ${CH_REPLICAS:-1}))"
    export CH_REPLICA="$((ORDINAL % ${CH_REPLICAS:-1}))"
    exec /entrypoint.sh clickhouse-server
```

| Env | `shards` | `replicas` | Pod | `ORDINAL` | `CH_SHARD` | `CH_REPLICA` | Keeper replication path |
| --- | --- | --- | --- | --- | --- | --- | --- |
| dev | 1 | 1 | `clickhouse-server-0` | 0 | 0 | 0 | `/clickhouse/tables/0/lakehouse/events_local` |
| prod | 2 | 2 | `clickhouse-server-0` | 0 | 0 | 0 | `/clickhouse/tables/0/...` |
| prod | 2 | 2 | `clickhouse-server-1` | 1 | 0 | 1 | same shard 0, replica `1` |
| prod | 2 | 2 | `clickhouse-server-2` | 2 | 1 | 0 | `/clickhouse/tables/1/...` |
| prod | 2 | 2 | `clickhouse-server-3` | 3 | 1 | 1 | same shard 1, replica `1` |

Points to note:

- Mapping rule: `shard = ordinal / replicas` (integer division), `replica = ordinal % replicas`. Pods of the same shard are numbered consecutively. **Changing `replicas` (e.g., 2→3) reassigns shard membership for existing Pods** (`ordinal=2` moves from shard 1 to shard 0, etc.)—a production minefield. Plan scaling with macros/paths in mind and validate before touching a live cluster.
- `{shard}`/`{replica}` in the replication path are filled from `<macros>` in `config.xml`, which the chart populates via `from_env` from the container's `CH_SHARD`/`CH_REPLICA`:

```xml
<macros>
  <shard from_env="CH_SHARD"/>
  <replica from_env="CH_REPLICA"/>
  <cluster>lakehouse</cluster>
</macros>
```

- `exec /entrypoint.sh clickhouse-server` preserves the official image entrypoint initialization (directories, `config.d`/`users.d` preprocessing) and makes ClickHouse PID 1 so it receives `SIGTERM` for graceful shutdown (`terminationGracePeriodSeconds: 180`).
- `CH_REPLICAS` is injected as `"{{ .Values.server.replicas }}"`; changing it changes the Pod template and triggers a StatefulSet rolling update.

### 4.3 Keeper cluster: Raft coordination and configuration

[`configmap-keeper.yaml`](../../../charts/clickhouse/templates/configmap-keeper.yaml) renders **one XML per Keeper Pod** (`clickhouse-keeper-0`, `-1`, `-2`), mounted via `subPathExpr: $(POD_NAME)` at `/etc/clickhouse-keeper/keeper_config.xml`, giving each Pod a unique `server_id` while the Raft membership lists all nodes.

```xml
<keeper_server>
  <tcp_port>9181</tcp_port>
  <server_id>1</server_id>                    <!-- index + 1, matches Pod ordinal -->
  <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
  <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
  <coordination_settings>
    <operation_timeout_ms>10000</operation_timeout_ms>
    <session_timeout_ms>30000</session_timeout_ms>
    <raft_logs_level>warning</raft_logs_level>
  </coordination_settings>
  <raft_configuration>
    <server><id>1</id><hostname>clickhouse-keeper-0.clickhouse-keeper-headless.lakehouse.svc.cluster.local</hostname><port>9234</port></server>
    <server><id>2</id><hostname>clickhouse-keeper-1.clickhouse-keeper-headless.lakehouse.svc.cluster.local</hostname><port>9234</port></server>
    <server><id>3</id><hostname>clickhouse-keeper-2.clickhouse-keeper-headless.lakehouse.svc.cluster.local</hostname><port>9234</port></server>
  </raft_configuration>
</keeper_server>
```

```mermaid
sequenceDiagram
    autonumber
    participant S as clickhouse-server-0
    participant L as Keeper Leader (e.g. keeper-0)
    participant F as Keeper Followers (keeper-1/2)
    participant R as Other replica in the same shard (server-1)
    S->>L: Open session (session_timeout_ms=30s), register replica /replicas/0
    S->>L: After INSERT succeeds, append replication log entry (GET_PART etc.)
    L->>F: Replicate log entry via Raft to a majority (2 of 3)
    F-->>L: ACK (majority reached, entry committed)
    R->>L: Poll/watch its replication queue
    R->>R: Fetch part from server-0 on port 9009 (HTTP interserver)
    R->>L: Update /replicas/1 metadata and log_pointer
    Note over L,F: Leader failure: remaining majority (>=2) elects a new leader
    Note over S,L: Loss of majority (<2): writes rejected / replicas become read-only (is_readonly=1)
```

- **Quorum**: `floor(N/2)+1`. Production with 3 Keepers tolerates one failure; dev with 1 Keeper has **no fault tolerance**—during a Keeper restart servers become read-only or cannot write.
- **`podManagementPolicy: Parallel`**: all 3 Keeper Pods start simultaneously so Raft can elect a leader. With default OrderedReady, the first Pod would wait forever for a majority and deadlock. Servers also start in parallel to register with Keeper and join replication groups.
- **Keeper state**: PVC `coordination/log` and `snapshots`; `automountServiceAccountToken: false` reduces attack surface; TCP 9181 probes (readiness initial 10s/period 10s; liveness initial 30s/period 20s/failureThreshold 6; `terminationGracePeriodSeconds: 60`).
- **NetworkPolicy**: Keeper only accepts connections from same-chart Pods on 9181/9234.

### 4.4 Server configuration merging: `config.xml` + `conf.d`

The official image ships `/etc/clickhouse-server/config.xml`. The chart mounts its ConfigMap key as `/etc/clickhouse-server/config.d/lakehouse.xml`; ClickHouse recursively merges `config.d/*.xml` at startup ([Configuration Files](https://clickhouse.com/docs/operations/configuration-files)), so only deltas are needed:

```xml
<!-- From templates/configmap-server.yaml, mounted as config.d/lakehouse.xml -->
<clickhouse>
  <listen_host>0.0.0.0</listen_host>                         <!-- listen on container NICs; required behind a K8s Service -->
  <max_server_memory_usage_to_ram_ratio>0.8</max_server_memory_usage_to_ram_ratio>
  <prometheus>                                              <!-- 9363 /metrics, scraped by PodMonitoring -->
    <port>9363</port>
    <endpoint>/metrics</endpoint>
    <metrics>true</metrics>
    <asynchronous_metrics>true</asynchronous_metrics>
    <events>true</events>
    <errors>true</errors>
    <histograms>true</histograms>
  </prometheus>
  <remote_servers>
    <lakehouse>                                             <!-- clusterName; matches ON CLUSTER lakehouse -->
      <shard>
        <internal_replication>true</internal_replication>  <!-- Distributed writes to one replica per shard; table engine replicates -->
        <replica><host>clickhouse-server-0.clickhouse-server-headless.lakehouse.svc.cluster.local</host><port>9000</port></replica>
        <replica><host>clickhouse-server-1.clickhouse-server-headless.lakehouse.svc.cluster.local</host><port>9000</port></replica>
      </shard>
      <shard> ... </shard>
    </lakehouse>
  </remote_servers>
  <zookeeper>                                               <!-- Keeper nodes, client port 9181 -->
    <node><host>clickhouse-keeper-0.clickhouse-keeper-headless.lakehouse.svc.cluster.local</host><port>9181</port></node>
    <node><host>clickhouse-keeper-1.clickhouse-keeper-headless.lakehouse.svc.cluster.local</host><port>9181</port></node>
    <node><host>clickhouse-keeper-2.clickhouse-keeper-headless.lakehouse.svc.cluster.local</host><port>9181</port></node>
  </zookeeper>
  <macros><shard from_env="CH_SHARD"/><replica from_env="CH_REPLICA"/><cluster>lakehouse</cluster></macros>
  <distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
</clickhouse>
```

| Setting | Purpose | Why it matters |
| --- | --- | --- |
| `<listen_host>0.0.0.0</listen_host>` | Listen on container NICs | The image's default binds localhost/::1; Kubernetes Services need 0.0.0.0 |
| `remote_servers.lakehouse` | Declares the shard × replica topology | `Distributed` and `ON CLUSTER lakehouse` both reference it; headless FQDNs survive Pod restarts |
| `internal_replication=true` | Distributed writes one replica per shard; Replicated engine copies | Avoids duplicate writes per replica and replication conflicts |
| `zookeeper` | Keeper endpoints on 9181 | Rendered from `keeper.replicas` |
| `macros` | `{shard}`, `{replica}`, `{cluster}` | Keeper paths and `ON CLUSTER` substitution via env vars |
| `distributed_ddl.path` | DDL task queue path | Backs `make ddl`'s `ON CLUSTER`; inspect with `system.distributed_ddl_queue` |
| `prometheus` | Prometheus endpoint | Port 9363; scraped by `PodMonitoring` |
| `max_server_memory_usage_to_ram_ratio=0.8` | Server memory cap = 80% of container memory | Prod limit 24Gi → ~19.2Gi; leaves headroom for page cache/system |

> To inspect the merged configuration inside a Pod, check the preprocessed config path reported in logs or `kubectl -n lakehouse exec clickhouse-server-0 -- ls /etc/clickhouse-server/config.d`.

### 4.5 User configuration: three `users.d` files and password `from_env`

The chart also renders three user XML files mounted read-only into `/etc/clickhouse-server/users.d/`:

```xml
<!-- users-lakehouse.xml -->
<clickhouse>
  <profiles>
    <readonly><readonly>1</readonly></readonly>
  </profiles>
  <users>
    <lakehouse>
      <password from_env="CH_WRITER_PASSWORD"/>
      <networks><ip>::/0</ip></networks>
      <profile>default</profile>
      <quota>default</quota>
      <access_management>0</access_management>
    </lakehouse>
    <reader>
      <password from_env="CH_READER_PASSWORD"/>
      <networks><ip>::/0</ip></networks>
      <profile>readonly</profile>
      <quota>default</quota>
      <access_management>0</access_management>
    </reader>
  </users>
</clickhouse>
```

```xml
<!-- users-default.xml: lock the image's built-in default user to localhost -->
<clickhouse>
  <users>
    <default>
      <password replace="replace"></password>
      <networks replace="replace">
        <ip>127.0.0.1</ip>
        <ip>::1</ip>
      </networks>
    </default>
  </users>
</clickhouse>
```

- `from_env` keeps passwords out of ConfigMaps and Helm values entirely.
- `replace="replace"` matters: the image's default `users.xml` allows `::/0` for `default`; without replacement the `networks` element would merge and keep `::/0` open.
- `reader` uses `readonly=1`: read queries and session settings only—no writes, no DDL. `lakehouse` uses the `default` profile with `access_management=0`, so access is fully declarative via GitOps. XML users vs SQL RBAC is compared in Chapter 9.

### 4.6 Services and networking: headless, Internal LoadBalancer, NetworkPolicy

**① Headless Services**: `clickhouse-server-headless` (8123/9000) and `clickhouse-keeper-headless` (9181/9234), both `clusterIP: None` with `publishNotReadyAddresses: true`.

- Provide stable per-Pod DNS (`clickhouse-server-<ordinal>.clickhouse-server-headless.lakehouse.svc.cluster.local`) used by `remote_servers` and Keeper Raft config.
- `publishNotReadyAddresses: true` makes DNS available before readiness, preventing deadlocks while replicas and Raft members discover each other during startup.

**② Internal LoadBalancer Service `clickhouse`**:

```yaml
metadata:
  annotations:
    networking.gke.io/load-balancer-type: Internal   # internal LB, reachable only inside the VPC
spec:
  type: LoadBalancer
  loadBalancerSourceRanges: ["10.0.0.0/8"]           # enabled by the prod overlay
  ports:
    - {name: http, port: 8123, targetPort: 8123}
    - {name: native, port: 9000, targetPort: 9000}
```

- Why ILB instead of `ClusterIP`: Dataflow workers run on VMs in the **same VPC but outside GKE**, so ClusterIP is unreachable. The Makefile reads the ILB IP via `kubectl get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}'` and passes it as `--clickhouse_host`.
- For in-cluster-only access, set `server.service.type: ClusterIP` to avoid ILB cost ([`operations.md`](../../operations.md) §8).
- **Note**: this ILB path is plaintext HTTP inside the VPC; cross-VPC or hybrid access requires TLS or Private Service Connect (Chapter 9).

**③ NetworkPolicy**:

```mermaid
flowchart LR
    subgraph ALLOWED["Allowed ingress"]
        A1["Same-chart Pods<br/>(server <-> server, server -> keeper)"]
        A2["VPC 10.0.0.0/8<br/>(Dataflow, BI, bastion)"]
    end
    subgraph SERVER["server Pod"]
        P8123["8123 HTTP"]
        P9000["9000 native"]
        P9009["9009 inter-server"]
        P9010["9010 (same-chart rule includes it)"]
        P9363["9363 metrics"]
    end
    A1 --> P8123 & P9000 & P9009 & P9010
    A2 --> P8123 & P9000 & P9009
    P9363 -.->|"Check: no ingress rule for 9363 today"| CHK["Verify PodMonitoring targets are UP"]
```

From [`networkpolicy.yaml`](../../../charts/clickhouse/templates/networkpolicy.yaml):

- `clickhouse-server` policy declares `Ingress` only:
  - Source 1: same-namespace Pods labeled `app.kubernetes.io/name=clickhouse`, `instance=clickhouse` → ports 8123, 9000, 9009, 9010 (replication and distributed queries).
  - Source 2: `ipBlock 10.0.0.0/8` (`networkPolicy.allowedCidr`) → ports 8123, 9000, 9009 (VPC clients including Dataflow workers).
- `clickhouse-keeper` policy: only same-chart Pods → 9181, 9234; not exposed to `10.0.0.0/8`.
- **Two points worth verifying in the lab**:
  1. Port **9363** is not listed in any ingress rule. Whether managed Prometheus scraping succeeds depends on the collector's source IP and ports. If `PodMonitoring` targets show DOWN/no data, add 9363/tcp (matching `server.metrics.port`) for the collector.
  2. Egress is unrestricted. If ClickHouse must read from GCS (e.g., `s3`/`gcs` table functions for backfill), it relies on node egress and Workload Identity; add Egress policies if outbound control is required by compliance.
- Readiness/liveness probes use `exec` inside the container (`clickhouse-client` over loopback), so they bypass Pod-network ingress rules and are not blocked by NetworkPolicy.

### 4.7 Storage, resources, and scheduling

| Item | Configuration | Notes |
| --- | --- | --- |
| PVC template | `volumeClaimTemplates: data`, `ReadWriteOnce`, `storageClassName: premium-rwo`, dev 100Gi / prod 500Gi | One PVC per Pod (`data-clickhouse-server-0`, ...); GKE CSI `premium-rwo` supports online expansion (verify cluster StorageClass) |
| Data directory | `/var/lib/clickhouse` on the PVC | Table data, mark/index files; Keeper also stores coordination logs/snapshots under `/var/lib/clickhouse` |
| Read-only root FS | `readOnlyRootFilesystem: true` + emptyDir for `logs`/`run`/`tmp` | Only data and temp dirs writable; `/etc/clickhouse-server` files mounted read-only from ConfigMap |
| Security context | `runAsNonRoot: true`, uid/gid 101, `fsGroup: 101`, `seccompProfile: RuntimeDefault`, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]` | Matches the image's clickhouse user (uid 101); PVC access via fsGroup |
| Resources | dev requests 1 CPU / 4Gi, limits 3 CPU / 12Gi; prod requests 2 CPU / 8Gi, limits 6 CPU / 24Gi | `max_server_memory_usage_to_ram_ratio=0.8` keeps the server under ~80% of the limit to avoid OOMKill |
| Scheduling | `nodeSelector: workload=clickhouse`, toleration `workload=clickhouse:NoSchedule` | Dedicated ClickHouse node pool, isolated from the general Spot pool ([`gke.tf`](../../../infra/gke.tf)) |
| Topology spread | `maxSkew 1`, `topologyKey: kubernetes.io/hostname`, `whenUnsatisfiable: ScheduleAnyway` | Spreads replicas across nodes; prod `clickhouse_min_nodes >= 2` |
| Priority | `priorityClassName` empty by default | Set a high-priority class in production to avoid preemption |
| Node pool | autoscaling + `SURGE max_surge=1, max_unavailable=0` + auto-repair/upgrade + maintenance window | Node upgrades replace one node at a time (surge first), preserving replicas together with PDB |

### 4.8 Observability: 9363 `/metrics` and `PodMonitoring`

`configmap-server.yaml` enables `<prometheus>` (port `server.metrics.port=9363`, path `/metrics`), and the prod overlay renders [`podmonitoring.yaml`](../../../charts/clickhouse/templates/podmonitoring.yaml):

```yaml
apiVersion: monitoring.googleapis.com/v1
kind: PodMonitoring
metadata:
  name: clickhouse-server
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: clickhouse
      app.kubernetes.io/instance: clickhouse
      app.kubernetes.io/component: server
  endpoints:
    - port: 9363
      interval: 30s
      path: /metrics
      timeout: 10s
```

This requires `monitoring_config.managed_prometheus.enabled = true` on the cluster (already set in [`gke.tf`](../../../infra/gke.tf)). GMP prefixes metric names (e.g., `ClickHouseProfileEvents_FailedInsertQuery`, `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay`, `ClickHouseMetrics_Query`); alert ideas are in 8.9.

### 4.9 Availability: probes, PDB, rolling upgrades

- **Readiness**: `clickhouse-client --user lakehouse --password "$CH_WRITER_PASSWORD" --query "SELECT 1"`, initial delay 15s, period 10s, timeout 5s. Ready implies Keeper session established and tables serviceable—though if Keeper is unavailable a server may still respond while replicas are read-only, so pair with `is_readonly` alerts.
- **Liveness**: same query, initial delay 60s, period 20s, failure threshold 6 (~2 minutes) to avoid killing Pods during startup or heavy merges; `terminationGracePeriodSeconds: 180` allows draining and flushing.
- **Keeper probes**: TCP 9181; readiness initial 10s/period 10s; liveness initial 30s/period 20s/failureThreshold 6.
- **PDB** (prod, `minAvailable: 2` of 4): limits **voluntary evictions** (drain, node upgrades) so each shard keeps at least one replica. StatefulSet rolling updates already replace one Pod at a time (highest ordinal first, waiting for Ready) and do not rely on PDB; together they cover controller updates and node maintenance.

```mermaid
gantt
    title Production rolling upgrade for 2 shards x 2 replicas (StatefulSet RollingUpdate)
    dateFormat  HH:mm
    axisFormat  %H:%M
    section server-3 (shard1 r1)
    Old Pod running              :done, s3a, 00:00, 10m
    Stop old, start new, probes  :crit, s3b, 00:10, 6m
    New Pod Ready, catch-up replication :active, s3c, 00:16, 5m
    section server-2 (shard1 r0)
    Old Pod running              :done, s2a, 00:00, 21m
    Replace and Ready            :crit, s2b, 00:21, 6m
    section server-1 (shard0 r1)
    Old Pod running              :done, s1a, 00:00, 27m
    Replace and Ready            :crit, s1b, 00:27, 6m
    section server-0 (shard0 r0)
    Old Pod running              :done, s0a, 00:00, 33m
    Replace and Ready            :crit, s0b, 00:33, 6m
```

### 4.10 Dev vs prod values (overlay mechanism)

```bash
helm template clickhouse charts/clickhouse > /tmp/render-dev.yaml
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml > /tmp/render-prod.yaml
diff -u /tmp/render-dev.yaml /tmp/render-prod.yaml | less
```

| Setting | `values.yaml` (dev) | `values-prod.yaml` (overlay) | Impact |
| --- | --- | --- | --- |
| `server.shards × replicas` | 1 × 1 = 1 Pod | 2 × 2 = 4 Pods | Horizontal scale for writes/queries; 2 replicas per shard for HA |
| `keeper.replicas` | 1 | 3 | Tolerates one Keeper failure |
| `keeper.storage` / resources | 10Gi; 200m–1 CPU, 512Mi–1Gi | 20Gi; 500m–2 CPU, 1Gi–2Gi | More coordination log/snapshots and throughput |
| `server.storage` | 100Gi | 500Gi | 90-day hot data capacity |
| `server.resources` | requests 1/4Gi, limits 3/12Gi | requests 2/8Gi, limits 6/24Gi | More memory for `FINAL`, aggregation, merges |
| `service.loadBalancerSourceRanges` | empty | `10.0.0.0/8` | Restricts ILB sources to the VPC |
| `podDisruptionBudget` | disabled | enabled, `minAvailable: 2` | Keeps one replica per shard during node maintenance |
| `metrics.podMonitoring` | disabled | enabled (30s / 10s) | Managed Prometheus scraping |
| `helm-install` injection | `serviceAccount.gcpServiceAccount` (always passed by Makefile) | same | Workload Identity binding |

### 4.11 Full request path: Dataflow worker → ClickHouse HTTP 8123

```mermaid
sequenceDiagram
    autonumber
    participant PS as Pub/Sub subscription
    participant DF as Dataflow worker<br/>ClickHouseWriter.setup()
    participant SM as Secret Manager<br/>lakehouse-dev-clickhouse-password
    participant LB as GKE Internal LB<br/>svc clickhouse:8123
    participant NP as NetworkPolicy<br/>10.0.0.0/8 -> 8123
    participant CH0 as clickhouse-server-0<br/>HTTP 8123
    participant CK as Keeper cluster
    participant CH2 as Other shard / replica

    PS->>DF: Pull event messages
    DF->>DF: ParseFn validation + shard_event(crc32(event_id) % clickhouse_shards)
    DF->>DF: 4s FixedWindow + GroupIntoBatches(5000, 2s)
    DF->>SM: setup() reads latest password for --clickhouse_secret (SA: lakehouse-streaming)
    SM-->>DF: Password
    DF->>DF: clickhouse_connect.get_client(host=ILB_IP, port=8123, user=lakehouse, ...)
    DF->>LB: POST /?query=INSERT INTO lakehouse.events ... (HTTP, compressed)
    LB->>CH0: Forward to a ready server Pod (L4 load balancing)
    NP-->>CH0: Source IP in 10.0.0.0/8 and port 8123 -> allowed (otherwise dropped)
    CH0->>CH0: Authenticate lakehouse (CH_WRITER_PASSWORD from_env), parse INSERT
    CH0->>CH0: Distributed engine splits block across shards by rand()
    CH0->>CH2: Write to local table replica on other shards over port 9000 (internal_replication=true)
    CH2-->>CH0: Write ACK (insert_distributed_sync=1 waits for all shards + Keeper log)
    CH0->>CK: Write replication log entry (local replica of this shard)
    CH0-->>DF: HTTP 200 (batch done, immediately queryable)
    CK-->>CH2: Peer replica in the same shard pulls log entries and replicates parts (9009)
```

Summary: port 8123 is the data-plane entry point; `clickhouse-connect` reuses one HTTP connection per Dataflow worker (`setup()`); the Dataflow SA (`lakehouse-streaming`) can only read the writer password secret; ClickHouse Pods never read Secret Manager (passwords arrive via K8s Secret env); `insert_distributed_sync=1` makes the HTTP 200 mean "all shards persisted", which is why `make smoke` data is visible within seconds.

### Lab 4: Deployment troubleshooting drill (read-only checks + safe rolling restart)

```bash
# 1) Render and inspect key resources (no cluster changes)
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml \
  --set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com \
  | grep -E 'kind:|name: clickhouse|replicas:|value: "|storage:' | head -80

# 2) Pods, PVC binding, node placement, ordinal mapping
kubectl -n lakehouse get pods -o wide
kubectl -n lakehouse get pvc

# 3) Check env vars inside a Pod (macros source and password presence, not values)
kubectl -n lakehouse exec clickhouse-server-0 -- bash -c 'echo CH_SHARD=$CH_SHARD CH_REPLICA=$CH_REPLICA; env | grep -c PASSWORD'

# 4) Inspect merged config/macros and cluster topology
kubectl -n lakehouse exec clickhouse-server-0 -- \
  ls -l /etc/clickhouse-server/config.d /etc/clickhouse-server/users.d
ch --query "SELECT macro, substitution FROM system.macros"
ch --query "SELECT cluster, shard_num, replica_num, host_name FROM system.clusters WHERE cluster='lakehouse' ORDER BY shard_num, replica_num"

# 5) Simulate a rolling restart (dev; in prod do it off-peak and watch is_readonly / absolute_delay)
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m
kubectl -n lakehouse get pods -w   # watch one-by-one replacement; next Pod starts only after Ready
```

**Expected**: `system.macros` shows `shard=0`, `replica=0`, `cluster=lakehouse` in dev; prod `helm template` includes 4 server replicas in `remote_servers` and 3 Keeper nodes; `rollout restart` recreates `clickhouse-server-0` with the same name, reattaching the same PVC so data persists.

### Official references

- Configuration system: [Configuration Files](https://clickhouse.com/docs/operations/configuration-files), [Server Settings](https://clickhouse.com/docs/operations/server-configuration-parameters/settings)
- Replication: [Data Replication](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)
- Keeper: [ClickHouse Keeper](https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper)
- Distributed tables and clusters: [Distributed](https://clickhouse.com/docs/engines/table-engines/special/distributed), [cluster / clusterAllReplicas](https://clickhouse.com/docs/sql-reference/table-functions/cluster)
- Prometheus: [Prometheus integration](https://clickhouse.com/docs/integrations/prometheus), [Server Settings (prometheus section)](https://clickhouse.com/docs/operations/server-configuration-parameters/settings)
- GKE: Internal Load Balancing (`https://cloud.google.com/kubernetes-engine/docs/how-to/internal-load-balancing`), Workload Identity (`https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity`), Managed Prometheus / PodMonitoring (`https://cloud.google.com/stackdriver/docs/managed-prometheus/setup-managed`), NetworkPolicy (`https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy`)
- Kubernetes: StatefulSet (`https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/`), PodDisruptionBudget (`https://kubernetes.io/docs/tasks/run-application/configure-pdb/`)

### Chapter self-check

<details>
<summary>1. Why do both Keeper and Server StatefulSets use `podManagementPolicy: Parallel`?</summary>

Keeper needs all 3 Pods up to form a Raft majority; with OrderedReady, the first Pod would stay NotReady forever waiting for a majority and block the rest. Servers start in parallel so replicas register with Keeper and join replication groups quickly during recovery/scale-out.
</details>

<details>
<summary>2. What does `internal_replication=true` do?</summary>

When the Distributed table writes to a shard, it picks only one replica; the ReplicatedMergeTree engine replicates via Keeper. This avoids writing duplicates to every replica, which would cause conflicts and network amplification.
</details>

<details>
<summary>3. With 4 server Pods, PDB `minAvailable: 2`, and node pool `max_unavailable=0, max_surge=1`, what is guaranteed?</summary>

Node upgrades create a new node first, then gracefully evict Pods from the old node; the PDB keeps at least 2 server Pods available (ideally one replica per shard), and one-by-one rolling replacement plus 2 replicas per shard prevents both replicas from going down together.
</details>

<details>
<summary>4. How are 9363 metrics collected and what are the pitfalls?</summary>

`config.xml` exposes `/metrics` on 9363; the prod overlay creates a PodMonitoring (30s scrape, 10s timeout) for GKE managed Prometheus, relying on `managed_prometheus.enabled`. Pitfalls: the NetworkPolicy does not explicitly allow 9363 (verify scrape target health), label selectors must keep matching, and metric names carry the `ClickHouse...` prefix.
</details>

<details>
<summary>5. Why must `users-default.xml` use `replace="replace"`?</summary>

ClickHouse merges same-named config children recursively. The image's default `default` user allows `::/0`; without replacement, `127.0.0.1` would merely be appended and `::/0` would remain, leaving the passwordless default user remotely reachable.
</details>

---

## Chapter 5 Write Path and Ingestion: Batching, Distributed Writes, Idempotency, and the Replication Queue

> ClickHouse's ingest philosophy is **large batches, few commits, append-only**. This chapter follows an INSERT through a single node and a cluster, then walks through this repository's Dataflow writer line by line.

### 5.1 Lifecycle of one INSERT

```mermaid
sequenceDiagram
    autonumber
    participant App as Writer<br/>(clickhouse-connect / clickhouse-client)
    participant LB as ILB / local 9000
    participant Coord as Receiving node<br/>(Distributed table events)
    participant S0 as Chosen replica of shard 0<br/>events_local
    participant S1 as Chosen replica of shard 1<br/>events_local
    participant K as Keeper
    participant R0 as Other replica of shard 0

    App->>LB: INSERT INTO lakehouse.events (5000 rows)
    LB->>Coord: Request lands on some server Pod
    Coord->>Coord: Parse, validate types, split into blocks
    Coord->>S0: Rows routed by rand() to one shard-0 replica
    Coord->>S1: Remaining rows routed to one shard-1 replica
    S0->>S0: Sort by partition, write one new level-0 part per partition + checksums
    S0->>K: Commit part metadata + replication log entry (block id for dedup)
    K-->>S0: Commit OK
    S1->>K: Same, independent replication path for shard 1
    K-->>R0: Log entry (GET_PART)
    R0->>S0: Fetch part over 9009 interserver
    R0->>K: Update /replicas/1 metadata
    S0-->>Coord: Write OK
    S1-->>Coord: Write OK
    Coord-->>App: HTTP 200 / native ACK (waits for all shards when insert_distributed_sync=1)
```

### 5.2 Batch writes and part creation pressure

Each INSERT creates one new part per touched partition; background merges must keep up. When part creation outpaces merges:

- Per-partition active parts hit `parts_to_delay_insert` (default **150**) → INSERTs to that table are throttled (delayed);
- They hit `parts_to_throw_insert` (default **300**) → INSERTs fail with `Too many parts (N). Merges are processing significantly slower than inserts`;
- Keeper metadata, file handles, planning overhead, `FINAL`, and queries all slow down as part counts rise.

**Practical batching numbers**:

| Parameter | Recommendation | This repo |
| --- | --- | --- |
| Rows per batch | 10k–100k rows (small events) or 10–100 MB per batch | Dataflow `clickhouse_batch_size=5000`, 4s windows + up to 2s buffering |
| Batch frequency | A few to a few dozen per second per partition; total rate = batch size × frequency | 2s buffering caps each sharded key at roughly 0.5 batch/s |
| Single insert size | Avoid 1-row inserts; keep under request timeouts | `insert_distributed_sync=1`, 60s send/receive timeout |
| Increasing batch size | Raise `--clickhouse_batch_size` or windows | [`Makefile`](../../../Makefile) `STREAM_ARGS`, `ingest.py` flags |
| Peak shaving | `async_insert=1, wait_for_async_insert=1` (server-side batching) | Not enabled in this repo today; see 5.4 |

```sql
-- Active parts per partition (top 20)
SELECT table, partition, count() AS parts, sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS size_on_disk
FROM system.parts
WHERE active AND database = 'lakehouse'
GROUP BY table, partition
ORDER BY parts DESC
LIMIT 20;

-- Merges in progress
SELECT database, table, partition_id, round(elapsed, 1) AS elapsed_s,
       round(progress, 2) AS progress, merge_type,
       num_parts, formatReadableSize(total_size_bytes_compressed) AS total_size
FROM system.merges
ORDER BY elapsed DESC;

-- Part events (new parts, merges, removals)
SELECT event_time, event_type, partition_id, rows, size_in_bytes, error
FROM system.part_log
WHERE database = 'lakehouse' AND event_type IN ('NewPart', 'MergeParts', 'RemovePart')
ORDER BY event_time DESC
LIMIT 20;
```

### 5.3 Key Distributed write settings

```sql
CREATE TABLE lakehouse.events ON CLUSTER lakehouse
AS lakehouse.events_local
ENGINE = Distributed(lakehouse, lakehouse, events_local, rand());
```

| Setting | Current/default | Meaning | Guidance |
| --- | --- | --- | --- |
| `insert_distributed_sync` | Explicitly `1` in this repo; default `0` | `1`: return after writing all shards; `0`: write to a local distributed buffer and forward in background | Use `1` for read-after-write; disable for high throughput/backfills and monitor `system.distribution_queue` |
| `insert_distributed_timeout` | Default 0 (no timeout) | Seconds to wait for remote shards | Pair with `send_receive_timeout=60`; partial failures are retried and absorbed by Replacing idempotency |
| Sharding key | `rand()` | Random row distribution for balance | For shard-local dedup, use `cityHash64(event_id)` instead; note resharding when adding shards |
| `internal_replication` | `true` (config.xml) | One replica write per shard | Keep `true`; `false` writes every replica, wasting I/O and causing replication conflicts |
| `insert_quorum` | Not set (default 0, Replicated tables only) | N>0 requires N replicas to confirm before returning | Consider `insert_quorum=2` for critical tables (trade-off: latency and availability needs) |
| `insert_deduplicate` | Default `1` for Replicated tables | Dedups identical INSERT blocks via Keeper block ids (`replicated_deduplication_window=100`) | Keep default; idempotent retries when content is identical |
| `max_distributed_connections` / pool size | Defaults | Connection pools to shards | Review as shard count and concurrency grow |
| `load_balancing` | Default `random` | Replica selection within a shard | Reader sessions can use `nearest_hostname` / `in_order` |

> **Common misconception in this repo**: [`transforms.py`](../../../pipelines/streaming/transforms.py)'s `shard_key(event_id, 64)` and `ingest.py`'s `ClickHouseShardKey` + `GroupIntoBatches.WithShardedKey` only control **how Dataflow groups and batches writes** (stable CRC32 buckets for Beam keyed state and `WithShardedKey`). They do **not** decide which ClickHouse shard stores a row, because the Distributed table shards by `rand()`. To align them, change the Distributed sharding key to a matching `cityHash64(event_id)` expression.

### 5.4 `async_insert`: server-side batching

For small HTTP inserts from many clients, ClickHouse can buffer INSERTs in memory and flush them as one larger part when size/time thresholds are reached:

```sql
SET async_insert = 1;
SET wait_for_async_insert = 1;          -- 1: wait until persisted (read-after-write); 0: return immediately
-- SET async_insert_max_data_size = 10485760;     -- flush threshold in bytes (default ~10MB)
-- SET async_insert_busy_timeout_ms = 200;        -- max wait in ms (check system.settings on 26.3)
```

- ✅ Good for edge clients that can only send small batches and do not need immediate visibility.
- ⚠️ This repo's Dataflow pipeline already batches explicitly (4s + 2s) and requires immediate visibility with `insert_distributed_sync=1`; layering `async_insert` would add seconds of latency and complicate semantics—**not recommended on the streaming hot path** today. It can be useful for backfills or small clients.
- Not applicable to `INSERT INTO ... SELECT` or special conflicting `SETTINGS` cases; keep client connections reused.

### 5.5 Walkthrough of the repository's streaming writer

Entry point [`pipelines/streaming/ingest.py`](../../../pipelines/streaming/ingest.py); flags come from [`Makefile`](../../../Makefile) `STREAM_ARGS` (`--clickhouse_host=$(CLICKHOUSE_HOST)`, `--clickhouse_port=8123`, `--clickhouse_database=lakehouse`, `--clickhouse_table=events`, `--clickhouse_user=lakehouse`, `--clickhouse_secret=lakehouse-<env>-clickhouse-password`, `--clickhouse_window_seconds=4`, `--clickhouse_batch_size=5000`, `--clickhouse_max_buffering_seconds=2.0`).

```python
# 1) Parse/validate; failures go to the dead_letter side output -> GCS (never block main path)
parse = pipeline | "ReadPubSub" >> ReadFromPubSub(subscription=...) \
                 | "Parse" >> beam.ParDo(ParseFn()).with_outputs("dead_letter", main="parsed")

# 2) ClickHouse branch: 4s windows -> 64 shard keys -> batched -> written
(
    events
    | "ClickHouseWindow" >> beam.WindowInto(FixedWindows(4))
    | "ClickHouseShardKey" >> beam.Map(shard_event, num_shards=64)   # (crc32(event_id)%64, event)
    | "ClickHouseBatch" >> beam.GroupIntoBatches.WithShardedKey(
          batch_size=5000, max_buffering_duration_secs=2.0)
    | "WriteClickHouse" >> beam.ParDo(ClickHouseWriter(
          host="<ILB IP>", port=8123, database="lakehouse", table="events",
          username="lakehouse", project=..., secret_id="lakehouse-dev-clickhouse-password"))
)
```

```python
# 3) One reused connection per Dataflow worker; password lazily read from Secret Manager latest
class ClickHouseWriter(beam.DoFn):
    def setup(self):
        import clickhouse_connect
        password = self._password
        if not password and self._secret_id:
            from google.cloud import secretmanager
            sm_client = secretmanager.SecretManagerServiceClient()
            name = f"projects/{self._project}/secrets/{self._secret_id}/versions/latest"
            password = sm_client.access_secret_version(name=name).payload.data.decode("utf-8").strip()
        self._client = clickhouse_connect.get_client(
            host=self._host, port=self._port, username=self._username,
            password=password, database=self._database,
            connect_timeout=10, send_receive_timeout=60)

    def process(self, element):
        _, events = element
        rows = [(e["event_id"], e["event_type"], e["ts"], e["source"], e["payload"]) for e in events]
        if rows:
            self._client.insert(self._table, rows,
                                column_names=["event_id", "event_type", "ts", "source", "payload"],
                                settings={"insert_distributed_sync": 1})
```

| Design choice | Explanation | Production advice |
| --- | --- | --- |
| 4s window + `GroupIntoBatches(5000, 2s)` | Balances latency (seconds) against batch size (fewer small parts); 2s buffering flushes low-traffic keys promptly | Increase `batch_size` to 20k–50k as traffic grows |
| Only 5 columns sent | `ingested_at` is generated by `DEFAULT now64(3)` on the server, avoiding worker clock skew; version ordering comes from server time | Keep this when many workers write |
| `insert_distributed_sync=1` | Read-after-write, matching `make smoke` and second-level dashboards | For high throughput consider disabling and watching `system.distribution_queue` |
| Connection reuse | One client per worker in `setup()`; `insert()` compresses by default (LZ4, configurable) | Upgrade `clickhouse-connect` deliberately (`1.14.0`, gated by `pip-audit`) |
| Secret Manager `latest` | No plaintext on the command line; controlled by `lakehouse-streaming`'s `secretAccessor` | Restart the Dataflow job after rotation so workers re-read the password ([`operations.md`](../../operations.md) §5) |
| Parse failures → GCS deadletter | Bad records never block the pipeline; the Pub/Sub subscription also has a 5-attempt DLQ policy | Monitor the deadletter prefix and DLQ backlog alerts |
| `shard_key` only groups in Dataflow | See 5.3; actual shard comes from `rand()` | Change the Distributed sharding key if alignment is required |

### 5.6 Idempotency under at-least-once delivery

Dataflow + Pub/Sub is at-least-once: worker retries, job restarts, and updates can deliver the same events multiple times. Two layers absorb this:

```mermaid
flowchart TD
    E["Same event delivered/retried again"] --> A{"Write path"}
    A -->|"Identical block content<br/>within the dedup window"| B["Replicated block-level dedup via Keeper block_id<br/>(insert_deduplicate=1, window 100 blocks)"]
    A -->|"Different batches contain the same event_id<br/>or outside window / different grouping"| C["Duplicate rows (same or different parts)"]
    C --> D["Background merge: ReplacingMergeTree(ingested_at)<br/>keeps max ingested_at per (event_type, ts, event_id)"]
    C --> E2["Query time: FINAL / argMax dedup by event_id"]
    B --> F["Result: no duplicates"]
    D --> F
    E2 --> F
```

- **Layer 1 (block level)**: Replicated tables deduplicate identical blocks within the last `replicated_deduplication_window` (default 100). It only protects verbatim retries, not replays regrouped into different blocks.
- **Layer 2 (row-level eventual dedup)**: identical `ORDER BY (event_type, ts, event_id)` defines the same event; `ReplacingMergeTree(ingested_at)` keeps the latest on merge; exact queries use `FINAL` or `argMax`.
- **Boundary**: if upstream resends the same `event_id` with a different `event_type`/`ts`, it becomes a different sorting key and is not deduplicated. The event contract in [`README.md`](../../../README.md) requires `event_id` to represent immutable event content—this is the premise of idempotency.

### 5.7 Write errors, retries, and backpressure

- **Dataflow side**: when `ClickHouseWriter.insert()` raises, Beam retries the bundle; persistent failures stall the job, Pub/Sub messages stay unacked, and subscription backlog grows (triggering the backlog alert in [`operations.md`](../../operations.md) §2).
- **Connection layer**: `connect_timeout=10` bounds connection setup, `send_receive_timeout=60` bounds each request. With `insert_distributed_sync=1`, one slow shard delays the entire batch until timeout; timeouts can leave some shards written, and retries are absorbed by Replacing idempotency.
- **Backpressure signals and actions**:
  - `system.distribution_queue` or `system.replicas.queue_size` grows → write path slowing down;
  - `ClickHouseProfileEvents_FailedInsertQuery > 0` or Dataflow `ClickHouseWriter` step errors → follow the 8.10 playbook (Keeper, disk, too many parts);
  - Upstream spikes: Pub/Sub retains messages (default 7 days), Dataflow autoscales workers up to `max_num_workers` (Makefile default `STREAM_MAX_WORKERS=2`; raise in prod), and ClickHouse scales by shards/nodes.
- **Improvement directions (beyond this repo today)**: distinguish retryable (timeout/5xx) from non-retryable (auth, missing table, type errors) errors; route repeatedly failing batches to a separate dead-letter after bounded retries; add latency/error metrics to the write step.

### 5.8 Replication queue: Keeper-driven asynchronous replication

```mermaid
stateDiagram-v2
    [*] --> Inserted: INSERT persisted locally on the receiving replica
    Inserted --> Logged: Append replication log entry to Keeper<br/>(GET_PART / MERGE_PARTS / DROP_RANGE ...)
    Logged --> Queued: Peer replicas see log_max_index > log_pointer<br/>and pull entries into their local queue
    Queued --> Fetching: Fetch the part via interserver HTTP (9009) from source replica
    Fetching --> Executed: Verify checksums, atomically activate part, advance log_pointer
    Fetching --> Error: Source unreachable / checksum mismatch / disk full
    Error --> Queued: Exponential backoff retry
    Executed --> [*]: absolute_delay drops to zero
    Logged --> ReadOnly: Keeper session expired or majority lost
    ReadOnly --> Logged: Keeper recovers; session rebuilt and queue replayed
```

- Replication is **pull-based**: the writing replica only appends to the log, peers fetch and execute. There is no primary; any replica can accept writes (`is_leader` only relates to background merge scheduling).
- Lag indicators: `system.replicas.absolute_delay` (seconds), `log_max_index - log_pointer`, `queue_size`. Suggested alerts: `absolute_delay > 60s` sustained, `queue_size > 100`, etc. (see 8.9).
- Without `insert_quorum`, an INSERT returns once one replica persists; peers catch up asynchronously. This is how multi-replica durability and briefly stale reads coexist (`load_balancing` defaults to random; reads may hit a slightly lagging replica).

### Lab 5: Small batches, duplicate events, FINAL, and replication status

```bash
# 1) Create a replicated lab table with the same shape as production
ch --multiquery --query "
CREATE DATABASE IF NOT EXISTS training ON CLUSTER lakehouse;
CREATE TABLE IF NOT EXISTS training.events_lab ON CLUSTER lakehouse
(
  event_id String,
  event_type LowCardinality(String),
  ts DateTime64(3,'UTC'),
  source LowCardinality(String),
  payload String,
  ingested_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/training/events_lab','{replica}', ingested_at)
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;"

# 2) Simulate 3 small batches of 100 rows and inspect parts
for i in 1 2 3; do
  ch --query "INSERT INTO training.events_lab (event_id,event_type,ts,source,payload)
              SELECT concat('e-', toString($i*1000 + number)), 'page_view',
                     now64(3) - INTERVAL number SECOND, 'web', '{}'
              FROM numbers(100)"
done
ch --query "SELECT name, level, rows FROM system.parts
            WHERE database='training' AND table='events_lab' AND active ORDER BY name"

# 3) Redeliver the same events (at-least-once) and compare raw vs FINAL
ch --query "INSERT INTO training.events_lab (event_id,event_type,ts,source,payload)
            SELECT event_id, event_type, ts, source, payload FROM training.events_lab LIMIT 100"
ch --query "SELECT count() AS raw FROM training.events_lab"
ch --query "SELECT count() AS deduped FROM training.events_lab FINAL"
ch --query "SELECT count() AS deduped_partitioned FROM training.events_lab FINAL
            SETTINGS do_not_merge_across_partitions_select_final=1"

# 4) Replication status and queue
ch --query "SELECT database, table, is_readonly, queue_size, absolute_delay,
                   total_replicas, active_replicas, log_max_index, log_pointer
            FROM system.replicas WHERE database='training' FORMAT Vertical"
ch --query "SELECT * FROM system.replication_queue LIMIT 10 FORMAT Vertical"

# 5) Force a merge (lab table only; never OPTIMIZE FINAL on large prod tables casually)
ch --query "OPTIMIZE TABLE training.events_lab FINAL"
ch --query "SELECT count() FROM training.events_lab"
```

**Expected**: 3 level-0 parts in the same month partition; after redelivery, raw `count()` may be 400 (or 300 if block dedup caught it), while `FINAL` returns 300; `system.replicas` shows `total_replicas=1, active_replicas=1, is_readonly=0, queue_size=0` in dev (2/2 in prod with 2 replicas). After `OPTIMIZE FINAL`, raw count is 300 and there is one part with level ≥ 2.

### Official references

- [Distributed engine](https://clickhouse.com/docs/engines/table-engines/special/distributed), [Data Replication](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)
- [Session Settings](https://clickhouse.com/docs/operations/settings/settings) (`async_insert`, `insert_distributed_sync`, `insert_quorum`, `insert_deduplicate`)
- [Python Integration (clickhouse-connect)](https://clickhouse.com/docs/integrations/python)
- System tables: [replication_queue](https://clickhouse.com/docs/operations/system-tables/replication_queue), [distribution_queue](https://clickhouse.com/docs/operations/system-tables/distribution_queue), [part_log](https://clickhouse.com/docs/operations/system-tables/part_log), [merges](https://clickhouse.com/docs/operations/system-tables/merges)

### Chapter self-check

<details>
<summary>1. Why is "one INSERT per message" unworkable, and how does this repo avoid it?</summary>

Each INSERT creates one part per touched partition; high-frequency tiny inserts blow past `parts_to_delay_insert`/`parts_to_throw_insert`, causing throttling or `Too many parts` and overwhelming merges. The repo batches with 4s windows + 2s max buffering + `GroupIntoBatches(5000)` and writes with `insert_distributed_sync=1`.
</details>

<details>
<summary>2. What are the benefits and costs of `insert_distributed_sync=1`?</summary>

Benefit: when INSERT returns, data is persisted on all shards and immediately queryable (needed by second-level dashboards and `make smoke`). Cost: latency follows the slowest shard/network; a slow or unavailable shard delays/fails whole batches. For high throughput consider disabling it, monitoring `system.distribution_queue`, and relying on Replacing idempotency for retries.
</details>

<details>
<summary>3. If the same event is written twice, is it guaranteed not to be double counted?</summary>

Not guaranteed. Dedup is eventual (on merge), so exact queries need `FINAL`/`argMax`; replays regrouped into different blocks bypass block-level dedup; and resending the same `event_id` with a different `event_type`/`ts` creates a different sorting key.
</details>

<details>
<summary>4. Does Dataflow's `shard_key(event_id, 64)` determine the ClickHouse shard?</summary>

No. It only groups/batches in Beam for parallelism. `lakehouse.events` is `Distributed(..., rand())`, so ClickHouse re-shards rows randomly. Align them only by changing the Distributed sharding key to the same hash.
</details>

<details>
<summary>5. Which columns tell you whether replication is lagging?</summary>

`system.replicas`: `is_readonly`, `is_session_expired`, `queue_size`, `absolute_delay`, `log_max_index`, `log_pointer`, `active_replicas/total_replicas`. Lag shows as rising `absolute_delay`, growing `log_max_index - log_pointer` and `queue_size`; then inspect `system.replication_queue` to see whether GET_PART or MERGE_PARTS is stuck.
</details>

---

## Chapter 6 Query Engineering and Optimization: From EXPLAIN to Memory and Quotas

> Optimization is not about tuning knobs; it is about **reading fewer granules, parts, columns, and bytes over the network**. This chapter follows "how much is read → how it is read → how it is computed → how it is shipped → how memory is bounded".

### 6.1 How a SELECT executes inside ClickHouse

```mermaid
flowchart LR
    SQL["SQL text<br/>(new Analyzer)"] --> AST["AST -> Query Tree<br/>(type inference / constant folding)"]
    AST --> OPT["Optimization<br/>predicate pushdown, PREWHERE selection, partition pruning,<br/>primary/skipping index pruning, JOIN reorder, FINAL merge"]
    OPT --> PLAN["Query Plan<br/>ReadFromMergeTree -> Filter -> Aggregating -> Sorting -> Limit"]
    PLAN --> PIPE["Pipeline execution<br/>multi-threaded, vectorized, streaming per granule"]
    PIPE --> STORAGE["MergeTree storage:<br/>partition -> primary-key granule ranges -> per-column .bin/.mrk2"]
    STORAGE --> AGG["Aggregation / sorting / JOIN (may spill to disk)"]
    AGG --> OUT["Output / return to Distributed coordinator for final merge"]
```

- The new Analyzer (enabled by default in 26.3 and the direction of all future work) combines AST-based and query-plan optimizations, with fuller subqueries, aliases, and pushdown. Use `EXPLAIN QUERY TREE` to see differences.
- Execution is **columnar + vectorized + streaming**: threads process blocks of granules, aggregate states update incrementally in memory; there is no "load the whole table into memory" step unless huge aggregations/sorts spill or OOM.
- For `Distributed` tables, the coordinator sends subqueries to shards, each shard does partial filtering/aggregation, and the coordinator merges results; avoid `SELECT *` pulling detail rows to the coordinator (6.8).

### 6.2 The EXPLAIN family

| Statement | What to inspect | Use in this course |
| --- | --- | --- |
| `EXPLAIN SELECT ...` / `EXPLAIN PLAN` | Logical plan tree: reads, filters, aggregates, sorts | Spot unnecessary sorts/full scans |
| `EXPLAIN SYNTAX SELECT ...` | SQL after AST-level rewrites | Check pushdown, IN rewriting, PREWHERE generation |
| `EXPLAIN QUERY TREE SELECT ...` | Query tree (column resolution, filter placement) | Debug complex subqueries/aliases/CTEs |
| `EXPLAIN AST SELECT ...` | Syntax tree | Debug parsing/rewrites |
| `EXPLAIN PIPELINE SELECT ...` | Execution pipeline (threads, operators, `Resize`) | Inspect parallelism and pipeline shape |
| `EXPLAIN ESTIMATE SELECT ...` | Estimated rows, marks, parts, partitions | Quick size estimate without reading data |
| `EXPLAIN ANALYZE SELECT ...` | Actually runs and annotates each operator with time/rows | Locate real bottlenecks (it executes the query) |
| `EXPLAIN indexes = 1 SELECT ...` | **Primary/skipping index pruning**: parts, granules, conditions, remaining | Verify sorting key and skipping indexes (focus here) |

### 6.3 Primary index and partition pruning: verify with `EXPLAIN indexes = 1`

```sql
EXPLAIN indexes = 1
SELECT count()
FROM lakehouse.events_local
WHERE event_type = 'purchase'
  AND ts >= toDateTime64('2026-01-01 00:00:00', 3, 'UTC')
  AND ts <  toDateTime64('2026-02-01 00:00:00', 3, 'UTC');
```

Output structure (wording varies slightly by version; focus on the `ReadFromMergeTree` subtree):

```text
Expression ((Projection + Before ORDER BY))
  Aggregating
    Expression (Before GROUP BY)
      ReadFromMergeTree (lakehouse.events_local)
      Indexes:
        MinMax
          Keys: ts
          Condition: ...
          Parts: 3/12                       <- part-level pruning: only 3 of 12 parts read
          Granules: 120/4800                <- index-level pruning: only 120 granules read
        Partition
          Keys: toYYYYMM(ts)
          Condition: ...
          Parts: 3/12
        PrimaryKey
          Keys: event_type, ts
          Condition: (event_type in ['purchase', 'purchase']) AND (ts >= ... AND ts < ...)
          Granules: 120/4800
```

How to read it:

- `Parts: x/y`: parts remaining after partition pruning and min-max; without partition filters this approaches the full count.
- `Granules: a/b`: granules remaining after the primary index binary search; the smaller `a/b`, the more effective the sorting key. If `a/b ≈ 1`, the predicate pruned nothing (sorting key unused or low selectivity).
- For `WHERE ts >= ...` without `event_type`, `Partition` still prunes to the month, but `PrimaryKey` cannot prune on the `event_type` prefix.

Partition pruning requirements: predicates must match the partition expression (`toYYYYMM(ts)` maps to `ts` range/equality comparisons, derived automatically by the optimizer). `toYYYYMM(ts) = 202601` also works, but a `ts` range is preferred (it enables both partition and sorting-key use and avoids functions on columns).

### 6.4 PREWHERE: read filter columns first

- `PREWHERE` reads only filter columns first (usually sort-key/low-cardinality small columns), discards non-matching rows, then reads other columns such as the expensive `payload`. It saves I/O by skipping payload files for non-matching granules.
- Modern ClickHouse automatically moves suitable `WHERE` conditions into `PREWHERE` (`optimize_move_to_prewhere=1`), so you rarely write it manually; specify explicitly when automatic selection is suboptimal.

```sql
SELECT count()
FROM lakehouse.events FINAL
PREWHERE event_type = 'purchase'
WHERE JSONExtractString(payload, 'country') = 'CN';
```

### 6.5 Skipping indexes and fuzzy matching trade-offs

- `minmax`: numeric/time ranges; skip a granule when its min/max does not intersect the query range.
- `set(N)`: up to N distinct values per granule; good for low-cardinality string equality (`source IN (...)`).
- `bloom_filter`: per-granule bloom filter; good for high-cardinality equality (`event_id = ?`, `order_id = ?`).
- `tokenbf_v1`/`ngrambf_v1`: token/ngram filters for `LIKE '%keyword%'`, `hasToken`.
- Cost: every index is computed and stored during writes/merges; too many indexes slow merges and amplify writes. Build indexes only on 1–3 frequently filtered columns outside the sorting key.

### 6.6 Cost of FINAL and optimization paths

`FINAL` on `ReplacingMergeTree` means: across all active parts in a partition, merge rows by sorting key and keep the newest per key according to the version column. Cost model:

| Factor | Effect on FINAL cost | Mitigation |
| --- | --- | --- |
| Parts per partition | More parts → heavier merge (may be streaming) | Batch writes so merges keep up |
| Partition count | Classic FINAL merges across partitions; partitions can be processed in parallel independently | `do_not_merge_across_partitions_select_final=1` (preconditions in 3.8) |
| Filters | Partition/primary-key filters limit FINAL to remaining parts | Always include `event_type`/`ts` ranges |
| Selected columns | More columns → more I/O | Select only needed columns; aggregate first when possible |
| Duplicate volume | More duplicates → more comparisons | Upstream dedup and idempotent writes |

| Alternative | Exactness | Cost | When to use |
| --- | --- | --- | --- |
| `SELECT ... FINAL` | Exact over currently written versions | Medium–high (merge) | Detail lookups, small reports, data verification |
| `argMax(col, ingested_at) GROUP BY key` | Exact | Aggregation, smaller output | Latest-state reports by `event_id`/`order_id` |
| MV + `-State/-Merge` | Depends on state design (e.g., exact `uniqExactState`) | Precomputed on write, very fast reads | High-QPS dashboards (Chapter 7) |
| `OPTIMIZE ... FINAL` then plain query | Exact until next write | Rewrites whole partitions; avoid in prod | One-off maintenance windows |
| Accepting approximation (no FINAL) | Eventually consistent; short-term duplicates | Lowest | Internal monitors tolerant of duplicates, possibly offset with `uniq` |

### 6.7 JOIN strategies and dictionaries

ClickHouse JOIN loads the **right-hand table** into memory (hash table) by default (`hash`/`parallel_hash`) and streams the left table, so the rule is: **small table on the right, large table on the left**.

| Algorithm (`join_algorithm`) | How it works | When it fits |
| --- | --- | --- |
| `hash` (default) | Build hash table from right side | Right side fits in memory (most common) |
| `parallel_hash` | Parallel hash table build | Larger right side, many cores |
| `partial_merge` | Sort-merge with disk spill | Right side too big for memory; `join_algorithm='partial_merge'` or automatic fallback |
| `full_sorting_merge` | Full sort-merge of both sides | Large-large joins; existing sort order helps |
| `direct` / `auto` | Direct dictionary lookup / automatic choice | With dictionaries and newer `auto` selection |

```sql
-- 1) Small table on the right; filter before joining
SELECT e.country, sum(e.amount) AS gmv
FROM training.orders_local AS e FINAL
JOIN (SELECT country_code FROM (SELECT 'CN' AS country_code UNION ALL SELECT 'US')) AS c
  ON e.country = c.country_code
GROUP BY e.country;

-- 2) Dictionary: small dimension tables and frequent lookups, resident in memory, no JOIN
CREATE DICTIONARY IF NOT EXISTS training.country_dim
(
    code String,
    name String
)
PRIMARY KEY code
SOURCE(CLICKHOUSE(host 'localhost' port 9000 user 'lakehouse' password '' db 'training' table 'country_dim_src'))
LIFETIME(MIN 600 MAX 1200)
LAYOUT(FLAT());
SELECT dictGet('training.country_dim', 'name', toUInt64(1));
```

> The dictionary source above is illustrative; in production use credentials configured properly or point at a real dimension table. This repo uses no dictionaries yet. Avoid large-large JOINs; pre-aggregate in MVs or denormalize instead.

### 6.8 Distributed queries: coordination, pushdown, and failure handling

- Querying `lakehouse.events` makes the receiving node the coordinator: it splits the query per shard and sends it to one replica per shard; each shard filters/pre-aggregates locally (**pushdown**), then the coordinator merges.
- To reduce cross-node traffic: aggregate in subqueries, avoid `SELECT *`, group by low-cardinality keys, and use top-N with `ORDER BY ... LIMIT` where pushdown applies.

| Setting | Effect |
| --- | --- |
| `optimize_skip_unused_shards` | Skips shards pruned by sharding-key predicates (useless for `rand()`; useful for `cityHash64(event_id)`) |
| `skip_unavailable_shards` | Skip unavailable shards instead of failing the whole query (default `0`; consider `1` for tolerant reads and `clusterAllReplicas`) |
| `max_parallel_replicas` / parallel replica settings | See 10.6 |
| `load_balancing` | Replica choice: `random` (default), `nearest_hostname`, `in_order`, `first_or_random` |
| `prefer_localhost_replica` | Prefer the local replica to avoid hops (default on) |
| `distributed_product_mode` | Controls distributed JOIN semantics (default `deny`) |

Observability: distributed queries in `system.query_log` link via `is_initial_query` and `initial_query_id`; aggregate across nodes with `clusterAllReplicas('lakehouse', system.query_log)`.

### 6.9 Window functions, funnels, and retention

```sql
-- Window functions: per-user ordered events, gaps between events, ranks
SELECT
    user_id,
    ts,
    event_type,
    row_number() OVER (PARTITION BY user_id ORDER BY ts) AS rn,
    lagInFrame(ts) OVER (PARTITION BY user_id ORDER BY ts) AS prev_ts,
    dateDiff('second', prev_ts, ts) AS gap_s
FROM (
    SELECT JSONExtractString(payload, 'user_id') AS user_id, ts, event_type
    FROM lakehouse.events FINAL
    WHERE event_type IN ('page_view', 'add_to_cart', 'purchase')
      AND ts >= now() - INTERVAL 1 DAY
)
ORDER BY user_id, ts
LIMIT 20;

-- Funnel: view -> add_to_cart -> purchase within 7 days (windowFunnel returns max step reached)
SELECT level, count() AS users
FROM (
    SELECT
        JSONExtractString(payload, 'user_id') AS user_id,
        windowFunnel(7 * 86400)(
            ts,
            event_type = 'page_view',
            event_type = 'add_to_cart',
            event_type = 'purchase'
        ) AS level
    FROM lakehouse.events FINAL
    WHERE event_type IN ('page_view', 'add_to_cart', 'purchase')
      AND ts >= now() - INTERVAL 8 DAY
    GROUP BY user_id
)
GROUP BY level
ORDER BY level;
```

> Performance note: `windowFunnel` and window functions keep per-key state in memory; computing them over unbounded history is expensive. Restrict the time range first or pre-aggregate daily rollups for retention.

```sql
-- Retention: cohort by first active day, check next-day return (aggregate per user/day first)
SELECT
    first_day,
    day,
    countDistinctIf(user_id, day = first_day + 1) AS d1_users
FROM (
    SELECT
        user_id,
        toDate(ts) AS day,
        min(toDate(ts)) OVER (PARTITION BY user_id) AS first_day
    FROM (
        SELECT DISTINCT JSONExtractString(payload, 'user_id') AS user_id, ts
        FROM lakehouse.events FINAL
        WHERE event_type = 'page_view' AND ts >= now() - INTERVAL 14 DAY
    )
)
GROUP BY first_day, day
ORDER BY first_day, day;
```

### 6.10 Aggregate function selection: uniqExact, uniqCombined, argMax, -If/-State

| Function | Semantics | Memory/precision | When to use |
| --- | --- | --- | --- |
| `uniqExact(x)` | Exact distinct count | Memory scales with cardinality; large sets get slow | Reconciliation, exact daily reporting |
| `uniqCombined(x)` / `uniq(x)` | Approximate (HyperLogLog-style, small typical error) | Small fixed memory, fast | Dashboard UV, exploration |
| `argMax(val, version)` | Value from the row with max `version` | One value per group | Latest order/user state instead of FINAL |
| `sumIf` / `countIf` / `avgIf` | Conditional aggregates | No extra cost | Multiple metrics in one SQL |
| `sumState` + `sumMerge` | Mergeable intermediate states | MV write/query | AggregatingMergeTree MVs |
| `quantile(0.95)(x)` / `quantileExact` | Quantiles | Approximate/exact | P95/P99 latency dashboards |
| `topK(N)(x)` | Approximate Top-N | Fixed memory | Popular SKUs/pages |

```sql
SELECT
    uniqExact(event_id)        AS exact_events,
    uniqCombined(8)(event_id)  AS approx_events,
    argMax(payload, ingested_at) AS latest_payload,
    countIf(event_type = 'purchase') AS purchases
FROM lakehouse.events
WHERE ts >= now() - INTERVAL 1 HOUR;
```

### 6.11 Materialized-view rollups

High-frequency dashboards should read pre-aggregated states (3.7, 7.5), not detail rows. Two-tier rollups are common: MVs write minute-level states into `AggregatingMergeTree`; queries `-Merge` and group to hour/day:

```sql
SELECT
    toStartOfHour(minute) AS hour,
    sumMerge(gmv_state)   AS gmv
FROM training.order_gmv_1m_agg
WHERE minute >= now() - INTERVAL 24 HOUR
GROUP BY hour
ORDER BY hour;
```

### 6.12 Query profiling: `system.query_log` and ProfileEvents

```sql
-- Slowest queries in the last hour (peak memory, rows read, duration)
SELECT
    event_time, type, query_duration_ms,
    formatReadableSize(memory_usage) AS peak_mem,
    read_rows, formatReadableSize(read_bytes) AS read_bytes, result_rows,
    substring(query, 1, 160) AS query
FROM system.query_log
WHERE event_time > now() - INTERVAL 1 HOUR
  AND type != 'QueryStart' AND is_initial_query
ORDER BY query_duration_ms DESC
LIMIT 20;

-- Failed queries
SELECT event_time, exception_code, exception, substring(query, 1, 200) AS query
FROM system.query_log
WHERE event_time > now() - INTERVAL 1 HOUR
  AND type IN ('ExceptionWhileProcessing', 'ExceptionBeforeStart')
ORDER BY event_time DESC
LIMIT 20;

-- Granules/parts/columns touched per query
SELECT
    query_duration_ms,
    ProfileEvents['SelectedMarks']   AS selected_marks,
    ProfileEvents['SelectedParts']   AS selected_parts,
    ProfileEvents['SelectedColumns'] AS selected_columns,
    ProfileEvents['OSReadBytes']     AS os_read_bytes,
    ProfileEvents['RealTimeMicroseconds'] AS real_time_us,
    query
FROM system.query_log
WHERE type = 'QueryFinish' AND event_time > now() - INTERVAL 1 DAY
  AND query LIKE '%events_local%'
ORDER BY query_duration_ms DESC
LIMIT 10;
```

- Other tools: `system.query_thread_log` (per-thread timings/ProfileEvents), `system.processors_profile_log` (per-operator rows/time, requires `log_processors_profiles=1`), `system.trace_log` (sampled stacks for CPU hotspots), and `EXPLAIN ANALYZE` for a single query.
- Log tables are node-local by default and have retention limits; aggregate across nodes with `clusterAllReplicas('lakehouse', system.query_log)`. Consider configuring `<query_log>` TTL/size in `config.d` (not customized in this repo).
- Client debugging: `clickhouse-client --print-profile-events --query "..."` or `SET send_logs_level='trace'` for the current query—do not leave trace logging on under high concurrency.

### 6.13 Memory, concurrency, and quotas

| Setting | Default/range | Advice |
| --- | --- | --- |
| `max_memory_usage` | Per-query default 10 GiB (check `system.settings`) | Cap dashboard/BI queries at 1–4 GiB to protect the Pod; exceeding gives `MEMORY_LIMIT_EXCEEDED` |
| `max_bytes_before_external_group_by` | Default 0 (no spill) | Set to ~half of `max_memory_usage` so large aggregations spill instead of OOM |
| `max_bytes_before_external_sort` | Default 0 | Same for large `ORDER BY` |
| `max_threads` | Defaults to CPU count (cgroup-aware) | Lower per-query threads (e.g., 4) under high dashboard concurrency for fairness |
| `max_concurrent_queries` (server) | Default 100 | Pod-level concurrency limit; alert on `ClickHouseMetrics_Query` |
| `max_execution_time` | Default 0 (unlimited) | Set for BI/ad-hoc queries (e.g., 60s) to stop runaway queries |
| `max_result_rows` / `result_overflow_mode` | Default 0 / `throw` | Prevent `SELECT *` from blowing up network/memory (`break` option) |
| `max_server_memory_usage_to_ram_ratio` | 0.8 in this repo | Server cap = 80% of container limit (caches, merges, and all queries) |
| `readonly` | `reader` profile = 1 | Read-only users cannot change settings that affect writes/durability; level 2 allows session settings (trade-off) |
| Quota (`<quota>default</quota>`) | Unlimited | Configure a custom quota for `reader` in production (9.2) |

Rule of thumb:

```text
memory ≈ group-key cardinality × (key size + aggregate state size) + hash table overhead (×1.5–2)
Example: (minute, country) over 1 hour: 1440 × 200 × ~100B ≈ 30 MB → trivial
Example: uniqExact over 100M event_ids: 1e8 × ~16B ≈ 1.6 GB + overhead → pre-aggregate or use uniqCombined
```

### 6.14 Optimization decision flow

```mermaid
flowchart TD
    Q["Slow / resource-heavy query"] --> A{"EXPLAIN indexes=1:<br/>small Parts/Granules?"}
    A -->|"No: full table/partition scan"| B{"WHERE matches leftmost<br/>sorting-key prefix?"}
    B -->|"No"| C["Rewrite predicate: add equality dims,<br/>remove functions from columns, add time range"]
    B -->|"Yes but still many"| D["Check partition pruning:<br/>too many month partitions or too fine partitions"]
    C --> A
    D --> E["Consider MV rollup / projection / skipping index"]
    A -->|"Yes, but still slow"| F{"Reading many rows or computing slowly?<br/>Check query_log read_rows and duration"}
    F -->|"Many rows (FINAL / repeated scans)"| G["Reduce FINAL: argMax / MV /<br/>do_not_merge_across_partitions_select_final /<br/>fewer parts"]
    F -->|"Slow computation"| H["Check JOIN side/algorithm,<br/>uniqExact to uniqCombined, window scope,<br/>threads and external aggregation spill"]
    E --> A
    G --> I["Verify: before/after query_log<br/>and EXPLAIN ANALYZE"]
    H --> I
    I --> J["Codify into SQL templates / MVs / alert thresholds"]
```

### Lab 6: primary index, partition pruning, PREWHERE, and query_log

```bash
# 1) Create a 100k-row table spanning 3 months
ch --multiquery --query "
CREATE TABLE IF NOT EXISTS training.events_perf ON CLUSTER lakehouse
(
  event_id String,
  event_type LowCardinality(String),
  ts DateTime64(3,'UTC'),
  source LowCardinality(String),
  payload String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
SETTINGS index_granularity = 8192;"

ch --query "INSERT INTO training.events_perf
  SELECT concat('e-', toString(number)),
         arrayElement(['page_view','add_to_cart','purchase'], (number % 3) + 1),
         toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + (number % 90) * 86400 + (number % 86400),
         arrayElement(['web','app','h5'], (number % 3) + 1),
         concat('{\"user_id\":\"u-', toString(number % 5000), '\",\"country\":\"CN\"}')
  FROM numbers(100000)"
ch --query "SELECT count() FROM training.events_perf"   -- 100000

# 2) EXPLAIN indexes=1: matches sorting-key prefix (event_type + ts range)
ch --query "EXPLAIN indexes = 1
  SELECT count() FROM training.events_perf
  WHERE event_type = 'purchase'
    AND ts >= toDateTime64('2026-02-01 00:00:00', 3, 'UTC')
    AND ts <  toDateTime64('2026-03-01 00:00:00', 3, 'UTC')"

# 3) Contrast: ts only (leftmost sort column missing); PrimaryKey cannot prune
ch --query "EXPLAIN indexes = 1
  SELECT count() FROM training.events_perf
  WHERE ts >= toDateTime64('2026-02-01 00:00:00', 3, 'UTC')
    AND ts <  toDateTime64('2026-03-01 00:00:00', 3, 'UTC')"

# 4) Contrast: no filters (all partitions)
ch --query "EXPLAIN indexes = 1 SELECT count() FROM training.events_perf"

# 5) Add a set skipping index on source and observe
ch --query "ALTER TABLE training.events_perf ADD INDEX IF NOT EXISTS idx_source source TYPE set(8) GRANULARITY 1"
ch --query "ALTER TABLE training.events_perf MATERIALIZE INDEX idx_source"
ch --query "EXPLAIN indexes = 1 SELECT count() FROM training.events_perf WHERE source = 'web'"

# 6) Inspect the query log (FLUSH LOGS first)
ch --query "SYSTEM FLUSH LOGS"
ch --query "SELECT event_time, query_duration_ms, read_rows, read_bytes,
                   ProfileEvents['SelectedMarks'] AS marks, substring(query,1,80) AS q
            FROM system.query_log
            WHERE type = 'QueryFinish' AND query LIKE '%events_perf%'
              AND event_time > now() - INTERVAL 10 MINUTE
            ORDER BY event_time DESC LIMIT 10 FORMAT Vertical"
```

**Expected**:

- Step 2: `Partition`/`MinMax` shows only the February partition is read (January and March skipped); `PrimaryKey` prunes granules using `event_type` + `ts`.
- Step 3: with `ts` only, `Partition` still prunes to February, but `PrimaryKey` cannot use the `event_type` prefix (higher remaining granule ratio).
- Step 5: a `Set` index entry appears and skips some granules.
- `query_log` shows duration, rows read, and `SelectedMarks` differences across the queries.

### Official references

- [EXPLAIN Statement](https://clickhouse.com/docs/sql-reference/statements/explain), [Sparse primary indexes](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes)
- [Session Settings](https://clickhouse.com/docs/operations/settings/settings), [Query Complexity](https://clickhouse.com/docs/operations/settings/query-complexity)
- Aggregates: [uniqCombined](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqcombined), [uniqExact](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqexact), [argMax](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/argmax), [Parametric / windowFunnel](https://clickhouse.com/docs/sql-reference/aggregate-functions/parametric-functions)
- [Window Functions](https://clickhouse.com/docs/sql-reference/window-functions), [JOIN](https://clickhouse.com/docs/sql-reference/statements/select/join), [Dictionaries](https://clickhouse.com/docs/sql-reference/dictionaries)
- Distributed and system tables: [clusterAllReplicas](https://clickhouse.com/docs/sql-reference/table-functions/cluster), [query_log](https://clickhouse.com/docs/operations/system-tables/query_log), [Debugging with system tables](https://clickhouse.com/blog/clickhouse-debugging-issues-with-system-tables)

### Chapter self-check

<details>
<summary>1. In `EXPLAIN indexes = 1`, what do `Parts: 3/12` and `Granules: 120/4800` mean?</summary>

`Parts: 3/12` means partition/min-max pruning reduces 12 parts to 3 to read; `Granules: 120/4800` means primary-index pruning reads 120 of 4800 granules. Smaller ratios mean more effective filtering.
</details>

<details>
<summary>2. When can a WHERE condition not use the primary index?</summary>

Missing the leftmost sorting-key prefix (e.g., `ts` only with `ORDER BY (event_type, ts, event_id)`); functions on sort columns (`toDate(ts)`, `toString(ts)`); non-prunable patterns like `LIKE '%x%'`. Rewrite as range comparisons on raw columns or adjust the sorting key/skipping indexes.
</details>

<details>
<summary>3. Where does PREWHERE's benefit come from, and when is manual PREWHERE unnecessary?</summary>

It reads only filter columns first, discarding non-matching rows/granules before reading expensive columns like `payload`, cutting I/O and decompression. Modern versions move suitable WHERE conditions into PREWHERE automatically (`optimize_move_to_prewhere=1`), so manual PREWHERE is rarely needed—only for complex expressions or suboptimal automatic choices.
</details>

<details>
<summary>4. A dashboard query `SELECT country, sum(amount) FROM orders WHERE ... GROUP BY country` is slow. What are the improvement paths?</summary>

Check partition/sorting-key pruning; promote `country`/`amount` to columns and design the sorting key (`country, time`); build an AggregatingMergeTree MV; keep detail and MV side by side; verify before/after with `EXPLAIN ANALYZE` and `query_log`.
</details>

<details>
<summary>5. How do you choose between `uniqExact` and `uniqCombined`?</summary>

`uniqExact` is exact but memory scales with cardinality—use for reconciliation, small cardinalities, or exact daily stats. `uniqCombined`/`uniq` use small fixed memory for an approximation—use for UV dashboards, exploration, high cardinality, and long windows, with business agreement on error tolerance.
</details>

<details>
<summary>6. Large aggregations keep OOMing. What should you tune?</summary>

Lower per-query `max_memory_usage` (or enforce quotas); set `max_bytes_before_external_group_by` and `max_bytes_before_external_sort` to allow spilling (about half the memory cap); reduce scan scope or use pre-aggregated MVs; increase Pod memory limits or shards; inspect `query_log.memory_usage` for the worst offenders.
</details>

---

## Chapter 7 Real-Time Analytics in Production: Order / GMV Dashboard

> This chapter ties the previous six together: upstream `order_*` events flow Pub/Sub → Dataflow → `lakehouse.events`; inside ClickHouse, materialized views derive an order state table and minute-level pre-aggregates that power per-minute/per-country GMV, Top-N, funnel, and freshness dashboards. All SQL relies only on the repository's `lakehouse.events` schema (`event_id, event_type, ts, source, payload, ingested_at`).

### 7.1 Requirements and event contract

| event_type | Example payload | Meaning |
| --- | --- | --- |
| `page_view` | `{"user_id":"u-1","url":"/sku/sku-9","country":"CN"}` | Browse |
| `add_to_cart` | `{"user_id":"u-1","sku":"sku-9","country":"CN"}` | Add to cart |
| `order_created` | `{"order_id":"o-1001","user_id":"u-42","amount":"128.50","currency":"CNY","country":"CN","sku":"sku-9","status":"created"}` | Order placed |
| `order_paid` | `{"order_id":"o-1001","user_id":"u-42","amount":"128.50","currency":"CNY","country":"CN","sku":"sku-9","status":"paid"}` | Payment succeeded (GMV point) |
| `order_refunded` | `{"order_id":"o-1001","user_id":"u-42","amount":"128.50","currency":"CNY","country":"CN","sku":"sku-9","status":"refunded"}` | Refund |

**Metric definitions (define first, then write SQL)**:

| Metric | Definition | Source |
| --- | --- | --- |
| GMV (minute/country) | Group `order_paid` events by minute of `ts` and `country`, sum `amount`; dedup by `order_id` | Detail `FINAL` or pre-aggregated MV |
| Paid orders | `uniqExact(order_id)` per minute/country | Same |
| AOV | GMV / paid orders | Dashboard |
| Top-N SKUs | Sum GMV by `sku`, take top N | Minute aggregate or detail |
| Cart → order → paid funnel | `add_to_cart → order_created → order_paid` over 7 days | `windowFunnel` |
| Freshness | `now64(3) - max(ingested_at)` (ingest lag) and `now64(3) - max(ts)` (event lag) | `lakehouse.events` |
| Duplicate rate | `(count() - uniqExact(event_id)) / count()` over recent minutes | `events` without FINAL |

> Amounts travel as JSON strings (`"128.50"`); extract with `toDecimal64OrZero(JSONExtractString(payload,'amount'), 2)` to avoid floating-point errors.

### 7.2 End-to-end real-time pipeline

```mermaid
flowchart LR
    U["Business systems"] -->|"publish JSON events"| PS["Pub/Sub<br/>events-raw"]
    PS -->|"subscription events-stream"| DF["Dataflow<br/>parse / 4s window + 2s buffer / 5000-row batches"]
    DF -->|"insert_distributed_sync=1"| EV["lakehouse.events<br/>Distributed(rand())"]
    EV --> EL["lakehouse.events_local<br/>ReplicatedReplacingMergeTree<br/>(event_type, ts, event_id)"]
    EL -->|"MV orders_state_mv<br/>order_* events only"| OL["training.orders_local<br/>ReplicatedReplacingMergeTree<br/>ORDER BY (order_id, updated_at)"]
    OL -->|"MV order_state_1m_mv<br/>argMaxState per minute/country/order"| AGG["training.order_state_1m_agg<br/>AggregatingMergeTree"]
    EL -->|"direct queries (exploration/reconciliation)"| BI1["BI / ad-hoc<br/>FINAL + JSONExtract"]
    OL -->|"FINAL / argMax exact queries"| BI2["Exact reports (low concurrency)"]
    AGG -->|"argMaxMerge + sum<br/>millisecond responses"| BI3["Real-time GMV dashboard (high concurrency)"]
    DF -.->|"parse failures"| DLQ["GCS deadletter"]
```

**Architecture rule**: materialized views must attach to the **local table** (`events_local` / `orders_local`), not the `Distributed` table. Writes to `events` are routed to each shard's `events_local`, so only local MVs fire; MV targets should also be local tables created `ON CLUSTER`, queried through Distributed wrappers or `clusterAllReplicas`. An MV attached to a Distributed table will **not** see writes forwarded through it.

### 7.3 Step 1: Derive an order state table from the event stream

```sql
-- 1) Order state local table (one per shard, replicated)
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
    order_id    String,
    user_id     String,
    amount      Decimal(18, 2),
    currency    LowCardinality(String),
    country     LowCardinality(String),
    status      LowCardinality(String),
    sku         LowCardinality(String),
    updated_at  DateTime64(3, 'UTC'),          -- business event time ts
    last_event_id String,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/training/orders_local', '{replica}', ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);

-- 2) Distributed wrapper for queries/writes (optional; dashboards mostly read MV wrappers)
CREATE TABLE IF NOT EXISTS training.orders ON CLUSTER lakehouse
AS training.orders_local
ENGINE = Distributed(lakehouse, training, orders_local, cityHash64(order_id));

-- 3) Materialized view listening on events_local for order_* events
CREATE MATERIALIZED VIEW IF NOT EXISTS training.orders_state_mv ON CLUSTER lakehouse
TO training.orders_local
AS
SELECT
    JSONExtractString(payload, 'order_id')                       AS order_id,
    JSONExtractString(payload, 'user_id')                        AS user_id,
    toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2)   AS amount,
    JSONExtractString(payload, 'currency')                       AS currency,
    JSONExtractString(payload, 'country')                        AS country,
    JSONExtractString(payload, 'status')                         AS status,
    JSONExtractString(payload, 'sku')                            AS sku,
    ts                                                           AS updated_at,
    event_id                                                     AS last_event_id
FROM lakehouse.events_local
WHERE event_type IN ('order_created', 'order_paid', 'order_refunded');
```

- The MV `WHERE` keeps non-order traffic out of `orders_local`.
- One order produces multiple versions (`created → paid → refunded`); the sorting key `(order_id, updated_at)` keeps versions adjacent and `ReplacingMergeTree(ingested_at)` keeps the latest ingested version on merge; duplicate deliveries of the same version also collapse.
- Each shard derives its own orders; `cityHash64(order_id)` on `training.orders` allows shard pruning when querying by `order_id`.
- **Backfill** if the MV is added later: run `INSERT INTO training.orders_local SELECT ... FROM lakehouse.events_local WHERE event_type IN (...) AND ts >= now() - INTERVAL 90 DAY` (same expressions as the MV) **before** creating the MV, otherwise the backfill would be double-written by the new MV.

### 7.4 Step 2: Exact queries (FINAL and argMax semantics)

```sql
-- A) GMV and paid orders per minute/country over the last hour (exact, FINAL)
SELECT
    toStartOfMinute(updated_at) AS minute,
    country,
    sum(amount)                 AS gmv,
    uniqExact(order_id)         AS paid_orders,
    round(gmv / nullIf(paid_orders, 0), 2) AS aov
FROM training.orders FINAL
WHERE status = 'paid'
  AND updated_at >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;

-- B) Equivalent argMax form (no FINAL; latest state per order first, then aggregate)
SELECT
    toStartOfMinute(paid_at) AS minute,
    country,
    sum(amount) AS gmv,
    uniqExact(order_id) AS paid_orders
FROM (
    SELECT
        order_id,
        argMax(status,     ingested_at) AS status,
        argMax(amount,     ingested_at) AS amount,
        argMax(country,    ingested_at) AS country,
        argMax(updated_at, ingested_at) AS paid_at
    FROM training.orders
    WHERE updated_at >= now() - INTERVAL 1 DAY
    GROUP BY order_id
)
WHERE status = 'paid' AND paid_at >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;
```

> In query B, `paid_at` is the time of the order's latest state event; a refunded order becomes `status='refunded'` and is excluded by `WHERE status='paid'`. For "GMV counted once at payment time and never retracted (refunds tracked separately)", use event-semantics queries or the MV in 7.5.

```sql
-- C) Minute GMV straight from the event stream (reconciliation/exploration)
SELECT
    toStartOfMinute(ts) AS minute,
    JSONExtractString(payload, 'country') AS country,
    sum(toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2)) AS gmv,
    uniqExact(JSONExtractString(payload, 'order_id')) AS paid_orders
FROM lakehouse.events FINAL
WHERE event_type = 'order_paid'
  AND ts >= now() - INTERVAL 1 HOUR
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;

-- D) Top 10 SKUs by GMV in the last hour
SELECT
    JSONExtractString(payload, 'sku') AS sku,
    sum(toDecimal64OrZero(JSONExtractString(payload, 'amount'), 2)) AS gmv,
    uniqExact(JSONExtractString(payload, 'order_id')) AS orders
FROM lakehouse.events FINAL
WHERE event_type = 'order_paid'
  AND ts >= now() - INTERVAL 1 HOUR
GROUP BY sku
ORDER BY gmv DESC
LIMIT 10;

-- E) Funnel: add_to_cart -> order_created -> order_paid in 7 days per user
SELECT level, count() AS users
FROM (
    SELECT
        JSONExtractString(payload, 'user_id') AS user_id,
        windowFunnel(7 * 86400)(
            ts,
            event_type = 'add_to_cart',
            event_type = 'order_created',
            event_type = 'order_paid'
        ) AS level
    FROM lakehouse.events FINAL
    WHERE event_type IN ('add_to_cart', 'order_created', 'order_paid')
      AND ts >= now() - INTERVAL 8 DAY
    GROUP BY user_id
)
GROUP BY level
ORDER BY level;

-- F) Freshness and duplicate-rate self-check (last 5 minutes; no FINAL to see raw ingest)
SELECT
    count()                                   AS raw_rows,
    uniqExact(event_id)                       AS unique_event_ids,
    raw_rows - unique_event_ids               AS duplicate_rows,
    round(100 * duplicate_rows / nullIf(raw_rows, 0), 2) AS duplicate_pct,
    max(ingested_at)                          AS last_ingested_at,
    now64(3) - max(ingested_at)               AS ingest_lag,
    now64(3) - max(ts)                        AS event_lag,
    countIf(ingested_at - ts > INTERVAL 10 SECOND) AS late_rows
FROM lakehouse.events
WHERE ts >= now() - INTERVAL 5 MINUTE;
```

### 7.5 Step 3: High-concurrency dashboards—AggregatingMergeTree pre-aggregation

`FINAL` detail scans degrade under high concurrency and growing data; dashboards should use MV pre-aggregation. Following the industry convention "**GMV is frozen at the payment minute**" (refunds are a separate metric), multiple versions of an order cannot inflate the same minute:

```sql
-- 1) Target table: key = (minute, country, order_id); versions of a key merge via argMax state
CREATE TABLE IF NOT EXISTS training.order_state_1m_agg ON CLUSTER lakehouse
(
    minute       DateTime,
    country      LowCardinality(String),
    order_id     String,
    amount_state AggregateFunction(argMax, Decimal(18, 2), DateTime64(3, 'UTC')),
    status_state AggregateFunction(argMax, LowCardinality(String), DateTime64(3, 'UTC')),
    sku_state    AggregateFunction(argMax, LowCardinality(String), DateTime64(3, 'UTC')),
    user_state   AggregateFunction(argMax, String, DateTime64(3, 'UTC'))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (minute, country, order_id);

-- 2) MV listening on orders_local; aggregates states per (minute, country, order_id) within each block
CREATE MATERIALIZED VIEW IF NOT EXISTS training.order_state_1m_mv ON CLUSTER lakehouse
TO training.order_state_1m_agg
AS
SELECT
    toStartOfMinute(updated_at) AS minute,
    country,
    order_id,
    argMaxState(amount, ingested_at) AS amount_state,
    argMaxState(status, ingested_at) AS status_state,
    argMaxState(sku,    ingested_at) AS sku_state,
    argMaxState(user_id, ingested_at) AS user_state
FROM training.orders_local
GROUP BY minute, country, order_id;

-- 3) Dashboard query: merge states per order first, then aggregate by minute/country
SELECT
    minute,
    country,
    sum(amount)          AS gmv,
    uniqExact(order_id)  AS paid_orders,
    round(gmv / nullIf(paid_orders, 0), 2) AS aov
FROM (
    SELECT
        minute,
        country,
        order_id,
        argMaxMerge(amount_state) AS amount,
        argMaxMerge(status_state) AS status
    FROM training.order_state_1m_agg
    WHERE minute >= now() - INTERVAL 1 HOUR
    GROUP BY minute, country, order_id
)
WHERE status = 'paid'
GROUP BY minute, country
ORDER BY minute DESC, gmv DESC;
```

**Why this resists duplicate delivery**: a redelivered `order_paid` creates another row with the same `(minute, country, order_id)`, and its states are `argMaxState(...)`; AggregatingMergeTree merges and `argMaxMerge` collapse them to the value with the largest `ingested_at`. Different events for the same order (e.g., created at 10:01, paid at 10:02) land in different `minute` rows; only rows with `status='paid'` contribute to GMV, so `order_created` rows (`status='created'`) are filtered out. Refund events form another minute row with `status='refunded'` and do not alter the frozen payment-minute GMV—add a separate refund MV for net GMV. **Reconciliation**: compare MV results against the exact queries in 7.4 (or Iceberg silver batch) daily; differences usually come from late-arriving events, which can be recomputed offline.

### 7.6 Consistency and latency trade-offs

```mermaid
sequenceDiagram
    autonumber
    participant Biz as Business system
    participant PS as Pub/Sub
    participant DF as Dataflow (4s window + 2s buffer)
    participant CH as ClickHouse events_local
    participant MV as orders_state_mv -> orders_local
    participant AGG as order_state_1m_mv -> order_state_1m_agg
    participant BI as Dashboard
    Biz->>PS: Publish order_paid (t=0s)
    PS->>DF: Message visible (~100-500ms)
    DF->>DF: Event-time/processing windows + batching (~2-6s)
    DF->>CH: INSERT events (insert_distributed_sync=1, waits for all shards)
    CH->>MV: Same INSERT fires local MV -> writes orders_local
    MV->>AGG: orders_local INSERT fires MV -> writes order_state_1m_agg
    CH-->>DF: ACK (all shards persisted)
    DF-->>BI: End-to-end visibility typically 3-8s (P95 depends on window alignment, merges, replication)
    BI->>AGG: Query minute GMV (argMaxMerge)
    BI->>CH: Verify freshness (max(ingested_at))
```

| Concern | Detail `FINAL` | Pre-aggregated MV | Notes |
| --- | --- | --- | --- |
| Visibility latency | Queryable right after ACK (seconds) | Triggered with the write, also nearly immediate | Most latency is Dataflow windows and `insert_distributed_sync` |
| Query latency (1 hour × country) | Grows with parts/rows: tens of ms to seconds | Typically a few to tens of ms (rows = minute × country × order) | Prefer MV for high-concurrency dashboards |
| Exactness | High (depends on `FINAL`) | High (`argMax` state collapses per order; semantics in 7.5) | Daily reconciliation as a safety net |
| Sensitivity to late events | Minute derived from `ts`; included if inside query window | Minute derived from `updated_at`; late event lands in its minute row | Monitor `ingest_lag` / `event_lag` |
| Write amplification | 1 write to events_local | Plus writes to orders_local and aggregate tables | MVs amplify replication and merge pressure; watch `queue_size` / `MaxPartCountForPartition` |
| Backfill cost | None | New MV requires backfill from `orders_local` | Backfill by partition in batches to limit merge pressure |

### Lab 7: Build and query the MV chain

```bash
# 1) Create orders_local / orders_state_mv (same DDL as 7.3)
ch --multiquery --query "
CREATE TABLE IF NOT EXISTS training.orders_local ON CLUSTER lakehouse
(
    order_id String, user_id String, amount Decimal(18,2),
    currency LowCardinality(String), country LowCardinality(String),
    status LowCardinality(String), sku LowCardinality(String),
    updated_at DateTime64(3,'UTC'), last_event_id String,
    ingested_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/training/orders_local','{replica}', ingested_at)
PARTITION BY toYYYYMM(updated_at)
ORDER BY (order_id, updated_at);
CREATE MATERIALIZED VIEW IF NOT EXISTS training.orders_state_mv ON CLUSTER lakehouse
TO training.orders_local
AS
SELECT JSONExtractString(payload,'order_id') AS order_id,
       JSONExtractString(payload,'user_id') AS user_id,
       toDecimal64OrZero(JSONExtractString(payload,'amount'),2) AS amount,
       JSONExtractString(payload,'currency') AS currency,
       JSONExtractString(payload,'country') AS country,
       JSONExtractString(payload,'status') AS status,
       JSONExtractString(payload,'sku') AS sku,
       ts AS updated_at, event_id AS last_event_id
FROM lakehouse.events_local
WHERE event_type IN ('order_created','order_paid','order_refunded');"

# 2) Write 3 order events through the Distributed table (events -> events_local -> MV -> orders_local)
ch --multiquery --query "
INSERT INTO lakehouse.events (event_id,event_type,ts,source,payload) VALUES
 ('ord-1','order_created', now64(3), 'test', '{\"order_id\":\"o-2001\",\"user_id\":\"u-1\",\"amount\":\"128.50\",\"currency\":\"CNY\",\"country\":\"CN\",\"status\":\"created\",\"sku\":\"sku-9\"}'),
 ('ord-2','order_paid',    now64(3), 'test', '{\"order_id\":\"o-2001\",\"user_id\":\"u-1\",\"amount\":\"128.50\",\"currency\":\"CNY\",\"country\":\"CN\",\"status\":\"paid\",\"sku\":\"sku-9\"}'),
 ('ord-3','order_paid',    now64(3), 'test', '{\"order_id\":\"o-2002\",\"user_id\":\"u-2\",\"amount\":\"59.90\",\"currency\":\"USD\",\"country\":\"US\",\"status\":\"paid\",\"sku\":\"sku-2\"}');"

# 3) Inspect orders_local and distributed orders with FINAL
ch --query "SELECT order_id, status, amount, country FROM training.orders_local FINAL ORDER BY order_id, updated_at"
ch --query "SELECT order_id, status, amount FROM training.orders FINAL ORDER BY order_id, updated_at"

# 4) Create the 7.5 aggregate table and MV, then redeliver the same order_paid event id
#    (DDL in 7.5; execute it with ch --multiquery, then:)
ch --query "INSERT INTO lakehouse.events (event_id,event_type,ts,source,payload) VALUES
 ('ord-2','order_paid', now64(3), 'test', '{\"order_id\":\"o-2001\",\"user_id\":\"u-1\",\"amount\":\"128.50\",\"currency\":\"CNY\",\"country\":\"CN\",\"status\":\"paid\",\"sku\":\"sku-9\"}')"

# 5) Query the dashboard SQL from 7.5 (part 3); GMV must not double
ch --query "SELECT minute, country, sum(amount) AS gmv, uniqExact(order_id) AS paid_orders
FROM (
  SELECT minute, country, order_id,
         argMaxMerge(amount_state) AS amount,
         argMaxMerge(status_state) AS status
  FROM training.order_state_1m_agg
  GROUP BY minute, country, order_id
)
WHERE status='paid'
GROUP BY minute, country
ORDER BY minute DESC"
```

**Expected**: `training.orders_local FINAL` has order data right after writing to `events` (proving the MV on `events_local` fires); after resending `ord-2`, `o-2001` is still one row and dashboard GMV stays `128.50` (not `257.00`), with `paid_orders` 1 for CN and 1 for US.

### Official references

- [CREATE VIEW (Materialized View)](https://clickhouse.com/docs/sql-reference/statements/create/view), [AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree), [AggregateFunction](https://clickhouse.com/docs/sql-reference/data-types/aggregatefunction)
- [JSON Functions](https://clickhouse.com/docs/sql-reference/functions/json-functions), [windowFunnel](https://clickhouse.com/docs/sql-reference/aggregate-functions/parametric-functions), [Window Functions](https://clickhouse.com/docs/sql-reference/window-functions)
- [argMax](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/argmax), [Working with ReplacingMergeTree](https://clickhouse.com/docs/guides/replacing-merge-tree)

### Chapter self-check

<details>
<summary>1. Why must `orders_state_mv` be attached to `events_local` rather than `events`?</summary>

MVs are write triggers that only see INSERTs into their source table. Writes to `lakehouse.events` (Distributed) are forwarded to each shard's `events_local`; an MV attached to `events_local` fires on every shard and writes into the local orders table there. An MV on the Distributed table would not fire.
</details>

<details>
<summary>2. Why doesn't duplicate delivery double the GMV in the pre-aggregated dashboard?</summary>

The target is keyed by `(minute, country, order_id)` and stores `argMaxState(..., ingested_at)`. Duplicate events hit the same key; AggregatingMergeTree and query-time `argMaxMerge` collapse them to the value with the largest ingest time before summing by minute/country.
</details>

<details>
<summary>3. If the business wants refunds to reduce GMV (net GMV), what is missing in 7.5?</summary>

The 7.5 GMV is frozen at the payment minute; refund events land in a refund-minute row with `status='refunded'` and are filtered out. Add a separate refund MV (refund-minute totals) and report GMV, refunds, and net GMV = GMV − refunds; retracting the original payment minute would require joining back by `order_id` and is much costlier.
</details>

<details>
<summary>4. Which two delays should a freshness monitor track?</summary>

`ingest_lag = now64(3) - max(ingested_at)`: time since data was last written to ClickHouse—reflects the ingest pipeline/ClickHouse health. `event_lag = now64(3) - max(ts)`: time since the newest event's business timestamp—also reflects upstream production and late events.
</details>

---

## Chapter 8 Operations: Replication Health, Merges, Mutations, Backup, Upgrades, and Alerts

> Aligned with [`docs/operations.md`](../../operations.md), adding mechanics, SQL details, and drills. Run inspection queries with the `reader` account to avoid accidental writes.

### 8.1 Daily inspection checklist

| Frequency | Check | Command / SQL |
| --- | --- | --- |
| Daily | Pods / PVCs / Helm status | `kubectl -n lakehouse get pods,pvc`, `helm status clickhouse -n lakehouse` |
| Daily | Replication health | `system.replicas` (8.2) |
| Daily | Partition parts, disk usage | `system.parts` aggregation (5.2), `system.disks` |
| Daily | Slow and failed queries | `system.query_log` (6.12) |
| Daily | Ingest freshness | Query F in 7.4 / `max(ingested_at)` |
| Weekly | Merge and mutation backlog | `system.merges`, `system.mutations` (8.3/8.4) |
| As needed | Keeper session and quorum | `system.replicas.is_readonly`, Keeper logs, `system.zookeeper` (8.8) |

### 8.2 Replication health: `system.replicas` and `system.replication_queue`

```sql
-- Detect unhealthy replicas (empty result = healthy; adapted from the official system.replicas query)
SELECT
    database, table, is_leader, is_readonly, is_session_expired,
    queue_size, inserts_in_queue, merges_in_queue, part_mutations_in_queue,
    absolute_delay, log_max_index, log_pointer,
    total_replicas, active_replicas, lost_part_count,
    last_queue_update_exception, zookeeper_exception
FROM system.replicas
WHERE is_readonly
   OR is_session_expired
   OR future_parts > 20
   OR parts_to_check > 10
   OR queue_size > 20
   OR inserts_in_queue > 10
   OR log_max_index - log_pointer > 10
   OR total_replicas < 2
   OR active_replicas < total_replicas;

-- Replication queue details: which entry types are stuck
SELECT
    database, table, type, source_replica, new_part_name,
    num_tries, num_postponed, postpone_reason, last_exception,
    create_time, last_attempt_time
FROM system.replication_queue
ORDER BY num_tries DESC, create_time
LIMIT 30
FORMAT Vertical;
```

| Field/symptom | Meaning | Action |
| --- | --- | --- |
| `is_readonly=1` | Keeper session broken/no quorum; writes refused | Check Keeper quorum and network (8.8); reconnects automatically |
| `is_session_expired=1` | Keeper session expired | Same Keeper investigation; check server logs for zookeeper connection errors |
| High `queue_size` / `inserts_in_queue` | Replication entries piling up (source unreachable, slow disk/network) | Inspect `last_exception`, port 9009 connectivity, disk space |
| Rising `absolute_delay` | Replica lag in seconds | Check for large parts, merge backlog, disk I/O |
| `active_replicas < total_replicas` | Some replicas unreachable | Check Pods are Running/Ready; verify cause before restarts |
| `lost_part_count > 0` | A part was permanently lost | Investigate PVC deletion or unrecoverable corruption; replay from bronze if needed |
| Growing `num_tries` | Same entry failing repeatedly | `last_exception` usually names the cause (checksum, no space, Keeper errors) |

### 8.3 Merges, parts, and background activity

```sql
-- Running merges
SELECT database, table, partition_id, elapsed, progress, merge_type,
       num_parts, result_part_name, formatReadableSize(total_size_bytes_compressed) AS size
FROM system.merges
ORDER BY elapsed DESC;

-- Part events in the last hour
SELECT event_time, event_type, database, table, partition_id, part_name, rows,
       formatReadableSize(size_in_bytes) AS size, error
FROM system.part_log
WHERE event_time > now() - INTERVAL 1 HOUR
ORDER BY event_time DESC
LIMIT 50;

-- Per-table storage overview
SELECT table, count() AS active_parts, sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS disk,
       formatReadableSize(sum(data_compressed_bytes)) AS compressed,
       formatReadableSize(sum(data_uncompressed_bytes)) AS uncompressed,
       round(sum(data_uncompressed_bytes) / nullIf(sum(data_compressed_bytes), 0), 2) AS ratio
FROM system.parts
WHERE active AND database = 'lakehouse'
GROUP BY table;

-- Disks and capacity
SELECT name, path, formatReadableSize(total_space) AS total,
       formatReadableSize(free_space) AS free, formatReadableSize(used_space) AS used
FROM system.disks;
```

**When parts pile up**: first check whether batches are too small (raise Dataflow batch size/reduce client micro-batches), then whether one partition keeps accumulating. Pause/degrade writes and let merges catch up; inspect `system.merge_tree_settings` (`parts_to_delay_insert`, `parts_to_throw_insert`, `max_bytes_to_merge_at_max_space_in_pool`). As a last resort, `OPTIMIZE TABLE ... PARTITION ... FINAL` off-peak. Never hide the problem by raising `parts_to_throw_insert`.

### 8.4 Mutations vs lightweight DELETE

`UPDATE`/`DELETE` are **asynchronous mutations**: affected parts are rewritten and swapped in.

| Operation | Mechanism | Cost | Guidance |
| --- | --- | --- | --- |
| `ALTER TABLE ... UPDATE col = expr WHERE ...` | Mutation: rewrites affected part column files | High | Batch corrections/cleanups; avoid frequent small ones |
| `ALTER TABLE ... DELETE WHERE ...` | Mutation: rewrites affected parts and marks deletes | High | Large conditional deletes (e.g., test data); prefer `DROP PARTITION` |
| `DELETE FROM table WHERE ...` (lightweight delete) | Writes a `_row_exists` mask, internally an `ALTER ... UPDATE _row_exists = 0` mutation; queries add `PREWHERE _row_exists` | Medium (updates mask column, hardlinks others in wide parts) | Small deletes; `lightweight_deletes_sync` controls waiting |
| `ALTER TABLE ... DROP PARTITION ...` | Drops files and metadata | Very low (seconds) | Whole-partition deletes/rollbacks (best with day/month partitions) |
| `TRUNCATE TABLE` | Empties the table | Low | Tests/rebuilds |
| Insert a new version into `ReplacingMergeTree` | Append only | Low (normal write) | Standard way to express updates via version columns |
| `OPTIMIZE ... FINAL CLEANUP` (with `is_deleted`) | Physically removes tombstones on merge | High | Off-peak when immediate purge is required |

```sql
-- Mutation progress/history
SELECT database, table, mutation_id, command, create_time, is_done,
       parts_to_do, parts_to_do_names, latest_failed_part, latest_fail_reason
FROM system.mutations
WHERE is_done = 0 OR create_time > now() - INTERVAL 1 HOUR
ORDER BY create_time DESC
LIMIT 20;

-- Lightweight delete example (lab table)
DELETE FROM training.events_lab WHERE event_id = 'e-1000';          -- waits for mask write by default
SELECT count() FROM training.events_lab WHERE event_id = 'e-1000';   -- 0 (logical delete effective)
-- Physical reclaim happens on later merges; for bulk deletes use DROP PARTITION or re-ingest via Replacing
```

### 8.5 Backup and restore: replay from the lake first, BACKUP/RESTORE when needed

Repository layering ([`operations.md`](../../operations.md) §3):

| Layer | Location | Source of truth? | Protection | Recovery |
| --- | --- | --- | --- | --- |
| Bronze raw events | `gs://<bucket>/bronze/events/` (Parquet + Zstd) | ✅ | GCS versioning (keep 3 non-current versions), lifecycle cooling (30d Nearline / 90d Coldline) | Restore object versions |
| Iceberg silver | `gs://<bucket>/lakehouse/` + BigLake Metastore | ✅ | Iceberg snapshots (keep 5 / 7 days) + weekly maintenance | Time travel/rollback/replay from bronze |
| ClickHouse hot data | `premium-rwo` PVC per Pod | ❌ derived serving layer (90-day TTL) | Multi-replica + PDB | Replay from bronze, or fresh PVC + replica sync |

**Strategy 1 (recommended): replay from bronze; no undeclared ClickHouse backups.** ClickHouse data is fully rebuildable from bronze (bounded Dataflow read of `gs://.../bronze/events`, or `s3`/`gcs` table functions with GCS S3-interop HMAC). Replicas + PVC cover node failures. Disable `insert_distributed_sync` temporarily during backfill for throughput ([`operations.md`](../../operations.md) §3). GCS versioning and Iceberg snapshots are the last line of defense—never run destructive operations on the only copy.

**Strategy 2: native `BACKUP/RESTORE` when required**:

```sql
-- Syntax: BACKUP DATABASE|TABLE ... TO S3('<endpoint>/<path>', '<access_key>', '<secret>') / Disk(...) / File(...)
-- Example using the GCS S3-interop endpoint (create an HMAC key in GCP; keep it out of Git/logs)
BACKUP TABLE lakehouse.events_local
TO S3('https://storage.googleapis.com/<bucket>/clickhouse-backups/2026-01-05/events_local',
      '<HMAC_ACCESS_KEY>', '<HMAC_SECRET>')
SETTINGS compression_method = 'zstd';

SELECT event_time, status, error, query_id FROM system.backups ORDER BY event_time DESC LIMIT 5;

RESTORE TABLE lakehouse.events_local AS training.events_restored
FROM S3('https://storage.googleapis.com/<bucket>/clickhouse-backups/2026-01-05/events_local',
        '<HMAC_ACCESS_KEY>', '<HMAC_SECRET>');
```

- The current chart has **no backup disk, no S3 disk, no HMAC credentials, and no backup CronJob**. Enabling native backups requires: HMAC key in Secret Manager → injected via env/XML (never plaintext ConfigMap) → a Kubernetes CronJob running `BACKUP ...` → alerting on `system.backups` failures → periodic RESTORE drills into a separate table. Community tools (e.g., clickhouse-backup) add another self-hosted component and CVE surface, conflicting with the repository's minimal-self-hosted principle—require review.
- Granularity: `BACKUP TABLE` on a Replicated table reads from one replica; in production run it on one replica only (with `ON CLUSTER`, avoid duplicate backups to the same path).

```mermaid
stateDiagram-v2
    [*] --> Healthy: replicas in sync
    Healthy --> ReadOnly: Keeper session issue / majority lost
    ReadOnly --> Healthy: Keeper recovers; session rebuilt and queue caught up
    Healthy --> Degraded: one replica PVC corrupted / node failure
    Degraded --> Healthy: delete bad PVC, restart Pod, fetch parts from peer replica
    Degraded --> Rebuild: entire shard lost (rare)
    Rebuild --> Healthy: replay from bronze (sync writes can be disabled during replay)
    Healthy --> [*]
```

### 8.6 Upgrades and rollback

```bash
# Standard upgrade flow (operations.md section 4.2)
make pin-images
python scripts/check-images.py charts/clickhouse/values.yaml
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml

# After Artifact Analysis passes, upgrade with the prod overlay
helm upgrade clickhouse charts/clickhouse -n lakehouse \
  -f charts/clickhouse/values-prod.yaml \
  --set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@${PROJECT_ID}.iam.gserviceaccount.com \
  --wait --timeout 15m

# Roll back to the previous revision
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m
```

- **Rolling order**: StatefulSet replaces Pods from the highest ordinal down (`server-3 → 2 → 1 → 0`), one at a time, waiting for Ready; each shard keeps at least one replica. Prod `terminationGracePeriodSeconds: 180` allows graceful shutdown.
- **Keeper upgrades**: the Keeper StatefulSet rolls the same way, one Pod at a time, preserving majority. Check release notes for version compatibility; prefer upgrading Keeper before Server while staying above the compatible minimum.
- **DDL/data format compatibility**: ClickHouse generally reads older parts, but formats/types/replication log entries written by a newer version may be unreadable by older nodes during a rolling upgrade. Avoid new-feature DDL in the upgrade window; before rollback confirm no newer-format data was written. Watch `system.replicas.last_queue_update_exception` (typical when old nodes cannot parse entries written by newer nodes).
- **Pre-flight**: review rendered manifests (`helm template`, or `helm diff` if installed); confirm replay-from-bronze is possible; verify replicas are healthy and no heavy mutations/merges are peaking; run in the maintenance window (GKE default UTC 18:00).
- **Supply chain**: official `clickhouse/clickhouse-server` and `clickhouse/clickhouse-keeper` only; `check-images.py` bans `:latest`; prefer mirroring to Artifact Registry, scanning with Artifact Analysis, and pointing `repository` at the private repo with digests; with `enable_binary_authorization=true` only attested images deploy.

### 8.7 PVC expansion

```bash
# 1) Confirm the StorageClass supports online expansion
kubectl get storageclass premium-rwo -o yaml | grep -i allowVolumeExpansion

# 2) Patch each PVC directly (volumeClaimTemplates on a StatefulSet is immutable)
kubectl -n lakehouse get pvc
kubectl -n lakehouse patch pvc data-clickhouse-server-0 -p '{"spec":{"resources":{"requests":{"storage":"750Gi"}}}}'
kubectl -n lakehouse patch pvc data-clickhouse-server-1 -p '{"spec":{"resources":{"requests":{"storage":"750Gi"}}}}'
# Same for all 4 server PVCs (and 3 Keeper PVCs if needed)

# 3) Keep values in sync (values-prod.yaml -> server.storage: 750Gi) for future Pods
#    Note: helm upgrade fails with an immutable-field error if volumeClaimTemplates changes;
#    patch PVCs online first, then plan the StatefulSet template/values alignment.

# 4) Verify
kubectl -n lakehouse get pvc
ch --query "SELECT name, formatReadableSize(total_space) AS total, formatReadableSize(free_space) AS free FROM system.disks"
```

- **Key caveat**: `volumeClaimTemplates` is immutable on StatefulSets. Changing `server.storage` and running `helm upgrade` yields `Forbidden: updates to statefulset spec ... are forbidden`. Correct online path: patch PVCs directly and update values to match. If the StatefulSet template must change too, `kubectl delete statefulset clickhouse-server --cascade=orphan` then `helm upgrade` to recreate it (Pods and PVCs survive)—assess and rehearse first.
- Free space does not drop immediately; ClickHouse uses the new space for writes and merges.

### 8.8 Keeper recovery and quorum

```mermaid
flowchart TD
    A["Keeper issue / server is_readonly=1"] --> B{"Ready Keeper Pods out of 3?"}
    B -->|"at least 2"| C["Quorum intact: inspect logs/PVC/node of the lost Pod"]
    B -->|"less than 2 (majority lost)"| D["Writes refused / replicas read-only; reads may still work"]
    C --> E["Restart the bad Keeper Pod: kubectl delete pod clickhouse-keeper-X"]
    E --> F["Raft catches up logs/snapshots; wait for Ready"]
    D --> G{"Can at least one old Pod be recovered?"}
    G -->|"Yes (transient node/network/PVC issue)"| E
    G -->|"No (PVC permanently lost)"| H["Rebuild from a healthy Keeper's PVC snapshot/replica, or re-register replicas on a new cluster"]
    H --> I["Never delete all Keeper PVCs at once: metadata/replication log loss prevents tables from mounting"]
    F --> J["Verify system.replicas.is_readonly=0 and queue_size drops"]
    I --> J
```

- **Dev has a single Keeper**: during its restart, servers cannot write and may become read-only—expected. Do not confuse "Keeper restarted" with "data corruption".
- **Prod has 3 Keepers**: tolerates one failure. Losing two means no majority: servers cannot commit replication log entries or DDL; writes fail or replicas go read-only. Restore at least 2 Keepers first (restart, network, PVC). Never delete all Keeper data directories.
- **Diagnosis**: `kubectl -n lakehouse logs clickhouse-keeper-0 --tail=200`; inside a server Pod run `SELECT * FROM system.zookeeper WHERE path = '/clickhouse'`; check `system.replicas.zookeeper_exception` and `is_session_expired`.
- **Ordering**: do not restart many servers before Keeper is healthy (session rebuild storms). Handle one Pod at a time, waiting for Ready and a falling queue (matching [`operations.md`](../../operations.md) §7.2).

### 8.9 Monitoring, metrics, and alert ideas

**Exposure**: `<prometheus>` in `config.xml` (port 9363 `/metrics`, with metrics/asynchronous_metrics/events/errors/histograms); the prod overlay's `PodMonitoring` scrapes every 30s (10s timeout); the cluster enables `managed_prometheus`. GMP prefixes names with `ClickHouse...` (e.g., `ClickHouseProfileEvents_FailedInsertQuery`).

| Metric (GKE Managed Prometheus name example) | Meaning | Suggested alert (example) | Runbook |
| --- | --- | --- | --- |
| `ClickHouseProfileEvents_FailedInsertQuery` | Failed INSERTs in the period | rate > 0 for 5m | 8.10 write failure |
| `ClickHouseProfileEvents_FailedSelectQuery` | Failed SELECTs | rate > 0 for 5m | Inspect `query_log` exceptions |
| `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` | Max replica lag (seconds) | > 60s for 5m (prod, 2 replicas) | 8.2 / 8.8 |
| `ClickHouseAsyncMetrics_MaxPartCountForPartition` | Max active parts in one partition | > 150 warn, > 300 critical (default `parts_to_throw_insert`) | 5.2 / 8.3 |
| `ClickHouseMetrics_Query` | Current concurrent queries | 70–80% of `max_concurrent_queries` (100) | 6.13 throttling/thread tuning |
| Disk used/total (e.g., `system.disks` or `ClickHouseAsyncMetrics_DiskUsed`) | Disk utilization | > 75% warn, > 85% critical | 8.7 expansion / TTL check |
| `ClickHouseMetrics_MemoryTracking` / `AsyncMetrics_OSMemoryTotal` | Process tracking/system memory | Near 80% of limit (`max_server_memory_usage_to_ram_ratio`) | 6.13 / raise limit |
| `ClickHouseAsyncMetrics_ReplicasMaxQueueSize` | Max replication queue length | > 100 for 5m | 8.2 |
| Throughput (`ClickHouseProfileEvents_Query`, `SelectQuery`, `InsertQuery`) | Query/insert rates | Trend dashboards | Capacity planning (10.8) |

> Exact names depend on the actual `/metrics` output (ProfileEvents/AsyncMetrics sets vary slightly by version); inside a Pod you can query `system.metrics`, `system.asynchronous_metrics`, and `system.events`. Reuse the Cloud Monitoring pattern in `infra/monitoring.tf` to build GMP dashboards and AlertPolicies, and configure `alert_notification_channel_ids` so notifications are actually delivered.

**Logs**:

```bash
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse logs clickhouse-keeper-0 --tail=100
```

### 8.10 Troubleshooting playbook (aligned with operations.md §7, extended)

**A. ClickHouse Pod NotReady / writes failing**

```mermaid
flowchart TD
    A["Pod NotReady / write failures"] --> B["kubectl get pods / describe pod"]
    B --> C{"PVC Bound and disk not full?"}
    C -->|"No"| C1["Fix PVC / expand (8.7) or free space"]
    C -->|"Yes"| D{"Keeper majority alive?<br/>system.replicas.is_readonly"}
    D -->|"No"| D1["Recover Keeper per 8.8; wait for session rebuild"]
    D -->|"Yes"| E{"What do logs say?"}
    E -->|"Auth failure / probe failure"| E1["Verify clickhouse-credentials matches Secret; restart Pod"]
    E -->|"Too many parts"| E2["Pause/lower writes, wait for merges or merge partitions (8.3)"]
    E -->|"MEMORY_LIMIT / OOMKilled"| E3["Lower query concurrency/memory or raise limit (6.13)"]
    E -->|"Other"| E4["Use logs, part_log, query_log; check peer replicas before restarting one Pod"]
    C1 --> F["Verify: SELECT 1 + system.replicas"]
    D1 --> F
    E1 --> F
    E2 --> F
    E3 --> F
    E4 --> F
```

**B. Read-only replica (`is_readonly=1`)**: verify Keeper (Pods, logs, `SELECT * FROM system.zookeeper WHERE path='/clickhouse'`) → check server logs for ZooKeeper/Keeper errors → sessions rebuild automatically after Keeper recovers; if quorum is unrecoverable, plan cluster rebuild and replica registration (data from peers/bronze).

**C. Dataflow write failures / subscription backlog**: `gcloud dataflow jobs list --region="$REGION"`; inspect `ClickHouseWriter` errors (`gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR'`); confirm the ILB IP exists and `CLICKHOUSE_HOST` matches; confirm `lakehouse-streaming` has `secretAccessor`; confirm passwords match; after fixing ClickHouse-side bottlenecks, restart/scale workers (`make stream-deploy STREAM_MAX_WORKERS=8` or `stream-update`). Pub/Sub retains messages within its retention window.

**D. Slow queries / dashboard timeouts**: find the slowest queries and `memory_usage` in `system.query_log`; validate pruning with `EXPLAIN indexes=1`; adopt MVs; check `ClickHouseMetrics_Query` for queuing; set `max_execution_time` and `max_result_rows` for ad-hoc queries.

**E. Disk nearly full**: check `system.disks` and `df -h`; look for abnormally large tables/partitions and whether TTL is firing (`SELECT * FROM system.parts WHERE active AND table='...' ORDER BY min_time`); free space with `DROP PARTITION`/`OPTIMIZE ... FINAL`; emergency: expand PVC (8.7) or lower TTL temporarily (business sign-off; irreversible).

### Lab 8: Operations drill—metrics endpoint, system tables, lightweight delete, backup

```bash
# 1) Verify the Prometheus endpoint via port-forward to Pod port 9363
kubectl -n lakehouse port-forward pod/clickhouse-server-0 9363:9363 >/tmp/ch-port-forward.log 2>&1 &
PF_PID=$!
sleep 2
curl -s http://127.0.0.1:9363/metrics | grep -E '^(ClickHouseProfileEvents_FailedInsertQuery|ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay|ClickHouseMetrics_Query)' | head -5
curl -s http://127.0.0.1:9363/metrics | wc -l
kill $PF_PID

# 2) System table inspection
ch --query "SELECT database, table, is_readonly, queue_size, absolute_delay, total_replicas, active_replicas FROM system.replicas"
ch --query "SELECT table, partition, count() AS parts, sum(rows) AS rows, formatReadableSize(sum(bytes_on_disk)) AS size
            FROM system.parts WHERE active AND database='training' GROUP BY table, partition ORDER BY parts DESC"
ch --query "SELECT database, table, mutation_id, command, is_done, parts_to_do FROM system.mutations ORDER BY create_time DESC LIMIT 5"

# 3) Lightweight DELETE observation (lab table)
ch --query "DELETE FROM training.events_lab WHERE event_id = 'e-1000'"
ch --query "SELECT count() FROM training.events_lab WHERE event_id = 'e-1000'"
ch --query "SELECT database, table, mutation_id, command, is_done FROM system.mutations WHERE table='events_lab' ORDER BY create_time DESC LIMIT 3"

# 4) Merge/TTL observation (safe on the lab table)
ch --query "OPTIMIZE TABLE training.events_lab FINAL"
ch --query "SELECT name, level, rows, formatReadableSize(bytes_on_disk) AS size FROM system.parts
            WHERE active AND database='training' AND table='events_lab' ORDER BY name"

# 5) (Optional) local backup/restore drill: BACKUP to the default disk, then RESTORE to a new table
ch --query "BACKUP TABLE training.events_lab TO Disk('default', 'backup_events_lab_$(date +%s).zip')"
ch --query "SELECT event_time, status, error FROM system.backups ORDER BY event_time DESC LIMIT 3 FORMAT Vertical"
# Note the backup filename above, then restore:
# ch --query "RESTORE TABLE training.events_lab AS training.events_lab_restored FROM Disk('default', '<filename>')"
# ch --query "SELECT count() FROM training.events_lab_restored"
```

**Expected**: `curl` returns dozens to hundreds of `ClickHouse*` metrics (including `ClickHouseMetrics_Query` and failure counters); in dev `system.replicas` shows `total_replicas=1, active_replicas=1`; after the lightweight delete, `system.mutations` shows an `ALTER TABLE training.events_lab UPDATE _row_exists = 0 WHERE ...` mutation (eventually `is_done=1`); the backup creates a `BACKUP_CREATED` row in `system.backups`. If the Pod lacks permission for the backup directory or disk configuration differs, record the error and review the backup enablement requirements in 8.5.

### Official references

- System tables: [System Tables](https://clickhouse.com/docs/operations/system-tables), [replicas](https://clickhouse.com/docs/operations/system-tables/replicas), [replication_queue](https://clickhouse.com/docs/operations/system-tables/replication_queue)
- Merges/parts/mutations: [merges](https://clickhouse.com/docs/operations/system-tables/merges), [parts](https://clickhouse.com/docs/operations/system-tables/parts), [part_log](https://clickhouse.com/docs/operations/system-tables/part_log), [mutations](https://clickhouse.com/docs/operations/system-tables/mutations)
- Mutations/deletes/partitions: [ALTER DELETE/UPDATE](https://clickhouse.com/docs/sql-reference/statements/alter/delete), [Lightweight DELETE](https://clickhouse.com/docs/sql-reference/statements/delete), [OPTIMIZE](https://clickhouse.com/docs/sql-reference/statements/optimize), [ALTER PARTITION](https://clickhouse.com/docs/sql-reference/statements/alter/partition)
- Backup/restore and GCS: [Backup and restore](https://clickhouse.com/docs/operations/backup), [GCS integration (S3-compatible/HMAC)](https://clickhouse.com/docs/integrations/gcs)
- Monitoring and troubleshooting: [Prometheus](https://clickhouse.com/docs/integrations/prometheus), [system.query_log](https://clickhouse.com/docs/operations/system-tables/query_log), [Debugging issues with system tables](https://clickhouse.com/blog/clickhouse-debugging-issues-with-system-tables)

### Chapter self-check

<details>
<summary>1. `absolute_delay` is high but `is_readonly=0`. What could be happening and how do you investigate?</summary>

The replica is writable (Keeper session is fine) but lagging—queued replication entries, unreachable source replica, slow disk I/O, or large parts. Inspect `system.replication_queue` (`type`, `num_tries`, `last_exception`), `queue_size`, `log_max_index - log_pointer`, and network/disk metrics; verify peer replicas are healthy and the queue is advancing before restarting anything.
</details>

<details>
<summary>2. Why prefer `DROP PARTITION` over `ALTER TABLE DELETE` or lightweight DELETE for bulk deletes?</summary>

Both `ALTER DELETE` and lightweight DELETE create mutations that rewrite affected parts or mark rows, consume I/O, and run serially. `DROP PARTITION` deletes whole partition files and metadata in seconds. Designing time-based partitions (month/day) gives you this for free.
</details>

<details>
<summary>3. Why is "replay from bronze" the primary backup strategy? What is needed to enable native `BACKUP`?</summary>

ClickHouse is a derived 90-day-TTL serving layer; bronze (GCS versioned Parquet) and Iceberg are the sources of truth and can fully rebuild it, while replicas + PVC cover node failures. Native `BACKUP/RESTORE` needs secure injection of object-store endpoints/HMAC credentials (Secret Manager → K8s Secret → env/config), backup disk or S3 disk configuration, scheduled jobs (CronJob) with `system.backups` monitoring, and periodic restore drills.
</details>

<details>
<summary>4. During a rolling upgrade, why might `last_queue_update_exception` appear or a rollback fail?</summary>

New and old replicas coexist during a rolling upgrade; newer nodes may write new part formats, data types, or replication log entry types that older nodes cannot parse/read. Before rolling back, confirm no incompatible data was written and avoid new-feature DDL in the upgrade window.
</details>

<details>
<summary>5. In a 3-node Keeper cluster, one node dies and then another. What happens?</summary>

The single survivor lacks a majority (quorum = 2), so new replication log entries and DDL cannot commit; replicas become read-only or refuse writes. At least 2 Keeper nodes must be restored to resume writes. Never delete all Keeper data directories.
</details>

---

## Chapter 9 Security: Authentication, Authorization, Secrets Flow, Network Isolation, and Supply Chain

> Corresponds to [`docs/security.md`](../../security.md). Principles: **minimal self-hosted surface, least privilege, no static keys, default-deny networking**. Because ClickHouse is the only self-hosted component, its security boundary must be explicit—including the known gap (plaintext ILB inside the VPC).

### 9.1 Two access-control models: XML `users.d` vs SQL RBAC

| Dimension | XML config (used here) | SQL RBAC (`CREATE USER/ROLE/GRANT`) |
| --- | --- | --- |
| Storage | `/etc/clickhouse-server/users.d/*.xml` mounted from ConfigMap | Access entities in Keeper (enabled with `access_management=1`) |
| Management | Declarative GitOps, applied with Helm; users cannot change accounts via SQL | Runtime SQL, role inheritance, row policies, quotas, dynamic changes |
| Passwords | `from_env` (container env from K8s Secret) | `IDENTIFIED WITH sha256_password BY '...'` etc.; `from_env` is XML-only |
| Capabilities | Users, profiles, quotas, networks suffice for writer/reader split | Fine-grained `GRANT SELECT ON db.table`, column/row policies, roles, `SHOW GRANTS` audit |
| Current state | `lakehouse` (writer, `default` profile) + `reader` (`readonly` profile); both `access_management=0` | Not enabled; `default` is XML-defined and cannot be managed by SQL at the same time |
| Fit | Small fixed accounts, declarative audit via Git | Multi-tenant, multi-role, per-table grants, runtime authorization changes |

**Why XML here**: one writer account for Dataflow and one reader account; a minimal account model that lives in GitOps; passwords never land in Git/ConfigMaps, only env vars from a Secret. **Cost**: `reader` can read the entire `lakehouse` database (no table/row isolation); per-tenant or finer grants require chart changes or migrating to SQL RBAC. Migrating later: enable an admin account with `access_management=1` and create roles/grants via SQL; remember a single entity cannot be managed by XML and SQL simultaneously—migrate incrementally and test `readonly`/quota behavior.

### 9.2 Profiles, quotas, `readonly`, and row policies

- **Settings Profile**: a set of session settings (e.g., `readonly=1`, `max_memory_usage`, `max_execution_time`). This repo defines the `readonly` profile (only `readonly=1`); `lakehouse` uses `default`.
- **`readonly` levels**: `0` = read/write and settings; `1` = read-only queries, no writes/DDL, limited setting changes; `2` = read-only queries but session setting changes allowed (e.g., `max_threads`). This repo uses `1` for `reader` (strictest).
- **Quota**: limits query count, rows/bytes read, result rows, execution time per interval. Both accounts use the `default` (unlimited) quota. Production should add a quota for `reader` so runaway BI/ad-hoc queries cannot starve ingestion:

```xml
<!-- Example: add a quotas section in users-lakehouse.xml and set reader's quota to reader_hourly (chart change; not configured today) -->
<quotas>
  <reader_hourly>
    <interval>
      <duration>3600</duration>
      <queries>2000</queries>
      <read_rows>5000000000</read_rows>
      <result_rows>50000000</result_rows>
      <execution_time>3600</execution_time>
      <errors>1000</errors>
    </interval>
  </reader_hourly>
</quotas>
```

- **Row Policy** (SQL RBAC feature): filters rows per `currentUser()` (e.g., tenant isolation). Not used here; evaluate `CREATE ROW POLICY ... FOR SELECT USING ...` if multi-tenant dashboards arrive.
- **Locking the `default` user**: [`users-default.xml`](../../../charts/clickhouse/templates/configmap-server.yaml) clears the password and restricts networks to `127.0.0.1/::1` using `replace="replace"`, so the image's passwordless `default` user is unreachable outside the Pod. It remains usable locally inside the Pod for debugging—do not rely on it for ops, and never re-open its network list.

### 9.3 Secrets flow (Secret Manager → K8s Secret → env → `from_env`)

```mermaid
flowchart LR
    subgraph GCP["GCP project"]
        SM1["Secret Manager<br/>lakehouse-&lt;env&gt;-clickhouse-password"]
        SM2["Secret Manager<br/>lakehouse-&lt;env&gt;-clickhouse-reader-password"]
        SA["GSA lakehouse-streaming<br/>roles/secretmanager.secretAccessor<br/>(writer password secret only)"]
    end
    subgraph K8S["GKE namespace lakehouse"]
        SEC["Kubernetes Secret<br/>clickhouse-credentials<br/>keys: password, reader_password"]
        ENV1["Pod env CH_WRITER_PASSWORD<br/>(server.yaml secretKeyRef)"]
        ENV2["Pod env CH_READER_PASSWORD"]
        XML["users.d/lakehouse.xml<br/>&lt;password from_env=...&gt;"]
    end
    subgraph DF["Dataflow worker"]
        PS["Read latest version at runtime<br/>--clickhouse_secret"]
    end
    SM2 -->|"make secrets / kubectl sync"| SEC
    SM1 -->|"make secrets / kubectl sync"| SEC
    SM1 -->|"runtime read by SA"| PS
    SEC --> ENV1 --> XML
    SEC --> ENV2 --> XML
    SA -.-> PS
    NOTE["ClickHouse Pods never call Secret Manager:<br/>passwords arrive via Kubernetes Secret env vars"]
    SEC -.-> NOTE
```

- **Sync**: `make helm-install` depends on `make secrets` ([`Makefile`](../../../Makefile)), which reads both latest secret versions and applies `kubectl create secret generic clickhouse-credentials --from-literal=password=... --from-literal=reader_password=...` idempotently.
- **Chart references**: `server.auth.existingSecret: clickhouse-credentials`, `writer.passwordKey: password`, `reader.passwordKey: reader_password`; the StatefulSet injects them via `secretKeyRef`; XML references them with `from_env`. **No plaintext password in the chart or values.**
- **Dataflow**: `ClickHouseWriter.setup()` reads `projects/<project>/secrets/<secret_id>/versions/latest`, authorized by `lakehouse-streaming`'s `secretAccessor` ([`iam.tf`](../../../infra/iam.tf)). The reader password is not granted to Dataflow.
- **Rotation** ([`operations.md`](../../operations.md) §5):

```bash
# 1) Add a new secret version (keep old versions for rollback)
python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
  gcloud secrets versions add lakehouse-${ENVIRONMENT}-clickhouse-password --data-file=-

# 2) Sync to the K8s Secret (helm-install also syncs; manual is faster when only the password changed)
make secrets

# 3) Rolling-restart servers so new Pods mount the new Secret env
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m

# 4) Restart the Dataflow job so workers re-read the latest secret version
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs drain <JOB_ID> --region="$REGION" && make stream-deploy
# 5) After verifying the new password works, disable the old secret version
```

- **Boundary notes**:
  - Passwords live in container env vars; processes with the same uid (101) can read `/proc/1/environ`, as can node root/cluster admins. Mounting the Secret as a file and referencing it from XML would narrow this at the cost of config-management complexity; the current design is acceptable given no plaintext in Git/ConfigMaps and RBAC controls.
  - Probes pass `--password "$CH_WRITER_PASSWORD"` (shell expansion) so the password does not appear in `kubectl describe pod` commands; avoid typing passwords directly on exec command lines since they can land in process lists/logs.
  - K8s Secrets are base64, not encrypted; enable etcd/KMS encryption for Secrets and restrict namespace RBAC. Helm release values contain only the Secret name.

### 9.4 Network isolation and the TLS/PSC gap

| Layer | Current control | Source | Gap / recommendation |
| --- | --- | --- | --- |
| Cluster network | Private GKE nodes (no public IPs) + Cloud NAT for required egress; private control plane + `master_authorized_cidrs` allowlist | [`infra/gke.tf`](../../../infra/gke.tf) | Confirm `master_authorized_cidrs` is narrowed to office/VPN in prod |
| Data plane entry | GKE **Internal LoadBalancer** Service, not internet-facing; prod `loadBalancerSourceRanges: 10.0.0.0/8` | [`server.yaml`](../../../charts/clickhouse/templates/server.yaml), [`values-prod.yaml`](../../../charts/clickhouse/values-prod.yaml) | Source ranges are L4 filtering, not authentication; not narrowed to exact subnets |
| Pod isolation | NetworkPolicy: servers allow same-chart Pods and `10.0.0.0/8` to 8123/9000/9009/(9010); Keepers allow same-chart Pods to 9181/9234 | [`networkpolicy.yaml`](../../../charts/clickhouse/templates/networkpolicy.yaml) | 9363 scrape port not explicitly allowed (verify GMP), no Egress rules; requires Dataplane V2 |
| Transport encryption | **None**: plaintext HTTP (8123), native (9000), replication (9009), Keeper (9181/9234) inside the VPC | [`docs/security.md`](../../security.md) §4 | Before cross-VPC/hybrid/multi-tenant access add ClickHouse TLS (`https_port` 8443 / `tcp_port_secure` 9440 with certs from a K8s Secret, client `secure=True`) or Private Service Connect (PSC); consider Keeper/replication TLS too |
| Authentication | Username/password (XML users); Keeper ACLs not enabled; no mTLS | [`configmap-server.yaml`](../../../charts/clickhouse/templates/configmap-server.yaml) | Evaluate Keeper ACLs, mTLS, certificate auth for high-compliance scenarios |
| Auditing | `system.query_log` records query text and source address; no centralized export | — | Export `system.query_log` (to BigQuery/GCS) for audit; note it may contain sensitive payloads |

**Conclusion**: the current posture meets the "trusted VPC, internal use only" minimal-exposure requirement but is **not** a zero-trust/cross-boundary design. Any cross-VPC, partner, or public-proxy requirement must start with TLS/PSC before exposure.

### 9.5 Container hardening and resource limits

| Control | Implementation | Applies to |
| --- | --- | --- |
| Non-root | `runAsNonRoot: true`, `runAsUser/runAsGroup: 101`, `fsGroup: 101` | server & keeper Pods |
| Read-only root FS | `readOnlyRootFilesystem: true`; only `/var/lib/clickhouse` (PVC), `/var/log/...`, `/var/run/clickhouse-server`, `/tmp` (emptyDir) writable | server & keeper |
| Privilege escalation | `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]` | server & keeper |
| Seccomp | `RuntimeDefault` | server & keeper |
| SA token mounting | Keeper `automountServiceAccountToken: false`; server uses GSA via Workload Identity (lake bucket read for future GCS table functions/backfills) | keeper / server |
| Probes & termination | readiness/liveness (server exec `SELECT 1`, keeper TCP 9181); `terminationGracePeriodSeconds` 180/60 | server / keeper |
| Resource limits | requests/limits in 4.7; `max_server_memory_usage_to_ram_ratio=0.8` | server / keeper |
| Image pull policy | `IfNotPresent` + tag/digest pinning | all |
| Node security | Shielded VM (Secure Boot + Integrity Monitoring), COS_CONTAINERD, dedicated node SA, auto-repair/upgrade, maintenance window, dedicated tainted ClickHouse pool with `spot=false` | [`gke.tf`](../../../infra/gke.tf) |

### 9.6 Supply chain and CVE governance

| Stage | Control | Location |
| --- | --- | --- |
| Admission | Official `clickhouse/clickhouse-server` and `clickhouse/clickhouse-keeper` only; `:latest` banned | [`scripts/check-images.py`](../../../scripts/check-images.py), CI |
| Pinning | `make pin-images` resolves and writes multi-arch manifest digests into `values.yaml` (`image.digest`, `keeper.image.digest`) | [`values.yaml`](../../../charts/clickhouse/values.yaml) |
| Scanning | Mirror to Artifact Registry; Artifact Analysis scans on push; only images without high/critical vulns ship | `infra/storage.tf` |
| Enforcement | After configuring attestors, set `enable_binary_authorization = true` | [`gke.tf`](../../../infra/gke.tf), `variables.tf` |
| Python deps | `apache-beam[gcp]==2.78.0`, `clickhouse-connect==1.14.0` pinned; CI `pip-audit` gate | [`requirements.txt`](../../../pipelines/streaming/requirements.txt), `.github/workflows/ci.yml` |
| Own code | Pure-stdlib transforms, 24 unit tests covering boundaries; run in CI | `pipelines/streaming/transforms.py`, `tests/` |
| CVE response | Track ClickHouse security advisories → bump tag → `make pin-images` → scan → `helm upgrade` | [`docs/operations.md`](../../operations.md) §4.2 |

```bash
# Example: mirror, scan, and verify digests (requires Docker + gcloud; run outside the repo CI)
REGION=asia-east1
REPO=${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse
docker pull clickhouse/clickhouse-server:26.3
docker tag  clickhouse/clickhouse-server:26.3 ${REPO}/clickhouse-server:26.3
docker push ${REPO}/clickhouse-server:26.3
gcloud artifacts docker images scan ${REPO}/clickhouse-server:26.3 --location=${REGION} --format=json

python scripts/check-images.py charts/clickhouse/values.yaml
REQUIRE_DIGEST=1 python scripts/check-images.py charts/clickhouse/values.yaml
```

### 9.7 Pre-launch security checklist (from security.md §7)

- [ ] `terraform.tfvars`: `deletion_protection = true`, `master_authorized_cidrs` narrowed to office/VPN egress IPs
- [ ] `alert_notification_channel_ids` configured
- [ ] `make pin-images` executed and digests committed; `REQUIRE_DIGEST=1` check passes
- [ ] Images scanned by Artifact Analysis with no critical/high vulnerabilities
- [ ] Production uses `charts/clickhouse/values-prod.yaml` (multi-shard, multi-replica, PDB, PodMonitoring)
- [ ] Production `general_spot = false`, ClickHouse node pool ≥ 2 nodes
- [ ] Terraform state migrated to remote GCS backend with versioning
- [ ] Secret versions created, `clickhouse-credentials` exists only in the namespace, no plaintext password in Git
- [ ] `pip-audit` passes; unit tests and `helm lint` / `terraform validate` green in CI
- [ ] (Course additions) Verified 9363 scraping under NetworkPolicy; evaluated `reader` quota and timeouts; documented the plaintext ILB risk with a TLS/PSC plan; narrowed `loadBalancerSourceRanges` to specific subnets

### Lab 9: Permission and exposure verification

```bash
# 1) reader: can query, cannot write/DDL
chr --query "SELECT currentUser() AS user, count() FROM lakehouse.events"
chr --query "INSERT INTO lakehouse.events (event_id,event_type,ts,source,payload) VALUES ('x','x',now64(3),'x','{}')"
#   -> expect: Cannot insert ... readonly mode / READONLY
chr --query "CREATE TABLE IF NOT EXISTS lakehouse.should_fail (x UInt8) ENGINE=MergeTree ORDER BY x"
#   -> expect: read-only or no permission error

# 2) Writer account works with the default profile and cannot manage users via SQL (access_management=0)
ch --query "SHOW CREATE USER reader"   # expected to fail or be denied due to access_management=0

# 3) default user is localhost-only: connect inside the Pod; anonymous access via ILB must fail
kubectl -n lakehouse exec clickhouse-server-0 -- clickhouse-client --query "SELECT currentUser()"   # localhost -> default
LB_IP="$(kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}')"
echo "ILB IP: $LB_IP"
curl -sS -m 5 "http://${LB_IP}:8123/?query=SELECT%201" ; echo
#   -> expect authentication failure (default: authentication failed: password is incorrect)
curl -sS -m 5 "http://${LB_IP}:8123/?user=reader&password=${CH_READER_PW}&query=SELECT%20currentUser()" ; echo
#   -> expect reader

# 4) Secret/config hygiene: no plaintext passwords in values/ConfigMaps
kubectl -n lakehouse get secret clickhouse-credentials -o jsonpath='{.data}' | tr ',' '\n' | sed 's/":.*/": <redacted>"/'
grep -n "password" charts/clickhouse/values*.yaml || echo "no plaintext passwords in values"

# 5) Spot-check the container security context
kubectl -n lakehouse get pod clickhouse-server-0 -o jsonpath='{.spec.securityContext}{"\n"}{.spec.containers[0].securityContext}{"\n"}'
```

**Expected**: `reader` queries succeed; writes and DDL are rejected; `default` connects from localhost but anonymous access through the ILB fails (`users-default.xml` restricts it to `127.0.0.1/::1`); `reader` via ILB with the correct password succeeds; no plaintext passwords in values/ConfigMaps.

### Official references

- Access control and RBAC: [Creating Users and Roles (access-rights)](https://clickhouse.com/docs/operations/access-rights)
- Configuration and `from_env`: [Configuration Files](https://clickhouse.com/docs/operations/configuration-files)
- Keeper ACLs: [ClickHouse Keeper](https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper)
- Prometheus integration: [Prometheus](https://clickhouse.com/docs/integrations/prometheus)
- GKE: Workload Identity (`https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity`), NetworkPolicy (`https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy`), Private Service Connect (`https://cloud.google.com/vpc/docs/private-service-connect`)
- Repository: [docs/security.md](../../security.md)

### Chapter self-check

<details>
<summary>1. Why is `reader`'s `readonly` set to 1 rather than 2?</summary>

`readonly=1` forbids writes, DDL, and setting changes; `readonly=2` still allows changing session settings (e.g., `max_threads`, `max_execution_time`) as a read-only user. Level 1 is stricter for BI/ad-hoc accounts and prevents bypassing resource/behavior limits via settings.
</details>

<details>
<summary>2. What residual risks exist with passwords in Kubernetes Secrets and env vars, and how do you mitigate them?</summary>

Secrets are only base64 unless encryption is enabled, and anyone who can read Secrets in the namespace sees them; env vars are readable by same-uid processes via `/proc` and by exec/node root. Mitigate with etcd/KMS encryption, minimal namespace RBAC, file-mounted Secrets where feasible, shorter rotation cycles, audit logging, and network isolation to limit lateral abuse.
</details>

<details>
<summary>3. What is the current transport-layer gap and how do you close it?</summary>

HTTP/native traffic from the ILB to ClickHouse is plaintext inside the VPC, and replication/Keeper channels are unencrypted too. Close it by configuring `https_port`/`tcp_port_secure` with certificate Secrets (clients `secure=True`), or exposing a private endpoint through Private Service Connect and restricting cross-VPC access; isolate/TLS the Keeper and replication channels as needed. Do not open across trust boundaries before this.
</details>

<details>
<summary>4. Why must `default` use `replace="replace"` in `users-default.xml`? What other default-user risks exist?</summary>

The image's `users.xml` gives `default` networks including `::/0` with no password; without replacing the `networks` element, the merged config keeps `::/0`, leaving remote passwordless access. Use `replace="replace"` with an empty password and localhost-only networks. Also: never edit the ConfigMap to reopen networks, use `default` only for local debugging, and periodically audit `system.users` and `initial_user` in `system.query_log`.
</details>

---

## Chapter 10 Expert Topics: Execution Pipeline, Merge Scheduler, Replication Log, Parallel Replicas, and Capacity Math

> For readers who need to squeeze performance, debug hard problems, and make capacity decisions in production. Always confirm parameter names/defaults against `system.settings` and `system.merge_tree_settings` on 26.3; this chapter explains principles, default magnitudes, and tuning approaches.

### 10.1 Query pipeline and Analyzer internals

```mermaid
flowchart TB
    subgraph PARSE["1. Parse and analyze"]
        P1["Parser -> AST"] --> P2["Query Tree (new Analyzer)<br/>name resolution, type inference, constant folding"]
        P2 --> P3["AST/Query Tree optimizations<br/>predicate pushdown, subquery expansion, alias substitution"]
    end
    subgraph PLAN["2. Plan and optimize"]
        P3 --> P4["Query Plan (logical)<br/>ReadFromMergeTree -> Filter -> Aggregating -> Sorting -> Limit"]
        P4 --> P5["Index pruning: partition -> primary-key granules -> skipping indexes<br/>PREWHERE choice, JOIN reorder, distributed pushdown"]
    end
    subgraph EXEC["3. Pipeline execution"]
        P5 --> P6["PipelineExecutor<br/>multi-threaded operators: Source / Expression / Filter /<br/>Aggregating / Join / Sorting / Limit / Resize"]
        P6 --> P7["Block stream (column vectors, max_block_size rows)<br/>vectorized functions, SIMD, streaming per granule"]
        P7 --> P8["Output or return to Distributed coordinator for final merge"]
    end
```

- **New Analyzer**: default in 26.3 and the only direction forward. When behavior differs on complex queries, compare `EXPLAIN QUERY TREE` and `EXPLAIN SYNTAX`; historical toggle names can be found in `system.settings` by searching `analyzer` (older minor versions used `allow_experimental_analyzer` / `enable_analyzer`).
- **Pipeline operators**: each operator may run multiple instances connected via `Resize` to upstream/downstream with different parallelism. `EXPLAIN PIPELINE` shows operator counts—useful for diagnosing "only one thread is aggregating".
- **Block sizes**: `max_block_size` (~65k rows default) sizes blocks between operators; `max_insert_block_size` (~1M rows default) sizes insert blocks.
- **Operator profiling**: with `log_processors_profiles=1`, `system.processors_profile_log` records per-operator rows/time/memory; `EXPLAIN ANALYZE` annotates actual operator timings; `system.trace_log` (sampling) helps find CPU hotspots.

### 10.2 The part merge scheduler

- **Background pools**: merges run in background pools (e.g., `background_pool_size`); one thread executes one merge/mutation task at a time. The selector periodically picks mergeable parts (`merge_selecting_sleep_ms`), organizing by size, level, and partition.
- **Why merges don't grow forever**: `max_bytes_to_merge_at_max_space_in_pool` (around 150 GB in documented defaults) caps ordinary merges—larger partitions may keep multiple parts, protecting I/O and bounding merge duration. `min_bytes_for_wide_part` (with row thresholds) decides compact vs. wide part format.
- **TTL merges**: expiry is applied by TTL merge tasks with `merge_with_ttl_timeout` (default 14400s = 4h; some versions allow smaller). This is why "TTL is not exact deletion".
- **Mutations**: per-table mutation queues execute serially and compete with merges for background threads; heavy mutations slow replication and merges—the root cause behind 8.4's "avoid frequent mutations".
- **Tuning principle**: reduce part creation via batching + sensible partitions (month/week) first. Only raise background threads/merge limits when I/O headroom is proven and parts are actually backlogged. Never mask problems by raising `parts_to_throw_insert`.

```sql
SELECT name, value, default, description
FROM system.merge_tree_settings
WHERE name IN ('index_granularity', 'parts_to_delay_insert', 'parts_to_throw_insert',
               'max_bytes_to_merge_at_max_space_in_pool', 'merge_with_ttl_timeout',
               'min_bytes_for_wide_part', 'min_age_to_force_merge_seconds', 'replicated_deduplication_window')
ORDER BY name;
```

### 10.3 Replication log entries, Keeper paths, and insert dedup

```mermaid
flowchart TB
    subgraph KEEPER["Keeper path /clickhouse/tables/{shard}/db/table/"]
        L["log/ - shared replication log (log_max_index)"]
        R["replicas/{replica}/<br/>queue, log_pointer, metadata, columns"]
        B["blocks/ - insert block dedup fingerprints (window 100)"]
        Q["quorum/ - insert quorum state"]
        M["metadata and shared table metadata"]
    end
    W["Writing replica: INSERT"] -->|"1. compute block_id (content/dedup token)"| B
    W -->|"2. allocate block number, write local part"| P["Local disk part"]
    W -->|"3. append replication log entry to log/ (e.g., GET_PART)"| L
    R2["Peer replica replica-1"] -->|"4. poll log/, enqueue entries after log_pointer"| R
    R2 -->|"5. fetch part from source replica over 9009"| P
    R2 -->|"6. verify checksum, activate part, advance log_pointer"| R
```

**Entry types** (`system.replication_queue.type`): `GET_PART` (fetch a part from the source replica), `MERGE_PARTS` (merge tasks assigned by the leader and executed per replica), `MUTATE_PART` (apply mutations), `DROP_RANGE` (drop parts in a block-number range for cleanup/rollback), `ALTER_METADATA` (schema metadata changes), `ATTACH_PART`, etc. Understanding entry types tells you immediately what is stuck.

**Insert dedup**:

- Replicated tables default to `insert_deduplicate=1`; each INSERT block gets a `block_id` (content hash or `insert_deduplication_token`) recorded under Keeper's `blocks/`; identical resubmissions are ignored.
- Window: `replicated_deduplication_window` (default 100 blocks) and `replicated_deduplication_window_seconds` (7 days in recent versions); replays beyond the window are not deduplicated.
- Relationship to ReplacingMergeTree: block dedup protects verbatim retries; Replacing protects duplicates from regrouped/different blocks (5.6).
- Debugging: `system.replication_queue` (`type`, `last_exception`); `system.replicas` (`log_pointer` vs `log_max_index`); Keeper paths via `SELECT * FROM system.zookeeper WHERE path='/clickhouse/tables/0/lakehouse/events_local'`.

### 10.4 Distributed DDL (`ON CLUSTER`)

- The coordinator writes `CREATE/ALTER/DROP ... ON CLUSTER lakehouse` to the Keeper task queue (`/clickhouse/task_queue/ddl`, see `distributed_ddl.path` in [`configmap-server.yaml`](../../../charts/clickhouse/templates/configmap-server.yaml)); every node polls and executes, reporting status back.
- This repo: `make ddl` runs [`sql/clickhouse/001_init.sql`](../../../sql/clickhouse/001_init.sql) with `--multiquery`; all statements carry `ON CLUSTER lakehouse`.
- Operational notes:
  - `system.distributed_ddl_queue` shows per-node status/duration; `distributed_ddl_task_timeout` (default 180s) is a client wait limit—timeouts don't mean failure. Check the queue and retry idempotently with `IF NOT EXISTS`.
  - Offline nodes hold tasks in the queue; long-offline nodes can create backlog. New shards are covered automatically by `ON CLUSTER`.
  - **DDL concurrency**: rolling upgrades can delay schema changes on old nodes; avoid new-type/new-engine DDL during upgrade windows.
  - Replicated table creation `ON CLUSTER` is idempotent with `IF NOT EXISTS` or on nodes with the same table; Keeper paths come from `{shard}`/`{replica}` macros.

### 10.5 Projections vs Materialized Views

| Dimension | Projection | Materialized View (MV) |
| --- | --- | --- |
| Nature | Hidden copy of the same table (alternate sort/pre-aggregation), maintained by table merges | Separate target table + write trigger (own merges, TTL, replication) |
| Query use | Optimizer picks automatically; SQL unchanged | Query the target/distributed wrapper explicitly |
| Storage/replication | Shares table part maintenance; storage amplification; replicated with the table | Independent tables with own partitions/TTL/engines; write amplification |
| History | `MATERIALIZE PROJECTION` backfill | Manual `INSERT SELECT` backfill |
| Fit | Multiple filter/sort paths on one table (non-key filters), lightweight rollups | Cross-table/complex aggregation, dashboard rollups, cross-shard aggregation (with Distributed), funnels/dedup states |
| Limits | Limited count; not arbitrary query rewriting; check interactions with `FINAL`/lightweight deletes | Source INSERT blocks on MV writes; backfill complexity; Replacing-source duplicate issue |
| This repo | Unused | Recommended for GMV/funnels (Chapter 7) |

Rule of thumb: "same detail table, different filter dimension" → projection or secondary MV; "pre-aggregated metrics/state machines/cross-table joins" → MV; don't overbuild either—every extra structure amplifies writes, merges, and replication.

### 10.6 Parallel Replicas

- **Concept**: classic Distributed queries send a shard's query to **one** replica. Parallel replicas let one query use multiple replicas of the same shard (or more nodes) to split scan work, with the coordinator merging partial results—useful for **scan-heavy** single-shard or large-range aggregations.
- **Status (26.3)**: capabilities evolve continuously and setting names/behavior change across versions (e.g., `max_parallel_replicas`, `parallel_replicas_*`). Before enabling: (1) inspect actual `parallel_replicas` settings in `system.settings`; (2) ensure tables are Replicated and replication lag is healthy; (3) validate correctness in staging (`FINAL`, aggregates, JOINs, LIMIT, subqueries may have different support); (4) evaluate extra load on replicas/network (reads fan out to all replicas).
- **For this repo**: prod 2 shards × 2 replicas offers 2 replicas per shard for read sharing; with streaming writes and `FINAL`, verify replication lag first. Not enabled by default.

### 10.7 Tiered storage and multi-disk

```xml
<!-- Example storage_configuration (not configured in this chart; design reference only) -->
<clickhouse>
  <storage_configuration>
    <disks>
      <local_hot><path>/var/lib/clickhouse/</path></local_hot>
      <gcs_cold>
        <type>s3</type>
        <endpoint>https://storage.googleapis.com/<bucket>/clickhouse-cold/</endpoint>
        <access_key_id from_env="GCS_HMAC_KEY"/>
        <secret_access_key from_env="GCS_HMAC_SECRET"/>
        <metadata_path>/var/lib/clickhouse/disks/gcs_cold/</metadata_path>
        <cache_enabled>true</cache_enabled>
      </gcs_cold>
    </disks>
    <policies>
      <tiered>
        <volumes>
          <hot><disk>local_hot</disk></volume>
          <cold><disk>gcs_cold</disk></volume>
        </volumes>
      </tiered>
    </policies>
  </storage_configuration>
</clickhouse>
```

- Usage: `SETTINGS storage_policy='tiered'` and TTL rules `TTL toDateTime(ts) + INTERVAL 30 DAY TO VOLUME 'cold'` (or `TO DISK 'gcs_cold'`) move cold data from `premium-rwo` PVCs to GCS via its S3-compatible API (HMAC key required).
- Trade-offs: cold GCS reads have higher latency and per-request cost; local cache mitigates hot reads; PVC pressure drops. This repo uses "90-day TTL locally + bronze/Iceberg as cold store and truth", which is simpler; evaluate tiering only if hot retention grows or PVC costs dominate.
- Credential note: Workload Identity grants GSA `lakehouse-clickhouse` `storage.objectViewer`, but S3-compatible disks need HMAC keys (no identity federation)—an extra secret-management surface; writing cold data also needs broader permissions (objectCreator/admin), requiring review.

### 10.8 Capacity planning math (with worked numbers for this repo)

**① Storage capacity**

```text
compressed bytes/event ≈ raw bytes / compression ratio (typical JSON events 3–6x; repetitive payloads 8–10x; measure with system.parts)
daily compressed volume (one copy) = events/s × 86400 × compressed bytes per event
90-day volume (one copy) = daily compressed volume × 90
per-shard, per-replica disk need = one-copy volume / shards × (1 + 20%–30% headroom)
total cluster disk need = per-shard per-replica need × shards × replicas
```

**Worked example (checking the prod overlay)**: 500 events/s, 600 B/event raw, 4:1 compression (150 B/event), 90-day TTL, 2 shards × 2 replicas:

| Item | Calculation | Result |
| --- | --- | --- |
| Rows/day | 500 × 86,400 | 43.2M rows/day |
| Raw/day | 43.2M × 600 B | ≈ 25.9 GB/day |
| Compressed/day | 25.9 GB ÷ 4 | ≈ 6.5 GB/day (one copy) |
| 90 days, one copy | 6.5 GB × 90 | ≈ 583 GB |
| Per shard, per replica (20% headroom) | 583 ÷ 2 × 1.2 | ≈ 350 GB |
| Total disk (2 replicas, headroom) | 350 GB × 2 shards × 2 replicas | ≈ 1.40 TB |
| Current prod PVC capacity | 500 GiB × 4 Pods | ≈ 2.15 TB (~65% used—acceptable) |
| Per-event disk cost | total disk ÷ 90d ÷ 86,400 ÷ 500 | ≈ 0.36 KB/event (incl. replicas/headroom) |

> At 2,000 events/s (4×), the need is ~5.6 TB—too big for 4 × 500 GiB: expand PVCs (e.g., 1.5 TiB × 4 ≈ 6 TB), shorten TTL, or add shards. At 10,000 events/s (20×), one copy per shard is ~7 TB; you need 8+ shards plus tiered storage or shorter hot retention. Always recalibrate with **measured** `sum(bytes_on_disk) / sum(rows)` and `data_compressed_bytes` after go-live.

**② Memory capacity**

```text
process memory cap ≈ container memory limit × max_server_memory_usage_to_ram_ratio (0.8)
query memory per Pod ≈ process cap − merges/caches/system overhead (typically take 60%–70%)
per-query memory ≈ GROUP BY key cardinality × (key + state size) × 1.5–2 (hash table) + block buffers
concurrency ≈ per-Pod query memory ÷ typical query memory × Pods (also bounded by max_concurrent_queries)
```

Example: prod limit 24Gi → process cap ≈ 19.2 GiB; reserve 30% for merges/cache → ~13 GiB for queries; a typical dashboard query uses 50–200 MB → theoretically 60+ concurrent, but bounded by `max_concurrent_queries=100`, CPU (6 cores × 4 Pods), and `max_threads`. Alert at 20–40 concurrent in practice. Large queries (`uniqExact` high cardinality, big JOINs, wide `FINAL`) can take GiBs → cap with `max_memory_usage` and use MVs.

**③ Part and write pressure**

```text
INSERT rate (batches/s) ≈ active Dataflow sharded keys ÷ flush period (window/max buffering) × workers (at low traffic, buffering dominates)
parts per batch ≈ 1 per touched partition
parts/s in a partition = INSERT rate × share touching the partition ÷ shards
merge steady-state goal: tens of active parts per partition (warn >150, danger >300)
```

Example with repo defaults: `clickhouse_shards=64`, `clickhouse_window_seconds=4`, `clickhouse_max_buffering_seconds=2`, `clickhouse_batch_size=5000`, `STREAM_MAX_WORKERS=2`. At 500 events/s, each sharded key sees only ~15–16 rows per 2s—far below 5000—so nearly every active key flushes every 2s: up to ~32 batches/s per worker, ~64/s across 2 workers, or ~32 parts/s per shard when spread over 2 shards. **This is the main source of part pressure.** Mitigations: reduce Dataflow sharded keys (`--clickhouse_shards`) or raise `max_buffering_duration_secs`/`batch_size` to push inserts down to single digits per second; verify with `ClickHouseAsyncMetrics_MaxPartCountForPartition` and `system.part_log`.

**④ Query QPS and scaling levers**

| Bottleneck | Indicators | Levers |
| --- | --- | --- |
| Write throughput | `FailedInsertQuery`, `system.distribution_queue`, `queue_size` | More shards, bigger batches, disable `insert_distributed_sync` (latency trade-off) |
| Storage capacity | `system.disks` usage | Expand PVCs, shorten TTL, tiered storage, more shards |
| Query concurrency/CPU | `ClickHouseMetrics_Query`, `query_log` durations, node CPU | MV rollups, less `FINAL`, more replicas (read scale) or shards, tune `max_threads` |
| Memory | `MemoryTracking`, OOMKills | Lower per-query memory caps, external aggregation spill, MVs, raise limits |
| Replication lag | `absolute_delay`, `queue_size` | Disk/network checks, better batching, more replicas/nodes |

### 10.9 Performance troubleshooting methodology

```mermaid
flowchart TD
    S["Symptom: slow / timeouts / errors / high resource usage"] --> Q1["1. Scope: write or query?<br/>(FailedInsertQuery / query_log / freshness lag)"]
    Q1 -->|"Write"| W1["Part rate and merges: system.part_log / merges / MaxPartCountForPartition"]
    W1 --> W2{"Keeper/replication healthy?"}
    W2 -->|"No"| W3["Follow 8.2 / 8.8"]
    W2 -->|"Yes"| W4["Batching/sharding keys/partitions, Distributed queue, disk I/O"]
    Q1 -->|"Query"| R1["2. Find slowest/heaviest SQL: query_log (duration, memory_usage, read_rows)"]
    R1 --> R2["3. EXPLAIN indexes=1: Partition / PrimaryKey / SkipIndex pruning ratios"]
    R2 -->|"Poor pruning"| R3["Rewrite predicates or adjust sorting key/MV/skipping index"]
    R2 -->|"Good pruning"| R4["4. EXPLAIN ANALYZE / processors_profile_log:<br/>heavy reads, slow aggregation, JOIN memory, sort spill?"]
    R4 -->|"FINAL cost"| R5["Fewer parts / partition-local FINAL / argMax / MV"]
    R4 -->|"Aggregation/dedup"| R6["uniqExact to uniqCombined, pre-aggregate, narrow time ranges"]
    R4 -->|"JOIN"| R7["Small table on the right, pushdown, dictionaries, join_algorithm"]
    R5 --> V["5. Verify: before/after query_log + metrics"]
    R6 --> V
    R7 --> V
    R3 --> V
    W4 --> V
    V --> D["6. Codify: SQL templates / alert thresholds / capacity plan updates"]
```

Methodology: scope first (write vs. read vs. resources), quantify (granules, memory, time), hypothesize, then verify. Change one variable at a time and record before/after metrics; validate production changes off-peak or on a single replica first.

### 10.10 ClickHouse 25/26 capabilities and cautions

| Capability | Value | Maturity/caution (26.3 view) |
| --- | --- | --- |
| `JSON` data type | Sub-column storage for semi-structured fields, path filters, type hints; avoids full `JSONExtract` | Production-ready in OSS since 25.3; watch `max_dynamic_paths` (default 1024), downgrade/backup compatibility, on-disk layout; this repo still uses `String` + functions—compatibility-test before adopting |
| Lightweight DELETE | Avoids rewriting all column files for `ALTER DELETE` using `_row_exists` masks | Mainstream; bulk deletes still create mutations and affect later reads; prefer `DROP PARTITION` |
| Parallel Replicas | Single query uses multiple replicas of a shard to share scans | Settings/limits evolve; validate correctness and replication consistency in staging |
| Projections | Automatic acceleration without SQL changes (alternate sort/rollup) | Storage amplification and maintenance; check interactions with lightweight deletes and `FINAL` |
| New engines like CoalescingMergeTree | Sparse updates without multi-column Replacing | Evaluate stability, backup/rollback compatibility first |
| New Analyzer (default) | Fuller, more standard SQL semantics and optimization | Validate behavior differences with `EXPLAIN QUERY TREE` |
| Full-text/text indexes, query condition cache | Faster text filters and repeated queries | Measure real benefit vs. write overhead before enabling |
| Iceberg / object storage integrations | Query the lake directly (`iceberg`/`s3`/`gcs` table functions/engines) | Needs credentials (S3/HMAC or GCS integration) and network; this repo writes via Dataflow and does not read the lake directly today |
| ClickStack / observability suite | Logs/metrics/traces observability | Adds self-hosted components and CVE surface, conflicting with the repo's minimal-surface principle—requires review |

> General rule: for upgrades, read official release notes and security advisories; validate in staging (`helm template` + staging cluster + regression SQL); keep digests pinned and rollback ready; do not mix unproven experimental settings into production.

### Official references

- Query analysis and pipeline: [EXPLAIN](https://clickhouse.com/docs/sql-reference/statements/explain), [Session Settings](https://clickhouse.com/docs/operations/settings/settings)
- MergeTree settings and merges: [MergeTree engine](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree), [Server Settings](https://clickhouse.com/docs/operations/server-configuration-parameters/settings), [merge_tree_settings](https://clickhouse.com/docs/operations/system-tables/merge_tree_settings)
- Replication mechanics: [Data Replication](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication), [replication_queue](https://clickhouse.com/docs/operations/system-tables/replication_queue)
- Distributed DDL: [Distributed DDL](https://clickhouse.com/docs/sql-reference/distributed-ddl), [distributed_ddl_queue](https://clickhouse.com/docs/operations/system-tables/distributed_ddl_queue)
- Projections: [Projections](https://clickhouse.com/docs/sql-reference/statements/alter/projection)
- Tiered storage and GCS: [GCS integration](https://clickhouse.com/docs/integrations/gcs), [MergeTree engine](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree)
- New features: [JSON Data Type](https://clickhouse.com/docs/sql-reference/data-types/newjson), [Lightweight DELETE](https://clickhouse.com/docs/sql-reference/statements/delete)
- Community/vendor: Altinity Blog (`https://altinity.com/blog/`), ClickHouse Blog (`https://clickhouse.com/blog/`)

### Chapter self-check

<details>
<summary>1. Why does `Resize` appear in `EXPLAIN PIPELINE`?</summary>

Operator parallelism can differ (e.g., read threads vs. aggregation threads); `Resize` redistributes blocks/threads between upstream and downstream operators with different parallelism.
</details>

<details>
<summary>2. What is the role of `/clickhouse/tables/{shard}/db/table/blocks` in Keeper?</summary>

It stores dedup fingerprints (`block_id`) of recent insert blocks so Replicated tables with `insert_deduplicate=1` can recognize duplicate INSERT blocks and avoid double writes on retries; the window is controlled by settings like `replicated_deduplication_window`.
</details>

<details>
<summary>3. A 90-day stream at 1,000 events/s, 600 B/event, 4:1 compression, 2 shards × 2 replicas, 20% headroom—how much disk?</summary>

Daily compressed one-copy = 1000×86,400×150 B ≈ 12.96 GB; 90 days ≈ 1.17 TB; per shard per replica with headroom ≈ 1.17/2×1.2 ≈ 0.70 TB; total ≈ 0.70×2×2 ≈ 2.8 TB (~2.6 TiB). The current 4×500 GiB ≈ 2.15 TB is insufficient—expand to ~1 TiB per Pod, shorten TTL, or add shards.
</details>

<details>
<summary>4. When should you use a projection vs. an MV?</summary>

Another filter/sort path on the same detail table (e.g., filtering on non-key columns) or lightweight rollups → projection (automatic, SQL unchanged). Cross-table/complex state aggregation (`uniq`/`argMax`/funnels), independent TTL, or distributed wrappers → MV. Both amplify storage/writes; avoid overbuilding.
</details>

<details>
<summary>5. What must you validate before enabling parallel replicas?</summary>

Actual setting names/defaults in your version; Replicated tables with healthy replication lag; correctness of key queries (`FINAL`, aggregation, JOIN, LIMIT, subqueries); extra load on replicas/network; and a rollback plan to disable the feature.
</details>

---

## Chapter 11 Lab Overview and Capstone Project

### 11.1 Labs mapped to the repository

| Lab | Chapter | Repo command / entry | What you verify | Key expectation |
| --- | --- | --- | --- | --- |
| Lab 1 Connect & SQL basics | Ch1 | `make ddl`, `ch` helper, `clickhouse-client` exec | Accounts, version, topology, schemas | `system.clusters` 1×1 dev / 2×2 prod; `events` is Distributed |
| Lab 2 Parts/merges/TTL | Ch2 | `ch` create `training.parts_lab`, `OPTIMIZE ... FINAL` | Part lifecycle, levels, TTL | 3 level-0 parts → 1 merged part; expired row removed |
| Lab 3 Modeling & JSON | Ch3 | `training.orders_local`, `payload` JSON extraction | Replacing dedup, FINAL/argMax, JSON functions | Without FINAL may be 2 rows; FINAL/argMax keep the latest |
| Lab 4 Deployment & rolling restart | Ch4 | `helm template`, `kubectl exec`, `kubectl rollout restart statefulset/clickhouse-server` | Config merge, macros, ordinal mapping, rolling recreate | `system.macros` shows shard/replica; PVC retains data |
| Lab 5 Writes & replication queue | Ch5 | `training.events_lab`, `system.parts/replicas/replication_queue` | Small-batch parts, duplicates, FINAL dedup, replication status | `count()` vs `count() FINAL` differs; `is_readonly=0` |
| Lab 6 Query optimization | Ch6 | `EXPLAIN indexes = 1`, `system.query_log` | Partition pruning, prefix index, skipping index | `Parts`/`Granules` drop sharply; compare `SelectedMarks` |
| Lab 7 MV & GMV dashboard | Ch7 | `training.orders_state_mv`, `order_state_1m_mv` | MV fires on local table; argMaxMerge dedup | GMV does not double after duplicate events |
| Lab 8 Operations drill | Ch8 | `port-forward` 9363, `system.*`, `DELETE`, `BACKUP` | Metrics endpoint, replication/merges/mutations, backup drill | `/metrics` exposes `ClickHouse*` metrics; mutation completes |
| Lab 9 Security verification | Ch9 | `chr`, `curl ILB:8123`, `kubectl get secret` | reader read-only, default locked, no plaintext passwords | reader writes rejected; anonymous ILB access fails |

### 11.2 Capstone project: deliver an operable "real-time order dashboard"

**Requirements**: (1) second-level "today's GMV / paid orders / AOV" dashboard at 20 concurrent refreshes; (2) per-minute Top-10 by country and SKU; (3) 7-day cart → order → paid funnel; (4) freshness monitoring and alerting; (5) ability to replay 7 days of history for corrections.

**Deliverables and acceptance criteria**:

| Deliverable | Requirement | Acceptance |
| --- | --- | --- |
| Data model DDL | Valid ClickHouse 26.3 SQL; MVs attached to `*_local` tables; backfill SQL; comments justifying sorting key/partition/engine | Runs successfully with `clickhouse-client --multiquery` in `training` |
| Dashboard queries | Cover GMV (minute/country), Top-N, funnel, freshness, duplicate rate; pre-aggregated MVs for high-concurrency paths | Correct results on sample data; `EXPLAIN indexes=1` shows effective pruning |
| Backfill and reconciliation plan | Explain replay from bronze and daily MV-vs-detail reconciliation | Document plus one simulated import via file/table function |
| Monitoring and alerts | At least 5 alerts (failed INSERTs, replication lag, parts per partition, concurrent queries, disk) with thresholds and runbooks | Maps to the metric table in 8.9; reproducible via `/metrics` or `system.*` |
| Capacity assessment | Estimate storage/memory/part pressure at 1,000 events/s, 90 days, 2×2, with scaling advice | Results per 10.8 formulas with explicit assumptions |
| Security and change plan | Document writer/reader permissions, secret rotation, TLS gap, upgrade/rollback steps | Tick every item in the Chapter 8/9 checklists |
| Failure drill | Stop Keeper (dev) and observe read-only → recover; or delete a server Pod and observe replica catch-up | Record `system.replicas` before/after and recovery time |

**Scoring**: correctness of modeling/SQL 40%, performance (pruning/pre-aggregation/resource settings) 20%, operability (monitoring/rollback/backfill) 20%, security (permissions/secrets/network) 20%.

---

## Appendix A Command and SQL Cheat Sheet

### A.0 Mind map

```mermaid
mindmap
  root((ClickHouse in Practice))
    Foundations
      Columnar vs row
      Types and SQL
    Storage internals
      Part and Partition
      Granule and sparse index
      Merge and TTL
    Modeling
      Leftmost sorting key
      LowCardinality
      FINAL and argMax
      Materialized views
    Deployment
      Keeper and Raft
      Ordinal mapping
      ILB and NetworkPolicy
      PodMonitoring
    Ingest
      Batching and buffering
      Distributed sync writes
      At-least-once idempotency
    Query tuning
      EXPLAIN indexes
      PREWHERE
      JOIN and dictionaries
      Memory and quotas
    Operations
      Replication health
      Merges and mutations
      Backup and replay
      Alerts and playbooks
```

### A.1 Repository commands (Makefile)

```bash
make tf-apply                         # create/update GCP infrastructure
make bootstrap                        # BigLake catalog + Secret versions + publish batch code
make secrets                          # Secret Manager -> K8s Secret clickhouse-credentials
make pin-images                       # resolve and write image digests into charts/clickhouse/values.yaml
make helm-install                     # install/upgrade (dev); runs make secrets first
make helm-install VALUES_FILE=charts/clickhouse/values-prod.yaml   # prod overlay
make ddl                              # execute sql/clickhouse/001_init.sql (ON CLUSTER)
make kubeconfig                       # fetch GKE credentials
make smoke                            # publish a test event to Pub/Sub
make stream-deploy / stream-update    # submit / update Dataflow job in place
make batch-run / maintenance-run      # manual bronze->Iceberg / Iceberg maintenance triggers
make test / lint / cve                # unit tests / static checks / pip-audit
```

### A.2 kubectl / helm / gcloud

```bash
kubectl -n lakehouse get pods,pvc,svc -o wide
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse logs clickhouse-keeper-0 --tail=100
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=10m
kubectl -n lakehouse port-forward pod/clickhouse-server-0 9363:9363
helm history clickhouse -n lakehouse
helm rollback clickhouse -n lakehouse
helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml | less
gcloud secrets versions access latest --secret lakehouse-dev-clickhouse-password --project "$PROJECT_ID"
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs drain <JOB_ID> --region="$REGION"
kubectl -n lakehouse patch pvc data-clickhouse-server-0 -p '{"spec":{"resources":{"requests":{"storage":"750Gi"}}}}'
```

### A.3 `clickhouse-client` patterns

```bash
# Inside the Pod (writer account)
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_WRITER_PW" --query "SELECT version()"

# Multi-statement file
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_WRITER_PW" --multiquery < sql/clickhouse/001_init.sql

# Common flags: --format Vertical / PrettyCompact / JSONEachRow
#               --multiquery
#               --print-profile-events
#               --send_logs_level=trace (debugging only)
#               --query "..." or -q "..."
```

### A.4 SQL quick reference

```sql
-- Structure and environment
SHOW CREATE TABLE lakehouse.events_local;
DESCRIBE TABLE lakehouse.events_local;
SELECT * FROM system.macros;
SELECT cluster, shard_num, replica_num, host_name FROM system.clusters WHERE cluster='lakehouse';
SELECT name, value, description FROM system.settings WHERE name LIKE '%final%';

-- Batch writes
INSERT INTO lakehouse.events (event_id, event_type, ts, source, payload)
VALUES ('e-1', 'smoke', now64(3), 'cli', '{}');
INSERT INTO lakehouse.events FORMAT JSONEachRow;   -- read JSON lines from stdin

-- Dedup and latest state
SELECT count() FROM lakehouse.events FINAL;
SELECT count() FROM lakehouse.events FINAL SETTINGS do_not_merge_across_partitions_select_final = 1;
SELECT event_id, argMax(payload, ingested_at) FROM lakehouse.events GROUP BY event_id;
OPTIMIZE TABLE training.events_lab FINAL;

-- Partitions and parts
SELECT table, partition, count() AS parts, sum(rows) AS rows FROM system.parts WHERE active GROUP BY table, partition;
ALTER TABLE training.events_lab DROP PARTITION '202601';
SELECT * FROM system.part_log WHERE event_time > now() - INTERVAL 1 HOUR;

-- Plans
EXPLAIN indexes = 1 SELECT count() FROM lakehouse.events_local WHERE event_type = 'purchase' AND ts >= now() - INTERVAL 1 DAY;
EXPLAIN ANALYZE SELECT country, count() FROM training.orders_local FINAL WHERE status = 'paid' GROUP BY country;
EXPLAIN PIPELINE SELECT count() FROM lakehouse.events;

-- System and monitoring
SELECT * FROM system.replicas;
SELECT * FROM system.replication_queue LIMIT 20;
SELECT * FROM system.merges;
SELECT * FROM system.mutations WHERE is_done = 0;
SELECT * FROM system.disks;
SELECT event_time, type, query_duration_ms, memory_usage, substring(query,1,100) FROM system.query_log WHERE event_time > now() - INTERVAL 1 HOUR ORDER BY query_duration_ms DESC LIMIT 10;
SYSTEM FLUSH LOGS;

-- Mutations and deletes
DELETE FROM training.events_lab WHERE event_id = 'e-1000';
ALTER TABLE training.events_lab DELETE WHERE event_id = 'e-1001';
ALTER TABLE training.events_lab UPDATE payload = '{}' WHERE event_id = 'e-1002';
```

### A.5 Common errors

| Error keyword | Typical cause | Action |
| --- | --- | --- |
| `Too many parts` | Batches too small/frequent; merges can't keep up | Bigger batches/fewer sharded keys, wait or merge partitions (5.2, 8.3) |
| `READONLY` / `Cannot insert ... readonly` | Using the reader account, or replica `is_readonly=1` (Keeper issue/no quorum) | Switch writer account; follow 8.2/8.8 |
| `Authentication failed` | Password mismatch (Secret not synced or Pod not restarted) | `make secrets` + `rollout restart`; verify env vars (9.3) |
| `MEMORY_LIMIT_EXCEEDED` | Query exceeds `max_memory_usage` or Pod memory limit | Narrow query, enable spill, add MVs, raise limits (6.13) |
| `TIMEOUT_EXCEEDED` | Exceeded `max_execution_time` or distributed DDL wait timeout | Optimize query; check `system.distributed_ddl_queue` for DDL (10.4) |
| `Unknown table` / DDL applied on only some nodes | Missing `ON CLUSTER` or DDL queue incomplete | Re-run `ON CLUSTER ... IF NOT EXISTS`; check `distributed_ddl_queue` |
| `Missing columns` / replication conflict | Schema version mismatch across replicas (`columns_version`) | Wait for ALTER completion or apply DDL manually; inspect `system.replicas` |
| `Checksum doesn't match` / part corruption | Disk/filesystem issue or unclean shutdown | Check `system.parts.parts_to_check` and logs; delete bad PVC and resync from peer if needed |

---

## Appendix B Glossary

| Term | Explanation |
| --- | --- |
| Shard | Horizontal data partition; different shards store different data and cooperate on queries |
| Replica | Copy of a shard's data for HA and read scaling; replication coordinated by Keeper |
| Table engine | Determines storage, merge, and replication semantics (e.g., MergeTree family, Distributed) |
| Local table | The table physically storing data on each shard (e.g., `events_local`) |
| Distributed table | Stateless routing/aggregation entry point (e.g., `events`) that distributes writes and queries by sharding key |
| Part | Immutable physical storage unit of MergeTree; one INSERT creates one per touched partition |
| Partition | Logical directory defined by `PARTITION BY`; the unit for merges, drops, and pruning |
| Granule | Minimal indexing/read row group; default `index_granularity=8192` rows |
| Sparse primary index | Index recording one sorting-key value per granule (`primary.idx`) |
| Mark file (`.mrk2`) | Records granule offsets in column files for selective reads/decompression |
| Merge | Background process combining parts into larger ones while applying dedup/aggregation/TTL |
| Data-skipping index | Auxiliary granule-level index (minmax/set/bloom_filter/ngrambf, etc.) |
| Materialized view (MV) | Write trigger plus target table; only processes subsequent INSERTs (no automatic backfill) |
| Projection | Hidden table copy with alternate order/pre-aggregation, chosen automatically by the optimizer |
| TTL | Time-to-live rules for delete/tiering/rollup, applied during merges |
| Mutation | Asynchronous part-rewriting operations such as `ALTER UPDATE/DELETE` |
| Lightweight DELETE | `DELETE FROM` using `_row_exists` masks; physical cleanup deferred to merges |
| ClickHouse Keeper | Raft-based coordination service (ZooKeeper-protocol compatible) storing replication metadata and DDL queues |
| Raft | Distributed consensus algorithm; majority (quorum) determines availability |
| Macros | `{shard}`/`{replica}` placeholders in configuration, injected via env vars here |
| Headless Service | `clusterIP: None` Service providing stable per-Pod DNS |
| Internal LoadBalancer (ILB) | GKE VPC-internal L4 load balancer used by Dataflow and other VPC clients |
| NetworkPolicy | Kubernetes Pod-level firewall; restricts ClickHouse/Keeper ingress here |
| Workload Identity | GKE mechanism binding a KSA to a GSA without static keys |
| PodMonitoring | GKE managed Prometheus custom resource declaring scrape targets |
| PodDisruptionBudget (PDB) | Caps voluntary evictions to keep a minimum number of Pods available |
| Replication log | Shared log of replication operations (GET_PART, MERGE_PARTS, ...) stored in Keeper |
| Block deduplication | Idempotent dedup of identical INSERT blocks in Replicated tables via block_id |
| New Analyzer | New SQL parser/analyzer responsible for Query Tree-level optimization |
| Parallel replicas | Using multiple replicas of a shard to parallelize a single query's scans |

---

## Appendix C Official and Extended Links

> ClickHouse documentation now lives under `clickhouse.com/docs/...` (paths without `/en` are the current canonical form). GKE/Kubernetes links use official standard paths.

| Topic | Link |
| --- | --- |
| Docs home / SQL reference | https://clickhouse.com/docs , https://clickhouse.com/docs/sql-reference |
| Data types / formats | https://clickhouse.com/docs/sql-reference/data-types , https://clickhouse.com/docs/sql-reference/formats |
| MergeTree engine | https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree |
| Sparse primary index guide | https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes |
| ReplacingMergeTree / guide | https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree , https://clickhouse.com/docs/guides/replacing-merge-tree |
| Summing / Aggregating / Collapsing | https://clickhouse.com/docs/engines/table-engines/mergetree-family/summingmergetree , https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree , https://clickhouse.com/docs/engines/table-engines/mergetree-family/collapsingmergetree |
| Custom partition key | https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key |
| TTL | https://clickhouse.com/docs/sql-reference/statements/alter/ttl , https://clickhouse.com/docs/guides/developer/ttl |
| Projections | https://clickhouse.com/docs/sql-reference/statements/alter/projection |
| Distributed engine | https://clickhouse.com/docs/engines/table-engines/special/distributed |
| Data replication | https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication |
| ClickHouse Keeper | https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper |
| Configuration files | https://clickhouse.com/docs/operations/configuration-files |
| Server settings / session settings / query complexity | https://clickhouse.com/docs/operations/server-configuration-parameters/settings , https://clickhouse.com/docs/operations/settings/settings , https://clickhouse.com/docs/operations/settings/query-complexity |
| EXPLAIN | https://clickhouse.com/docs/sql-reference/statements/explain |
| Window functions / parametric aggregates (windowFunnel) | https://clickhouse.com/docs/sql-reference/window-functions , https://clickhouse.com/docs/sql-reference/aggregate-functions/parametric-functions |
| Aggregate references | https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqcombined , https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqexact , https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/argmax |
| Dictionaries | https://clickhouse.com/docs/sql-reference/dictionaries |
| Materialized views (CREATE VIEW) | https://clickhouse.com/docs/sql-reference/statements/create/view |
| Lightweight delete / ALTER delete / partition ops | https://clickhouse.com/docs/sql-reference/statements/delete , https://clickhouse.com/docs/sql-reference/statements/alter/delete , https://clickhouse.com/docs/sql-reference/statements/alter/partition |
| System tables | https://clickhouse.com/docs/operations/system-tables (subpages: replicas, replication_queue, parts, merges, part_log, mutations, query_log, distributed_ddl_queue, distribution_queue, cluster, ...) |
| cluster / clusterAllReplicas | https://clickhouse.com/docs/sql-reference/table-functions/cluster |
| Distributed DDL | https://clickhouse.com/docs/sql-reference/distributed-ddl |
| Backup and restore | https://clickhouse.com/docs/operations/backup |
| GCS integration (S3-compatible / HMAC) | https://clickhouse.com/docs/integrations/gcs |
| Access control / RBAC | https://clickhouse.com/docs/operations/access-rights |
| Prometheus integration | https://clickhouse.com/docs/integrations/prometheus |
| Python (clickhouse-connect) | https://clickhouse.com/docs/integrations/python |
| JSON data type | https://clickhouse.com/docs/sql-reference/data-types/newjson |
| ClickHouse blog (system tables debugging) | https://clickhouse.com/blog/clickhouse-debugging-issues-with-system-tables |
| Altinity blog | https://altinity.com/blog/ |
| GKE Internal LoadBalancer | https://cloud.google.com/kubernetes-engine/docs/how-to/internal-load-balancing |
| GKE Workload Identity | https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity |
| GKE managed Prometheus / PodMonitoring | https://cloud.google.com/stackdriver/docs/managed-prometheus/setup-managed |
| GKE NetworkPolicy | https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy |
| Private Service Connect | https://cloud.google.com/vpc/docs/private-service-connect |
| Kubernetes StatefulSet | https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/ |
| Kubernetes PodDisruptionBudget | https://kubernetes.io/docs/tasks/run-application/configure-pdb/ |
| Repository docs | [`README.md`](../../../README.md), [`docs/operations.md`](../../operations.md), [`docs/security.md`](../../security.md) |

> Link verification note: ClickHouse documentation links were checked against the current canonical paths where possible; GKE and Kubernetes links use standard official documentation paths—if a site redesign changes them, search within cloud.google.com and kubernetes.io.

---

> **Closing note**: ClickHouse performance comes from simple, strict constraints—columnar storage, sparse indexes, immutable parts with background merges, and append-only writes with explicit dedup. Master these constraints together with this repository's Keeper + ReplicatedMergeTree on GKE architecture, and you can make defensible engineering decisions across latency, cost, and correctness. To keep practicing: complete the Chapter 11 capstone in your own environment and continuously validate your hypotheses with `system.query_log`, `system.parts`, `system.replicas`, and the 9363 metrics endpoint.




