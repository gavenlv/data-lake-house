# 06 · End-to-End Production Case Study: Cross-Border E-Commerce Real-Time Order Analytics

> From zero to expert capstone course (English edition)
> Chinese version: [zh.md](zh.md)
> Repository: `data-lake-house` (deployable GCP Lakehouse scaffold)
> Companion code: [examples/orders-realtime/](../../../examples/orders-realtime/README.md) (producer, ClickHouse order model, Iceberg gold job, read-only verification script, GKE Deployment)
> Prerequisite courses: [01 Iceberg](../01-iceberg/en.md), [02 ClickHouse](../02-clickhouse/en.md), [03 Streaming](../03-streaming-pubsub-dataflow/en.md), [04 Batch](../04-batch-spark-dataproc/en.md), [05 Platform Engineering](../05-platform-gcp-gke-terraform/en.md)

This course connects **every** technology in the repository into one production chain that you can deploy and operate in a real GCP project:

**Order event producer → Pub/Sub → Dataflow (Apache Beam) → GCS bronze Parquet + ClickHouse on GKE (order state table / payment fact table / materialized views) → Dataproc Serverless PySpark → Iceberg silver/gold (BigLake REST catalog) → Cloud Workflows → read-only end-to-end verification.**

Unlike the five single-topic courses, the focus here is not "how to use component X" but **contracts, semantics, and ownership boundaries between components**: how the same events achieve idempotency in both the real-time serving layer and the offline truth layer, how late and out-of-order data is treated, how to prove the chain is actually correct, how to scale and estimate cost, and how to recover with a playbook. Every code, SQL, Terraform, and Makefile excerpt comes from the repository itself; anything that is a generic capability or an extension proposal is explicitly marked as such.

---

## 0. Course Guide

### 0.1 What You Will Learn

| Chapter | Topic | Outcome |
| --- | --- | --- |
| 1 | Business context and production goals | Translate business needs into SLOs, capacity assumptions, and verifiable data-quality invariants; explain what separates production from a demo |
| 2 | End-to-end architecture | Draw and explain the hot / batch / maintenance / metadata / network / observability topology and the owner of every hop |
| 3 | Data contract and event state machine | Define the event contract, `event_id` naming, ordering key, version and out-of-order handling; state each layer's at-least-once responsibility |
| 4 | ClickHouse real-time serving layer | Explain the order table / payment fact table / materialized-view DDL line by line; understand `FINAL`, cost, cross-shard boundaries, and query patterns |
| 5 | Streaming path | Dissect the production producer (batching, flow control, backpressure, graceful shutdown) and the latency budget / tuning of the existing Dataflow pipeline |
| 6 | Offline Gold path | Dissect `orders_gold.py`: dedup, explicit schema, conditional aggregates, quality gate, MERGE idempotency, read-back verification |
| 7 | End-to-end runbook | Go from a clean environment through deploy, produce, verify, gold, and maintenance with expected outputs |
| 8 | Production deployment shape | Deploy the producer with least privilege, hardened containers, and safe rollouts on GKE |
| 9 | Observability, alerting, data quality | Define SLIs/SLOs, map existing alerts, design cross-layer reconciliation and extra checks |
| 10 | Capacity, tuning, and cost | Derive worker, shard, replica, PVC, and cost numbers with formulas; document scaling procedures and trade-offs |
| 11 | Reliability drills | Run six fault-injection drills with blast radius, detection, and recovery |
| 12 | Data governance and security | Reader/writer separation, secret handling, PII notes, least privilege, network policies, image supply chain, audit |
| 13 | Roadmap and expert thinking | Make architecture calls on multi-currency FX, exactly-once, CDC joins, late refunds, DR, gold→ClickHouse reverse sync, BI, contracts, cost, and exit criteria |
| 14 | Labs, self-test, cheat sheet | Complete 6 labs, answer 15 self-assessment questions, look up commands and official references |

### 0.2 Why This Is a Production Case Study, Not a Demo

| Dimension | Typical demo | This case study |
| --- | --- | --- |
| Data production | A handful of `gcloud pubsub topics publish` calls | A producer matching real production clients: batching, ordering key, `BLOCK` flow-control backpressure, callback stats, SIGTERM graceful shutdown, reproducible full order lifecycle |
| Event modeling | One flat event table; query raw events | Generic event table plus same-shard materialized views deriving an "order latest state" table and a "payment fact" table, separating state from facts |
| Idempotency | Assumes "no duplicates" | Every layer handles at-least-once explicitly: `ReplicatedReplacingMergeTree` + `FINAL`, in-batch dedup by `event_id`, Iceberg `MERGE INTO`, gold MERGE on dimension keys |
| Late data | Ignored | State table versioned by event time, independent of arrival order; batch processing tolerates delay through its lookback window |
| Quality gate | "The dashboard has numbers" | Empty input fails by default (`--allow-empty` to override), zero-amount invariant, freshness threshold, terminal-order wait, read-back check |
| Verification | Ad-hoc SELECT as an admin | Read-only `reader` account and a repeatable verification script that exits non-zero on failure |
| Production deployment | None | GKE Deployment + Workload Identity least privilege, non-root, read-only root filesystem, drop ALL caps, graceful termination |
| Operations | None | Inspection SQL, alert policies, secret rotation, scaling procedure, fault playbooks, cost model |

### 0.3 Prerequisites and Shared Environment Variables

Prerequisites (infrastructure and streaming job deployed following the root [README.md](../../../README.md) quickstart):

- `make tf-apply`, `make bootstrap`, `make pin-images`, `make helm-install`, `make ddl`, `make stream-deploy` have been executed.
- `gcloud`, `kubectl`, `helm`, `terraform`, and Python 3.12 are installed locally; `examples/orders-realtime/producer/requirements.txt` (`google-cloud-pubsub==2.44.1`) is installed to run the producer.
- Hands-on fault drills are executed on **dev** only, with a recovery plan in hand.

All commands below assume:

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
export TOPIC=lakehouse-${ENVIRONMENT}-events-raw
export WAREHOUSE="bl://projects/${PROJECT_ID}/catalogs/lakehouse"

# Writer password (operations and labs only; BI and the verification script use the reader account)
export CH_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-password --project "$PROJECT_ID")"
export CH_READER_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"

# Read-only query helper (same pattern as examples/orders-realtime/verify_e2e.sh)
ch_reader() {
  kubectl -n lakehouse exec -i clickhouse-server-0 -- \
    clickhouse-client --user reader --password "$CH_READER_PW" --format PrettyCompact --query "$1"
}
```

### 0.4 Repository File Map

```mermaid
flowchart LR
    subgraph EX["examples/orders-realtime"]
        P1["producer/order_event_producer.py<br/>production event publisher"]
        P2["producer/Dockerfile<br/>producer/requirements.txt"]
        P3["k8s/producer-deployment.yaml<br/>GKE continuous-traffic deployment"]
        S1["sql/001_orders_schema.sql<br/>order tables / payment fact / MVs"]
        S2["sql/002_dashboard_queries.sql<br/>dashboard and quality queries"]
        G1["pipelines/orders_gold.py<br/>Iceberg silver to gold job"]
        V1["verify_e2e.sh<br/>read-only end-to-end verification"]
    end
    subgraph CORE["Core repository code"]
        C1["pipelines/streaming/ingest.py<br/>pipelines/streaming/transforms.py"]
        C2["pipelines/batch/bronze_to_iceberg.py<br/>pipelines/batch/iceberg_maintenance.py"]
        C3["sql/clickhouse/001_init.sql<br/>charts/clickhouse/values.yaml"]
        C4["infra/*.tf and infra/workflows/submit_batch.yaml"]
        C5["Makefile e2e / gold / maintenance targets"]
    end
    P1 --> C1
    S1 --> C3
    S2 --> C3
    G1 --> C2
    G1 --> C4
    V1 --> S1
    C5 --> P1
    C5 --> G1
    C5 --> V1
```

The example is already wired into the daily toolchain:

- `make e2e-schema`, `make publish-example`, `make e2e-produce`, `make e2e-verify [E2E_ARGS="--wait"]`, `make gold-run [GOLD_DATE=YYYY-MM-DD]`, `make e2e-run`;
- the verification script [`examples/orders-realtime/verify_e2e.sh`](../../../examples/orders-realtime/verify_e2e.sh) runs with the read-only `reader` account (see Chapter 7);
- the generic procedures in [docs/operations.md](../../../docs/operations.md) and [docs/security.md](../../../docs/security.md) apply to this example as well.

---

## 1. Business Context and Production Goals

### 1.1 The Business Scenario

A cross-border e-commerce platform sells through three channels (`web`, `app`, `marketplace`) in five countries (`US`, `DE`, `GB`, `JP`, `SG`). Every order emits lifecycle events: created, paid, delivered, refunded, cancelled. Four business groups depend on them:

1. **Real-time operations dashboard**: paid GMV per country/channel over the last 5 minutes, the 1-hour order funnel, status distribution, ingest throughput and freshness — visible within seconds to a minute.
2. **Order state tracking**: support and risk teams need the "latest state" of an order by `order_id` (paid? delivered? refunded?) with seconds of latency, and must **never** see a state regression.
3. **Daily finance and operations metrics**: per UTC day, country, and channel — orders created/paid/cancelled/refunded/delivered, paid amount, refund amount, unique buyers — used for reconciliation and business review; must be **re-runnable, backfillable, and idempotent**.
4. **Provable data quality**: paid orders must have positive amounts, state/version pairs must be legal, and the real-time and offline layers must reconcile on the same definition.

```mermaid
flowchart LR
    subgraph BIZ["Business systems (event producers)"]
        OMS["Order service<br/>order_created"]
        PAY["Payment service<br/>order_paid"]
        WMS["Fulfillment service<br/>shipment_delivered"]
        CS["After-sales / payment callback<br/>order_refunded / order_cancelled"]
    end
    BIZ -->|"unified event contract JSON"| PS["Pub/Sub topic<br/>lakehouse-dev-events-raw"]
    PS --> HOT["Hot path (seconds)<br/>Dataflow to ClickHouse"]
    PS --> BRONZE["Landing path<br/>Dataflow to GCS bronze Parquet"]
    BRONZE --> COLD["Offline path (daily)<br/>Dataproc to Iceberg silver / gold"]
    HOT --> DASH["Real-time GMV dashboard / funnel / state tracking"]
    HOT --> VER["End-to-end verification (read-only account)"]
    COLD --> FIN["Finance reconciliation / ops review / backfill"]
    DASH -.->|"same-definition reconciliation"| FIN
```

### 1.2 Production Goals: SLO / SLA Table

| Category | Indicator (SLI) | Target (SLO) | How it is measured | Built-in check / alert |
| --- | --- | --- | --- | --- |
| Ingest freshness | Event `ts` to queryable in ClickHouse | P95 ≤ 15 s; tail ≤ 120 s | `dateDiff('second', max(ts), now64(3))`; Dataflow System Lag | `verify_e2e.sh` 120 s freshness threshold; Dataflow console System Lag |
| Ingest completeness | Share of Pub/Sub messages processed successfully | ≥ 99.99%; dead-letter ratio < 0.01% | dead-letter file count vs total events; DLQ backlog | `infra/monitoring.tf` DLQ > 0 alert |
| Backlog | Streaming subscription undelivered messages | Normally < 1,000; alert if > 10,000 for 5 minutes | `pubsub.googleapis.com/subscription/num_undelivered_messages` | `infra/monitoring.tf` `stream_backlog_alert_threshold` (default 10000 / 300 s) |
| Query latency | 5-minute GMV dashboard query (single-shard aggregation) | P95 ≤ 2 s | `system.query_log.query_duration_ms` | Daily inspection SQL ([docs/operations.md](../../../docs/operations.md) §1) |
| Write reliability | ClickHouse insert failure rate | < 0.1% | `ClickHouseProfileEvents_FailedInsertQuery` | Production overlay `PodMonitoring` (9363 `/metrics`) |
| Order state correctness | Terminal orders (delivered/refunded/cancelled) all arrive | 100% within 60 s of order creation | terminal-order wait | `verify_e2e.sh --wait` (`WAIT_TIMEOUT`, default 180 s) |
| Amount invariant | Paid/delivered/refunded orders with zero amount | Must be 0 | `002_dashboard_queries.sql` query 6 | `verify_e2e.sh` step 4 |
| Gold completion | Daily bronze→silver batch (default 02:15 UTC) plus gold generation | ≥ 99% done by 04:00 UTC | `gcloud workflows executions list`; Dataproc batch duration | Daily schedule (`batch_schedule`); gold is triggered on demand (see §6.5 and §13) |
| Gold quality | Silent success on empty input | 0 occurrences (fail by default) | job exit code | `orders_gold.py` quality gate (`--allow-empty` disables it) |
| Availability | Dashboard query availability | 99.9% monthly | ClickHouse Service / pod readiness and query success | Production overlay PDB `minAvailable: 2` (2 shard × 2 replica) |
| Cross-layer reconciliation | Same UTC day: gold `orders_paid` vs ClickHouse deduplicated paid orders | < 0.5% (after end-of-day stabilization) | reconciliation SQL (§9.6) | Extension (not built in) |

> SLA commitments to business are typically more conservative than internal SLOs: an internal freshness SLO of P95 ≤ 15 s supports a "data latency ≤ 1 minute" promise to dashboard users; an internal 04:00 UTC Gold SLO supports a "reconcilable by 09:00" promise to finance. When an SLO is breached, follow the Chapter 11 playbooks.

### 1.3 Capacity Assumptions and Back-of-the-Envelope Math

| Assumption | Value | Note |
| --- | --- | --- |
| Orders per day | 2,000,000 | Campaign days estimated at 2× |
| Cancel rate `--cancel-rate` | 2% | Producer default |
| Refund rate `--refund-rate` | 5% | Producer default |
| Country mix | US 40% / DE 20% / GB 15% / JP 15% / SG 10% | Producer `COUNTRIES` |
| Channel mix | web 55% / app 35% / marketplace 10% | Producer `CHANNELS` |
| Order value | lognormal(9.2, 0.8), clamped to $5–$20,000, mean ≈ $136 | Producer `amount_cents` (in cents) |
| Peak factor | 5× daily average (350 orders/s peak) | Campaigns plus evening peaks |
| Raw event JSON size | ≈ 300 B | Field names, `order_id`, `user_id`, etc. |
| Pub/Sub billing unit | 1 KB per message minimum | Messages smaller than 1 KB are billed as 1 KB |
| Hours per month | 730 h | Cost estimates |

**Expected events per order:**

```text
E[events/order] = 1 (created)
                + 2% × 1 (cancelled)
                + 98% × [ 1 (paid) + 1 (delivered) + 5% × 1 (refunded) ]
                = 1 + 0.02 + 0.98 × 2.05
                = 3.029 ≈ 3.03
```

Daily event mix: `order_created` 2,000,000; `order_paid` 1,960,000; `shipment_delivered` 1,960,000; `order_cancelled` 40,000; `order_refunded` 98,000 — **6,058,000 ≈ 6.06M events/day**.

**Rates:**

```text
Average event rate = 6.06M / 86,400 s ≈ 70 events/s
Peak order rate    = 2,000,000 × 5× / 86,400 ≈ 116 orders/s (uniform 5× scaling);
                     a more realistic peak hour holding 20% of daily orders:
                     2M × 20% / 3600 ≈ 111 orders/s
                     This course uses a "350 orders/s operational peak" (campaign spikes)
Peak event rate    = 350 × 3.03 ≈ 1,060 events/s
Peak Pub/Sub throughput (billed at 1 KB) = 1,060 × 1 KB ≈ 1.06 MB/s
```

**Scale of a single day's GMV** (for intuition, not storage sizing): 1.96M paid orders × $136 ≈ **$2.7×10^8 per day**.

**GCS bronze Parquet (Zstd) daily growth:**

```text
Raw JSON daily traffic = 6.06M × 300 B ≈ 1.82 GB/day
Columnar + Zstd (five columns: event_id / event_type / ts / source / payload;
payload is a high-cardinality JSON string; compression ≈ 2.5–3.5×)
→ ~80–120 B per row on disk; at 100 B/row → 6.06M × 100 B ≈ 606 MB/day
Conservative 150 B/row → ≈ 909 MB/day
Conclusion: bronze grows ~0.6–1.0 GB/day; file count ≈ 60 s window × 1,440 windows/day × 1 shard ≈ 1,440 files/day (empty windows write nothing)
90 days of bronze ≈ 54–90 GB; one year ≈ 220–365 GB
```

The bucket lifecycle ([infra/storage.tf](../../../infra/storage.tf)) automatically moves `bronze/` to Nearline after 30 days and Coldline after 90 days, and deletes `temp/` after 7 days.

**ClickHouse 90-day TTL sizing (logical compressed / physical with replicas):**

| Table | Rows per day | Rows over 90 days | Compressed bytes per row | Logical size | Physical (prod 2 shard × 2 replica) |
| --- | --- | --- | --- | --- | --- |
| `events_local` | 6.06M (7.3M incl. ×1.2 replay headroom) | ~545M (~655M incl. replay) | 90–130 B | 60–85 GB | ~2× ≈ 120–170 GB |
| `orders_local` | 6.06M inserts; 2M unique orders after merge | 1.5–2.5× unique orders before merge | 50–70 B | 20–35 GB | ~2× ≈ 40–70 GB |
| `order_paid_local` | 1.96M | 176M | 40–60 B | 7–11 GB | ~2× ≈ 14–22 GB |
| Total + merge workspace (×1.5 peak) | — | — | — | 90–130 GB | ~110–160 GB per pod |

Conclusion: the production overlay `server.storage: 500Gi` has ~3× headroom; the dev default `1 shard × 1 replica`, `100Gi` is plenty for the exercise (a few days of data is a few hundred MB). TTL is defined only on `events_local` (`TTL toDateTime(ts) + INTERVAL 90 DAY DELETE`); `orders`/`order_paid` are derived by MVs but **have no TTL** — a design difference to be aware of (see §4.6 and §13).

**Iceberg silver / gold**: silver is deduplicated and partitioned by `days(ts)`, growing ≈ 0.6–1.0 GB/day (same order of magnitude as bronze; dedup rate is tiny because `event_id` is unique); ≈ 220–365 GB per year. Gold is partitioned by `metric_date` and holds at most 5 countries × 3 channels = **15 rows per day** — negligible storage.

**Dataflow workers**: peak 1,060 events/s; a single worker (`n1-standard-2`, 2 vCPU) sustains roughly 300–600 events/s under mixed parse + 64-bucket HTTP insert + Parquet encoding, so the peak needs 2–4 workers. The repository default `STREAM_MAX_WORKERS ?= 2` is a dev value; production should set `STREAM_MAX_WORKERS=4` (re-evaluate after switching to `n2-standard-4`, see §5.4 and §10.1).

**ClickHouse shards / replicas**: the write peak is ~32 batch inserts/s (64 buckets × 2 s buffering timer, see §5.4), ~16 per shard at 30–70 rows each; queries are mostly short-window aggregations (5 minutes / 1 hour) that a single shard can serve. Production uses **2 shard × 2 replica** (4 server pods) + 3 Keeper pods: replicas give HA and read scaling, shards give write parallelism and horizontal scaling, at the cost of cross-shard aggregation and a state-table dedup boundary (§4.6).

### 1.4 From Capacity Assumptions to Architecture Constraints

```mermaid
flowchart TD
    A["Business input<br/>2M orders/day, peak 350 orders/s"] --> B["Event expansion ×3.03<br/>6.06M events/day, peak 1,060 events/s"]
    B --> C{"Need second-level queries?"}
    C -->|"yes"| D["Real-time serving layer<br/>ClickHouse 2 shard × 2 replica"]
    C -->|"durable and recomputable"| E["bronze Parquet<br/>60s windows, Zstd, lifecycle tiering"]
    D --> F["Sizing result: 4 pods × 500Gi PVC<br/>Keeper 3 replicas, PDB minAvailable=2"]
    E --> G["Offline layer: Dataproc Serverless<br/>daily lookback 24h to Iceberg silver"]
    G --> H["Gold: 15 rows/day<br/>partitioned by metric_date, idempotent MERGE"]
    B --> I["Stream processing: Dataflow<br/>STREAM_MAX_WORKERS=4, n2-standard-4"]
    I --> D
    I --> E
```

---

## 2. End-to-End Architecture (Diagrams and Text)

### 2.1 End-to-End Architecture Diagram

```mermaid
flowchart TB
    subgraph PROD["Event production layer"]
        P1["Production-grade producer<br/>examples/orders-realtime/producer"]
        P2["GKE continuous-traffic producer<br/>k8s/producer-deployment.yaml<br/>2 replicas × 100 orders/s"]
        P3["Manual / load-test script<br/>make e2e-produce"]
    end

    subgraph PS["Pub/Sub (managed)"]
        T1["topic<br/>lakehouse-dev-events-raw"]
        SUB["subscription<br/>lakehouse-dev-events-stream<br/>ack 60s / retention 7d / 5 attempts"]
        TDLQ["topic<br/>lakehouse-dev-events-dlq"]
        SDLQ["subscription<br/>lakehouse-dev-events-dlq-sub"]
    end

    subgraph DF["Dataflow (managed, private VPC subnet)"]
        PIPE["ingest.py streaming job<br/>lakehouse-dev-stream-ingest"]
        PARSE["ParseFn<br/>contract validation + dead_letter side output"]
        BRONZE_W["FixedWindows 60s<br/>WriteToParquet Zstd"]
        CH_W["FixedWindows 4s + GroupIntoBatches<br/>ClickHouseWriter insert_distributed_sync=1"]
    end

    subgraph GCS["GCS bucket (gs://PROJECT_ID-lakehouse-dev)"]
        BZ["bronze/events/events-*.parquet"]
        DL["deadletter/events/dead-letter-*.jsonl"]
        TMP["temp/streaming, temp/staging"]
        ICE["lakehouse/ Iceberg table files"]
    end

    subgraph GKE["GKE cluster lakehouse (zonal, private nodes)"]
        CH["ClickHouse<br/>2 shard × 2 replica + 3 Keeper<br/>Internal LB :8123 / :9000"]
        PRODPOD["orders-producer Deployment<br/>namespace lakehouse"]
    end

    subgraph CHDB["ClickHouse real-time serving layer"]
        EV["lakehouse.events<br/>Distributed to events_local"]
        ORD["lakehouse.orders<br/>Distributed to orders_local"]
        PAID["lakehouse.order_paid<br/>Distributed to order_paid_local"]
        MV["mv_events_to_orders<br/>mv_events_to_order_paid"]
    end

    subgraph ORCH["Orchestration and batch"]
        SCH["Cloud Scheduler<br/>daily 02:15 UTC<br/>weekly Sunday 03:00 UTC"]
        WF["Cloud Workflows<br/>lakehouse-dev-spark-batch"]
        DP["Dataproc Serverless PySpark"]
        SILVER["lakehouse.silver.events<br/>Iceberg partitioned by day"]
        GOLD["lakehouse.gold.daily_order_metrics<br/>Iceberg partitioned by metric_date"]
    end

    META["BigLake Metastore<br/>Iceberg REST Catalog"]
    SM["Secret Manager<br/>lakehouse-dev-clickhouse-password<br/>lakehouse-dev-clickhouse-reader-password"]
    MON["Cloud Monitoring<br/>Pub/Sub DLQ / backlog alerts<br/>GMP PodMonitoring"]
    BI["BI / dashboards (read-only reader account)"]

    P1 --> T1
    P2 --> T1
    P3 --> T1
    T1 --> SUB
    SUB --> PIPE
    T1 -.->|"5 failed deliveries"| TDLQ
    TDLQ --> SDLQ
    PIPE --> PARSE
    PARSE -->|"main output"| BRONZE_W
    PARSE -->|"dead-letter side output"| DL
    PARSE --> CH_W
    BRONZE_W --> BZ
    CH_W -->|"HTTP 8123, password from SM"| CH
    CH --> EV
    EV --> MV
    MV --> ORD
    MV --> PAID
    SM -.->|"secretAccessor"| CH_W
    SM -.->|"make secrets to K8s Secret"| CH
    BZ --> DP
    SCH --> WF --> DP
    DP --> SILVER --> GOLD
    SILVER --- META
    GOLD --- META
    ICE --- META
    ICE --- SILVER
    ORD --> BI
    PAID --> BI
    EV --> BI
    MON -.-> SUB
    MON -.-> CH
    PRODPOD -.-> T1
```

Key reading notes:

- **Both landing paths share one parse result**: `ParseFn`'s main output feeds bronze (60 s window Parquet) and ClickHouse (4 s window batch inserts) simultaneously; parse failures go to a `dead_letter` side output in GCS and **never block the main path**.
- **Pub/Sub DLQ and GCS dead-letter are two different things**: the former is triggered by the subscription's `dead_letter_policy` (message not acked, `max_delivery_attempts = 5`); the latter by application-level `ParseError` (the message is acked). See §3.4.
- **ClickHouse is a derived serving layer**: truth lives in bronze + Iceberg; ClickHouse `events` has a 90-day TTL and can be rebuilt from bronze.
- **`orders`/`order_paid` are derived inside ClickHouse by materialized views** from `events_local`; Dataflow does not write them a second time.
- **Offline gold depends on silver**: silver is written by the daily bronze→silver batch; gold reads silver and aggregates per day (§6.5 explains the dependency order).
- **Orchestration**: the single generic workflow `submit_batch.yaml` is reused by the daily batch and the weekly maintenance; gold reuses the same workflow via `make gold-run`, which passes `GOLD_WORKFLOW_DATA`.

### 2.2 Responsibility, Ownership, and Contract per Hop

| Hop | Component | Responsibility | Out of scope | Owner / account | Configuration |
| --- | --- | --- | --- | --- | --- |
| 1 | Business producer | Generate order lifecycle events, set ordering key by `order_id`, batch and flow-control, count failures, shut down gracefully | State computation, writing downstream stores | Business team; GKE form uses GSA `orders-producer` (`roles/pubsub.publisher` only) | [producer/order_event_producer.py](../../../examples/orders-realtime/producer/order_event_producer.py), [k8s/producer-deployment.yaml](../../../examples/orders-realtime/k8s/producer-deployment.yaml) |
| 2 | Pub/Sub topic / subscription | Durable buffer (7 days), pull delivery, retry backoff (1–60 s), DLQ after 5 attempts | Content validation, business state | Managed; `infra/pubsub.tf` | topic `lakehouse-<env>-events-raw`, subscription `lakehouse-<env>-events-stream`, DLQ `lakehouse-<env>-events-dlq` |
| 3 | Dataflow `ParseFn` | UTF-8/JSON/required-field/length validation, `ts` normalization, compact `payload` serialization, failure side output | Business validation (e.g., whether `order_id` is empty) | Platform team; SA `lakehouse-streaming` | [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py), [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) |
| 4 | GCS bronze | Columnar durable storage of raw events (recomputable), dead-letter samples, Dataflow temp dirs | Dedup, partitioning, business aggregation | Platform team; bucket `gs://<project>-lakehouse-<env>` | [infra/storage.tf](../../../infra/storage.tf), `WriteToParquet` / `WriteToText` |
| 5 | ClickHouse real-time layer | `events` detail, `orders` latest state, `order_paid` payment facts, second-level queries | Full-history storage (90-day TTL), offline exact reconciliation | DBA / platform team; writer `lakehouse`, reader `reader` | [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql), [examples/orders-realtime/sql/001_orders_schema.sql](../../../examples/orders-realtime/sql/001_orders_schema.sql), [charts/clickhouse/values-prod.yaml](../../../charts/clickhouse/values-prod.yaml) |
| 6 | Daily batch `bronze_to_iceberg.py` | Read bronze files modified in the last `lookback-hours`, dedup in-batch by `event_id` (latest `ts`), `MERGE INTO` silver only when `source.ts >= target.ts` | Cross-day aggregation | Platform team; SA `lakehouse-batch` | [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py) |
| 7 | Weekly maintenance `iceberg_maintenance.py` | `rewrite_data_files` (binpack, 128 MB target) + `expire_snapshots` (retain 7 days / last 5 snapshots) | Changing data content | Platform team | [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py) |
| 8 | Gold job `orders_gold.py` | Read one UTC day of silver events, dedup by `event_id`, explicit payload schema, conditional aggregates per country/channel, empty-input gate, `MERGE INTO` gold, read-back verification | Cross-day cumulative metrics (extension), net-of-refund GMV | Platform / data team | [examples/orders-realtime/pipelines/orders_gold.py](../../../examples/orders-realtime/pipelines/orders_gold.py) |
| 9 | Cloud Workflows + Scheduler | Submit a Dataproc Serverless batch and poll until completion; schedule daily batch / weekly maintenance | Business logic | SA `lakehouse-orchestrator` / `lakehouse-scheduler` | [infra/orchestration.tf](../../../infra/orchestration.tf), [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml) |
| 10 | BigLake Metastore REST catalog | Iceberg metadata (tables, snapshots, partitions), vended credentials | Data files | SA `lakehouse-batch` (`roles/biglake.editor`) | `gcloud biglake iceberg catalogs create` in `make bootstrap` |
| 11 | Secret Manager | Store ClickHouse reader/writer password versions | Not the only copy: K8s Secret and Dataflow worker memory also hold it | Platform team; only `lakehouse-streaming` can read the writer secret | [infra/storage.tf](../../../infra/storage.tf), [infra/iam.tf](../../../infra/iam.tf) |
| 12 | Cloud Monitoring | Pub/Sub DLQ / backlog alerts; GMP scraping ClickHouse 9363 `/metrics` | Auto-remediation | Platform team; channels injected via `alert_notification_channel_ids` | [infra/monitoring.tf](../../../infra/monitoring.tf), [charts/clickhouse/templates/podmonitoring.yaml](../../../charts/clickhouse/templates/podmonitoring.yaml) |

### 2.3 Deployment Topology Diagram

```mermaid
flowchart TB
    subgraph VPC["VPC lakehouse-dev-vpc (region asia-east1)"]
        subgraph SN["Subnet lakehouse-dev-subnet 10.10.0.0/20<br/>private_ip_google_access=true"]
            subgraph GKEC["GKE cluster lakehouse (zonal: asia-east1-a)<br/>Dataplane V2 / Workload Identity / private nodes / managed Prometheus"]
                subgraph POOL1["clickhouse node pool (n2-standard-4, non-Spot, taint workload=clickhouse)"]
                    CH0["clickhouse-server-0<br/>shard 0 replica 0<br/>PVC premium-rwo 500Gi"]
                    CH1["clickhouse-server-1<br/>shard 0 replica 1<br/>PVC premium-rwo 500Gi"]
                    CH2["clickhouse-server-2<br/>shard 1 replica 0<br/>PVC premium-rwo 500Gi"]
                    CH3["clickhouse-server-3<br/>shard 1 replica 1<br/>PVC premium-rwo 500Gi"]
                    KP["clickhouse-keeper-0/1/2<br/>3-replica quorum, PVC 20Gi"]
                end
                subgraph POOL2["general node pool (e2-standard-2, Spot, autoscaling 1–3)"]
                    SVC["ClickHouse Service clickhouse<br/>GKE Internal LoadBalancer :8123 / :9000<br/>NetworkPolicy allows 10.0.0.0/8 only"]
                    PRODAPP["orders-producer pods × 2<br/>KSA orders-producer to GSA (Workload Identity)"]
                end
            end
        end
        ROUTER["Cloud Router + Cloud NAT<br/>egress for image pulls and pip installs"]
    end

    subgraph DFW["Dataflow worker VMs (same VPC, same subnet, ephemeral)"]
        W1["workers 1..4<br/>n1-standard-2 / n2-standard-4<br/>SA lakehouse-streaming"]
    end

    subgraph DATAPROC["Dataproc Serverless (region asia-east1)"]
        DPR["PySpark batch runtime<br/>SA lakehouse-batch"]
    end

    subgraph MANAGED["Google-managed services"]
        GCSB["GCS bucket<br/>Uniform access / PAP / versioning"]
        PSB["Pub/Sub"]
        SMB["Secret Manager"]
        AR["Artifact Registry<br/>asia-east1-docker.pkg.dev/PROJECT_ID/lakehouse"]
        BL["BigLake Metastore<br/>REST Catalog"]
        SCHED["Cloud Scheduler to Cloud Workflows"]
        MONB["Cloud Monitoring / Logging"]
    end

    W1 -->|"HTTP 8123 to ILB 10.x (same VPC)"| SVC
    SVC --> CH0
    SVC --> CH1
    SVC --> CH2
    SVC --> CH3
    CH0 <-->|"9009 interserver replication"| CH1
    CH2 <-->|"9009 interserver replication"| CH3
    CH0 --> KP
    CH1 --> KP
    CH2 --> KP
    CH3 --> KP
    W1 -->|"pull subscription / write bronze / read password secret"| PSB
    W1 --> GCSB
    W1 --> SMB
    PRODAPP -->|"publish to topic, no static keys"| PSB
    PRODAPP -->|"pull image"| AR
    DPR -->|"read and write Iceberg files"| GCSB
    DPR --> BL
    DPR -->|"read PySpark code"| GCSB
    SVC -->|"9363 /metrics (PodMonitoring scrape)"| MONB
    CH0 --> MONB
    SCHED --> DPR
```

Topology notes (see [infra/network.tf](../../../infra/network.tf), [infra/gke.tf](../../../infra/gke.tf), [charts/clickhouse/templates/server.yaml](../../../charts/clickhouse/templates/server.yaml)):

- **Network**: GKE nodes are private (no external IP); pod secondary range `10.20.0.0/16`, service secondary range `10.21.0.0/20`, node subnet `10.10.0.0/20`. Dataflow workers start with `--network=lakehouse-<env>-vpc` and `--subnetwork=.../lakehouse-<env>-subnet` in the same VPC, which is what allows them to reach the ClickHouse Internal LoadBalancer.
- **Pod ordinal to shard/replica mapping**: the chart computes `CH_SHARD = ORDINAL / replicas` and `CH_REPLICA = ORDINAL % replicas`. With 2 shard × 2 replica, `server-0/1` belong to shard 0 (replica 0/1) and `server-2/3` to shard 1 (replica 0/1). The `remote_servers` cluster is named `lakehouse` — the target of `ON CLUSTER lakehouse` in the DDL.
- **NetworkPolicy**: only same-release ClickHouse components (8123/9000/9009/9010) and `10.0.0.0/8` (8123/9000/9009) are allowed; the production overlay adds `loadBalancerSourceRanges: [10.0.0.0/8]` so the ILB accepts in-VPC sources only.
- **Node pool isolation**: ClickHouse owns the `clickhouse` pool (non-Spot, taint `workload=clickhouse:NoSchedule`, `max_surge=1`, `max_unavailable=0`), avoiding contention with stateless workloads; the producer and similar stateless workloads live on the `general` pool (Spot).
- **Egress**: private nodes reach the internet only through Cloud NAT (e.g., Dataflow worker `pip install` of dependencies).
- **Permission surface**: `lakehouse-streaming` can only read the stream subscription, write the lake bucket, and read the writer password secret; `lakehouse-batch` has `biglake.editor` plus bucket `objectAdmin`; `orders-producer` (created manually, see §8) has only `roles/pubsub.publisher`.

### 2.4 Data Boundaries and Ownership

| Data domain | Location | Retention | Writer | Reader | If lost |
| --- | --- | --- | --- | --- | --- |
| Event stream (buffer) | Pub/Sub subscription | 7 days (`604800s`) | Producer / business systems | Dataflow, DLQ troubleshooting | Replay from publishers within retention; lost afterwards |
| Raw truth (bronze) | `gs://<bucket>/bronze/events/` | Tiered by lifecycle, never deleted | Dataflow | `bronze_to_iceberg.py`, backfill scripts | Object versioning recovers old versions; the sole source for ClickHouse backfills |
| Dead-letter samples | `gs://<bucket>/deadletter/events/` | Bucket lifecycle | Dataflow `ParseFn` | Operators, replay | Re-send from upstream |
| Serving hot data | ClickHouse PVC | `events` 90-day TTL; `orders`/`order_paid` no TTL (extension) | Dataflow (via `events` + MVs) | Dashboards / BI (`reader`) | Replay from bronze or resync from replica |
| Lake truth (silver) | Iceberg `lakehouse.silver.events` + `gs://<bucket>/lakehouse/` | Long-term (snapshots retained 7 days / 5 snapshots) | Daily batch | Gold job, ad-hoc analysis | Time travel; or recompute from bronze with a larger `--lookback-hours` |
| Lake metrics (gold) | Iceberg `lakehouse.gold.daily_order_metrics` | Long-term | Gold job | Finance / ops / BI | Re-run `make gold-run GOLD_DATE=...` |
| Metadata | BigLake Metastore | Managed | Spark jobs / `make bootstrap` | Spark jobs | Managed, no local state |
| Secrets | Secret Manager + K8s Secret `clickhouse-credentials` | Versioned | `make bootstrap` / rotation process | ClickHouse pods, Dataflow, `verify_e2e.sh` | Add a new version and run `make secrets` |

---

## 3. Data Contract and Event State Machine

### 3.1 Event JSON Contract

Producer messages follow the platform's generic event contract exactly (see the "Data contract" section of the root [README.md](../../../README.md)): a UTF-8 JSON object.

```json
{
  "event_id": "ord-20261220010101-00000001:order_paid:2",
  "event_type": "order_paid",
  "ts": 1797728461234,
  "source": "orders-producer",
  "payload": {
    "order_id": "ord-20261220010101-00000001",
    "user_id": "usr-042317",
    "status": "paid",
    "amount_cents": 13450,
    "currency": "USD",
    "country": "DE",
    "channel": "app",
    "created_at_ms": 1797728460123,
    "version": 2
  }
}
```

| Field | Type | Required | Constraint (`transforms.py`) | Meaning |
| --- | --- | --- | --- | --- |
| `event_id` | string / int | yes | non-empty after strip, ≤ 256 chars | Globally unique event id; the example names it `{order_id}:{event_type}:{version}` |
| `event_type` | string | yes | non-empty, ≤ 128 chars | One of the lifecycle types in §3.2 |
| `ts` | epoch seconds / epoch millis / ISO-8601 | yes | parseable as UTC | Event time; the example uses epoch millis. Normalized to `DateTime64(3, 'UTC')` |
| `source` | string | no | ≤ 64 chars, defaults to `unknown` | Fixed to `orders-producer` in the example |
| `payload` | any JSON | no | ≤ 1,000,000 bytes serialized | Objects are serialized compactly with `sort_keys=True` (a string payload is kept as-is), keeping replays content-identical and deduplicable |
| `payload.order_id` | string | business-required | — | Order key, `ord-<run_id>-<8-digit seq>`; also the Pub/Sub ordering key |
| `payload.user_id` | string | business-required | — | Buyer identifier (pseudonymous, `usr-000001`–`usr-199999`), see §12.3 |
| `payload.status` | string | business-required | — | State machine state: `created` / `paid` / `delivered` / `refunded` / `cancelled` |
| `payload.amount_cents` | int | business-required | 500 ≤ x ≤ 2,000,000 ($5–$20,000) | Order amount in cents; integers, never floats |
| `payload.currency` | string | business-required | fixed `USD` in the example | Currency; see §13.1 for multi-currency |
| `payload.country` | string | business-required | US/DE/GB/JP/SG | Ordering country |
| `payload.channel` | string | business-required | web/app/marketplace | Ordering channel |
| `payload.created_at_ms` | int | business-required | epoch millis | Creation time; constant across all events of an order (drives ClickHouse `toYYYYMM(created_at)` partitioning) |
| `payload.version` | int | business-required | 1, 2, 3, 4 increasing | State version: `order_created`=1, `order_paid`/`order_cancelled`=2, `shipment_delivered`=3, `order_refunded`=4 |

> The `event_id` naming rule is central to idempotency: each of `order_created`, `order_paid`, `shipment_delivered`, `order_cancelled`, `order_refunded` occurs at most once per order, so `{order_id}:{event_type}:{version}` is naturally unique; different events of the same order have different `event_id`s, while a redelivered event keeps the same `event_id`. That is what lets `ReplacingMergeTree` (sorted by `(event_type, ts, event_id)` in `events_local`) and the batch `dropDuplicates(["event_id"])` both recognize duplicates.

### 3.2 Order Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> Created: order_created, version=1, status=created
    Created --> Paid: order_paid, version=2, status=paid, 98%
    Created --> Cancelled: order_cancelled, version=2, status=cancelled, 2%
    Paid --> Delivered: shipment_delivered, version=3, status=delivered
    Delivered --> Refunded: order_refunded, version=4, status=refunded, 5%
    Delivered --> [*]: delivered with no refund
    Refunded --> [*]
    Cancelled --> [*]
    Paid --> Paid: duplicate delivery, same event_id or same version
    note right of Created
        event-time offsets:
        created  : +0 ms
        paid     : +100..800 ms
        cancelled: +200..1200 ms
        delivered: +600..2000 ms
        refunded : delivered + 200..1000 ms
    end note
```

| `status` | `event_type` | `version` | Terminal? | Note |
| --- | --- | --- | --- | --- |
| `created` | `order_created` | 1 | no | Emitted at creation; `ts` equals `created_at_ms` |
| `paid` | `order_paid` | 2 | no | Enters the payment fact table `order_paid` |
| `cancelled` | `order_cancelled` | 2 | yes | Cancel path ends here; no paid/delivered events follow |
| `delivered` | `shipment_delivered` | 3 | yes (completed order) | Final state when there is no refund |
| `refunded` | `order_refunded` | 4 | yes | Refund after delivery (`refund_rate` default 5%) |

Three invariants asserted by `tests/test_order_producer.py`:

1. Within an order, `version` strictly increases without gaps, and `ts` is non-decreasing with `version`.
2. `payload.created_at_ms` is constant across all events of an order, `currency` is always `USD`, and `amount_cents` is constant (a refund does not change the order amount; refund amount equals paid amount — a simplified model).
3. A cancelled order has 2 events; a refunded order has 4 events; a normal order has 3 events.

### 3.3 Out-of-Order, Duplicate, and Late Data: How Each Layer Handles It

The producer sets `ordering_key` to `order_id` and enables client-side ordering (`enable_message_ordering=True`), so events of one order are ordered at publish time. However, the subscription `lakehouse-<env>-events-stream` does **not** enable `enable_message_ordering` ([infra/pubsub.tf](../../../infra/pubsub.tf)), Dataflow's `GroupIntoBatches` buckets by `crc32(event_id) % 64`, and `lakehouse.events` shards with `rand()`. Downstream must therefore assume **out-of-order + duplicate + late** as normal. Correctness does not rely on ordering; it relies on "largest version wins + idempotency keys".

| Anomaly | Typical cause | ClickHouse real-time layer | Offline layer |
| --- | --- | --- | --- |
| Duplicate delivery (same `event_id` multiple times) | Dataflow at-least-once, bundle retries, DLQ replay | `events_local` sort key includes `event_id` with version `ingested_at`; `orders_local` dedups by `order_id` with version `updated_at = ts`; `order_paid_local` dedups by `event_id` with version `ingested_at`; queries use `FINAL` | Silver `MERGE` by `event_id` (`source.ts >= target.ts` only); gold `dropDuplicates(["event_id"])` before aggregation |
| Out-of-order (`order_paid` before `order_created`, or state regression) | Ordering not enabled on the subscription, bucketing/sharding, retry delay | `orders_local` versions by event time `ts`: `ReplacingMergeTree` merge and `FINAL` always keep the row with the largest `ts`, so `created`(v1, ts0) never overrides `paid`(v2, ts0+δ); **provided event time is monotonic per order** (guaranteed by producer offsets ≥ 0 and increasing `version`) | `bronze_to_iceberg.py` `MERGE` condition `source.ts >= target.ts` prevents old data overwriting new; `dedupe_batch` keeps the latest `ts` |
| Late data (event time behind, or delayed data after a window) | Upstream backfill, replay after recovery, clock skew | Windows only affect bronze file placement and write timing, not row content; `orders`/`order_paid` final state is determined by timestamps and versions, so late events are absorbed correctly (only dashboard visibility is delayed) | Daily batch `lookback-hours=24`: scans bronze files **modified** in the last 24 hours, covering late data and replays; older data needs a larger parameter or a rerun |
| Invalid messages (bad JSON / missing required field / too long) | Upstream bug, bad canary | Never reach ClickHouse | `ParseFn` side output to `gs://<bucket>/deadletter/events/`; Dataflow acks the message; main path unaffected (§3.4) |
| "Valid JSON" with missing business fields | Upstream ignoring the payload contract | MV `JSONExtract*` returns defaults (empty string / 0), possibly writing `order_id = ''` or `amount_cents = 0` rows | Gold filters `F.filter(F.col("p.order_id").isNotNull())`; consider order-specific validation in `ParseFn` (extension, §9.6) |

```mermaid
sequenceDiagram
    autonumber
    participant OMS as Order/payment services
    participant PS as Pub/Sub subscription
    participant DF as Dataflow ParseFn
    participant CH as ClickHouse events_local
    participant MV as Materialized views
    participant ORD as orders_local
    participant PAID as order_paid_local

    Note over OMS,PAID: Scenario: order_paid arrives first, order_created later (out of order)
    OMS->>PS: publish order_paid (ts=T+300ms, version=2)
    PS->>DF: deliver
    DF->>CH: insert row (event_id=...:order_paid:2, ts=T+300ms)
    CH->>MV: trigger mv_events_to_orders / mv_events_to_order_paid
    MV->>ORD: insert status=paid, version=2, updated_at=T+300ms
    MV->>PAID: insert event_id=...:order_paid:2, paid_at=T+300ms
    OMS->>PS: publish order_created (ts=T, version=1) (late)
    PS->>DF: deliver
    DF->>CH: insert row (event_id=...:order_created:1, ts=T)
    CH->>MV: trigger
    MV->>ORD: insert status=created, version=1, updated_at=T
    Note over ORD: orders FINAL merges by order_id,<br/>version updated_at keeps the max, so paid survives
    OPT order_created is redelivered once
        OMS->>PS: replay same event_id
        PS->>DF: deliver
        DF->>CH: insert duplicate row
        Note over CH: events_local dedups by event_id,<br/>orders_local dedups same version (eventually consistent)
    END
```

### 3.4 Two Kinds of Dead Letters

| Kind | Trigger | Landing place | Who acked | Where to debug | Alert |
| --- | --- | --- | --- | --- | --- |
| Application dead letter (GCS) | `ParseFn` raises `ParseError` (bad UTF-8 / non-JSON / non-object / missing `event_id`, `event_type`, `ts` / oversized field / unparseable `ts`) | `gs://<bucket>/deadletter/events/dead-letter-*.jsonl` (one line per message: `{"error": "...", "raw": "truncated to 2000 chars"}`) | Dataflow already acked (no retry) | `gcloud storage ls/cat` | Not covered yet (extension: alert on object count or ERROR log metric) |
| Transport dead letter (Pub/Sub DLQ) | Message **not acked** and delivery attempts reach `max_delivery_attempts = 5` (e.g., `ClickHouseWriter` keeps throwing, worker errors, non-`ParseError` exceptions, processing exceeds the 60 s ack deadline) | topic `lakehouse-<env>-events-dlq` → subscription `lakehouse-<env>-events-dlq-sub` (7-day retention) | Moved by Pub/Sub; the main subscription stops delivering it | `gcloud pubsub subscriptions pull ... --limit=20`; sample GCS dead-letter files | `infra/monitoring.tf`: DLQ subscription `num_undelivered_messages > 0` alerts immediately |

```mermaid
flowchart LR
    A["Pub/Sub message"] --> B{"ParseFn"}
    B -->|"ParseError"| C["GCS deadletter<br/>dead-letter-*.jsonl"]
    B -->|"success"| D["bronze + ClickHouse branches"]
    D -->|"write ok / ack"| E["done"]
    D -->|"ClickHouseWriter error<br/>or ack deadline exceeded"| F["no ack, retry backoff<br/>1s to 60s"]
    F -->|"attempts < 5"| A
    F -->|"attempts = 5"| G["Pub/Sub DLQ topic"]
    G --> H["DLQ subscription<br/>7-day retention + alert"]
    H -->|"manual review then replay"| A
```

### 3.5 At-Least-Once Responsibility Matrix

| Layer | Delivery/write semantics | Idempotency mechanism | Dedup key / version | Query-side compensation |
| --- | --- | --- | --- | --- |
| Producer → Pub/Sub | Publish retries may duplicate | None (duplicates allowed) | unique `event_id` | — |
| Pub/Sub → Dataflow | at-least-once (redelivery before ack) | None | — | — |
| Dataflow → GCS bronze | Window-scoped files; retries may leave overlapping files | None (duplicate files allowed) | in-batch dedup by `event_id` during batch | No (silver MERGE dedups) |
| Dataflow → ClickHouse `events` | Batch insert retries may duplicate rows | `ReplicatedReplacingMergeTree` (ORDER BY includes `event_id`, version `ingested_at`) | `(event_type, ts, event_id)` | Yes: exact queries use `FINAL` |
| MV → `orders_local` | One insert per order event | `ReplacingMergeTree` (ORDER BY `order_id`, version `updated_at = ts`) | `order_id`, version = max `ts` | Yes: `FINAL` |
| MV → `order_paid_local` | One insert per `order_paid` event | `ReplacingMergeTree` (ORDER BY `event_id`, version `ingested_at`) | `event_id` | Yes: `FINAL` |
| bronze → Iceberg silver | At least once (MERGE reruns) | `MERGE INTO ... ON target.event_id = source.event_id` + `source.ts >= target.ts` | `event_id` | No |
| silver → gold | Re-run per day | `MERGE INTO ... ON metric_date, country, channel` + `UPDATE SET *` | `(metric_date, country, channel)` | No |

---

## 4. ClickHouse Real-Time Serving Layer

### 4.1 DDL Walkthrough (`examples/orders-realtime/sql/001_orders_schema.sql`)

How it is applied (`make e2e-schema`, see [Makefile](../../../Makefile)):

```make
e2e-schema: kubeconfig ## Create order serving tables and materialized views (orders / order_paid)
	@PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_SECRET) --project $(PROJECT_ID))"; \
	kubectl -n $(NAMESPACE) exec -i $(RELEASE)-server-0 -- clickhouse-client \
		--user lakehouse --password "$$PW" --multiquery < examples/orders-realtime/sql/001_orders_schema.sql
```

Every object is created with `ON CLUSTER lakehouse`, distributed via ClickHouse distributed DDL (`/clickhouse/task_queue/ddl`) to every shard/replica; `Replicated*` engines use the `{shard}` / `{replica}` macros to keep per-replica Keeper paths distinct.

#### 4.1.1 Order Latest-State Table `orders_local` / `orders`

```sql
CREATE TABLE IF NOT EXISTS lakehouse.orders_local ON CLUSTER lakehouse
(
    order_id      String,
    user_id       String,
    status        LowCardinality(String),
    amount_cents  UInt64,
    currency      LowCardinality(String),
    country       LowCardinality(String),
    channel       LowCardinality(String),
    version       UInt32,
    created_at    DateTime64(3, 'UTC'),
    updated_at    DateTime64(3, 'UTC'),
    ingested_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/lakehouse/orders_local',
    '{replica}',
    updated_at
)
PARTITION BY toYYYYMM(created_at)
ORDER BY (order_id)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS lakehouse.orders ON CLUSTER lakehouse
AS lakehouse.orders_local
ENGINE = Distributed(lakehouse, lakehouse, orders_local, rand());
```

| Design point | Choice | Why |
| --- | --- | --- |
| Engine | `ReplicatedReplacingMergeTree` | Multiple versions of one `order_id` collapse during background merges to the row with the largest version column — upsert plus dedup for free; Keeper coordinates replication |
| Version column | `updated_at` (the source event's `ts`) | Using **event time** instead of processing time means out-of-order `paid` (later `ts`) always wins; a late `created` can never regress the state |
| Partition key | `PARTITION BY toYYYYMM(created_at)` | All lifecycle events of an order land in the same monthly partition because `created_at_ms` is constant per order; merges never cross partitions; monthly partitions help TTL, partition pruning, and monthly archival; avoids the cross-month duplicate problem of partitioning by `updated_at` |
| Sort key | `ORDER BY (order_id)` | The dedup key is `order_id`: `ReplacingMergeTree` only deduplicates within a partition by sort key, so the sort key must be the "one row per order" grain; `order_id` is the primary key and makes per-order lookups fastest. `created_at` is not in the sort key because partitioning already isolates the creation month |
| Column types | `LowCardinality(String)` for dimensions; `UInt64` cents; `DateTime64(3, 'UTC')` | Dictionary encoding saves space for low-cardinality columns; integer cents avoid floating-point error; millisecond precision with explicit UTC avoids timezone ambiguity |
| `version` column | Keeps `payload.version` (UInt32) | Useful for debugging which event won and for reconciliation; it is **not** the `ReplacingMergeTree` version column (event time is monotonic for every path) |
| `ingested_at` | `DEFAULT now64(3)` | Write time for diagnosing ingest delay (does not participate in dedup) |
| Entry point | `Distributed(lakehouse, lakehouse, orders_local, rand())` | Unified query entry (merges across shards); `rand()` is only a default sharding policy for direct writes to the Distributed table — MVs actually write local tables (§4.4) |

#### 4.1.2 Payment Fact Table `order_paid_local` / `order_paid`

```sql
CREATE TABLE IF NOT EXISTS lakehouse.order_paid_local ON CLUSTER lakehouse
(
    event_id     String,
    order_id     String,
    user_id      String,
    amount_cents UInt64,
    currency     LowCardinality(String),
    country      LowCardinality(String),
    channel      LowCardinality(String),
    paid_at      DateTime64(3, 'UTC'),
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/lakehouse/order_paid_local',
    '{replica}',
    ingested_at
)
PARTITION BY toYYYYMM(paid_at)
ORDER BY (event_id)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS lakehouse.order_paid ON CLUSTER lakehouse
AS lakehouse.order_paid_local
ENGINE = Distributed(lakehouse, lakehouse, order_paid_local, rand());
```

Why a separate payment fact table:

| Design point | Choice | Why |
| --- | --- | --- |
| Why a separate table | Fact table appends only `order_paid` events | Payment is a financial fact: GMV needs time-window aggregation by `paid_at`, grouping by country/channel, and reconciliation with gold; keeping it in the state table would lose the payment timestamp as the state evolves (each order is paid once, later states overwrite it) |
| Dedup key | `ORDER BY (event_id)`, version `ingested_at` | One payment event is one `event_id`; a replayed `event_id` carries identical content, so keeping the last write is sufficient. It complements the state table's `order_id` dedup (state by order, fact by event) |
| Partition key | `toYYYYMM(paid_at)` | GMV queries naturally filter by `paid_at` windows; monthly partitions prune; a payment fact never changes after it is written |
| `ingested_at` as version | Instead of `paid_at` | Duplicate rows of the same `event_id` share `paid_at`; using write time makes "last write wins", matching the dedup goal (same `paid_at` anyway) |

#### 4.1.3 Materialized Views `mv_events_to_orders` / `mv_events_to_order_paid`

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS lakehouse.mv_events_to_orders ON CLUSTER lakehouse
TO lakehouse.orders_local
AS
SELECT
    JSONExtractString(payload, 'order_id') AS order_id,
    JSONExtractString(payload, 'user_id') AS user_id,
    JSONExtractString(payload, 'status') AS status,
    JSONExtractUInt(payload, 'amount_cents') AS amount_cents,
    JSONExtractString(payload, 'currency') AS currency,
    JSONExtractString(payload, 'country') AS country,
    JSONExtractString(payload, 'channel') AS channel,
    toUInt32(JSONExtractUInt(payload, 'version')) AS version,
    fromUnixTimestamp64Milli(JSONExtractInt(payload, 'created_at_ms'), 'UTC') AS created_at,
    ts AS updated_at
FROM lakehouse.events_local
WHERE event_type IN (
    'order_created', 'order_paid', 'shipment_delivered', 'order_cancelled', 'order_refunded'
);

CREATE MATERIALIZED VIEW IF NOT EXISTS lakehouse.mv_events_to_order_paid ON CLUSTER lakehouse
TO lakehouse.order_paid_local
AS
SELECT
    event_id, JSONExtractString(payload, 'order_id') AS order_id,
    JSONExtractString(payload, 'user_id') AS user_id,
    JSONExtractUInt(payload, 'amount_cents') AS amount_cents,
    JSONExtractString(payload, 'currency') AS currency,
    JSONExtractString(payload, 'country') AS country,
    JSONExtractString(payload, 'channel') AS channel,
    ts AS paid_at
FROM lakehouse.events_local
WHERE event_type = 'order_paid';
```

Materialized-view mechanics:

1. **`TO local_table` (explicit target)**: both MVs target `lakehouse.orders_local` and `lakehouse.order_paid_local`. A ClickHouse MV is just an INSERT trigger: when a new block lands in the source (`events_local`), the MV runs the `SELECT` over matching rows and inserts the result into the target local table. **It stores no data of its own**, so the target engine, sort key, and partition key decide dedup and layout.
2. **Read `events_local`, not `events`**: the MV attaches to each shard's local table. When Dataflow writes through the Distributed `lakehouse.events`, Distributed forwards the block to one shard's `events_local`; the insert triggers the MV there, and the target is also local — **source and target writes happen within the same shard, with no cross-shard write amplification**. If an MV reads a Distributed table, every insert fans out to all shards and triggers on each — duplicate and expensive (a classic ClickHouse anti-pattern).
3. **`JSONExtract*` family**: `payload` is a compact JSON `String` per the contract, so materialization parses the string directly — `JSONExtractString / JSONExtractUInt / JSONExtractInt` read by path; missing paths return defaults (empty string or 0) rather than raising. That is forgiving but can emit empty-value dirty rows (§3.3 and §4.7).
4. **`fromUnixTimestamp64Milli(..., 'UTC')`**: `created_at_ms` is an epoch-millis integer and must become `DateTime64(3, 'UTC')` to match the `created_at` column and keep UTC semantics.
5. **`ts AS updated_at`**: `events_local.ts` is already `DateTime64(3, 'UTC')` (`transforms.py` normalizes `ts` to a UTC datetime), used directly as the state version.
6. **Order-event filtering only**: the MVs filter with `WHERE event_type IN (...)` and `WHERE event_type = 'order_paid'`, so generic events (`page_view`, `smoke`, etc.) never pollute order tables. `event_type` is the first sort-key column, making the filter cheap and partition-aware.
7. **Replication and duplicate safety net**: `events_local` is itself replicated; the MV triggers on the replica receiving the insert, and the target replicated table is then copied to the peer replica by Keeper. In extreme cases (peer catch-up/restore replaying an MV), duplicates are absorbed by the target's `ReplacingMergeTree`; do not rely on that — duplicates still inflate parts and writes, and exactness still depends on `FINAL`.

```mermaid
erDiagram
    EVENTS_LOCAL ||--o{ ORDERS_LOCAL : "mv_events_to_orders (same shard)"
    EVENTS_LOCAL ||--o{ ORDER_PAID_LOCAL : "mv_events_to_order_paid (order_paid only)"
    EVENTS_LOCAL {
        String event_id PK "sort key 3rd, <=256 chars"
        String event_type "sort key 1st, LowCardinality"
        DateTime64 ts "sort key 2nd, UTC, event time"
        String source "fixed to orders-producer"
        String payload "compact JSON string"
        DateTime64 ingested_at "version column, DEFAULT now64(3)"
    }
    ORDERS_LOCAL {
        String order_id PK "sort key, one row per order"
        String user_id "pseudonymous buyer id"
        String status "created/paid/delivered/refunded/cancelled"
        UInt64 amount_cents "order amount in cents"
        String currency "USD"
        String country "US/DE/GB/JP/SG"
        String channel "web/app/marketplace"
        UInt32 version "event version 1..4"
        DateTime64 created_at "partition key toYYYYMM(created_at)"
        DateTime64 updated_at "version column = event ts"
    }
    ORDER_PAID_LOCAL {
        String event_id PK "sort key, payment event id"
        String order_id "order id"
        String user_id "buyer id"
        UInt64 amount_cents "paid amount in cents"
        String currency "USD"
        String country "country"
        String channel "channel"
        DateTime64 paid_at "partition key toYYYYMM(paid_at) = event ts"
        DateTime64 ingested_at "version column"
    }
```

### 4.2 Semantics and Cost of `FINAL`

`ReplacingMergeTree` deduplicates **during asynchronous background merges**. Before a merge completes, multiple versions of one `order_id` and duplicate rows of one `event_id` coexist. `FINAL` forces query-time merging that keeps the row with the largest version per sort key within each partition and shard.

```mermaid
flowchart LR
    subgraph BEFORE["Before merge (same partition, same shard)"]
        A1["order_id=ord-1<br/>status=created, updated_at=T, v=1"]
        A2["order_id=ord-1<br/>status=paid, updated_at=T+300ms, v=2"]
        A3["order_id=ord-1<br/>status=paid, updated_at=T+300ms, v=2 (duplicate)"]
        B1["order_id=ord-2<br/>status=delivered, updated_at=T+800ms, v=3"]
    end
    subgraph AFTER["ReplacingMergeTree merge / FINAL"]
        C1["order_id=ord-1<br/>status=paid, updated_at=T+300ms, v=2"]
        C2["order_id=ord-2<br/>status=delivered, updated_at=T+800ms, v=3"]
    end
    BEFORE -->|"group by order_id, keep max version updated_at"| AFTER
```

| Aspect | Explanation |
| --- | --- |
| Semantics | For each sort key (`orders_local`: `order_id`; `order_paid_local`: `event_id`; `events_local`: `(event_type, ts, event_id)`) keep the row with the largest version column; identical versions collapse to one row |
| Cost | Queries must read "shadowed" old rows inside the scanned partitions/granules; memory and CPU scale with the number of historical versions. Newer versions optimize `FINAL` (primary-key lookup instead of full sort), but large scans remain noticeably slower than plain scans |
| Scope | **Only within a single shard's local table**. `FINAL` on a Distributed table pushes down to each shard's local tables but **never deduplicates across shards** (§4.6) |
| Usage rule | Exact definitions (amounts, order counts, terminal counts, reconciliation, verification) must use `FINAL`; trend/exploration queries may skip it; never run `OPTIMIZE ... FINAL` in production instead of query-time `FINAL` |
| Alternatives | Rewrite without `FINAL` using `GROUP BY` on the business key plus `argMax(col, version_col)`, or `uniqExact(order_id)` with `sum(amount_cents)` — every column must be aggregated explicitly, hurting readability; suitable only for very large exact reports |
| Partition pruning | `WHERE created_at >= ...`, `WHERE paid_at >= ...`, `WHERE ts >= ...` skip partitions; always include a time condition (avoid full scans and out-of-TTL partitions) |

### 4.3 Distributed Tables and the Cross-Shard Boundary (Expert Note)

`Distributed(lakehouse, lakehouse, orders_local, rand())` queries fan out to all shards and merge results. That creates a boundary you must know:

- Source events are sharded by `lakehouse.events`'s `rand()` across all shards (Dataflow's `crc32(event_id) % 64` bucketing only pins an `event_id` to a bucket, not an order's events to a shard).
- MVs guarantee **same-shard on the write path** (an event and the rows it derives land in the same shard); but with **more than one shard**, `created` and `paid` events of the same `order_id` can land in different shards, each producing a row in its own shard's `orders_local`. Since `FINAL` merges only within a shard, `orders FINAL` may show two rows for the same `order_id`.
- Consequences: `count()` and `countIf(status=...)` on `orders` can overcount; `uniqExact(order_id)` is unaffected (one order counted once); `order_paid` is unaffected because it dedups by `event_id` (one payment event is written in exactly one place).
- Mitigations (in increasing cost):
  1. Query with `uniqExact(order_id)` or aggregate per `order_id` then `argMax(status, updated_at)` across shards;
  2. Co-locate order events: change the `events` Distributed sharding key to a hash of `order_id` (e.g., `xxHash64(JSONExtractString(payload, 'order_id'))`) and the Dataflow bucket key accordingly; requires DDL and `ingest.py` changes;
  3. The dev single-shard setup (`shards: 1`) has no such issue; evaluate or fix before running 2 shards in production.
- `verify_e2e.sh` uses `uniqExact(order_id)` for total orders, but the `--wait` terminal count uses `countIf(status IN ('delivered','refunded','cancelled')) FROM lakehouse.orders FINAL` — which can overestimate in a 2-shard split scenario. For multi-shard production, change the terminal count to `uniqExactIf(order_id, status IN (...))` or the variant in item 1 above (extension, §9.6).

### 4.4 Write Path: From Event to Three Tables

```mermaid
sequenceDiagram
    autonumber
    participant DF as Dataflow ClickHouseWriter
    participant EV as lakehouse.events (Distributed)
    participant S0 as shard 0 events_local
    participant MV as mv_events_to_orders (shard 0)
    participant ORD0 as shard 0 orders_local
    participant PAID0 as shard 0 order_paid_local
    participant K as Keeper
    participant ORD1 as shard 0 orders_local (replica 1)

    DF->>EV: INSERT 5 columns (event_id, event_type, ts, source, payload)<br/>settings insert_distributed_sync=1
    EV->>S0: rand() picks shard 0, writes to one replica
    Note over EV,DF: synchronously waits for all shards before returning
    S0->>K: record part in replication log
    S0->>MV: new block triggers INSERT trigger
    MV->>ORD0: SELECT JSONExtract... WHERE event_type IN (...)<br/>TO orders_local
    MV->>PAID0: SELECT ... WHERE event_type = 'order_paid'<br/>TO order_paid_local
    ORD0->>K: replicate part
    PAID0->>K: replicate part
    K->>ORD1: peer replica fetches part (MV does not trigger again)
    S0-->>DF: insert acknowledged (immediately queryable)
```

Why `insert_distributed_sync=1`: the `ClickHouseWriter` comment says "wait until data is written to all shards before acknowledging, guaranteeing immediate visibility after a batch returns". Without it, a Distributed insert may return first and forward asynchronously, so a freshly written event may not be visible. The cost is higher per-batch latency; for extreme volume it can be relaxed to async (tunable in `ingest.py`, §5.4).

### 4.5 Dashboard and Data-Quality Queries (`examples/orders-realtime/sql/002_dashboard_queries.sql`)

All queries run with the read-only `reader` account. Expected results use the default `make e2e-produce` run (1,000 orders, `E2E_RATE=500`) and are illustrative.

| # | Query | Definition | Expected result (just after producing 1,000 orders, illustrative) | Notes |
| --- | --- | --- | --- | --- |
| 1 | 5-minute real-time GMV by country | `lakehouse.order_paid FINAL`, `paid_at >= now64(3) - INTERVAL 5 MINUTE`, `uniqExact(order_id)`, `sum(amount_cents)/100.0` | 3–5 rows (whichever of US/DE/GB/JP/SG appeared); total `gmv_usd` on the order of $100k (980 × ~$136) | **Gross paid** GMV, refunds not subtracted; `paid_at` is event time, so data must arrive on time |
| 2 | 1-hour order funnel | `lakehouse.orders FINAL`, `WHERE updated_at >= now64(3) - INTERVAL 1 HOUR`, `countIf(status=...)` | `created_orders` slightly above `paid_orders` (1000 vs ~980); `delivered_orders` near `paid_orders`; `refunded_orders` ≈ 5%; `cancelled_orders` ≈ 2% | Counts orders that had **any new event** in the last hour; a live-traffic funnel, not the all-time funnel |
| 3 | Status distribution and amounts (created in last 24 h) | `lakehouse.orders FINAL`, `WHERE created_at >= now64(3) - INTERVAL 24 HOUR`, group by `status`, `count()`, `sum/avg(amount_cents)/100.0` | Up to 5 status rows; `orders` sums to all orders created in 24 h; `avg_order_value_usd` in the $90–$140 range | `count()` relies on FINAL dedup; exact on one shard, see §4.3 for multi-shard |
| 4 | Ingest throughput and freshness (per minute, last 15 min) | `lakehouse.events FINAL`, `WHERE ts >= now64(3) - INTERVAL 15 MINUTE`, `toStartOfMinute(ts)`, `count()` and `uniqExact(event_id)` | One row per minute; 1,000 orders published in ~2 s concentrate into 1–2 minutes | `events FINAL` is the heaviest query — short windows only; comparing `count()` to `uniqExact(event_id)` reveals duplicate rate |
| 5 | Top 5 country/channel revenue (last 24 h paid) | `lakehouse.order_paid FINAL`, 24 h by `paid_at`, group by `country, channel` | Up to 5 rows; US/web, US/app lead (US 40%, web 55%) | Channel attribution Top-N; avoid joining dimension tables in ClickHouse |
| 6 | Quality invariant: paid/delivered/refunded orders have amount > 0 | `countIf(amount_cents = 0) FROM lakehouse.orders FINAL WHERE status IN ('paid','delivered','refunded')` | `0` | Same definition as `verify_e2e.sh` step 4; any `> 0` means a broken upstream contract |
| 7 | End-to-end freshness in seconds | `dateDiff('second', max(ts), now64(3)) FROM lakehouse.events` (no FINAL) | Right after producing: 0–10 s; grows while idle | Only `max(ts)` matters, FINAL is irrelevant; if traffic stopped, the value keeps rising — not a failure — compare against the last production time |

Additional queries (extensions, not shipped in the repository):

```sql
-- A) Duplicate-rate inspection (last 15 minutes)
SELECT sum(rows_total) AS total_rows, uniqExact(event_id) AS distinct_events,
       round(1 - uniqExact(event_id) / sum(rows_total), 6) AS dup_ratio
FROM lakehouse.events FINAL
WHERE ts >= now64(3) - INTERVAL 15 MINUTE;

-- B) Status/version self-consistency: legal combinations only
SELECT status, version, count() AS orders
FROM lakehouse.orders FINAL
GROUP BY status, version
ORDER BY version, status;
-- legal pairs: created/1, paid/2, cancelled/2, delivered/3, refunded/4

-- C) Cross-table check: terminal orders vs payment-event coverage (last hour)
SELECT
  (SELECT uniqExact(order_id) FROM lakehouse.orders FINAL
    WHERE status IN ('delivered', 'refunded')
      AND updated_at >= now64(3) - INTERVAL 1 HOUR) AS delivered_or_refunded_orders,
  (SELECT uniqExact(order_id) FROM lakehouse.order_paid FINAL
    WHERE paid_at >= now64(3) - INTERVAL 1 HOUR) AS paid_orders;
```

> A/B/C are **illustrative extension SQL** showing how to design consistency checks; the built-in verification remains `002_dashboard_queries.sql` and `verify_e2e.sh`, and the rest are pre-launch governance additions (§9.6).

### 4.6 Known Design Trade-offs and the TTL Gap

| Observation | Cause | Impact | Recommendation |
| --- | --- | --- | --- |
| `orders` / `order_paid` have no TTL | Only `events_local` defines `TTL toDateTime(ts) + INTERVAL 90 DAY DELETE`; derived tables define none | After 90 days `events` is purged while `orders`/`order_paid` keep growing forever; derived tables are rebuildable from bronze and need not be permanent | Add `TTL toDateTime(updated_at/paid_at) + INTERVAL 180 DAY DELETE` (or monthly `DROP PARTITION`) as an extension (§13) |
| Cross-shard state split (§4.3) | `events` shards by `rand()`; `FINAL` is per shard | State counts overestimate with multiple shards | Use `uniqExact` / cross-shard `argMax`, or align the sharding key with `order_id` |
| Dirty payload rows with empty values | MV `JSONExtract*` defaults | Rows with `order_id=''` or amount 0 can enter the state table; `status='paid'` would trip the zero-amount invariant | Add order-field validation in `ParseFn` (non-empty `order_id`, `amount_cents > 0`, `version >= 1`) or `WHERE JSONHas(payload, 'order_id')` in the MV |
| `events FINAL` query cost | Three-column sort key plus payload string scan | Slow on long ranges | Dashboards use short windows; long-range analysis goes to Iceberg silver/gold |
| MVs triggered on a replicated source | Source is `ReplicatedReplacingMergeTree` | In theory peer-replica retriggering/duplication is possible (current versions trigger on the receiving replica and replicate the target part; confirm behavior on version upgrades) | Rely on `orders FINAL` for exactness and monitor parts vs unique orders ratio in `orders_local` |

### 4.7 Anti-Pattern Checklist (How This Example Avoids Them)

| Anti-pattern | Why it is wrong | What this example does |
| --- | --- | --- |
| MV reading the Distributed `lakehouse.events` | Fans out to all shards on every insert; duplicate writes and extra latency | MV attaches to `events_local` and writes local tables |
| Plain `MergeTree` for order state | at-least-once replays leave multiple rows with no "latest" | `ReplicatedReplacingMergeTree` with `updated_at` version |
| Processing time as state version | Late old events overwrite new state | Event time `ts` as version (producer guarantees monotonic per order) |
| Partitioning state by `updated_at` | Cross-month updates land in different partitions; dedup breaks | Partition by `created_at` (constant per order); `updated_at` is only the version |
| Skipping `FINAL` for GMV / order counts | Duplicates and stale states before merges finish | Exact queries always use `FINAL`; trend queries may relax it and label the definition |
| High-frequency single-row INSERTs | Many tiny parts; merges cannot keep up | Dataflow 4 s windows + `GroupIntoBatches` (max 5000 rows / 2 s buffer) + 64 parallel buckets |
| Cross-shard dimension JOINs | Distributed JOINs are expensive and network-heavy | State and fact tables carry redundant `country/channel` columns; no JOIN needed for aggregation |
| Querying right after async Distributed writes | Data not yet on all shards; dashboards briefly missing rows | `insert_distributed_sync=1` (at the cost of write latency) |
| Treating ClickHouse as the only source of truth | 90-day TTL plus node failures | bronze + Iceberg are the truth; ClickHouse is rebuildable |
| Using `COUNT()` for deduplicated order counts | Duplicates before merge | `uniqExact(order_id)` / `FINAL` |

---

## 5. The Streaming Path

### 5.1 Production Producer Walkthrough (`examples/orders-realtime/producer/order_event_producer.py`)

The script stands in for real order/payment/fulfillment services and implements production publishing semantics. Lifecycle generation is decoupled from the Pub/Sub client via a lazy import so that `tests/test_order_producer.py` can run without `google-cloud-pubsub`.

#### 5.1.1 Reproducible, Verifiable Order Lifecycle Generation

```python
COUNTRIES = [("US", 0.40), ("DE", 0.20), ("GB", 0.15), ("JP", 0.15), ("SG", 0.10)]
CHANNELS = [("web", 0.55), ("app", 0.35), ("marketplace", 0.10)]
ORDER_EVENT_TYPES = (
    "order_created", "order_paid", "shipment_delivered",
    "order_cancelled", "order_refunded",
)

def plan_order(rng, seq, run_id, refund_rate, cancel_rate) -> OrderPlan:
    created_ms = int(time.time() * 1000)
    order_id = f"ord-{run_id}-{seq:08d}"
    user_id = f"usr-{rng.randrange(1, 200_000):06d}"
    amount_cents = int(rng.lognormvariate(9.2, 0.8))
    amount_cents = max(500, min(amount_cents, 2_000_000))
    base = {
        "order_id": order_id, "user_id": user_id,
        "amount_cents": amount_cents, "currency": "USD",
        "country": weighted_choice(rng, COUNTRIES),
        "channel": weighted_choice(rng, CHANNELS),
        "created_at_ms": created_ms,
    }
    ...
    add_event("order_created", "created", 0, 1)
    if rng.random() < cancel_rate:
        add_event("order_cancelled", "cancelled", rng.randrange(200, 1200), 2)
        return OrderPlan(order_id=order_id, events=events)
    add_event("order_paid", "paid", rng.randrange(100, 800), 2)
    delivered_offset = rng.randrange(600, 2000)
    add_event("shipment_delivered", "delivered", delivered_offset, 3)
    if rng.random() < refund_rate:
        add_event("order_refunded", "refunded", delivered_offset + rng.randrange(200, 1000), 4)
    return OrderPlan(order_id=order_id, events=events)
```

- **Determinism**: with `--seed` fixing `random.Random`, amounts, countries, channels, and offsets are fully reproducible. `run_id` defaults to the UTC timestamp `YYYYMMDDHHMMSS` and can be set explicitly; re-running with the same `run_id` regenerates the same `order_id`/`event_id`s, which is exactly what you want for verifying idempotent dedup.
- **Amount distribution**: lognormal models realistic order values (median e^9.2 ≈ $98.9, mean e^(9.2+0.8²/2) ≈ $136.2), clamped to $5–$20,000.
- **Constant `created_at_ms`, monotonic offsets**: `ts = created_ms + offset_ms`, with offsets in the `[0, 2000]` ms range; `event_id = f"{order_id}:{event_type}:{version}"`.
- **`OrderPlan` is a frozen dataclass**: immutable once generated, safe for concurrent publishing and assertions.

#### 5.1.2 Batching, Ordering Key, and Flow-Control Backpressure

```python
from google.cloud import pubsub_v1   # lazy import: unit tests run without pubsub installed

publisher = pubsub_v1.PublisherClient(
    batch_settings=pubsub_v1.types.BatchSettings(
        max_messages=100,
        max_bytes=1_000_000,
        max_latency=0.05,
    ),
    publisher_options=pubsub_v1.types.PublisherOptions(
        enable_message_ordering=True,
        flow_control=pubsub_v1.types.PublishFlowControl(
            message_limit=args.max_outstanding,        # default 1000 in flight
            byte_limit=10 * 1024 * 1024,               # 10 MB in flight
            limit_exceeded_behavior=pubsub_v1.types.LimitExceededBehavior.BLOCK,
        ),
    ),
)

future = publisher.publish(
    topic_path, data,
    ordering_key=plan.order_id,          # per-order publish order
    event_type=event["event_type"],      # also stored as a message attribute
)
future.add_done_callback(lambda f, et=event["event_type"]: on_publish(f, et))
```

| Setting | Value | Purpose |
| --- | --- | --- |
| `BatchSettings.max_messages` | 100 | Up to 100 messages per batch; fewer small RPCs |
| `BatchSettings.max_bytes` | 1 MB | Batch byte limit (slightly below 1 MB for safety) |
| `BatchSettings.max_latency` | 0.05 s | At low volume, wait at most 50 ms before sending — bounds latency |
| `enable_message_ordering` | `True` | Client-side ordering: messages with the same `ordering_key` are delivered in publish order (the repository subscription `lakehouse-<env>-events-stream` sets `enable_message_ordering = true`) |
| `PublishFlowControl.message_limit` | `--max-outstanding`, default 1000 | Blocks `publish()` (`BLOCK`) at the in-flight message cap — backpressure that bounds memory |
| `PublishFlowControl.byte_limit` | 10 MB | In-flight byte cap for large payloads |
| `limit_exceeded_behavior` | `BLOCK` | Wait rather than raising `FlowControlLimitError`; smoother production publishing at the cost of pace |
| `ordering_key` | `plan.order_id` | All lifecycle events of an order share a key; different orders do not block each other |
| Message attribute `event_type` | event type string | Does not affect the main path; useful for debugging, filtering, and metrics |

#### 5.1.3 Callback Stats and Graceful Shutdown

```python
stats = {"success": 0, "failed": 0, "by_type": {t: 0 for t in ORDER_EVENT_TYPES}}

def on_publish(future, event_type: str) -> None:
    try:
        future.result()
    except Exception as exc:
        with lock:
            stats["failed"] += 1
        LOGGER.error("publish failed event_type=%s error=%s", event_type, exc)
        return
    with lock:
        stats["success"] += 1
        stats["by_type"][event_type] += 1

signal.signal(signal.SIGTERM, request_stop)
signal.signal(signal.SIGINT, request_stop)

try:
    while not stop_event.is_set() and (args.orders == 0 or published_orders < args.orders):
        ...
        while len(pending) > args.max_outstanding:
            oldest = pending.popleft()
            try:
                oldest.result(timeout=120)
            except Exception:
                pass   # failures are counted by callbacks
finally:
    LOGGER.info("waiting for in-flight publishes, run_id=%s", run_id)
    for future in list(pending):
        try:
            future.result(timeout=120)
        except Exception:
            pass
    publisher.stop()
```

- **Callbacks**: every publish future registers `on_publish`, counting success/failure and logging structured JSON lines (Cloud Logging friendly). Failures never propagate into the loop; they are counted and the process exits with code `1`.
- **Backpressure**: the main loop maintains `pending`, pops the oldest future and waits on `result(timeout=120)` once it exceeds `--max-outstanding`. Combined with `BLOCK` flow control, memory is bounded and rate adapts.
- **Graceful shutdown**: on `SIGTERM`/`SIGINT` only `stop_event` is set (no new orders); `finally` waits for all in-flight futures and calls `publisher.stop()` to flush. With `terminationGracePeriodSeconds: 60` in [k8s/producer-deployment.yaml](../../../examples/orders-realtime/k8s/producer-deployment.yaml), evictions and rollouts have **zero lost and zero failed publishes**.
- **Rate limiting**: orders per second (`--rate` default 500), paced with `next_order_at` and an interruptible `stop_event.wait(min(..., 0.5))`; `--orders 0` runs continuously until signaled (the GKE form).
- **Output**: a JSON summary line on stdout:

```json
{"run_id": "20261220010101", "orders": 1000, "events_ok": 3030, "events_failed": 0,
 "events_by_type": {"order_created": 1000, "order_paid": 980, "shipment_delivered": 980,
 "order_cancelled": 20, "order_refunded": 50},
 "duration_seconds": 2.104, "orders_per_second": 475.3}
```

(`events_ok` varies around 3030 with the random cancel/refund draws; exit code is 1 when any publish failed.)

#### 5.1.4 Command-Line Options

| Option | Default | Meaning |
| --- | --- | --- |
| `--project` | required | GCP project ID |
| `--topic` | required | Topic ID (not a full path), e.g. `lakehouse-dev-events-raw` |
| `--orders` | `1000` | Number of orders; `0` runs until signaled (GKE form) |
| `--rate` | `500.0` | Orders per second (orders, not events) |
| `--run-id` | empty → UTC `%Y%m%d%H%M%S` | Order ID prefix; same `run_id` reproduces the same `order_id`s |
| `--refund-rate` | `0.05` | Refund probability after delivery |
| `--cancel-rate` | `0.02` | Cancel probability after creation |
| `--seed` | `None` | Random seed (reproducible) |
| `--max-outstanding` | `1000` | In-flight cap (flow-control `message_limit` and the backpressure queue threshold) |
| `--log-level` | `INFO` | Log level |

`make e2e-produce` is equivalent to:

```bash
python examples/orders-realtime/producer/order_event_producer.py \
  --project=$(PROJECT_ID) --topic=lakehouse-$(ENVIRONMENT)-events-raw \
  --orders=$(E2E_ORDERS) --rate=$(E2E_RATE)     # default 1000 orders, 500 orders/s
```

```mermaid
flowchart TD
    S["start: parse args, validate --orders>=0 and --rate>0"] --> L["lazy import pubsub_v1<br/>build PublisherClient<br/>BatchSettings 100 msgs/1MB/50ms<br/>FlowControl 1000 msgs/10MB/BLOCK"]
    L --> IDLE{"stop_event set?<br/>--orders reached?"}
    IDLE -->|"yes"| DRAIN["finally: wait for all pending futures<br/>(timeout=120s) then publisher.stop()"]
    IDLE -->|"no"| RATE{"next_order_at reached?"}
    RATE -->|"not yet"| WAIT["stop_event.wait(min(remaining, 0.5s))"] --> IDLE
    RATE -->|"reached"| PLAN["plan_order() builds 2-4 events<br/>event_id / ts / payload"]
    PLAN --> PUB["publish(ordering_key=order_id)<br/>attach on_publish callback"]
    PUB --> Q{"len(pending) > max_outstanding?"}
    Q -->|"yes"| POP["popleft oldest future<br/>result(timeout=120)"]
    POP --> Q
    Q -->|"no"| IDLE
    DRAIN --> OUT["print JSON summary<br/>failed>0 exits with code 1"]
    SIG["SIGTERM / SIGINT"] -.->|"request_stop()"| IDLE
```

### 5.2 The Existing Dataflow Pipeline (Consumes Order Events Unchanged)

Order events follow the generic contract exactly, so the existing `pipelines/streaming/ingest.py` **needs no changes** to consume them. Structure (details in [course 03](../03-streaming-pubsub-dataflow/en.md), chapter 5):

```python
parsed = (
    pipeline
    | "ReadPubSub" >> ReadFromPubSub(subscription=known_args.input_subscription)
    | "Parse" >> beam.ParDo(ParseFn()).with_outputs("dead_letter", main="parsed")
)
events = parsed.parsed

# Branch A: bronze (60s windows to Zstd Parquet)
(events
 | "BronzeWindow" >> beam.WindowInto(FixedWindows(known_args.bronze_window_seconds))
 | "BronzeRecord" >> beam.Map(to_parquet_record)
 | "WriteBronze" >> WriteToParquet(
       file_path_prefix=known_args.bronze_path.rstrip("/") + "/events",
       schema=EVENTS_SCHEMA, file_name_suffix=".parquet", codec="zstd",
       num_shards=known_args.bronze_num_shards))

# Branch B: dead letter (GCS jsonl)
(parsed.dead_letter
 | "DeadLetterWindow" >> beam.WindowInto(FixedWindows(known_args.bronze_window_seconds))
 | "WriteDeadLetter" >> WriteToText(
       file_path_prefix=known_args.dead_letter_path.rstrip("/") + "/dead-letter",
       file_name_suffix=".jsonl", num_shards=1))

# Branch C: ClickHouse (4s windows + 2s buffering + 64-bucket GroupIntoBatches -> HTTP 8123)
(events
 | "ClickHouseWindow" >> beam.WindowInto(FixedWindows(known_args.clickhouse_window_seconds))
 | "ClickHouseShardKey" >> beam.Map(shard_event, num_shards=known_args.clickhouse_shards)
 | "ClickHouseBatch" >> beam.GroupIntoBatches.WithShardedKey(
       batch_size=known_args.clickhouse_batch_size,
       max_buffering_duration_secs=known_args.clickhouse_max_buffering_seconds)
 | "WriteClickHouse" >> beam.ParDo(ClickHouseWriter(
       host=..., port=8123, database="lakehouse", table="events",
       username="lakehouse", project=project,
       secret_id="lakehouse-dev-clickhouse-password")))
```

Parameters passed by `Makefile` `STREAM_ARGS` (defaults from `ingest.py::build_parser`):

| Parameter | Makefile value | Default | Meaning for the order example |
| --- | --- | --- | --- |
| `--input_subscription` | `projects/<p>/subscriptions/lakehouse-<env>-events-stream` | required | Consumes order events; never a topic (avoids an unobservable temp subscription) |
| `--bronze_path` | `gs://<bucket>/bronze/events` | required | Raw truth for gold |
| `--dead_letter_path` | `gs://<bucket>/deadletter/events` | required | Bad-message isolation |
| `--clickhouse_host` | `$(CLICKHOUSE_HOST)` (ILB IP from `kubectl get svc clickhouse`) | required | Must share the VPC with Dataflow workers |
| `--clickhouse_database` / `--clickhouse_table` | `lakehouse` / `events` | `lakehouse` / `events` | Entry table (Distributed); MVs trigger on its local table |
| `--clickhouse_user` | `lakehouse` | `lakehouse` | Writer account (never `reader`) |
| `--clickhouse_secret` | `lakehouse-<env>-clickhouse-password` | empty | Worker reads `versions/latest` in `setup()` |
| `--bronze_window_seconds` | not passed | `60` | 1,440 windows/day drives bronze file count |
| `--bronze_num_shards` | not passed | `1` | Files per window |
| `--clickhouse_window_seconds` | not passed | `4` | Window lifetime; controls state size and write pacing |
| `--clickhouse_batch_size` | not passed | `5000` | Batch cap; order traffic is far below it, so the buffering timer fires |
| `--clickhouse_max_buffering_seconds` | not passed | `2.0` | Max wait at low volume |
| `--clickhouse_shards` | not passed | `DEFAULT_CLICKHOUSE_SHARDS = 64` | `crc32(event_id) % 64` buckets drive parallel inserts |
| `--max_num_workers` | `STREAM_MAX_WORKERS`, default `2` | — | Set to 4 in production (§5.4) |
| `--worker_machine_type` | `n1-standard-2` | — | Can switch to `n2-standard-4` (`STREAM_WORKER_MACHINE_TYPE`) |
| `--disk_size_gb` | `30` | — | Streaming Engine keeps state off local disk |
| `--requirements_file` / `--setup_file` | `pipelines/streaming/requirements.txt` / `setup.py` | — | Workers install `apache-beam[gcp]==2.78.0`, `clickhouse-connect==1.14.0` and package `transforms.py` |

```mermaid
sequenceDiagram
    autonumber
    participant PR as Producer
    participant PS as Pub/Sub subscription
    participant RD as ReadFromPubSub
    participant PF as ParseFn
    participant BW as WriteBronze (60s windows)
    participant CW as ClickHouseWriter (4s windows, 64 buckets)
    participant EV as lakehouse.events to events_local
    participant MV as Materialized views
    participant TB as orders_local / order_paid_local
    participant BI as reader dashboard queries

    PR->>PS: publish order lifecycle events (ordering_key=order_id)
    PS->>RD: StreamingPull delivery (retained 7 days until acked)
    RD->>PF: raw bytes
    alt contract validation passes
        PF->>BW: normalized event dict
        BW->>BW: on window close write gs://bucket/bronze/events/events-*.parquet (Zstd)
        PF->>CW: normalized event dict
        CW->>CW: 4s window + 2s buffering + crc32(event_id)%64 buckets
        CW->>EV: insert(5 columns, insert_distributed_sync=1)
        EV->>MV: new block triggers MV
        MV->>TB: TO local table inserts (same shard)
        Note over RD,PS: Dataflow acks after the bundle succeeds
    else ParseError
        PF-->>BW: (not forwarded)
        PF->>PF: dead_letter side output
        PF->>BW: write gs://bucket/deadletter/events/*.jsonl
        Note over RD,PS: message is still acked (isolated at the app layer)
    end
    BI->>TB: SELECT ... FINAL (visible within seconds)
    BI->>EV: SELECT ... FINAL (freshness/throughput)
```

### 5.3 Latency Budget

```mermaid
flowchart LR
    A["1. publish batching<br/>BatchSettings max 50ms wait<br/>typical 5–50 ms"] --> B["2. Pub/Sub to StreamingPull<br/>bulk push over long-lived stream<br/>typical 50–300 ms"]
    B --> C["3. ParseFn + window alignment<br/>FixedWindows 4s: wait for watermark<br/>typical 1–4 s (P95 2–5 s)"]
    C --> D["4. GroupIntoBatches buffering<br/>max_buffering 2s or 5000 rows<br/>typical 0–2 s"]
    D --> E["5. HTTP insert + sync Distributed + MV<br/>insert_distributed_sync=1, ~32 batches/s<br/>typical 50–500 ms"]
    E --> F["6. Queryable (FINAL)<br/>merges run async, FINAL is exact now<br/>typical ms–s"]
    F --> G["Total typical 2–6 s<br/>P95 <= 15 s SLO<br/>tail: worker cold start / retries 30–60 s"]
```

| Segment | Composition | Typical | Tail cause | Tuning |
| --- | --- | --- | --- | --- |
| 1 Publish batch | `max_latency=0.05 s`; single message sent at low rate | 5–50 ms | Client `BLOCK` backpressure | Adjust `max_latency` (trade RPC cost) |
| 2 Pub/Sub delivery | StreamingPull batching | 50–300 ms | Subscription backlog, ack deadline redelivery | Watch `num_undelivered_messages`; add workers |
| 3 Parse and window | JSON parse + validation + `FixedWindows(4)` | 1–4 s (incl. watermark) | Element time comes from publish time; worker scale-up is slow (30 s–2 min) | Lowering `--clickhouse_window_seconds` (e.g., 2 s) adds tiny batches; keep the default |
| 4 Batch buffering | `max_buffering_duration_secs=2.0` | 0–2 s | Stacking with window boundary can approach 6 s | Lower to 1 s (more tiny batches/parts) or raise it for fewer parts at higher latency |
| 5 Write and MV | `insert_distributed_sync=1`; waits for shards plus local MV inserts | 50–500 ms | ClickHouse merge/write queue, many parts delaying inserts | Watch `system.parts`, `FailedInsertQuery`; add shards or reduce buckets |
| 6 Query | `FINAL` merge read | 10 ms–1 s (window-sized data) | Unpruned partitions, too many parts | Always add time filters; short windows; dashboard pre-aggregation |

> `verify_e2e.sh` uses a 120 s freshness threshold as an operational value that absorbs the long tail and network jitter; it is not the normal latency target. The healthy P95 should be within 15 s.

### 5.4 Capacity and Parameter Tuning

| Knob | Default (dev) | Production recommendation | Rationale and cost |
| --- | --- | --- | --- |
| `STREAM_MAX_WORKERS` | `2` | `4`–`8` | Peak 1,060 events/s; a worker does ~300–600 events/s. Apply with `make stream-update STREAM_MAX_WORKERS=4` (in-place, no interruption) |
| `STREAM_WORKER_MACHINE_TYPE` | `n1-standard-2` | `n2-standard-4` | More vCPU improves parse/write throughput; higher unit price — calibrate with Backlog/System Lag |
| `--clickhouse_window_seconds` | `4` | keep 4 | Shorter lowers latency but creates smaller state and more tiny batches; longer adds latency |
| `--clickhouse_batch_size` | `5000` | keep or lower (e.g., 2000) | Very large batches make insert latency jittery; order traffic never reaches the cap anyway |
| `--clickhouse_max_buffering_seconds` | `2.0` | 2.0 (low volume) or 4.0 (peak, to control parts) | One insert per bucket per 2 s → 64 buckets ≈ 32 inserts/s cluster-wide; 16 buckets or 4 s halves/quarters the insert rate at +1–2 s latency |
| `--clickhouse_shards` | `64` | `16`–`32` (keep 64 at high throughput) | Bucket count balances parallelism against insert frequency; fewer buckets mean more rows per bucket, fewer parts, lower parallelism |
| `--bronze_window_seconds` | `60` | keep 60; 120–300 at high volume | Smaller windows mean more files (1,440/day), slowing `bronze_to_iceberg.py`; changing it needs `stream-deploy`/`stream-update` (compatibility check) |
| `--bronze_num_shards` | `1` | 1–4 | Files per window = shards; related to batch read parallelism |
| ClickHouse shard / replica | `1×1` | `2×2` + 3 Keeper | Write parallelism and HA; shard changes require the reshard planning in [docs/operations.md](../../../docs/operations.md) §6 |
| ClickHouse resources | 1–3 CPU / 4–12 GiB | requests 2 CPU/8 GiB, limits 6 CPU/24 GiB | Already set in the production overlay; tune by observed memory peaks |
| Write semantics | `insert_distributed_sync=1` | keep 1 (except backfills/load tests) | Turning it off speeds writes but makes visibility eventually consistent; backfills may turn it off temporarily ([docs/operations.md](../../../docs/operations.md) §3) |

Decision order (from symptom back to configuration):

```mermaid
flowchart TD
    A["Symptom: freshness SLO missed"] --> B{"Pub/Sub backlog<br/>num_undelivered_messages growing?"}
    B -->|"yes"| C{"Dataflow System Lag high<br/>and workers at max_num_workers?"}
    C -->|"yes"| D["Raise STREAM_MAX_WORKERS<br/>or switch to n2-standard-4<br/>make stream-update"]
    C -->|"no"| E{"ClickHouse slow to write?<br/>FailedInsertQuery / many parts"}
    E -->|"yes"| F["Lower --clickhouse_shards or raise buffering<br/>scale ClickHouse shards/nodes<br/>check merge delay"]
    B -->|"no"| G{"Data arrived but queries slow?"}
    G -->|"yes"| H["Check system.query_log,<br/>FINAL range, partition pruning, concurrency"]
    G -->|"no"| I["Check producer pacing and the<br/>verify threshold (freshness grows while idle)"]
```

### 5.5 Dead-Letter Handling and Replay

Steps match [docs/operations.md](../../../docs/operations.md) §7.1; order-specific notes:

```bash
# 1) Inspect GCS dead-letter files (application ParseError)
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
gcloud storage cat "gs://${BUCKET}/deadletter/events/<latest>.jsonl" | head -n 5
# each line: {"error": "missing required field: ts", "raw": "{...truncated to 2000 chars}"}

# 2) Inspect the Pub/Sub DLQ subscription (5 transport failures)
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" \
  --project "$PROJECT_ID" --limit=20 --auto-ack

# 3) After fixing upstream or the parsing rule, replay to the main topic
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='<fixed event JSON>'
```

- Fix then replay: replaying is safe because every layer is idempotent.
- Do not delete DLQ messages: they are evidence with 7-day retention; ack only after confirming they are useless.
- In the order example, "bad messages" usually come from a producer contract change or a manual misfire (e.g., a `gcloud pubsub topics publish` without `payload.order_id` — not rejected by `ParseError`, it enters ClickHouse as an empty-value row, see §4.6/§9.6).

### 5.6 Test Coverage

`make test` currently has 30 cases; the two directly relevant suites:

| Test file | Coverage | Examples |
| --- | --- | --- |
| [tests/test_order_producer.py](../../../tests/test_order_producer.py) | Happy path (3 events), cancel path (2), refund path (4), contract invariants (`source`, constant `created_at_ms`, amount range, `status` matches `event_type`, `event_id` naming, monotonic `version`/`ts`, unique `event_id`), same-seed determinism, `weighted_choice` distribution | `test_contract_invariants`, `test_is_deterministic_for_same_seed` |
| [tests/test_transforms.py](../../../tests/test_transforms.py) | Defaults, epoch seconds/millis/ISO-8601 (naive treated as UTC), deterministic `payload` serialization, string `payload` kept as-is, rejection of bad JSON/non-object/missing fields/empty `event_id`/bad `ts`/oversized fields, boundary lengths accepted, `shard_key` stability and range | `test_payload_object_is_serialized_deterministically`, `test_rejects_oversized_fields` |

Because the producer lazily imports `google.cloud.pubsub_v1` inside `main()`, tests import `plan_order` / `weighted_choice` without installing the Pub/Sub client — a small example of testability-driven design.

---

## 6. The Offline Gold Path

### 6.1 Position, Input, and Output

`examples/orders-realtime/pipelines/orders_gold.py` is a Dataproc Serverless PySpark job:

- **Input**: Iceberg `lakehouse.silver.events` (merged from bronze by the daily batch), filtered by event time `ts` to one UTC day `[date 00:00:00Z, date+1 00:00:00Z)`.
- **Processing**: keep order event types only → dedup by `event_id` → parse `payload` with an explicit `StructType` → conditional aggregates per `country, channel`.
- **Output**: Iceberg `lakehouse.gold.daily_order_metrics` (`PARTITIONED BY (metric_date)`, format-version 2, Parquet + Zstd), `MERGE INTO` on `(metric_date, country, channel)`.
- **Quality gate**: fails by default when no metrics are produced (`--allow-empty` overrides); after the MERGE it reads the partition back to verify rows and amounts.

Submission reuses the generic Cloud Workflows ([infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)) with `GOLD_WORKFLOW_DATA` built by `make gold-run`:

```make
GOLD_DATE ?= $(shell date -u +%F)
GOLD_WORKFLOW_DATA := {$(WORKFLOW_COMMON),\
  "main_python_file_uri":"gs://$(BUCKET)/pipelines/orders_gold.py",\
  "batch_args":["--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)",\
  "--project=$(PROJECT_ID)","--table=$(CATALOG_ID).gold.daily_order_metrics",\
  "--source-table=$(CATALOG_ID).silver.events","--date=$(GOLD_DATE)"],\
  "properties":{$(WORKFLOW_PROPERTIES)}}

gold-run: ## Run the gold job (Iceberg silver to gold daily order metrics)
	gcloud workflows run $(WORKFLOW_NAME) --location=$(REGION) --project=$(PROJECT_ID) --data='$(GOLD_WORKFLOW_DATA)'
```

`WORKFLOW_COMMON` supplies `project_id / region / runtime_version=2.3 / runtime_service_account=lakehouse-batch@...`; `WORKFLOW_PROPERTIES` supplies Iceberg Spark runtime 4.0_2.13:1.10.1, `iceberg-gcp-bundle:1.10.1`, Iceberg Spark extensions, the REST catalog settings, and `GCSFileIO`. Code publishing is `make publish-example` (`gcloud storage cp examples/orders-realtime/pipelines/orders_gold.py gs://$(BUCKET)/pipelines/orders_gold.py`).

```mermaid
sequenceDiagram
    autonumber
    participant OP as Operator / make gold-run
    participant WF as Cloud Workflows<br/>lakehouse-dev-spark-batch
    participant DP as Dataproc Serverless<br/>PySpark runtime 2.3
    participant SM as lakehouse.silver.events<br/>(Iceberg)
    participant GD as lakehouse.gold.daily_order_metrics
    participant BL as BigLake REST Catalog

    OP->>WF: gcloud workflows run --data=GOLD_WORKFLOW_DATA
    WF->>DP: batches.create (pysparkBatch + runtimeConfig.properties)
    DP->>BL: open REST catalog session (biglake.editor)
    DP->>SM: read events with ts in [date, date+1) (partition pruning)
    SM-->>DP: order events of the day
    DP->>DP: dropDuplicates(event_id) then from_json(payload, StructType) then groupBy(country, channel)
    alt result is empty and --allow-empty not passed
        DP-->>WF: non-zero exit (quality gate)
        WF-->>OP: workflow fails, error returned
    else data present
        DP->>BL: CREATE NAMESPACE/TABLE IF NOT EXISTS gold.daily_order_metrics
        DP->>GD: MERGE INTO ... ON metric_date,country,channel (UPDATE SET * / INSERT *)
        DP->>GD: read back rows / orders_paid / paid_amount_cents for metric_date
        DP-->>WF: success, prints merged=... rows_for_date=...
        WF-->>OP: "Dataproc batch finished: ..."
    end
```

### 6.2 Code Walkthrough

#### 6.2.1 Arguments and the UTC Date Window

```python
parser.add_argument("--catalog", required=True)
parser.add_argument("--warehouse", required=True)
parser.add_argument("--project", required=True)
parser.add_argument("--table", default="lakehouse.gold.daily_order_metrics")
parser.add_argument("--source-table", default="lakehouse.silver.events")
parser.add_argument("--date", default="", help="UTC 日期 YYYY-MM-DD，默认当天")
parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
parser.add_argument("--allow-empty", action="store_true", help="允许当天无订单数据（默认失败）")

metric_date = date.fromisoformat(args.date) if args.date else datetime.now(timezone.utc).date()
start = datetime(metric_date.year, metric_date.month, metric_date.day, tzinfo=timezone.utc)
end = start + timedelta(days=1)

events_df = spark.table(args.source_table).filter(
    (F.col("ts") >= F.lit(start).cast("timestamp"))
    & (F.col("ts") < F.lit(end).cast("timestamp"))
).cache()
input_count = events_df.count()
print(
    f"[orders-gold] source={args.source_table} date={metric_date} events={input_count}",
    flush=True,
)
```

- **Half-open UTC window** `[date 00:00Z, date+1 00:00Z)`; `--date` defaults to the runner's UTC today (aligned with `GOLD_DATE ?= $(shell date -u +%F)` in the Makefile).
- **Table-name validation**: `--table` must be `<catalog>.<namespace>.<table>` and its catalog must equal `--catalog`, otherwise `SystemExit` — keeps the MERGE target consistent with the catalog config (namespace `gold` is split from the table name).
- `events_df.count()` logs how many events feed the job. `events_df` is cached at read time: `count()` materializes the day partition once, and the subsequent `build_daily_metrics` aggregation reuses that cache instead of scanning Iceberg a second time; the cache is released when `spark.stop()` runs.

#### 6.2.2 Spark and Iceberg REST Catalog Session

```python
SparkSession.builder.appName("lakehouse-orders-gold")
    .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
    .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
    .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
    .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
    .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
    .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
    .config("spark.sql.defaultCatalog", args.catalog)
    .getOrCreate()
```

Identical catalog settings to `bronze_to_iceberg.py` (REST catalog, `bl://projects/<project>/catalogs/<catalog>` warehouse, GCSFileIO, `x-goog-user-project` header); only `appName` and the business logic differ.

#### 6.2.3 Dedup, Explicit Schema, and Conditional Aggregates

```python
ORDER_PAYLOAD_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("user_id", StringType()),
    StructField("status", StringType()),
    StructField("amount_cents", LongType()),
    StructField("currency", StringType()),
    StructField("country", StringType()),
    StructField("channel", StringType()),
    StructField("version", IntegerType()),
    StructField("created_at_ms", LongType()),
])

parsed = (
    events_df.filter(F.col("event_type").isin(*ORDER_EVENT_TYPES))
    .dropDuplicates(["event_id"])
    .select("event_id", "event_type", "ts", F.from_json("payload", ORDER_PAYLOAD_SCHEMA).alias("p"))
    .filter(F.col("p.order_id").isNotNull())
    .select("event_id", "event_type",
            F.col("p.order_id").alias("order_id"),
            F.col("p.user_id").alias("user_id"),
            F.col("p.amount_cents").alias("amount_cents"),
            F.col("p.country").alias("country"),
            F.col("p.channel").alias("channel"))
)

def count_orders(event_type: str):
    return F.countDistinct(F.when(F.col("event_type") == event_type, F.col("order_id")))

def sum_amount(event_type: str):
    return F.sum(F.when(F.col("event_type") == event_type, F.col("amount_cents")).otherwise(0))

return parsed.groupBy("country", "channel").agg(
    count_orders("order_created").alias("orders_created"),
    count_orders("order_paid").alias("orders_paid"),
    count_orders("order_cancelled").alias("orders_cancelled"),
    count_orders("order_refunded").alias("orders_refunded"),
    count_orders("shipment_delivered").alias("orders_delivered"),
    sum_amount("order_paid").cast("bigint").alias("paid_amount_cents"),
    sum_amount("order_refunded").cast("bigint").alias("refund_amount_cents"),
    F.countDistinct(F.when(F.col("event_type") == "order_paid", F.col("user_id"))).alias("unique_buyers"),
).select(
    F.lit(metric_date).cast("date").alias("metric_date"),
    F.coalesce(F.col("country"), F.lit("unknown")).alias("country"),
    F.coalesce(F.col("channel"), F.lit("unknown")).alias("channel"),
    ...,
    F.current_timestamp().alias("updated_at"),
)
```

| Step | Code | Purpose |
| --- | --- | --- |
| Event-type filter | `filter(event_type.isin(*ORDER_EVENT_TYPES))` | Only lifecycle events count |
| Dedup | `dropDuplicates(["event_id"])` | Tolerates duplicate rows from replays/reruns; `event_id` is unique per order (§3.1) |
| Explicit schema | `F.from_json("payload", ORDER_PAYLOAD_SCHEMA)` | No implicit inference: explicit types (`LongType`, `IntegerType`) prevent type drift; invalid JSON yields a null struct instead of throwing |
| Bad-payload filter | `filter(p.order_id.isNotNull())` | Drops order-type events without `order_id`; consider adding `amount_cents > 0` (extension) |
| Conditional counts | `countDistinct(when(event_type = X, order_id))` | One `groupBy` computes all five deduplicated order counts; `when` yields null for non-matching rows and `countDistinct` ignores null |
| Conditional sums | `sum(when(event_type = X, amount_cents).otherwise(0))` | `paid_amount_cents` sums only `order_paid`; `refund_amount_cents` only `order_refunded`; `otherwise(0)` avoids null propagation |
| Unique buyers | `countDistinct(when(event_type = "order_paid", user_id))` | Defined as distinct buyers with a payment event that day; uses the pseudonymous `user_id` |
| Dimension fallback | `coalesce(country, "unknown")` / `coalesce(channel, "unknown")` | Prevents null MERGE keys (SQL null ≠ null), folding unknowns into `unknown` and preserving idempotency |
| Date column | `F.lit(metric_date).cast("date")` | Partition column from the parameter, so backfills land in the right partition |
| `updated_at` | `F.current_timestamp()` | Last refresh time for the partition |

#### 6.2.4 Empty-Input Quality Gate

```python
metrics_df = build_daily_metrics(events_df, metric_date).cache()
metrics_count = metrics_df.count()
if metrics_count == 0 and not args.allow_empty:
    raise SystemExit(
        f"[orders-gold] no order metrics for {metric_date} in {args.source_table}; "
        "check upstream pipeline or pass --allow-empty"
    )
```

- **Intent**: prevent a broken upstream, an empty silver partition, or a wrong date from being recorded as success (or emptying results); failure triggers alerting and human action.
- **`--allow-empty`**: for days known to have no orders (business shutdown, test env). With `metrics_count == 0`, the MERGE has an empty source (it deletes nothing and inserts nothing); the read-back prints `merged=0 rows_for_date=<existing rows>`.
- `metrics_df.cache()` avoids recomputing for the read-back; `unpersist()` at the end.
- The Makefile `GOLD_WORKFLOW_DATA` does not pass `--allow-empty`; construct a manual `gcloud workflows run ... --data=...` when needed (or extend the Makefile).

#### 6.2.5 Table Creation, Idempotent MERGE, and Read-Back Verification

```python
ensure_gold_table(spark, catalog, namespace, args.table)
metrics_df.createOrReplaceTempView("staged_daily_order_metrics")

spark.sql(f"""
    MERGE INTO {args.table} AS target
    USING staged_daily_order_metrics AS source
    ON target.metric_date = source.metric_date
       AND target.country = source.country
       AND target.channel = source.channel
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

verified = (
    spark.table(args.table)
    .filter(F.col("metric_date") == F.lit(metric_date).cast("date"))
    .agg(
        F.count(F.lit(1)).alias("rows"),
        F.coalesce(F.sum("paid_amount_cents"), F.lit(0)).alias("paid_amount_cents"),
        F.coalesce(F.sum("orders_paid"), F.lit(0)).alias("orders_paid"),
    )
    .collect()[0]
)
print(
    f"[orders-gold] merged={metrics_count} rows_for_date={verified['rows']} "
    f"orders_paid={verified['orders_paid']} paid_amount_cents={verified['paid_amount_cents']}",
    flush=True,
)
```

- **`ensure_gold_table`**: `CREATE NAMESPACE IF NOT EXISTS <catalog>.gold` plus `CREATE TABLE IF NOT EXISTS ... USING iceberg PARTITIONED BY (metric_date) TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet', 'write.parquet.compression-codec'='zstd')`. Creates when missing, leaves existing tables untouched (schema evolution needs explicit `ALTER TABLE`, §13.8).
- **Idempotent MERGE**: match key is the full dimension `(metric_date, country, channel)`; `WHEN MATCHED THEN UPDATE SET *` overwrites all metric columns (including `updated_at`), `WHEN NOT MATCHED THEN INSERT *` adds new dimensions. Re-running a date updates the same 15 rows — no duplicates, same values, only `updated_at` changes.
- **Read-back verification**: right after the MERGE, aggregate the target partition and print rows/paid amount/paid orders together with `merged`. If the MERGE failed silently (catalog permissions, partition metadata), logs and exit codes expose it (Spark SQL errors raise).

| Gold column | Type | Constraint | Meaning |
| --- | --- | --- | --- |
| `metric_date` | DATE | NOT NULL, partition column | UTC calendar day |
| `country` | STRING | NOT NULL | US/DE/GB/JP/SG or `unknown` |
| `channel` | STRING | NOT NULL | web/app/marketplace or `unknown` |
| `orders_created` | BIGINT | NOT NULL | Distinct orders created that day |
| `orders_paid` | BIGINT | NOT NULL | Distinct orders paid that day |
| `orders_cancelled` | BIGINT | NOT NULL | Distinct orders cancelled that day |
| `orders_refunded` | BIGINT | NOT NULL | Distinct orders refunded that day |
| `orders_delivered` | BIGINT | NOT NULL | Distinct orders delivered that day |
| `paid_amount_cents` | BIGINT | NOT NULL | Paid amount that day (cents) |
| `refund_amount_cents` | BIGINT | NOT NULL | Refund amount that day (cents) |
| `unique_buyers` | BIGINT | NOT NULL | Distinct buyers with a payment that day |
| `updated_at` | TIMESTAMP | NOT NULL | Last computation time |

> Definition note: every metric is attributed by **event day** (the UTC day of `ts`). An order created at 23:59 and paid at 00:01 next day counts in day 1 for `orders_created` and day 2 for `orders_paid`. This differs from the ClickHouse dashboard's sliding windows; reconcile on the same day and time window (§9.6).

### 6.3 Run Logs and Expected Output (Illustrative)

After `gcloud workflows run` succeeds, the Dataproc batch driver logs contain:

```text
[orders-gold] source=lakehouse.silver.events date=2026-12-20 events=6060123
[orders-gold] merged=15 rows_for_date=15 orders_paid=1960042 paid_amount_cents=26688014520
```

(Numbers are illustrative; `merged` equals the number of `country × channel` combinations present that day, normally ≤ 15.)

Querying the gold table (ad-hoc clients such as Spark/Trino/ClickHouse Iceberg external table; none pre-installed in this repo):

```sql
SELECT metric_date, country, channel, orders_created, orders_paid, orders_delivered,
       orders_refunded, orders_cancelled, round(paid_amount_cents/100.0, 2) AS paid_usd,
       round(refund_amount_cents/100.0, 2) AS refund_usd, unique_buyers, updated_at
FROM lakehouse.gold.daily_order_metrics
WHERE metric_date = DATE '2026-12-20'
ORDER BY paid_usd DESC;
```

### 6.4 Rerun, Backfill, and `--allow-empty` Behavior

| Scenario | Action | Behavior |
| --- | --- | --- |
| Re-run today | `make gold-run` (default `GOLD_DATE` = UTC today) | UPDATE on the same dimension keys; row count unchanged, `updated_at` refreshed |
| Backfill a historical day | `make gold-run GOLD_DATE=2026-12-18` | Filters silver by that UTC day via `--date` and MERGEs into the matching `metric_date` partition |
| Backfill a range (extension) | Loop `make gold-run GOLD_DATE=...`, or extend the Makefile | One Dataproc batch each (~30–60 s startup); parallelism bounded by quota |
| Day genuinely empty, default | Fails (non-zero exit, workflow fails) | Check whether silver already holds the day (§6.5 dependency order) or upstream |
| Day known to be empty | Manual `gcloud workflows run ...` with `--allow-empty` in `batch_args` | No error; empty-source MERGE changes nothing; read-back prints `merged=0 ...` |
| Recompute after upstream backfill | `make batch-run` first, then `make gold-run GOLD_DATE=...` | Idempotent overwrite |

### 6.5 Relationship with `bronze_to_iceberg.py` and `iceberg_maintenance.py`

```mermaid
flowchart LR
    PS["Pub/Sub order events"] --> DF["Dataflow"]
    DF -->|"60s windowed Zstd Parquet"| BZ["gs://bucket/bronze/events"]
    BZ -->|"daily 02:15 UTC (Scheduler to Workflows)<br/>or make batch-run<br/>lookback 24h, in-batch event_id dedup, MERGE"| SV["lakehouse.silver.events<br/>Iceberg, days(ts) partitioned"]
    SV -->|"make gold-run (per UTC day)<br/>event_id dedup, conditional aggregates, MERGE"| GD["lakehouse.gold.daily_order_metrics<br/>Iceberg, metric_date partitioned"]
    SV -->|"weekly Sunday 03:00 UTC<br/>rewrite_data_files + expire_snapshots"| MT["maintenance: smaller files to 128MB, snapshots 7d/5"]
    GD -.->|"extension: include in maintenance"| MT
    BZ -.->|"disaster backfill/recompute<br/>raise --lookback-hours"| SV
```

| Dimension | `bronze_to_iceberg.py` | `iceberg_maintenance.py` | `orders_gold.py` |
| --- | --- | --- | --- |
| Trigger | Scheduler daily 02:15 UTC → Workflows; or `make batch-run` | Scheduler weekly Sunday 03:00 UTC; or `make maintenance-run` | Manual `make gold-run` (can be scheduled, §13) |
| Input | Bronze Parquet files modified in the last `--lookback-hours` (default 24) | No data input (procedures on the table) | One UTC day of Iceberg `lakehouse.silver.events` |
| Output | `lakehouse.silver.events` (`MERGE` on `event_id`, `source.ts >= target.ts`) | File compaction + snapshot expiry (`--retain-days=7`, `--retain-last-snapshots=5`) | `lakehouse.gold.daily_order_metrics` (`MERGE` on dimension keys) |
| Idempotency | Safe to rerun (MERGE condition protects) | Procedures are idempotent | Safe to rerun (UPDATE overwrite) |
| Quality gate | No files means immediate success | None | Empty input fails by default |
| Dependency | Needs bronze files from Dataflow | Needs existing tables | **Needs silver to already contain the day's data** |

> **Important execution order**: `orders_gold.py` reads silver, not bronze. After `make e2e-produce`, bronze files appear only when the 60 s window closes, and `make batch-run` (or the next 02:15 UTC scheduled batch) must merge bronze into silver before `make gold-run` can see the day's orders; otherwise the empty-input gate fails by design. `make e2e-run` chains the correct order: `e2e-schema → publish-example → e2e-produce → e2e-verify --wait → sleep BATCH_FLUSH_WAIT(90s) → batch-run → gold-run → e2e-verify (SKIP_FRESHNESS=1)`; when running the steps manually, wait ~90 s before `batch-run` so the bronze window closes (see §7.4).

---

## 7. End-to-End Runbook (Hands-On)

This chapter starts from a **clean GCP project** (no resources yet). Follow it in order: infrastructure → bootstrap → ClickHouse → streaming job → order schema → event production → verification → offline gold → maintenance. Every "expected output" is an **illustrative example** (project IDs, IPs, timestamps, and counts will differ) showing what success looks like and what to look at.

### 7.1 Pre-flight Checks

| Tool | Version / state | Check |
| --- | --- | --- |
| gcloud | `gcloud auth login` and `gcloud auth application-default login` done; can create BigLake catalogs (run `gcloud components update`) | `gcloud config get-value project` |
| Terraform | ≥ 1.6 (CI uses 1.14.3) | `terraform version` |
| Helm | v3 | `helm version` |
| kubectl | can reach the GKE control plane | `kubectl version --client` |
| Python | 3.12; `pipelines/streaming/requirements.txt` and `examples/orders-realtime/producer/requirements.txt` installed | `python -c "import apache_beam, clickhouse_connect, google.cloud.pubsub_v1"` |
| Permissions | Project Owner or equivalent (VPC/GKE/GCS/Pub/Sub/SA/Workflow/Secret) | — |

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ZONE=asia-east1-a
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
python -m pip install -r pipelines/streaming/requirements.txt
python -m pip install -r examples/orders-realtime/producer/requirements.txt
```

### 7.2 Full Sequence

```mermaid
sequenceDiagram
    autonumber
    participant U as Operator (local)
    participant TF as Terraform
    participant SH as scripts/bootstrap.sh
    participant GKE as GKE / Helm / ClickHouse
    participant DF as Dataflow
    participant PR as Producer
    participant WF as Workflows / Dataproc
    participant CH as ClickHouse (reader)

    U->>TF: make tf-apply (VPC, GKE, GCS, Pub/Sub, IAM, Secret, Workflow, Scheduler, alerts)
    U->>SH: make bootstrap (BigLake catalog + two password versions + batch code to GCS)
    U->>GKE: make pin-images then make helm-install (sync K8s Secret, deploy ClickHouse, wait up to 15m)
    U->>CH: make ddl (sql/clickhouse/001_init.sql, ON CLUSTER lakehouse)
    U->>DF: make stream-deploy (submit lakehouse-dev-stream-ingest)
    U->>CH: make e2e-schema (001_orders_schema.sql: orders/order_paid + two MVs)
    U->>U: make publish-example (orders_gold.py to gs://bucket/pipelines/)
    U->>PR: make e2e-produce (default 1000 orders at 500 orders/s)
    PR->>DF: Pub/Sub order lifecycle events
    DF->>CH: 4s windowed batch inserts into events, MVs fire, orders / order_paid populated
    U->>CH: make e2e-verify E2E_ARGS="--wait" (reader read-only checks + invariants)
    U->>WF: make batch-run (bronze to silver, wait for completion)
    U->>WF: make gold-run (silver day to gold)
    U->>CH: make e2e-verify (confirm freshness/invariants again)
    U->>WF: make maintenance-run (rewrite_data_files + expire_snapshots)
```

### 7.3 Step 1: Platform Deployment

```bash
# 1) Infrastructure (about 10–15 minutes; the GKE cluster and node pools are the slow part)
make tf-apply
```

Expected (illustrative): Terraform outputs (VPC name, bucket, topic, subscription, workflow name, etc.), no errors. Note that `tf-apply` enables all APIs listed in `infra/main.tf`.

```bash
# 2) Bootstrap: BigLake Iceberg REST catalog, ClickHouse reader/writer password versions, batch code
make bootstrap
```

Expected (illustrative):

```text
==> [1/4] BigLake Iceberg REST catalog: lakehouse
==> ClickHouse credential secret: lakehouse-dev-clickhouse-password
    generated a new random password version
==> ClickHouse credential secret: lakehouse-dev-clickhouse-reader-password
    generated a new random password version
==> [3/4] Publish batch pipelines to gs://PROJECT_ID-lakehouse-dev/pipelines/
==> [4/4] Done. Next: make pin-images (once) && make helm-install && make ddl
```

> If `gcloud biglake iceberg catalogs create` is missing or its flags changed, run `gcloud components update` first; the script is idempotent for "catalog already exists". The root README "Known limitations" also notes that the catalog command and Iceberg procedure support must be verified on a real project.

```bash
# 3) Pin image digests (needs internet access to Docker Hub) — required before going live
make pin-images
python scripts/check-images.py charts/clickhouse/values.yaml

# 4) Deploy ClickHouse (syncs password Secrets to K8s; waits up to 15 minutes)
make helm-install
kubectl -n lakehouse get pods -o wide     # clickhouse-server-0, clickhouse-keeper-0 Running/Ready

# 5) Initialize the generic events tables
make ddl
```

Expected (illustrative):

```text
0 digest(s) updated in charts/clickhouse/values.yaml   # or pinned clickhouse/clickhouse-server:26.3 -> sha256:...
image checks passed
NAME: clickhouse
LAST DEPLOYED: ...
STATUS: deployed
```

```bash
# 6) Submit the Dataflow streaming job (local machine must import apache_beam)
make stream-deploy
gcloud dataflow jobs list --region="$REGION" --status=active
```

Expected (illustrative): `stream-deploy` prints the Dataflow job ID and stage link; `jobs list` shows `lakehouse-dev-stream-ingest` as `Running`. Worker cold start takes 1–3 minutes; a brief rise in subscription backlog during that time is normal.

```bash
# 7) Smoke test (optional; validates the generic path, not the order model)
make smoke
```

### 7.4 Step 2: Order Example End-to-End

```bash
# 1) Create order serving tables and materialized views (ON CLUSTER lakehouse)
make e2e-schema

# 2) Publish the gold job script to GCS
make publish-example

# 3) Publish order lifecycle events (default E2E_ORDERS=1000, E2E_RATE=500 orders/s)
make e2e-produce
```

Expected output of `make e2e-produce` (illustrative; the last line is the stdout JSON summary):

```text
{"level":"INFO","logger":"orders-producer","msg":"starting run_id=20261220010101 topic=projects/PROJECT_ID/topics/lakehouse-dev-events-raw orders=1000 rate=500.0 refund_rate=0.05 cancel_rate=0.02 seed=None"}
{"level":"INFO","logger":"orders-producer","msg":"waiting for in-flight publishes, run_id=20261220010101"}
{"run_id": "20261220010101", "orders": 1000, "events_ok": 3028, "events_failed": 0, "events_by_type": {"order_created": 1000, "order_paid": 978, "shipment_delivered": 978, "order_cancelled": 22, "order_refunded": 49}, "duration_seconds": 2.118, "orders_per_second": 472.1}
```

(Exit code 0 means `events_failed == 0`; `events_ok` varies around 3000–3050 with the random cancel/refund draws.)

```bash
# 4) Wait for and verify the real-time path (read-only reader account)
make e2e-verify E2E_ARGS="--wait"
```

Expected output (illustrative):

```text
==> [1/5] 检查 ClickHouse 表是否存在
==> [2/5] 等待订单生命周期完成（目标订单数=1000，超时=180s）
    orders=1000 terminal_orders=998 / 1000
    orders=1000 terminal_orders=1000 / 1000
==> [3/5] 校验订单状态与数据量
    orders=1000 paid_events=978 gmv_usd=132914
==> [4/5] 校验新鲜度与数据质量不变量
    freshness_lag_seconds=3
==> [5/5] 汇总
    状态分布：
      delivered  929  123456.78
      refunded   49   6861.23
      cancelled  22   2831.02
    实时 GMV（最近 5 分钟，按国家）：
      US  ...
      DE  ...
==> E2E VERIFY PASSED
```

```bash
# 5) Merge bronze into Iceberg silver (required before gold can see today's data)
#    Wait 1–2 minutes after producing so the 60s bronze window closes
sleep 90
make batch-run
gcloud workflows executions list lakehouse-${ENVIRONMENT}-spark-batch --location="$REGION" --limit=3

# 6) Run the gold daily metrics (default UTC today; backfill with GOLD_DATE=YYYY-MM-DD)
make gold-run
```

Expected from `make gold-run` (illustrative; the final gcloud output is the workflow result; find the batch driver log via `gcloud dataproc batches describe` or Cloud Logging):

```text
[orders-gold] source=lakehouse.silver.events date=2026-12-20 events=3031
[orders-gold] merged=10 rows_for_date=10 orders_paid=978 paid_amount_cents=13291444
```

```bash
# 7) Verify again (data is now stable; if more than 120s passed since production, set
#    SKIP_FRESHNESS=1 to skip the freshness check, or re-run make e2e-produce first)
SKIP_FRESHNESS=1 make e2e-verify

# 8) Iceberg maintenance (compact small files + expire snapshots)
make maintenance-run
```

One-shot chain (includes waiting for bronze to land, `batch-run`, and gold — recommended for a first run):

```bash
make e2e-run                 # e2e-schema -> publish-example -> e2e-produce -> e2e-verify --wait -> sleep 90 -> batch-run -> gold-run -> e2e-verify(SKIP_FRESHNESS=1)
E2E_ORDERS=5000 E2E_RATE=1000 make e2e-run   # adjust volume and rate
BATCH_FLUSH_WAIT=120 make e2e-run            # allow more time for bronze files on slower networks/Dataflow
GOLD_DATE=2026-12-18 make gold-run          # backfill a historical date
```

### 7.5 Watching Metrics and Logs

```bash
# Dataflow job list and details (System Lag / Backlog / worker count)
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs describe <JOB_ID> --region="$REGION" --full

# Subscription backlog (undelivered messages)
gcloud pubsub subscriptions describe "lakehouse-${ENVIRONMENT}-events-stream" --project "$PROJECT_ID"
# Use the Cloud Console Metrics Explorer or gcloud monitoring for time series of
# pubsub.googleapis.com/subscription/num_undelivered_messages

# ClickHouse metrics (scraped from 9363 /metrics when PodMonitoring is enabled; dev values have it off)
kubectl -n lakehouse get podmonitoring clickhouse-server 2>/dev/null || echo "dev defaults do not enable PodMonitoring (the production overlay does)"
kubectl -n lakehouse port-forward svc/clickhouse 9363:9363 >/dev/null 2>&1 &
curl -s http://127.0.0.1:9363/metrics | grep -E 'FailedInsertQuery|MaxPartCountForPartition|ReplicasMaxAbsoluteDelay' | head

# Logs
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud logging read 'resource.type="k8s_container" AND resource.labels.namespace_name="lakehouse"' --limit=50
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
```

> `kubectl port-forward` and Console Metrics Explorer are **generic operations** (not wrapped by repository scripts).

### 7.6 Manual Queries with the Read-Only Account

```bash
export CH_READER_PW="$(gcloud secrets versions access latest \
  --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"

kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user reader --password "$CH_READER_PW" --format PrettyCompact --query "
SELECT status, count() AS orders, round(sum(amount_cents)/100.0, 2) AS amount_usd
FROM lakehouse.orders FINAL GROUP BY status ORDER BY orders DESC"
```

To confirm reader/writer separation, try an `INSERT` or `CREATE` as `reader`: the read-only profile (`readonly=1`) rejects it. Production and daily analytics should use `reader` only; the `lakehouse` writer account is for Dataflow and DDL operations.

### 7.7 Makefile Targets and Overridable Variables

| Target | Purpose | Notes |
| --- | --- | --- |
| `make tf-init` / `tf-plan` / `tf-apply` / `tf-destroy` | Terraform lifecycle | `tf-destroy` keeps the data bucket (`force_destroy=false`) |
| `make bootstrap` | Create BigLake catalog, generate both password versions, publish batch scripts | Idempotent |
| `make kubeconfig` | Fetch GKE credentials | — |
| `make secrets` | Sync `clickhouse-credentials` from Secret Manager | Depends on `kubeconfig` |
| `make pin-images` | Resolve image digests into `charts/clickhouse/values.yaml` | Needs internet |
| `make helm-install` | `helm upgrade --install clickhouse ... --wait --timeout 15m` | Depends on `secrets`; add `VALUES_FILE=charts/clickhouse/values-prod.yaml` in production |
| `make ddl` | Apply `sql/clickhouse/001_init.sql` | Depends on `kubeconfig`; `ON CLUSTER` |
| `make publish-batch` | Publish `bronze_to_iceberg.py`, `iceberg_maintenance.py` to GCS | — |
| `make stream-deploy` | Submit the Dataflow streaming job | Needs local `import apache_beam` |
| `make stream-update` | In-place update with `--update` (same name) | Compatible changes |
| `make batch-run` | Trigger the daily batch workflow (bronze → Iceberg) | Idempotent |
| `make maintenance-run` | Trigger the maintenance workflow | — |
| `make publish-example` | Publish `orders_gold.py` to `gs://<bucket>/pipelines/` | — |
| `make e2e-schema` | Apply `examples/orders-realtime/sql/001_orders_schema.sql` | Depends on `kubeconfig` |
| `make e2e-produce` | Run the production producer | Needs `google-cloud-pubsub` |
| `make gold-run` | Run the gold job (`GOLD_WORKFLOW_DATA`) | Needs silver data for the day |
| `make e2e-verify` | Read-only verification | Supports `E2E_ARGS="--wait"`; `SKIP_FRESHNESS=1` skips the freshness check |
| `make e2e-run` | Chain: `e2e-schema publish-example` + produce + verify (`--wait`) + wait for flush + `batch-run` + `gold-run` + verify (`SKIP_FRESHNESS=1`) | Tune the wait via `BATCH_FLUSH_WAIT` (default 90s) |
| `make smoke` | Publish a test event | — |
| `make test` / `make lint` / `make cve` | Unit tests / static checks / dependency CVE gate | — |

Overridable variables (`VAR=value` on the command line; defined at the top of [Makefile](../../../Makefile) or in the E2E section):

| Variable | Default | Meaning |
| --- | --- | --- |
| `PROJECT_ID` | `gcloud config get-value project` | GCP project |
| `REGION` / `ZONE` / `ENVIRONMENT` | `asia-east1` / `asia-east1-a` / `dev` | Region, zone, environment name (affects all resource names) |
| `BUCKET` | `<project>-lakehouse-<env>` | Data bucket and GCS prefix root |
| `NAMESPACE` / `RELEASE` | `lakehouse` / `clickhouse` | ClickHouse namespace and Helm release name |
| `CATALOG_ID` | `lakehouse` | BigLake catalog / Iceberg catalog name |
| `VALUES_FILE` | empty (default values) | Set to `charts/clickhouse/values-prod.yaml` in production |
| `STREAM_JOB_NAME` / `STREAM_MAX_WORKERS` / `STREAM_WORKER_MACHINE_TYPE` / `STREAM_DISK_GB` | `lakehouse-<env>-stream-ingest` / `2` / `n1-standard-2` / `30` | Dataflow job and resources |
| `GOLD_DATE` | UTC today (`date -u +%F`) | Gold target date |
| `E2E_ORDERS` | `1000` | Orders to produce |
| `E2E_RATE` | `500` | Orders per second |
| `E2E_ARGS` | empty | Extra args to `verify_e2e.sh` (`--wait`) |
| `BATCH_FLUSH_WAIT` | `90` | Seconds `e2e-run` waits for Dataflow's 60s window to flush bronze before `batch-run` |

### 7.8 Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `e2e-schema` errors or times out | DDL already applied (`IF NOT EXISTS` is idempotent); ClickHouse pod not ready; Keeper lacks quorum | `kubectl -n lakehouse get pods`; confirm Keeper Ready; [docs/operations.md](../../../docs/operations.md) §7.2 |
| `e2e-verify` says "需要先执行 make ddl 与 make e2e-schema" | Fewer than 3 of `lakehouse.events/orders/order_paid` exist | Run `make ddl` then `make e2e-schema` |
| `e2e-verify --wait` times out (terminal orders short) | Dataflow job down, too few workers, ClickHouse write failures, producer failures | Check `gcloud dataflow jobs list`, worker ERROR logs, row counts in `orders`; see Chapter 11 |
| `events_failed > 0` (producer exit 1) | Topic missing, ADC identity lacks publisher permission, extreme flow-control blocking | Check `gcloud pubsub topics list` and the ADC account's `roles/pubsub.publisher` |
| `e2e-verify` step 4 says `freshness_lag_seconds > 120` | More than 2 minutes passed since production (idle), Dataflow stopped, ClickHouse unwritable | Re-run `make e2e-produce` and verify immediately; for a re-check after long idle, set `SKIP_FRESHNESS=1`; if still failing, use operations §7.2/§7.3 |
| `gold-run` fails: "no order metrics for ... in lakehouse.silver.events" | Silver has no data for the day (`batch-run` not run, or bronze window not closed yet) | `sleep 90 && make batch-run` then retry; confirm new files under `gs://$BUCKET/bronze/events/` |
| `gold-run` fails: "--table must be <catalog>.<namespace>.<table>" or catalog mismatch | A manual `gcloud workflows run` passes `--table` with a prefix different from `--catalog` (the Makefile keeps both aligned via `$(CATALOG_ID)`) | Ensure `--table=$(CATALOG_ID).gold.daily_order_metrics` and `--catalog=$(CATALOG_ID)` share the same catalog prefix |
| Dataflow `ClickHouseWriter` cannot connect | Empty `CLICKHOUSE_HOST` (ILB IP not allocated), ILB and workers in different VPCs, unreadable password Secret | `kubectl -n lakehouse get svc clickhouse` for the IP; check `lakehouse-streaming` `secretAccessor`; operations §7.3 |
| `helm-install` times out | ClickHouse node pool too small (taint blocks scheduling), PVC unbound, probe failures (password Secret mismatch) | `kubectl -n lakehouse describe pod`, `get pvc`, `logs -c clickhouse`; keep `clickhouse_min_nodes ≥ 2` in production |

---

## 8. Production Deployment Shape (GKE Continuous-Traffic Producer)

Dev and drills use `make e2e-produce` to send 1,000 orders once from a laptop; in production, the `orders-producer` Deployment on GKE generates continuous traffic (or real business services replace it).

### 8.1 Build, Push, and Supply-Chain Governance

`examples/orders-realtime/producer/Dockerfile`:

```dockerfile
# In production pin the base image to a digest, e.g.:
#   FROM python:3.12-slim-bookworm@sha256:<digest>
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin producer
COPY --chown=10001:10001 order_event_producer.py ./
USER 10001

ENTRYPOINT ["python", "/app/order_event_producer.py"]
```

| Item | Current state | Production requirement |
| --- | --- | --- |
| Base image | `python:3.12-slim-bookworm` (tag) | Pin digest `python:3.12-slim-bookworm@sha256:...`; update via Renovate/Dependabot or manually |
| Dependencies | `requirements.txt` pins only `google-cloud-pubsub==2.44.1` | Generate a hashed lock with `pip-compile --generate-hashes` and install with `--require-hashes` |
| Runtime user | `uid/gid 10001`, no home, nologin | Matches Pod `runAsUser: 10001`, `runAsGroup: 10001`; non-root |
| Entrypoint | `ENTRYPOINT ["python", "/app/order_event_producer.py"]` | Slim base has no shell tooling — smaller attack surface; with `readOnlyRootFilesystem` only `/tmp` is writable |
| Registry | Artifact Registry `asia-east1-docker.pkg.dev/<project>/lakehouse` (created by Terraform) | Push triggers Artifact Analysis scanning; confirm no high/critical vulnerabilities before release |
| Digest pinning | Manifest uses a tag placeholder `...:1.0.0` | Replace with `@sha256:<digest>` (`gcloud artifacts docker images describe ... --format=json`) and record it |
| Signing/admission (optional) | `enable_binary_authorization=false` | After configuring attestations set `enable_binary_authorization=true` ([infra/variables.tf](../../../infra/variables.tf), [infra/gke.tf](../../../infra/gke.tf)) |

Build and push (same commands as [examples/orders-realtime/README.md](../../../examples/orders-realtime/README.md)):

```bash
PROJECT_ID=$(gcloud config get-value project)
REGION=asia-east1
REPO="${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse"

# The repository is created by Terraform; the create call below is an idempotent fallback
gcloud artifacts repositories create lakehouse --repository-format=docker \
  --location="$REGION" --project="$PROJECT_ID" 2>/dev/null || true
gcloud auth configure-docker "${REGION}-docker.pkg.dev"

docker build -t "${REPO}/orders-producer:1.0.0" examples/orders-realtime/producer
docker push "${REPO}/orders-producer:1.0.0"

# Inspect the digest and vulnerability scan results
gcloud artifacts docker images describe "${REPO}/orders-producer:1.0.0" \
  --project="$PROJECT_ID" --format='value(image_summary.digest)'
gcloud artifacts docker images scan "${REPO}/orders-producer:1.0.0" \
  --location="$REGION" --project="$PROJECT_ID" --format=json | head -n 40
gcloud artifacts docker images list-vulnerabilities \
  "${REPO}/orders-producer@sha256:<digest>" --location="$REGION" --format=json
```

### 8.2 GSA and Workload Identity

The producer needs only `roles/pubsub.publisher` and **no static keys**; the pod uses the GSA through the annotated KSA.

```bash
# 1) Create the GSA
gcloud iam service-accounts create orders-producer --project="$PROJECT_ID"

# 2) Grant publish permission only
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:orders-producer@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/pubsub.publisher"

# 3) Bind KSA lakehouse/orders-producer to the GSA
gcloud iam service-accounts add-iam-policy-binding \
  "orders-producer@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/iam.workloadIdentityUser" \
  --member="serviceAccount:${PROJECT_ID}.svc.id.goog[lakehouse/orders-producer]"
```

> These steps are **manual**: `infra/iam.tf` does not provision `orders-producer` (Terraform manages six platform SAs). To bring it under IaC, add the three resources to `infra/iam.tf` (extension). Workload Identity requires the cluster `workload_identity_config` and node-pool `GKE_METADATA` mode, both configured in [infra/gke.tf](../../../infra/gke.tf).

### 8.3 `k8s/producer-deployment.yaml` Breakdown and Replacement Points

| Resource / field | Current value | Required before going live |
| --- | --- | --- |
| `ServiceAccount` `lakehouse/orders-producer` | annotation `iam.gke.io/gcp-service-account: orders-producer@PROJECT_ID.iam.gserviceaccount.com` | Replace `PROJECT_ID` with the real project |
| `Deployment.spec.replicas` | `2` | Tune by traffic (§8.4) |
| `serviceAccountName` | `orders-producer` | Keep equal to the KSA name (WI binding uses `namespace/ksa`) |
| `terminationGracePeriodSeconds` | `60` | Matches graceful shutdown (in-flight futures usually drain in milliseconds); consider 90–120 under extreme backpressure |
| Container `image` | `asia-east1-docker.pkg.dev/PROJECT_ID/lakehouse/orders-producer:1.0.0` | Replace `PROJECT_ID`; pin digest in production |
| Container `args` | `--project=$(PROJECT_ID) --topic=$(TOPIC) --orders=0 --rate=$(ORDERS_PER_SECOND) --refund-rate=0.05 --cancel-rate=0.02` | Kubernetes expands `$(...)` from container `env`; do not remove those two env vars |
| `env` | `PROJECT_ID=PROJECT_ID` (placeholder), `TOPIC=lakehouse-prod-events-raw`, `ORDERS_PER_SECOND=100` | Replace `PROJECT_ID`; confirm the topic matches the target environment (`lakehouse-prod-events-raw` for prod, change to `lakehouse-dev-events-raw` for dev) |
| `resources` | requests `250m/256Mi`, limits `1 CPU/512Mi` | 100 orders/s ≈ 303 events/s with a small memory footprint; tune by `events_failed` and CPU usage |
| Pod `securityContext` | `runAsNonRoot: true`, `runAsUser/Group: 10001`, `seccompProfile: RuntimeDefault` | Keep; matches the image's `producer` user |
| Container `securityContext` | `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]` | Keep |
| `volumeMounts` / `volumes` | `/tmp` emptyDir | For Python runtime temp files; keep |
| No `livenessProbe` / `readinessProbe` | — | No HTTP port; could add an `exec` probe (e.g., `pgrep -f order_event_producer`), but slim images may lack `pgrep` |
| NetworkPolicy | none | Dataplane V2 is enabled; optionally allow egress only to DNS and Google API ranges (extension) |

```bash
# Replace placeholders and apply (sed is illustrative; use Kustomize/Helm rendering in production)
sed -e "s/PROJECT_ID/${PROJECT_ID}/g" \
    -e "s|lakehouse-prod-events-raw|lakehouse-${ENVIRONMENT}-events-raw|g" \
    examples/orders-realtime/k8s/producer-deployment.yaml > /tmp/orders-producer.yaml
# Also pin the image to a digest before applying:
#   image: asia-east1-docker.pkg.dev/<project>/lakehouse/orders-producer@sha256:<digest>
kubectl apply -f /tmp/orders-producer.yaml
kubectl -n lakehouse rollout status deployment/orders-producer --timeout=120s
kubectl -n lakehouse get pods -l app.kubernetes.io/name=orders-producer -o wide
```

> Keep the placeholders in the committed example manifest (it doubles as documentation); deploy from a rendered copy so real project IDs and secrets never enter the example file.

### 8.4 Sizing, HPA, PDB, and Anti-Affinity

| Item | Current (manifest) | Production recommendation | Reason |
| --- | --- | --- | --- |
| Replicas | 2 | 2–3 (stateless) | Two replicas tolerate one pod eviction; each sends 100 orders/s, so 2 replicas = 200 orders/s ≈ 606 events/s ≈ 57% of the 1,060 events/s peak; raise as needed |
| HPA | none | Optional: CPU-based (e.g., >60%) or custom metrics | The producer is rate-limited (`--rate` fixed), so CPU does not scale linearly with throughput; scale throughput by `ORDERS_PER_SECOND` instead — HPA would only add replicas that each keep sending at the same fixed rate |
| PDB | none | `minAvailable: 1` (or none if brief shedding is fine) | Prevents node maintenance from evicting all replicas; a producer can shed load briefly — it is not strictly consistent |
| Anti-affinity / topology spread | none | `topologySpreadConstraints` (`topologyKey: kubernetes.io/hostname`, `maxSkew: 1`, `whenUnsatisfiable: ScheduleAnyway`) | The general pool autoscales 1–3 nodes; spread 2 replicas across nodes |
| `priorityClassName` | none | Optional high-priority class | Avoid being evicted first when competing with batch workloads |
| Update strategy | default RollingUpdate (25%/25%) | Keep; `revisionHistoryLimit: 3` already set | Combined with graceful shutdown, zero failed publishes |
| Mode | `--orders=0` (continuous) + `--rate=100`/pod | Tune via `ORDERS_PER_SECOND`; raise before campaigns and watch CPU and `events_failed` | The pending queue plus `BLOCK` flow control backpressure automatically, but a very high `--rate` accumulates backlog |
| Probes (optional) | none | Lightweight `exec` startup probe (e.g., `python -c "import os; os.kill(1, 0)"`) | Avoid marking "no HTTP port" as unhealthy |

### 8.5 Graceful Rollout

```mermaid
sequenceDiagram
    autonumber
    participant OPS as kubectl / CI
    participant K8S as Deployment controller
    participant P1 as orders-producer old pod
    participant P2 as orders-producer new pod
    participant PS as Pub/Sub topic lakehouse-prod-events-raw

    OPS->>K8S: kubectl set image / apply (new digest)
    K8S->>P2: create new pod (KSA to GSA via Workload Identity)
    P2->>PS: build PublisherClient, start publishing at rate
    K8S->>P1: terminate old pod: remove from endpoints and send SIGTERM
    P1->>P1: request_stop() sets stop_event, stop generating new orders
    P1->>PS: finally waits for all pending futures (result(timeout=120))
    Note over P1,PS: all in-flight messages acknowledged before exit, zero failed publishes
    P1->>K8S: process exits 0, pod terminates within terminationGracePeriodSeconds=60
    K8S-->>OPS: rollout status: deployment "orders-producer" successfully rolled out
```

Rollback: `kubectl -n lakehouse rollout undo deployment/orders-producer`. Because the producer is stateless and events are idempotent, rollback does not corrupt data (duplicate `order_id`/`event_id`s are deduplicated downstream; pass a different `--run-id` if you want fresh orders).

### 8.6 Network and Security Posture (Producer View)

| Dimension | Current state | Explanation |
| --- | --- | --- |
| Identity | Workload Identity (KSA `lakehouse/orders-producer` → GSA `orders-producer`) | No JSON keys, no static credentials; no `GOOGLE_APPLICATION_CREDENTIALS` file in the pod |
| Permissions | `roles/pubsub.publisher` only | Cannot read subscriptions, secrets, or write GCS; compromise is limited to "publish to this topic" |
| Image pull | Node SA `lakehouse-nodes` has `roles/artifactregistry.reader` | No `imagePullSecrets` needed |
| Egress | Private nodes via Cloud NAT; general pool is Spot | `private_ip_google_access=true` routes Pub/Sub over Google's private path; NAT is for image pulls etc. |
| Container security | Non-root, read-only root filesystem, drop ALL, seccomp RuntimeDefault | Hard to persist or escalate even if exploited |
| Audit | Publish operations auditable with Data Access logs (must be enabled; not guaranteed by default) | Enable Cloud Audit Logs per compliance ([docs/security.md](../../../docs/security.md) §6) |
| Resource isolation | General pool (Spot) | The producer can be interrupted and restart; unconsumed data stays in Pub/Sub for 7 days; use non-Spot for stricter availability (do not co-locate with ClickHouse) |

---

## 9. Observability, Alerting, and Data Quality

### 9.1 SLI / SLO Definitions and Measurement Sources

```mermaid
flowchart LR
    subgraph SIG["Signal sources"]
        S1["Pub/Sub<br/>num_undelivered_messages<br/>oldest_unacked_message_age"]
        S2["Dataflow<br/>System Lag / Backlog /<br/>worker count / step errors"]
        S3["ClickHouse GMP<br/>FailedInsertQuery<br/>ReplicasMaxAbsoluteDelay<br/>MaxPartCountForPartition<br/>Query concurrency"]
        S4["Data SQL<br/>freshness / zero amount /<br/>duplicate ratio / terminal count / GMV"]
        S5["Dataproc / Workflows<br/>execution status and duration"]
    end
    subgraph ALERT["Alerts (infra/monitoring.tf + extensions)"]
        A1["events DLQ has messages<br/>DLQ undelivered > 0 (immediate)"]
        A2["stream subscription backlog high<br/>> stream_backlog_alert_threshold for 5m"]
        A3["extension: freshness > 60s<br/>extension: FailedInsertQuery rate > 0<br/>extension: workflow failure"]
    end
    subgraph ACTION["Actions"]
        R1["docs/operations.md §7.1<br/>DLQ triage and replay"]
        R2["§7.4 backlog handling / §5.4 scaling"]
        R3["§7.2 ClickHouse health<br/>§7.3 Dataflow failure"]
        R4["verify_e2e.sh / reconciliation SQL"]
    end
    S1 --> A1 --> R1
    S1 --> A2 --> R2
    S2 --> A2
    S3 --> A3 --> R3
    S4 --> A3 --> R4
    S5 --> A3 --> R4
```

| SLO | SLI definition | Source | Target | Alert (existing / proposed) |
| --- | --- | --- | --- | --- |
| Real-time freshness | `dateDiff('second', max(ts), now64(3))` (while traffic flows) | ClickHouse query / custom check | P95 ≤ 15 s, P99 ≤ 60 s | Proposed: > 60 s for 5 minutes |
| Delivery completeness | `1 - (DLQ msgs + GCS dead-letter files) / produced` | Pub/Sub metrics + GCS object count | ≥ 99.99% | Existing: DLQ undelivered > 0 |
| Backlog | `num_undelivered_messages` | Pub/Sub metrics | < 1,000 | Existing: > `stream_backlog_alert_threshold` (default 10000) for 300 s |
| Write reliability | `rate(ClickHouseProfileEvents_FailedInsertQuery[5m])` | GMP (9363 `/metrics`) | 0 (< 0.1%) | Proposed: > 0 for 2 minutes |
| Replication health | `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay`, `is_readonly` | GMP + `system.replicas` | delay < 10 s; `is_readonly = 0` | Proposed: delay > 30 s |
| Merge health | `ClickHouseAsyncMetrics_MaxPartCountForPartition` | GMP + `system.parts` | < 300 per partition | Proposed: > 300 persistently |
| Order state completeness | Terminal orders / produced orders | `verify_e2e.sh --wait` | 100% within 60 s | Existing: `verify_e2e.sh` timeout failure (`WAIT_TIMEOUT=180`) |
| Amount invariant | Zero-amount paid-class orders | SQL | 0 | Existing: non-zero exit in `verify_e2e.sh`; query 6 in `002` |
| Gold timeliness | Daily `gold` partition rows > 0 and `updated_at` today | gold table query | by 04:00 UTC | Proposed: scheduled check + workflow failure alert |
| Gold reconciliation | gold `orders_paid` vs ClickHouse same-day deduplicated paid orders | cross-layer SQL | < 0.5% | Proposed: end-of-day reconciliation task |

### 9.2 Metric Catalog (by Layer)

| Layer | Metric | Where to see it | Meaning / threshold |
| --- | --- | --- | --- |
| Pub/Sub | `subscription/num_undelivered_messages` | Cloud Monitoring / `gcloud pubsub subscriptions describe` | Backlog count; watch at >1,000, alert at >10,000 for 5 min |
| Pub/Sub | `subscription/oldest_unacked_message_age` | Cloud Monitoring | Age of the oldest unacked message (s); closer to latency than count; propose alert > 60 s |
| Pub/Sub | `subscription/expired_ack_deadline_message_count` | Cloud Monitoring | Ack-deadline (60 s) expirations; spikes mean slow processing or worker failure |
| Pub/Sub | DLQ subscription `num_undelivered_messages` | Cloud Monitoring | Current alert condition > 0; any non-zero needs triage |
| Dataflow | System Lag | Console job page / Monitoring | Current max data staleness; watch at > 30 s |
| Dataflow | Backlog (bytes/s) | Console | Backlog vs processing rate; drives scaling |
| Dataflow | Worker count vs `max_num_workers` | Console / Monitoring | Hitting the cap means raising `STREAM_MAX_WORKERS` or the machine type |
| Dataflow | `dataflow_step` ERROR logs | Cloud Logging | `ClickHouseWriter` connection/insert failures |
| ClickHouse | `ClickHouseProfileEvents_FailedInsertQuery` | GMP via `PodMonitoring` | Insert failure rate; alert > 0 |
| ClickHouse | `ClickHouseProfileEvents_FailedSelectQuery` | GMP | Query failures (dashboard SQL errors, timeouts) |
| ClickHouse | `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay` | GMP | Max replica absolute delay (s) |
| ClickHouse | `ClickHouseAsyncMetrics_MaxPartCountForPartition` | GMP | Max parts per partition; persistently > 300 means investigate merges and insert frequency |
| ClickHouse | `ClickHouseMetrics_Query` | GMP | Current concurrent queries; compare with `max_concurrent_queries` |
| ClickHouse | `system.parts` / `system.replicas` / `system.query_log` | Inspection SQL | See [docs/operations.md](../../../docs/operations.md) §1 |
| GKE | Pod Ready / restarts / CPU / memory / PVC usage | GKE console / Monitoring | ClickHouse pod not ready, OOM, disk > 80% |
| Dataproc / Workflows | Execution status, duration, DCU | `gcloud workflows executions`, `gcloud dataproc batches` | Investigate failures; duration spikes hint at data volume or small files |
| Business | freshness, zero amount, terminal count, GMV | `verify_e2e.sh`, `002_dashboard_queries.sql` | See §9.4 |

### 9.3 Common Log Queries

```bash
# Dataflow worker errors (ClickHouseWriter failures, parse exceptions, etc.)
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50 --format='value(timestamp,textPayload)'

# Workflow execution errors
gcloud logging read 'resource.type="workflows.googleapis.com/Workflow" AND severity>=ERROR' --limit=20

# Dataproc batch driver logs
gcloud dataproc batches list --region="$REGION" --limit=10
gcloud dataproc batches describe <BATCH_ID> --region="$REGION"
gcloud logging read 'resource.type="dataproc_batch" AND severity>=ERROR' --limit=50

# ClickHouse / producer container logs
kubectl -n lakehouse logs clickhouse-server-0 -c clickhouse --tail=200
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=100
kubectl -n lakehouse logs clickhouse-keeper-0 --tail=100
```

### 9.4 Alert Policies and Runbook Mapping

| Alert (`infra/monitoring.tf`) | Condition (field by field) | Notification | Runbook | Drill |
| --- | --- | --- | --- | --- |
| `lakehouse-<env>: events DLQ has messages` | metric `pubsub.googleapis.com/subscription/num_undelivered_messages`, resource `pubsub_subscription`, `subscription_id = lakehouse-<env>-events-dlq-sub`, `> 0`, `duration 0s`, alignment 60s/`ALIGN_MAX` | `var.alert_notification_channel_ids` (empty by default; must be configured to notify) | [docs/operations.md](../../../docs/operations.md) §7.1; §11 drill D1 | D1 (bad messages → DLQ) |
| `lakehouse-<env>: stream subscription backlog high` | same metric, `subscription_id = lakehouse-<env>-events-stream`, `> stream_backlog_alert_threshold` (default 10000), `duration 300s` | same | operations §7.4; §5.4 tuning | D2 (drain/restart job), D3 (ClickHouse node failure) |

Proposed additional alerts (extensions, not in code): freshness > 60 s for 5 minutes (custom/log-based metric); `rate(ClickHouseProfileEvents_FailedInsertQuery[5m]) > 0`; `ClickHouseAsyncMetrics_ReplicasMaxAbsoluteDelay > 30`; workflow/batch failure via execution status log metric; amount-invariant failure from scheduled verification (uptime check or custom metric).

### 9.5 `verify_e2e.sh` Step by Step

```mermaid
sequenceDiagram
    autonumber
    participant U as make e2e-verify
    participant SM as Secret Manager
    participant CH as reader account queries via clickhouse-server-0
    U->>SM: gcloud secrets versions access latest<br/>lakehouse-dev-clickhouse-reader-password
    Note over U: read-only account, writer password never exposed
    U->>CH: [1/5] count of events/orders/order_paid in system.tables
    alt --wait passed and E2E_ORDERS > 0
        loop every SLEEP_SECONDS=5s until WAIT_TIMEOUT=180s
            U->>CH: countIf(status IN terminal) FROM orders FINAL<br/>uniqExact(order_id) FROM orders FINAL
            Note over U: break when terminal >= E2E_ORDERS, else fail on timeout
        end
    else
        Note over U: skip waiting ([2/5] skipped)
    end
    U->>CH: [3/5] uniqExact(order_id) orders, uniqExact(event_id) order_paid, sum(amount_cents)
    U->>CH: [4/5] dateDiff('second', max(ts), now64(3)) FROM events<br/>countIf(amount_cents=0) FROM orders FINAL WHERE status IN (paid, delivered, refunded)
    U->>CH: [5/5] status distribution + 5-minute GMV by country
    U-->>U: all checks pass, E2E VERIFY PASSED (exit 0), any failure exits non-zero
```

| Step | Query | Pass condition | Failure meaning |
| --- | --- | --- | --- |
| Env / secret | `PROJECT_ID` required; reader secret defaults to `lakehouse-<env>-clickhouse-reader-password` | secret readable | Missing secret (no `make bootstrap`) or no permission |
| [1/5] | `count() FROM system.tables WHERE database='lakehouse' AND name IN ('events','orders','order_paid')` | `= 3` | `make ddl` or `make e2e-schema` not run |
| [2/5] | `countIf(status IN ('delivered','refunded','cancelled')) FROM orders FINAL`; `uniqExact(order_id)` | `terminal >= E2E_ORDERS` (`--wait` and `E2E_ORDERS > 0`) | Data not complete: Dataflow stalled, ClickHouse write failure, producer failure; **note** this counts the whole table and can overcount across shards (§4.3) |
| [3/5] | `uniqExact(order_id) FROM orders FINAL`, `uniqExact(event_id) FROM order_paid FINAL`, `sum(amount_cents) FROM order_paid FINAL` | all `> 0` | Empty orders / missing payment events / bad amounts |
| [4/5] | Freshness `dateDiff('second', max(ts), now64(3)) FROM events`; zero amount `countIf(amount_cents = 0) FROM orders FINAL WHERE status IN ('paid','delivered','refunded')` | freshness `<= 120` s; zero amount `= 0` | Freshness failures usually mean > 2 minutes since the last production or a stalled pipeline; non-zero amount means a broken contract or payload |
| [5/5] | Status distribution + 5-minute GMV by country (indented TSV) | display only | — |

Script environment variables: `PROJECT_ID` (required), `ENVIRONMENT` (default `dev`), `NAMESPACE` (`lakehouse`), `RELEASE` (`clickhouse`), `CLICKHOUSE_READER_SECRET`, `WAIT_TIMEOUT` (180), `SLEEP_SECONDS` (5), `E2E_ORDERS` (0, no waiting when unset); only the first argument `--wait` is recognized.

Proposed hardening: change the terminal count to `uniqExactIf(order_id, status IN (...))` for multi-shard; scope the `--wait` count to the current run (filter by `created_at` after the start time or by `--run-id` prefix); make the freshness check relative to the last production time or skippable.

### 9.6 Additional Data-Quality Checks (Extensions)

1. **SQL assertions** (reader account; can be scheduled):

```sql
-- Assertion 1: only legal (status, version) pairs exist
SELECT count() AS illegal_pairs
FROM lakehouse.orders FINAL
WHERE NOT ((status = 'created' AND version = 1)
        OR (status = 'paid' AND version = 2)
        OR (status = 'cancelled' AND version = 2)
        OR (status = 'delivered' AND version = 3)
        OR (status = 'refunded' AND version = 4));        -- expected 0

-- Assertion 2: every paid order has a payment fact (last hour)
SELECT count() AS paid_without_fact
FROM lakehouse.orders FINAL AS o
LEFT ANTI JOIN lakehouse.order_paid FINAL AS p
  ON o.order_id = p.order_id AND p.paid_at >= now64(3) - INTERVAL 1 HOUR
WHERE o.status IN ('paid', 'delivered', 'refunded')
  AND o.updated_at >= now64(3) - INTERVAL 1 HOUR;       -- expected 0 (small-window distributed JOIN)

-- Assertion 3: duplicate rows (should be 0 after FINAL)
SELECT count() - uniqExact(event_id) AS duplicate_rows
FROM lakehouse.events FINAL
WHERE ts >= now64(3) - INTERVAL 10 MINUTE;              -- expected 0
```

2. **Gold row counts and timeliness** (after `make gold-run`, query the gold table with a Spark/SQL client):

```sql
SELECT metric_date, count() AS rows,
       sum(orders_created) AS created,
       sum(orders_paid) AS paid,
       sum(paid_amount_cents) AS paid_cents,
       sum(orders_paid) - sum(orders_delivered) AS paid_not_delivered,
       max(updated_at) AS last_refresh
FROM lakehouse.gold.daily_order_metrics
WHERE metric_date = DATE '2026-12-20'
GROUP BY metric_date;
-- constraints: created >= paid; paid_amount_cents >= 0; rows <= 15
```

3. **Cross-layer reconciliation (ClickHouse GMV vs Iceberg gold)** for the same UTC day and country/channel:

```sql
-- ClickHouse (reader account)
SELECT country, channel,
       uniqExact(order_id) AS orders_paid,
       sum(amount_cents)   AS paid_amount_cents
FROM lakehouse.order_paid FINAL
WHERE paid_at >= toDateTime64('2026-12-20 00:00:00', 3, 'UTC')
  AND paid_at <  toDateTime64('2026-12-21 00:00:00', 3, 'UTC')
GROUP BY country, channel
ORDER BY country, channel;
```

```text
# Iceberg gold (Spark SQL)
SELECT country, channel, orders_paid, paid_amount_cents
FROM lakehouse.gold.daily_order_metrics
WHERE metric_date = DATE '2026-12-20'
ORDER BY country, channel;
```

Reconciliation rule: full outer join on `(metric_date, country, channel)`; `orders_paid` difference should be 0 (or tiny differences from the ClickHouse 90-day TTL/backfill delay) and amounts should match exactly in cents. Differences above 0.5% mean investigating UTC day boundaries, ClickHouse merges still pending under `FINAL`, silver not yet merged (gold on stale data), or upstream replays crossing the date boundary.

4. **Why reconciliation is structurally affordable**: both layers derive from the same event contract with identical field semantics, so no complex mapping is needed. Once derived rules are introduced (FX conversion, net-of-refund amounts), both sides must use the same rule and version, and the "rule version" must be stored in gold or event metadata (§13.1).

---

## 10. Capacity Planning, Performance Tuning, and Cost

### 10.1 Formulas from Business Volume to Resources

```mermaid
flowchart LR
    A["Orders/day<br/>2,000,000"] --> B["Events/day<br/>= orders × 3.03<br/>= 6.06M"]
    B --> C["Average event rate<br/>= 6.06M / 86,400<br/>≈ 70 events/s"]
    B --> D["Peak event rate<br/>= 350 peak orders/s × 3.03<br/>≈ 1,060 events/s"]
    D --> E["Dataflow workers<br/>= ceil(peak / 300–600 per worker)<br/>2–4, choose 4 with headroom"]
    D --> F["ClickHouse insert frequency<br/>= 64 buckets / 2s buffer<br/>≈ 32/s, 16/s per shard"]
    B --> G["bronze daily growth<br/>= 6.06M × 100–150 B<br/>≈ 0.6–1.0 GB/day"]
    G --> H["GCS: 30d STANDARD,<br/>NEARLINE, 90d COLDLINE"]
    B --> I["ClickHouse 90d logical<br/>= 6.06M × 90 × 100 B<br/>≈ 55 GB"]
    I --> J["Physical = logical × replicas(2)<br/>PVC 500Gi × 4 pods"]
```

| Resource | Formula | Substitution | Result |
| --- | --- | --- | --- |
| Daily events | orders × E[events/order] | 2,000,000 × 3.029 | 6.058M |
| Average rate | daily events ÷ 86,400 | 6,058,000 ÷ 86,400 | ≈ 70 events/s |
| Peak rate | peak order rate × 3.03 | 350 × 3.03 | ≈ 1,060 events/s |
| Peak Pub/Sub billed throughput | peak rate × max(size, 1 KB) | 1,060 × 1 KB | ≈ 1.06 MB/s |
| Dataflow workers | ⌈peak ÷ per-worker throughput⌉ × 1.5–2 headroom | ⌈1060 ÷ 500⌉ × 2 ≈ 4 | `STREAM_MAX_WORKERS=4` (recalibrate on `n2-standard-4`) |
| bronze daily growth | daily events × compressed row size (100–150 B) | 6.06M × 100–150 B | 0.6–1.0 GB/day; 1,440 files/day |
| ClickHouse logical (90d) | daily events × 90 × 100 B + derived tables | 6.06M × 90 × 100 B + derived | ~90–130 GB |
| ClickHouse physical | logical × replicas(2) ÷ shards(2) × safety(1.5 for merge workspace and uncollected TTL) | 110 GB × 2 ÷ 2 × 1.5 | ≈ 165 GB/pod → `500Gi` PVC ≈ 3× headroom |
| ClickHouse pod memory | query working set + merges + dictionaries + concurrency | short-window queries far below full data | requests 8 GiB / limits 24 GiB (production overlay); watch merge peaks |
| ClickHouse CPU | 16 inserts/s/shard + queries | 4 inserts/s per shard + dashboards | requests 2 / limits 6 cores; `max_server_memory_usage_to_ram_ratio=0.8` |
| Keeper | 3 replicas (quorum of 2) | tiny metadata | 500m/1Gi requests, 20Gi PVC each |
| Gold rows/day | countries × channels present | ≤ 5 × 3 | ≤ 15 rows/day |
| GCS storage tiers | STANDARD ≤ 30d, NEARLINE 30–90d, COLDLINE > 90d | 0.8 GB/day | bronze 90d ≈ 72 GB; 1 year ≈ 292 GB |

### 10.2 Component Sizing Recommendations

| Component | Dev default | Production overlay / recommendation | Note |
| --- | --- | --- | --- |
| ClickHouse server | 1 shard × 1 replica, 100Gi, req 1/4Gi, lim 3/12Gi | 2 shard × 2 replica, 500Gi, req 2/8Gi, lim 6/24Gi, PDB `minAvailable: 2`, `PodMonitoring` on, `loadBalancerSourceRanges: 10.0.0.0/8` | Single shard is for dev only; replicas give HA and read scaling, shards give write parallelism |
| Keeper | 1 replica, 10Gi | 3 replicas, 20Gi, req 500m/1Gi, lim 2/2Gi | Tolerates one node failure |
| ClickHouse node pool | `n2-standard-4`, min 1 / max 3, non-Spot, taint `workload=clickhouse` | `clickhouse_min_nodes=2` (README production differences); scale with pods | At most 2 server pods per node (2×2=4 vCPU requests) → 4 pods need ≥ 2 nodes; 3 nodes with Keeper recommended |
| general node pool | `e2-standard-2`, Spot, min 1 / max 3 | Adjust per producer/auxiliary load | Hosts producer pods (2 × 250m requests) easily |
| Dataflow | `max_num_workers=2`, `n1-standard-2`, 30GB | `max_num_workers=4`–`8`, optionally `n2-standard-4` | `make stream-deploy STREAM_MAX_WORKERS=4 STREAM_WORKER_MACHINE_TYPE=n2-standard-4` |
| Dataproc Serverless | runtime 2.3 (Spark 4.0), Iceberg 1.10.1 | Keep; batch resources are automatic (not explicitly set) | Daily batch 1–3 min, gold 1–3 min |
| GCS | STANDARD + lifecycle tiering + versioning (keep 3 non-current versions) | Keep | `bronze/` tiering; `temp/` deleted after 7 days |
| Pub/Sub | 7-day retention, ack 60 s, retry 1–60 s, DLQ 5 attempts | Keep | Throughput far below quotas (MB/s class for a single topic; see the official quotas page) |

### 10.3 Write Parts Pressure and Materialized-View Tuning

ClickHouse merges parts in the background; more frequent small batches create more parts and merge load, and if merges cannot keep up you hit "Too many parts" (inserts delayed or rejected). The order example's write profile:

| Metric | Calculation | Value | Meaning |
| --- | --- | --- | --- |
| Events per window | peak 1,060/s × 4 s | ≈ 4,240 | 4 s window cluster-wide |
| Events per bucket per window | 4,240 ÷ 64 buckets | ≈ 66 | Far below `batch_size=5000`; never triggers by size |
| Trigger | `max_buffering_duration_secs=2.0` timer | once per bucket per 2 s | At low volume a bucket may hold a few rows or none; only non-empty batches emit |
| Inserts cluster-wide | 64 buckets × (1/2s) × active-bucket ratio | ≤ ≈ 32/s under sustained full-window traffic | ~16/s per shard |
| Rows per insert | 66 averaged over a window | tens of rows | Typical "small part" |
| Unmerged part growth per shard | 16/s × 86,400 s × headroom | theoretically huge, much lower after merges | Monitor `MaxPartCountForPartition` and `system.parts` |
| Target | active parts per partition < 300 (alert line) | `ClickHouseAsyncMetrics_MaxPartCountForPartition` | Intervention needed if persistent |

Tuning in order of preference:

1. Observe before tuning: `SELECT table, partition, count() AS parts, sum(rows) FROM system.parts WHERE active GROUP BY table, partition ORDER BY parts DESC LIMIT 20;` ([docs/operations.md](../../../docs/operations.md) §1).
2. Reduce insert frequency: `--clickhouse_shards=16` (64 buckets → 16 buckets, one quarter of the inserts, 4× rows per bucket, lower write parallelism); or raise `--clickhouse_max_buffering_seconds` to 4 s (latency +2 s, parts halved). Both parameters exist in `ingest.py`; pass them by editing `STREAM_ARGS` in the Makefile or appending them on the command line, then `stream-deploy`/`stream-update` (run-parameter changes are normally compatible).
3. Reduce per-batch insert cost: lowering `--clickhouse_batch_size` (e.g., 2000) shortens single inserts, but at this volume the cap is not reached, so the gain is minimal.
4. Write side: `insert_distributed_sync=1` guarantees visibility; if parts pressure comes from Distributed fan-out on `events_local`, adding shards splits it linearly.
5. Table level: `index_granularity=8192` is a reasonable default; `orders_local` is the smallest table with single-key lookups and needs no extra skipping indexes. If slow queries by `country/channel` appear later, consider projections or aggregate tables (extension).
6. Merge settings (`parts_to_delay_insert`, `max_parts_in_total`, etc.) are generally fine at defaults; **do not tune ClickHouse internal merge settings without evidence** — start with insert frequency and shard count.
7. If TTL or partition cleanup for `orders`/`order_paid` is added (extension), monthly `DROP PARTITION` is cheaper than row-level TTL deletes.

### 10.4 Gold Job Runtime and Tuning

| Factor | Estimate | Impact |
| --- | --- | --- |
| Read volume | Day partition of silver: 6.06M rows ≈ 0.6–1.0 GB Parquet | 10–30 s (including 30–60 s Spark startup) |
| Dedup and parse | `dropDuplicates(event_id)` (2–4 partition shuffle) + `from_json` | 10–30 s |
| Aggregation | `countDistinct` on two columns (`order_id`, `user_id`) over ~15 country/channel groups | Distinct aggregation is the main shuffle cost; ~30–90 s on 2–4 DCU for 6M rows |
| MERGE | Target ≤ 15 rows/day, partition metadata read/write | Seconds |
| Read-back | One partition (≤ 15 rows) | Seconds |
| Total | 1–3 minutes (3–5 min on a cold first run) | Scales with the day partition size; 90-day backfill = 90 invocations |

Tuning notes:

- At 50M orders/day (×25 events, ~150M rows/day), gold is still tiny (15 rows); the bottleneck becomes the silver partition scan and distinct shuffle. Filter by `event_type` before parsing, or replace `countDistinct` with dedup on `(country, channel, event_type, order_id)` then `count` to shrink internal state; consider wide date ranges (multiple days per run) to amortize Spark startup.
- `batch-run`'s `--lookback-hours=24`: each run scans bronze files modified in the last 24 hours and MERGEs deduplicated rows; volume ≈ one day of growth. If upstream delay is significant, raise to 48/72 at linear scan cost.
- `iceberg_maintenance.py`: `rewrite_data_files` with `min-input-files=5` and 128 MB target runs weekly. As daily file counts grow (1,440 bronze files → silver small files depend on Spark output partitions), consider moving maintenance to daily (extension).

### 10.5 Cost Drivers and Monthly Estimate (Illustrative)

> **Price disclaimer**: unit prices below are **illustrative assumptions** (asia-east1, on-demand/Spot mix, 2026 order of magnitude) used to teach how to decompose cost drivers. Real bills must be verified against the [Google Cloud pricing page](https://cloud.google.com/pricing) and your Billing reports. Region, committed-use discounts, free tiers, and campaign peaks change the result significantly.

| Cost item | Billing dimension | Assumed unit price (illustrative) | Usage assumption | Monthly estimate (illustrative) | Share |
| --- | --- | --- | --- | --- | --- |
| GKE ClickHouse node pool | node hours (n2-standard-4, on-demand) | ≈ $0.24/node·h | 3 nodes × 730 h (2 shard × 2 replica + 3 Keeper need ≥ 3 nodes) | ≈ $526 | 55–60% |
| GKE general node pool | node hours (e2-standard-2, Spot) | ≈ $0.07/node·h | 2 nodes × 730 h | ≈ $102 | 10% |
| Dataflow streaming | worker vCPU·h + memory·h (incl. Streaming Engine/Shuffle, rough) | ≈ $0.11/worker·h (n1-standard-2 blended) | avg 2.5 workers × 730 h (2 by day, 4 at peak) | ≈ $200 | 20% |
| Pub/Sub | throughput (1 KB min per message) + egress | ≈ $40/TiB | 6.06M msgs/day × 30 × 1 KB ≈ 0.18 TiB | ≈ $7 (plus egress/retries ≈ $10–20) | 2–3% |
| GCS | storage (mixed STANDARD/NEARLINE/COLDLINE) + operations | ≈ $0.015/GB·month (blended) | ~300–400 GB active (90d bronze + 1y Iceberg) | ≈ $5–8 + ops ≈ $3 | 1% |
| Dataproc Serverless | DCU·h | ≈ $0.10/DCU·h (illustrative) | daily 10 DCU·min + gold 4 DCU·min ≈ 7 DCU·h/month | ≈ $1–5 | <1% |
| Cloud NAT | processed GB + gateway hours | ≈ $0.045/GB + $0.044/h | small egress (pip/image pulls) | ≈ $10–20 | 2% |
| Internal LoadBalancer | forwarding-rule hours | ≈ $0.025/h | 1 | ≈ $18 | 2% |
| Secret Manager / Artifact Registry / Logging / Monitoring | versions, storage, log ingestion | small | small | ≈ $5–20 | 2% |
| **Total** | — | — | — | **≈ $870–1,000/month** | 100% |

What the table teaches:

1. **Always-on compute (GKE nodes) dominates**: the ClickHouse pool is non-Spot for availability; optimize by right-sizing (no blind jump to n2-standard-8), trimming Keeper resources, and keeping the general pool on Spot.
2. **Dataflow is the second largest item**: `STREAM_MAX_WORKERS` is the cost knob; do not set the cap to 32 "for safety" — calibrate against Backlog and System Lag. Larger persistent state/windows cost more (`--clickhouse_window_seconds`).
3. **Storage is cheap but not free**: bronze lifecycle tiering, ClickHouse 90-day TTL, Iceberg snapshot expiry to bound metadata and small files; gold costs almost nothing.
4. **Assuming zero traffic is wrong**: an idle streaming job still keeps at least one worker, Pub/Sub is free at rest but GKE nodes bill continuously — which is why the docs recommend `make tf-destroy` for dev (the data bucket survives).
5. **Economies of scale**: at ×100 orders, Pub/Sub and GCS grow linearly; ClickHouse scales by adding shards/nodes; Dataflow scales via workers and machine type; the GKE node pool grows from 3 to 6–9 nodes (2 ClickHouse pods per node).

### 10.6 Scaling Procedures and Trade-offs

```mermaid
flowchart TD
    A["Need more capacity"] --> B{"Where is the bottleneck?"}
    B -->|"streaming throughput/backlog"| C["make stream-update<br/>STREAM_MAX_WORKERS=8<br/>or STREAM_WORKER_MACHINE_TYPE=n2-standard-4"]
    C --> C1{"Still backlogged?"}
    C1 -->|"yes"| D["ClickHouse write side:<br/>lower --clickhouse_shards frequency<br/>helm upgrade to add shards/nodes<br/>(docs/operations.md §6)"]
    B -->|"ClickHouse storage"| E["Online PVC expansion (CSI supports it)<br/>keep server.storage in sync<br/>review TTL and partition cleanup"]
    B -->|"ClickHouse read concurrency/HA"| F["helm upgrade server.replicas 2 to 3<br/>new pods sync from the same shard"]
    B -->|"batch slower"| G["Tune --lookback-hours, maintenance frequency<br/>or scale Dataproc resources / split partitions"]
    C --> H["Verify after change: System Lag, backlog,<br/>FailedInsertQuery, MaxPartCountForPartition"]
    D --> H
    E --> H
    F --> H
    G --> H
```

| Change | Command / configuration | Compatibility / risk | Rollback |
| --- | --- | --- | --- |
| Streaming workers and machine type | `make stream-update STREAM_MAX_WORKERS=8 STREAM_WORKER_MACHINE_TYPE=n2-standard-4` | Run-parameter change, usually in-place; consumption continues | `make stream-update` back to old parameters |
| Streaming topology (windows/buckets) | `gcloud dataflow jobs drain <JOB_ID>` then `make stream-deploy` | Incompatible update is rejected; Pub/Sub keeps messages 7 days during drain | Resubmit with old parameters |
| Add ClickHouse replicas | `helm upgrade clickhouse charts/clickhouse -n lakehouse -f charts/clickhouse/values-prod.yaml --set server.replicas=3 ...` | Rolling replacement by ordinal; PDB `minAvailable: 2` prevents double eviction; new replicas sync from the same shard | `helm rollback clickhouse -n lakehouse` |
| Add ClickHouse shards | Raise `server.shards` and expand the `clickhouse` pool (`clickhouse_min_nodes`/`max_nodes`, machine type) | New writes land on new shards; historical data is not rebalanced automatically — reshard or accept skew; DDL propagates via `ON CLUSTER` | Careful; requires a maintenance window (operations §6) |
| PVC expansion | GKE CSI `premium-rwo` online expansion + raise `server.storage` | Grow-only; verify the StorageClass allows expansion | Cannot shrink; back up and rebuild |
| bronze window/shards | Edit `STREAM_ARGS` or `ingest.py` defaults + drain/resubmit | Affects file counts; window changes may fail the compatibility check (topology change) | Drain + resubmit old parameters |
| Batch lookback | Edit `infra/variables.tf` `batch_lookback_hours` and `make tf-apply`; update Makefile `BATCH_ARGS` for manual runs | Scan volume grows linearly with window | Revert |
| Iceberg retention | `iceberg_retain_days` / `iceberg_retain_last_snapshots` (Terraform variables) | Too short loses time travel | Increase |
| TTL / partition cleanup (extension) | `ALTER TABLE ... MODIFY TTL ...` | Deletes old data; assess reconciliation/replay needs | Deleted partitions cannot be recovered; rebuild from bronze |

---

## 11. Reliability Drills (Fault-Injection Playbooks)

> Run all drills on **dev only**, record start/end times and baseline metrics (order totals, `events` row counts, gold rows). Confirm the system is back to baseline afterwards.

### 11.1 Drill Overview and Blast Radius

```mermaid
flowchart LR
    subgraph FAULTS["Fault injection"]
        F1["D1 bad messages<br/>(invalid JSON / poison)"]
        F2["D2 Dataflow drain/restart"]
        F3["D3 delete a ClickHouse pod"]
        F4["D4 run gold twice"]
        F5["D5 secret rotation"]
        F6["D6 producer SIGTERM"]
    end
    subgraph DETECT["Detection"]
        T1["GCS deadletter /<br/>DLQ undelivered > 0 alert /<br/>dataflow_step ERROR logs"]
        T2["System Lag, subscription backlog,<br/>verify_e2e --wait timeout"]
        T3["system.replicas is_readonly,<br/>ClickHouse pod Ready churn,<br/>verify failure"]
        T4["gold rows_for_date unchanged,<br/>updated_at refreshed"]
        T5["worker auth errors,<br/>FailedInsertQuery, DLQ alert"]
        T6["no publish failed in logs,<br/>exit code 0"]
    end
    subgraph RECOVER["Recovery"]
        R1["fix upstream, resend,<br/>idempotent absorption"]
        R2["make stream-deploy again,<br/>retention keeps messages"]
        R3["replica resync / rebuild PVC,<br/>single replica needs bronze backfill"]
        R4["no recovery needed<br/>(idempotency is the test)"]
        R5["add version, make secrets,<br/>restart ClickHouse, drain+resubmit"]
        R6["no recovery needed<br/>(zero failures on exit)"]
    end
    F1 --> T1 --> R1
    F1 --> T2
    F2 --> T2 --> R2
    F3 --> T3 --> R3
    F4 --> T4 --> R4
    F5 --> T5 --> R5
    F6 --> T6 --> R6
```

| Drill | Injection target | Blast radius | Expected business impact | Recovery time (experience) |
| --- | --- | --- | --- | --- |
| D1 bad messages | One/few messages | Only the bad messages; main path unaffected | None (verification should still pass; a poison variant causes DLQ and batch delay) | Immediate after fix/resend |
| D2 Dataflow drain/restart | The whole streaming job | Consumption pauses (Pub/Sub retains); bronze/ClickHouse writes pause | Dashboards stop updating (latency grows), no loss | Workers ready 1–3 min after resubmit; backlog drains at processing rate |
| D3 delete ClickHouse pod | One pod (dev single replica loses service) | One shard/whole cluster (dev); prod keeps the same-shard peer serving | Dev: brief write/query failures; prod: failover to peer replica, replication catches up | Depends on data size and replication queue |
| D4 gold rerun | Batch job | Only the gold partition for the date | None | Immediate |
| D5 secret rotation | ClickHouse writer account + Dataflow | Auth failures during rotation if ordered wrong; DLQ risk | Brief interruption or delay | Near-zero when done in the right order (messages buffered during drain) |
| D6 producer SIGTERM | One producer process/pod | That pod stops new publishes, in-flight finish | Production rate halves briefly (other replica continues) | Seconds |

### 11.2 D1: Bad Messages and Poison Pills (GCS Dead Letter / Pub/Sub DLQ)

**Goal**: verify neither dead-letter path blocks the main path, and both are detectable and replayable.

```bash
# Baseline
make e2e-verify E2E_ARGS="--wait" || true

# D1-A invalid JSON (goes to GCS deadletter, message is acked, never enters Pub/Sub DLQ)
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='{not-json'
# D1-B missing required field
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='{"event_id":"bad-1","event_type":"order_paid"}'
# D1-C oversized event_id (>256 chars)
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message="{\"event_id\":\"$(printf 'x%.0s' {1..300})\",\"event_type\":\"order_paid\",\"ts\":$(date +%s)000}"

# Wait one bronze/deadletter window (60 s), then inspect
sleep 70
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
gcloud storage cat "gs://${BUCKET}/deadletter/events/<latest>.jsonl" | head -n 3
```

Expected behavior (illustrative):

```text
{"error": "invalid JSON: Expecting property name enclosed in double quotes...", "raw": "{not-json"}
{"error": "missing required field: ts", "raw": "{\"event_id\":\"bad-1\",\"event_type\":\"order_paid\"}"}
{"error": "event_id exceeds 256 characters", "raw": "{\"event_id\":\"xxxx...\"..."}
```

- Detection: GCS dead-letter files (no built-in alert yet; consider object count/log-based metrics); `gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR'` should show no main-path errors.
- Blast radius: only these three messages; normal events keep flowing; none of them appear in `orders`/`order_paid`.
- Recovery: none needed; to process them, fix the message and republish to `${TOPIC}` (downstream is idempotent).
- Variant D1-D (transport dead letter / DLQ alert):

```bash
# 1) Make ClickHouse temporarily unwritable (dev: scale the single-replica StatefulSet down — dev only!)
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=0
sleep 3
# 2) Publish a normal event that must traverse the main path
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" \
  --message="{\"event_id\":\"dlq-drill-1\",\"event_type\":\"order_paid\",\"ts\":$(date +%s)000,\"source\":\"drill\",\"payload\":{\"order_id\":\"ord-drill-1\",\"user_id\":\"usr-000001\",\"status\":\"paid\",\"amount_cents\":1000,\"currency\":\"USD\",\"country\":\"US\",\"channel\":\"web\",\"created_at_ms\":$(date +%s)000,\"version\":2}}"
# 3) Watch Dataflow retries (60 s ack deadline, 1–60 s backoff, 5 attempts max, then DLQ within minutes)
sleep 240
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" --project "$PROJECT_ID" --limit=10 --auto-ack

# 4) Restore ClickHouse and wait for readiness
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=1
kubectl -n lakehouse rollout status statefulset/clickhouse-server --timeout=300s

# 5) Replay: pull DLQ messages (DATA is base64), decode, fix, and republish to the main topic
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" --project "$PROJECT_ID" --limit=5 --format=json
```

Expected: undelivered messages appear on the DLQ subscription and the `events DLQ has messages` alert fires (when notification channels are configured); after restoring ClickHouse and replaying, `verify_e2e.sh` passes again. Note that `dlq-drill-1` (a synthetic message with a valid `payload.order_id`) counts in `orders`/`order_paid`; use a throwaway environment or accept it.

### 11.3 D2: Dataflow Drain and Restart (Zero Data Loss)

**Goal**: verify that draining the old job and resubmitting loses no messages and converges (idempotently).

```bash
# 0) Baseline and job id
make e2e-verify E2E_ARGS="--wait" || true
JOB_ID="$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' | head -n 1)"
echo "JOB_ID=$JOB_ID"

# 1) Drain the old job (stops pulling, finishes windows and in-flight data, ends DRAINED)
gcloud dataflow jobs drain "$JOB_ID" --region="$REGION"
gcloud dataflow jobs describe "$JOB_ID" --region="$REGION" --format='value(currentState)'
# expected: RUNNING -> DRAINING -> DRAINED (1–5 minutes for windows to close)

# 2) While drained, publish a batch (proves the subscription buffer retains messages)
E2E_ORDERS=200 E2E_RATE=200 make e2e-produce
gcloud pubsub subscriptions describe "lakehouse-${ENVIRONMENT}-events-stream" --project "$PROJECT_ID" \
  --format='value(numUndeliveredMessages)'
# expected: undelivered messages > 0 (retained up to 7 days)

# 3) Resubmit the job (same job_name is allowed once the prior job is finished)
make stream-deploy
sleep 120
gcloud dataflow jobs list --region="$REGION" --status=active
# 4) Wait and verify
E2E_ORDERS=200 make e2e-verify E2E_ARGS="--wait"
```

Expected and pass criteria:

- The old job is `DRAINED` (not `CANCELLED`); undelivered messages rise during drain; after `make stream-deploy` the new job is `Running` and backlog drains to zero.
- **Zero-loss check**: compare unique `order_id` in `lakehouse.orders` before and after (`uniqExact(order_id) FROM orders FINAL`); it must only grow, and the delta must equal the 200 new orders; bronze files keep accumulating per window; `verify_e2e.sh --wait` passes.
- Blast radius: the whole real-time path pauses (dashboards stop updating); the offline path is unaffected.
- Detection: Dataflow job state, subscription backlog, `verify_e2e.sh --wait` timeout.
- Recovery: new job running plus backlog drainage; if drain hangs longer than expected, inspect `gcloud dataflow jobs describe --full` and follow operations §7.3.

### 11.4 D3: Delete a ClickHouse Server Pod (Replica Resync)

```bash
# Baseline: replication state and data volume
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_PW" --query "
SELECT database, table, is_readonly, queue_size, absolute_delay, total_replicas, active_replicas
FROM system.replicas"
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client \
  --user lakehouse --password "$CH_PW" --query "SELECT uniqExact(order_id) FROM lakehouse.orders FINAL"

# 1) Inject: delete the pod (StatefulSet recreates it with the same PVC)
kubectl -n lakehouse delete pod clickhouse-server-0
# 2) Observe
kubectl -n lakehouse get pods -l app.kubernetes.io/component=server -w
kubectl -n lakehouse describe pod clickhouse-server-0 | tail -n 20
```

| Topology | After deleting the pod | Recovery mechanism | Expected time |
| --- | --- | --- | --- |
| dev (1 shard × 1 replica, `server-0`) | Full outage: writes (Dataflow) and queries fail; Dataflow retries, does not ack, messages redeliver from Pub/Sub, possibly reaching DLQ after 5 attempts in extreme cases | StatefulSet recreates `server-0` bound to the original PVC (data intact, no resync needed); Keeper metadata recovers | Pod Ready in 1–3 min; backlog drains after |
| prod (2 shard × 2 replica) | Only that replica is unavailable; the same-shard peer (`server-1` or `server-3`) keeps reading/writing; PDB `minAvailable: 2` prevents rolling/eviction from taking out multiple | The new pod re-attaches the PVC and fetches missing parts from the same-shard peer's replication queue (`is_readonly=0`, `queue_size` rises then returns to 0) | Seconds to minutes depending on missing data; `absolute_delay` returns to 0 |

- Detection: `kubectl get pods`, `system.replicas` (`is_readonly` must be 0, `queue_size`/`absolute_delay` must not grow persistently), `verify_e2e` failure, rising `ClickHouseProfileEvents_FailedInsertQuery`, Dataflow ERROR logs.
- Blast radius: everything in dev; one replica in prod. If the PVC itself is corrupted (not just a pod delete), prod needs deleting the bad PVC and rebuilding (operations §3); dev needs a backfill from bronze.
- Recovery verification: `make e2e-verify E2E_ARGS="--wait"`; `system.parts` active counts normal; replication queue drains.
- Caution: do not delete the PVC in dev unless you intend to rehearse the backfill.

### 11.5 D4: Run the Gold Job Twice (Idempotent MERGE)

```bash
# Prerequisite: silver contains the target date (see §6.5). Use a fixed date for comparison.
GOLD_DATE=2026-12-20

# First run
make gold-run GOLD_DATE=$GOLD_DATE
# Inspect the [orders-gold] summary in the driver logs (workflow output or Cloud Logging)

# Second run: identical parameters
make gold-run GOLD_DATE=$GOLD_DATE

# Compare: rows and sums for the same partition must match; only updated_at changes
```

Expected:

```text
# first run
[orders-gold] merged=10 rows_for_date=10 orders_paid=978 paid_amount_cents=13291444
# second run
[orders-gold] merged=10 rows_for_date=10 orders_paid=978 paid_amount_cents=13291444
```

- Row count stays 10 (does not double); `updated_at` refreshes on the second run; no duplicate `(country, channel)` within the partition.
- Blast radius: only the gold partition for that date; silver/bronze/ClickHouse untouched.
- Detection: `rows_for_date` equals `merged`; compare metrics across runs; optional `SELECT metric_date, country, channel, count() FROM lakehouse.gold.daily_order_metrics GROUP BY ALL HAVING count() > 1` returns nothing.
- Recovery: none needed. If a backfill changed inputs, the rerun yields the latest values, as intended.
- Extension: run with `--allow-empty` for a no-data date and confirm existing partitions are not cleared.

### 11.6 D5: Impact of Secret Rotation and the Correct Order

```bash
# Record current versions and job
gcloud secrets versions list "lakehouse-${ENVIRONMENT}-clickhouse-password" --project "$PROJECT_ID"
JOB_ID="$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' | head -n 1)"

# 1) Add a new password version (keep the old one for rollback)
python -c 'import secrets; print(secrets.token_urlsafe(24), end="")' | \
  gcloud secrets versions add "lakehouse-${ENVIRONMENT}-clickhouse-password" --project "$PROJECT_ID" --data-file=-

# 2) Sync the Kubernetes Secret
make secrets

# 3) Roll the ClickHouse server pods so the new password takes effect
kubectl -n lakehouse rollout restart statefulset/clickhouse-server
kubectl -n lakehouse rollout status statefulset/clickhouse-server

# 4) Restart the Dataflow job so workers read the latest password
gcloud dataflow jobs drain "$JOB_ID" --region="$REGION"
make stream-deploy

# 5) Verify
make e2e-verify E2E_ARGS="--wait"
```

| Phase | Observation | Mechanism |
| --- | --- | --- |
| Steps 1–2 | New Secret Manager version; K8s Secret `clickhouse-credentials` updated; **ClickHouse still uses the old password** | `users-lakehouse.xml` uses `<password from_env="CH_WRITER_PASSWORD">`; env changes reach the process only after a pod restart |
| Step 3 | StatefulSet rolls (dev single replica briefly unavailable; prod replaces one at a time under PDB); new password active, **old password immediately invalid** | ClickHouse reads the env-provided password at startup |
| Between steps 3 and 4 | Dataflow workers still hold the old password/connection; writes fail (`Authentication failed`), batches retry; `FailedInsertQuery` rises and backlog grows | `ClickHouseWriter.setup()` reads `versions/latest` once at worker start and does not hot-reload |
| Wrong order (restart ClickHouse before draining Dataflow with a large backlog) | Retries may exhaust 5 deliveries and land in DLQ | Subscription `max_delivery_attempts=5`; safer to drain first (messages stay in Pub/Sub during the switch) |
| After step 4 | New workers authenticate, backlog drains, `verify_e2e --wait` passes | — |
| Rollback | Re-add the old password as `latest` and `make secrets` + restart pods; usually unnecessary | ClickHouse only accepts the current env password |
| Cleanup | After confirming the new password, `gcloud secrets versions disable <OLD_VERSION> --secret=...` (do not destroy immediately) | Keeps rollback possible |

- Blast radius: rotating the writer password affects every writer (Dataflow + DDL operations); rotating the reader password (`lakehouse-<env>-clickhouse-reader-password`) only needs `make secrets` + server restart and does not affect writes; the verification script reads the latest version automatically.
- Safer order (recommended): `gcloud dataflow jobs drain <JOB_ID>` (stop pulling; messages stay in Pub/Sub 7 days) → add version → `make secrets` → restart ClickHouse → `make stream-deploy`. This avoids noise from old-password retries during the switch.
- Detection: Dataflow auth errors, `ClickHouseProfileEvents_FailedInsertQuery`, `verify_e2e --wait` timeout, subscription backlog, DLQ alert.

### 11.7 D6: Producer SIGTERM Graceful Shutdown (Zero Failed Publishes)

```bash
# Option A: local process drill (continuous mode)
python examples/orders-realtime/producer/order_event_producer.py \
  --project="$PROJECT_ID" --topic="${TOPIC}" --orders=0 --rate=200 \
  --run-id="sigterm-drill-$(date -u +%s)" > /tmp/producer.log 2>&1 &
PROD_PID=$!
sleep 5
kill -TERM "$PROD_PID"        # equivalent to kubectl delete pod / rolling update SIGTERM
wait "$PROD_PID"; echo "exit_code=$?"
tail -n 5 /tmp/producer.log

# Option B: GKE pod drill (if deployed per Chapter 8)
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=3
kubectl -n lakehouse delete pod -l app.kubernetes.io/name=orders-producer --wait=false
kubectl -n lakehouse rollout status deployment/orders-producer --timeout=120s
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=20 | grep -E 'received signal|publish failed|waiting for in-flight'
```

Expected behavior:

- Logs show `received signal=15, shutting down gracefully` → `waiting for in-flight publishes, run_id=...` → the JSON summary (`events_failed` is 0, `orders` equals orders generated before the signal); exit code `0`.
- All in-flight messages are acknowledged; the subscription sees every generated order without any "resend".
- Detection: summary line `events_failed == 0`; `grep "publish failed"` is empty; K8s events show the pod ended cleanly (`kubectl describe pod`), Deployment healthy.
- Blast radius: one process/pod; the other replica keeps producing; K8s RollingUpdate starts new pods before terminating old ones (default `maxUnavailable 25%`).
- Recovery: none needed. If `events_failed > 0`, futures timed out before termination (very slow network or topic quota); follow §7.8 and re-run with the same `run_id` (same `order_id`/`event_id`, deduplicated downstream).

> Why is `terminationGracePeriodSeconds: 60` enough? `finally` waits up to 120 s per future sequentially as a guard, but Pub/Sub publish RPCs are millisecond-class and the pending queue is capped at `max_outstanding=1000` with client batching, so actual drain time is far below 60 s. If you greatly increase `max_outstanding` or payload size, raise `terminationGracePeriodSeconds` accordingly.

---

## 12. Data Governance and Security

This chapter aligns the example's security posture with [docs/security.md](../../../docs/security.md) and adds order-specific governance (PII, retention, deletion). Principles: **managed-first, minimal self-hosted surface, least privilege, no static keys, immutable artifacts, secrets only injected via Secret Manager**.

### 12.1 Identity, Permissions, and Access Matrix

```mermaid
flowchart TB
    subgraph ACTORS["Identities (all GCP service accounts, no static keys)"]
        SA1["lakehouse-streaming<br/>Dataflow worker"]
        SA2["lakehouse-batch<br/>Dataproc Serverless"]
        SA3["lakehouse-orchestrator<br/>Cloud Workflows"]
        SA4["lakehouse-scheduler<br/>Cloud Scheduler"]
        SA5["lakehouse-clickhouse<br/>ClickHouse pod via WI"]
        SA6["lakehouse-nodes<br/>GKE nodes"]
        SA7["orders-producer<br/>producer pod via WI (manual)"]
        USR["Operators / BI<br/>human identities and reader account"]
    end
    subgraph RES["Protected resources"]
        R1["Pub/Sub topic<br/>lakehouse-ENV-events-raw"]
        R2["Pub/Sub subscription<br/>...-events-stream / ...-dlq-sub"]
        R3["GCS bucket<br/>bronze / deadletter / lakehouse / temp"]
        R4["Secret Manager<br/>writer password / reader password"]
        R5["BigLake REST Catalog<br/>lakehouse"]
        R6["ClickHouse<br/>writer account / reader account"]
        R7["Artifact Registry<br/>image repository"]
    end
    SA7 -->|"pubsub.publisher"| R1
    SA1 -->|"pubsub.subscriber / viewer"| R2
    SA1 -->|"storage.objectAdmin"| R3
    SA1 -->|"secretAccessor (writer password only)"| R4
    SA1 -->|"dataflow.worker (project level)"| SA1
    SA2 -->|"dataproc.worker + biglake.editor"| R5
    SA2 -->|"storage.objectAdmin"| R3
    SA3 -->|"dataproc.editor + serviceAccountUser(batch)<br/>storage.objectViewer (read mainPythonFileUri)"| SA2
    SA4 -->|"workflows.invoker + serviceAccountUser(orchestrator)"| SA3
    SA5 -->|"storage.objectViewer"| R3
    SA6 -->|"artifactregistry.reader"| R7
    USR -->|"reader: read-only profile"| R6
    SA1 -->|"writer account"| R6
    SA5 -.->|"make secrets syncs K8s Secret"| R6
```

The full IAM matrix is in [docs/security.md](../../../docs/security.md) §5; the order example adds only the manually created `orders-producer`:

| Principal | Roles | Scope | Why minimal |
| --- | --- | --- | --- |
| `lakehouse-streaming` | `dataflow.worker`, `pubsub.subscriber`, `pubsub.viewer`, bucket `storage.objectAdmin`, writer-password `secretAccessor` | project + lake bucket + one secret | Cannot read the reader password, write Iceberg metadata, or change IAM |
| `lakehouse-batch` | `dataproc.worker`, `biglake.editor`, bucket `storage.objectAdmin` | project + lake bucket | Cannot read secrets or publish to Pub/Sub; only Spark and lake tables |
| `lakehouse-orchestrator` | `dataproc.editor`, bucket `storage.objectViewer`, `serviceAccountUser` on `lakehouse-batch` | project + lake bucket | Only submits and polls batches; cannot read data content (URI validation only) |
| `lakehouse-scheduler` | `workflows.invoker`, `serviceAccountUser` on `lakehouse-orchestrator` | project | Only triggers workflows |
| `lakehouse-clickhouse` | bucket `storage.objectViewer`, `workloadIdentityUser` on KSA `lakehouse/clickhouse` | lake bucket | Pods barely need GCP permissions |
| `lakehouse-nodes` | `logging.logWriter`, `monitoring.metricWriter`, `monitoring.viewer`, `stackdriver.resourceMetadata.writer`, `artifactregistry.reader` | project | Nodes only log, emit metrics, pull images |
| `orders-producer` (manual) | `roles/pubsub.publisher`, `workloadIdentityUser` on KSA `lakehouse/orders-producer` | project + that KSA | Publish only; no subscription read, no secrets, no GCS writes |
| Human operators / BI | Operators use IAM + the `lakehouse` writer account (ops only); BI uses `reader` (`readonly=1`) | — | Reader/writer separation; `reader` cannot INSERT/DDL |

### 12.2 Reader/Writer Separation and Secret Handling

- **Two ClickHouse accounts**: `lakehouse` (default profile, writable, used by Dataflow and DDL operations) and `reader` (`<readonly>1</readonly>` profile, read-only, used by BI, dashboards, and `verify_e2e.sh`). Passwords live in Secret Manager as `lakehouse-<env>-clickhouse-password` and `lakehouse-<env>-clickhouse-reader-password`; the chart injects `CH_WRITER_PASSWORD` / `CH_READER_PASSWORD` from the K8s Secret `clickhouse-credentials`, and `users-lakehouse.xml` only contains `<password from_env="...">`. The image's `default` user is locked to `127.0.0.1/::1`.
- **Dataflow reads only the writer password**: `ClickHouseWriter.setup()` fetches `projects/<project>/secrets/<secret>/versions/latest` at worker start; only `lakehouse-streaming` holds `secretAccessor` on that secret (`streaming_clickhouse_password` in `infra/iam.tf`).
- **`make secrets`** syncs passwords from Secret Manager to the K8s Secret; chart and values never contain plaintext passwords. `verify_e2e.sh` fetches the reader password with `gcloud secrets versions access` and never writes it to disk.
- **Rotation**: follow [docs/operations.md](../../../docs/operations.md) §5 and §11.6; add a version instead of overwriting, disable the old version after verification, keep rollback capability.
- **Log hygiene**: the producer logs only `event_type`, sanitized errors, and summary counts — never payloads; `verify_e2e.sh` prints aggregates; GCS dead-letter files keep the first 2,000 characters of raw messages, which include `order_id`/`user_id` (see §12.3).

### 12.3 PII, Sensitive Data, and Retention

| Field | Sensitivity | Explanation | Governance (current / proposed) |
| --- | --- | --- | --- |
| `user_id` (`usr-000001`) | Pseudonymous identifier | No email/phone/name; producer generates it randomly in `1..199999` | Current: pseudonymous only, no direct PII. Proposed: for real user systems, use **irreversible hashing/tokenization** (e.g., salted HMAC-SHA256 or a warehouse surrogate key), keep raw identity in the business DB; gold keeps only `unique_buyers`, no detail rows |
| `order_id` | Business identifier (low sensitivity) | Can correlate orders, but is not personal data on its own | Current: persists in bronze/ClickHouse/silver; access controlled by account separation |
| `amount_cents` / `country` / `channel` | Business data (low sensitivity) | Commercially sensitive | Current: VPC-only reach (no public ClickHouse, GCS PAP enforced) |
| Full `payload` | Possible extended PII | This example holds only order fields; address/email/phone would make it PII | Proposed: contract review for new fields; PII stripping/masking in `ParseFn` (extension); a shorter lifecycle rule for `deadletter/` (currently inherits bucket rules; propose 7–30 day deletion); dead-letter access via troubleshooting ticket |
| ClickHouse `lakehouse.events` | Contains payload | 90-day TTL on `events_local` | Current: 90 days hot. Derived tables have no TTL (§4.6); propose 180-day TTL |
| GCS bronze | Contains payload | Lifecycle Nearline 30d / Coldline 90d; versioning keeps 3 non-current versions | Current: long-term (truth). If compliance sets a maximum retention, add an `age + Delete` rule (confirm backfill needs first, e.g., 13 months / 3 years) |
| Iceberg silver / gold | Payload / aggregates | Silver long-term; gold aggregates only | Current: snapshots kept 7 days / 5. Proposed: gold has no personal detail and can be a long-term compliance asset |
| **Data-subject deletion requests (GDPR/CCPA)** | — | Delete all records of a `user_id` across bronze, ClickHouse, and silver (including snapshots) | Not built in. Proposed process: (1) break the `user_id`-to-person mapping in the business system first (pseudonymization removes linkage, often more realistic than rewriting the lake and aligns with data minimization); (2) if physical deletion is required: Iceberg `DELETE FROM lakehouse.silver.events WHERE payload LIKE '%usr-xxxxxx%'` (or add a `user_id` column and delete by column; copy-on-write rewrites affected partitions, then `expire_snapshots` removes old snapshots); ClickHouse `ALTER TABLE ... DELETE WHERE ...` (a mutation, expensive) or wait for TTL; bronze needs object rewrites or acceptance of cold retention; (3) record the ticket and execution evidence |

### 12.4 Network Isolation (Review and Deltas)

| Layer | Current state | Meaning for the order example |
| --- | --- | --- |
| GKE | Private nodes, private control-plane `172.16.0.0/28`, `master_authorized_cidrs` allowlist (tighten in production), Dataplane V2 native NetworkPolicy, Shielded VM, COS_CONTAINERD, maintenance window | Main entry points are `kubectl exec` and BI query access to ClickHouse |
| ClickHouse | Internal LoadBalancer (not public); NetworkPolicy allows same-release components and `10.0.0.0/8`; production overlay `loadBalancerSourceRanges: 10.0.0.0/8`; default user localhost only | Dataflow workers are in `10.10.0.0/20` and can connect; nothing external can |
| GCS | Uniform bucket-level access, Public Access Prevention enforced, versioning, lifecycle | Bucket is project-bound, no public read |
| Pub/Sub | DLQ policy (5 attempts), retry backoff 1–60 s, 7-day retention | Pseudonymous events, 7-day retention |
| **Known gaps** | ClickHouse traffic inside the VPC is plaintext (no TLS); `reader`/`lakehouse` users have `<networks><ip>::/0</ip>` (anything that can reach 8123 may try to log in; password plus NetworkPolicy are the backstop) | Before cross-VPC/hybrid access, add TLS (`<tcp_port_secure>`/HTTPS) or Private Service Connect; consider narrowing user networks to `10.0.0.0/8` (extension) |
| Producer egress | Cloud NAT for Artifact Registry; Pub/Sub over Google private path | Propose a NetworkPolicy allowing only DNS and Google API ranges (extension) |

### 12.5 Image and Dependency Supply Chain (Order Example)

| Artifact | Current state | Production requirement | Check |
| --- | --- | --- | --- |
| ClickHouse images | Official `clickhouse/clickhouse-server:26.3`, `clickhouse/clickhouse-keeper:26.3`; `make pin-images` writes digests | Mirror to Artifact Registry → Artifact Analysis scan → release only without high/critical → optional Binary Authorization | `scripts/check-images.py`, CI `lint` |
| Producer image | `python:3.12-slim-bookworm` + `order_event_producer.py` + `google-cloud-pubsub==2.44.1`; runs as uid 10001 | Pin base image digest; `pip-compile --generate-hashes`; push to Artifact Registry and scan; reference by digest in the manifest | `gcloud artifacts docker images scan`, `list-vulnerabilities` |
| Streaming dependencies | `apache-beam[gcp]==2.78.0`, `clickhouse-connect==1.14.0` pinned | CI `pip-audit` gate; migrate to hashed locks | `make cve`, `.github/workflows/ci.yml` |
| Iceberg jars | Fixed in `infra/variables.tf` and the Makefile: `iceberg-spark-runtime-4.0_2.13:1.10.1`, `iceberg-gcp-bundle:1.10.1` | Run `batch-run` and `gold-run` before upgrading | Review + CI `terraform validate` |
| Own code | `transforms.py` uses only the standard library; 30 unit tests total including `test_order_producer.py` | Dependency/Dockerfile/Chart changes need Code Owner review | `make test` |

### 12.6 Audit and Platform-Level Enhancements

- **Cloud Audit Logs**: admin activity (resource creation, IAM changes, secret versions) is logged by default; data access logs (GCS Data Access, BigLake/BigQuery Data Access) may be off by default and must be enabled per compliance ([docs/security.md](../../../docs/security.md) §6).
- **CMEK**: GCS bucket, Secret Manager, GKE node disks, and ClickHouse PVCs (via StorageClass) can use Cloud KMS; grant GCS/Compute service agents `roles/cloudkms.cryptoKeyEncrypterDecrypter`.
- **VPC Service Controls**: put GCS, BigLake, Pub/Sub, Dataflow, and Artifact Registry inside a service perimeter to prevent exfiltration.
- **Terraform identity**: use a dedicated project/folder-level IAM identity with approvals instead of long-lived Owner; move state to a versioned GCS backend (`infra/backend.tf.example`).

### 12.7 Pre-Launch Security Checklist (Order Example)

- [ ] `orders-producer` GSA has only `roles/pubsub.publisher`; WI binds `lakehouse/orders-producer`; no JSON key files
- [ ] Producer image pinned by digest, scanned, no `PROJECT_ID` placeholders left, no `:latest`, real project IDs removed
- [ ] `charts/clickhouse/values.yaml` digests committed and `REQUIRE_DIGEST=1 python scripts/check-images.py ...` passes
- [ ] Production `deletion_protection=true`, `master_authorized_cidrs` tightened, `alert_notification_channel_ids` configured
- [ ] ClickHouse production overlay enabled (2×2 + Keeper 3 + PDB + PodMonitoring + `loadBalancerSourceRanges`)
- [ ] `clickhouse-credentials` exists only in the `lakehouse` namespace; no plaintext passwords in the repo or Git history
- [ ] Verification script and BI use `reader` only; only `lakehouse-streaming` can read the writer password
- [ ] Dead-letter files and the `deadletter/` prefix have a defined retention and access process (propose a lifecycle rule)
- [ ] At least D1, D2, D4, D6 drills from §11 executed and recorded

---

## 13. Roadmap and Expert Thinking

Production does not stop at "the course runs". Each topic below states the trigger, the approach, the cost, and how it connects to this example.

```mermaid
flowchart LR
    A["Current state<br/>2-5 country/channel gold, USD only,<br/>single region, manual gold-run"] --> B["Short term<br/>schedule gold + fill alert gaps<br/>TTL/partition cleanup<br/>dead-letter lifecycle"]
    B --> C["Mid term<br/>multi-currency FX<br/>align sharding with order_id<br/>CDC input + real-time JOIN<br/>gold to ClickHouse reverse sync"]
    C --> D["Long term<br/>multi-region DR / active-active<br/>Schema Registry + data contracts<br/>lakehouse-wide BI semantic layer<br/>cost optimization and tiering"]
    D --> E["Re-evaluate architecture<br/>keep Dataflow/ClickHouse/Lakehouse<br/>or switch components"]
```

### 13.1 Multi-Currency and FX Conversion

Today `currency` is fixed to `USD` and aggregates sum `amount_cents` directly. Real cross-border commerce needs multiple currencies:

- **Approach**: keep original `currency` and `amount_cents` in events; add converted-USD fields at the dashboard/gold layer, with rates from a dedicated FX table (daily or real-time). There are two definitions: "transaction-day rate" (event-time) and "settlement rate" (finance reconciliation usually uses the latter).
- **Where**:
  - ClickHouse: a small `fx_rates` table (`currency, rate_date, rate_to_usd`) joined in queries, or better, pre-converted `amount_usd_cents` written in the MV (hard to backfill when historical rates change); GMV queries compute `sum(amount_cents * rate)` or use the pre-converted column.
  - gold: join the FX dimension before aggregation using the day's rate; add `fx_rate_version`, `paid_amount_usd_cents`, `refund_amount_usd_cents` to gold so results are traceable.
  - If rates are revised later, recompute affected gold partitions (backfill) and ClickHouse history (bounded by the 90-day TTL; gold is the long-term record).
- **Cost**: FX data becomes a new dependency (late/missing rates?), reconciliation definitions multiply, backfills get more complex.
- **Judgment**: if the business settles only in USD and other currencies are display-only, convert in BI; if multi-currency is routine and finance definitions are strict, persist FX versions in the data layer.

### 13.2 Exactly-Once: Cost and Pragmatic Choices

The chain is **at-least-once + idempotent dedup**, not end-to-end exactly-once:

| Stage | Current | What exactly-once would require | Cost |
| --- | --- | --- | --- |
| Publish | Client retries may duplicate; downstream idempotency absorbs | Pub/Sub has no publish-side transaction; a unique `event_id` handles it | Solved in the contract |
| Pub/Sub → Dataflow | at-least-once; bundle retries | Pub/Sub exactly-once subscriptions (`enable_exactly_once_delivery`) plus Dataflow support (partial in newer versions), still not atomic across the whole pipeline | Lower throughput/latency, quotas, version constraints; no transaction across ClickHouse/Pub/Sub |
| Dataflow → GCS bronze | Possible duplicate/overlapping files | No transaction; batch dedup absorbs | Solved |
| Dataflow → ClickHouse | Possible duplicate inserts | `ReplacingMergeTree` + `FINAL`; ClickHouse dedup tokens (`insert_deduplication_token`) can reduce duplicate parts | Still only idempotency |
| bronze → Iceberg silver | Idempotent MERGE | Iceberg snapshot isolation + MERGE; source and target remain decoupled at-least-once | Solved |
| silver → gold | Idempotent MERGE | Same | Solved |
| **End-to-end** | Every step is at-least-once plus idempotent — equivalent to exactly-once **results** | True end-to-end transactions across engines are practically unattainable | Conclusion: idempotency delivers correct results pragmatically |

**Expert judgment**: this example prefers "at-least-once + idempotency per layer" over forcing exactly-once because (1) transactions across Pub/Sub, GCS, ClickHouse, and Iceberg are expensive and fragile; (2) natural idempotency keys (`event_id`, `order_id`) already exist; (3) replayability during incidents matters more than never repeating. The price is query-time `FINAL`, versioned derived tables, and mandatory idempotent backfills — all already in the design.

### 13.3 Real-Time JOINs and CDC

- **Why no JOIN today**: order events are self-contained (country, channel, amount), and ClickHouse distributed JOINs are expensive with cross-shard amplification. `orders` and `order_paid` carry redundant dimension columns.
- **When JOINs are needed**: (1) user dimensions (tier, region, history) from business databases; (2) product/category dimensions from MySQL/PostgreSQL; (3) multi-stream reconciliation of orders, payments, and fulfillment.
- **Approaches**: dimension sync via Debezium/Datastream CDC into Pub/Sub or BigQuery; small dimensions as ClickHouse `Dictionary` or periodically reloaded `ReplacingMergeTree`; avoid big JOINs at query time — enrich before writing (streaming lookup in a Beam `DoFn` with a dictionary/cache) or JOIN in the silver→gold batch. Stream-to-stream JOINs in Beam are expensive (state retention and window alignment); prefer wide facts or batch JOINs that flow back into ClickHouse.
- **Connection to this example**: `mv_events_to_orders` already widens events at parse time; CDC adds new event types or topics feeding ClickHouse dimension tables that queries/MVs can join.

### 13.4 Late Data and Refunds After Window Closure

- **Late data**: ClickHouse versions by event time, so late events are absorbed correctly (a late `order_refunded` overrides `delivered`); gold attributes by event day, and the next 02:15 UTC batch has a 24-hour lookback covering most lateness. Extreme lateness (>24 h) needs a larger `--lookback-hours` or a manual backfill.
- **Refunds after closure**: gold attributes by event day — an order delivered on Dec 20 and refunded on Dec 25 puts `orders_delivered` in Dec 20 and `orders_refunded`/`refund_amount_cents` in Dec 25. That matches "by event day" but finance often wants a net view by order-creation cohort. Options: add a second gold table `daily_order_cohort` keyed by `order_created_date`, or add a `metrics_version` and support restatements (recompute affected days automatically when late historical events arrive, keeping `updated_at`/version).
- **Watermarks and late data (stream side)**: this pipeline does not aggregate business semantics in windows — windows only organize files and batches. Late events are not dropped (for Pub/Sub sources, watermarks follow publish time; elements still get processed in their window, possibly triggering later; the final bronze and ClickHouse writes lose nothing). Unlike streaming pipelines with business aggregations in windows: aggregation happens at query time (ClickHouse) and batch time (gold).

### 13.5 Multi-Region and Disaster Recovery

| Layer | Current | Evolution (RTO/RPO targets) |
| --- | --- | --- |
| Region | Single region (`asia-east1`), zonal GKE (`zone`) | Active-passive multi-region: Pub/Sub does not replicate across regions (consider multi-region topics/dual publish); GCS dual-region/multi-region buckets or cross-region replication; ClickHouse cross-region replicas (high latency, write local first) or treat ClickHouse as a rebuildable cache with DR only for bronze + Iceberg |
| Sources of truth | bronze (GCS versioning) + Iceberg (snapshots) | GCS cross-region replication or dual-region; BigLake metadata is Google-managed; rehearse rebuilding ClickHouse from bronze |
| Compute | Dataflow/Dataproc in one region | On regional failure resubmit in the DR region (code in GCS, jars from public Maven); Dataflow jobs do not migrate across regions |
| Targets | — | Define RTO/RPO first: e.g., RPO ≈ 0 (bronze cross-region replication, 7-day Pub/Sub retention), RTO ≤ 2 h (rebuild ClickHouse from bronze, resubmit streaming, Dataflow cold start) |
| Cost | Single region | Cross-region replication traffic plus standby resources; common pattern is "warm standby": DR region keeps infrastructure and templates only, no second ClickHouse running |

### 13.6 Iceberg Gold → ClickHouse Reverse Sync (Serving Back)

**Why**: gold is a daily batch result; if BI wants one ClickHouse engine for both real-time and historical metrics, gold (≤ 15 rows/day, tiny) can be synced back into ClickHouse.

- **Option A (recommended, simple)**: at the end of the gold job, Spark writes `lakehouse.gold_daily_order_metrics` into ClickHouse over HTTP (`ReplacingMergeTree` versioned by `updated_at`, `PARTITION BY toYYYYMM(metric_date)`). This needs access to the ClickHouse password from Spark (Secret Manager or temporary credentials) — a bigger permission surface and tighter coupling.
- **Option B**: Cloud Workflows adds a step after the gold batch to trigger a small Dataflow/Cloud Run job reading the gold partition from Iceberg into ClickHouse.
- **Option C**: ClickHouse `s3` table function with GCS S3-interop HMAC reading Iceberg Parquet files (note Iceberg tables are not plain directories; a snapshot file list is needed — acceptable for a tiny gold table).
- **Trade-off**: small data and non-critical latency make A/B both fine; the essentials are **idempotency** (primary key `metric_date` in `ReplacingMergeTree`) and **least privilege** (a dedicated sync account allowed to write only that table). For display-only needs, BI querying Iceberg directly (Trino/Spark/BigQuery external tables) avoids the reverse sync entirely.

### 13.7 BI and Semantic Layer

- Today dashboards query ClickHouse directly as `reader` (`002_dashboard_queries.sql`), fine for small teams.
- Evolution: (1) metric layer — codify GMV, funnel, AOV in views/materialized views or a semantic layer (dbt/MetricFlow/Superset datasets) to prevent definition drift, which is a bigger risk than latency; (2) caching and pre-aggregation — minute-level `AggregatingMergeTree` rollups per country/channel to turn 5-minute GMV from raw fact scans into rollup lookups; (3) resource isolation — a separate ClickHouse profile/copy for BI with `max_execution_time` and `max_memory_usage` limits so slow queries never hurt ingestion; (4) tiering — real-time dashboards on ClickHouse (last 90 days), historical trends on Iceberg gold.
- **Anti-patterns**: BI scanning `lakehouse.events FINAL` over long ranges; heavy cross-shard JOIN views in ClickHouse.

### 13.8 Schema Registry, Data Contracts, and Schema Evolution

- **Today**: the contract relies on documentation plus `transforms.py` validation and unit tests; the outer five fields are stable and `payload` is free JSON (gold constrains it with an explicit `StructType`).
- **Risk**: when upstream adds/renames payload fields, ClickHouse `JSONExtract*` silently returns empty/0, and gold `from_json` returns nulls (filtered by `order_id isNotNull`) — errors stay quiet.
- **Evolution**:
  1. **Pub/Sub Schema**: bind an Avro/Protobuf schema to the topic (supported by Pub/Sub) to enforce validation on producers and consumers; the outer five fields plus a `string` or structured `payload`.
  2. **Contract tests**: validate event samples in CI and enforce compatibility (adding optional fields allowed; removing or retyping is forbidden); add order business validation in `ParseFn` (non-empty `order_id`, `amount_cents > 0`, `version >= 1`, legal `status`) to stop dirty data before bronze/ClickHouse.
  3. **Schema evolution**: ClickHouse `ALTER TABLE ... ADD COLUMN IF NOT EXISTS ... ON CLUSTER` (backward compatible); Iceberg `ALTER TABLE ... ADD COLUMN` / `ADD PARTITION FIELD` (format-version 2); update `ORDER_PAYLOAD_SCHEMA` and `ensure_gold_table` on gold changes; follow "add columns, never drop, never change semantics", with a `schema_version` in payload when needed.
  4. **Ownership**: keep the contract document in the repository (§3.1), jointly reviewed by producer teams and the platform team; changes go through PRs with compatibility checks.

### 13.9 Cost-Optimization Checklist

| Lever | Expected saving | Risk | Applies when |
| --- | --- | --- | --- |
| Spot general node pool (already default) | 60–80% on general nodes | Preemption restarts pods | Stateless workloads (producer, aux tools) |
| Committed use discounts / CUD (1–3 years) | 20–40% on the ClickHouse pool | Locks usage | Steady long-term load |
| Right-sized ClickHouse machine type and replicas | As needed | Fewer replicas reduces HA | Less critical reporting could run 1 replica and rebuild from bronze |
| `server.service.type: ClusterIP` (in-cluster only) | Saves the Internal LB ≈ $18/month | Dataflow workers could no longer reach it (same VPC but outside the cluster) | Only if writes/queries happen in-cluster; **Dataflow needs the ILB in this example**, so not directly applicable |
| Lower `STREAM_MAX_WORKERS` | Linear per worker | Peak backlog/latency | Predictable, flat load |
| Shorter ClickHouse hot retention | Linear | Loses online history | History analysis moves to gold |
| GCS lifecycle (already 30/90-day tiering) | STANDARD→Nearline ~50%, →Coldline ~80% storage | Retrieval fees and minimum durations; backfills cost more | Cold data rarely accessed |
| Less snapshot retention / regular maintenance | Storage and metadata cost | Shorter time-travel window | Managed by weekly maintenance |
| `make tf-destroy` for non-production | All compute cost | Data bucket survives (`force_destroy=false`) | Dev and demo environments |
| Turn "real-time dashboards" into micro-batch | Dataflow moves to bounded/micro-batch; or replace ClickHouse with a managed engine (BigQuery/StarRocks) | Loses second-level latency; migration cost | When seconds are confirmed non-essential |

### 13.10 When to Switch Architectures (Expert Judgment)

| Signal | Explanation | Alternative |
| --- | --- | --- |
| < 1,000 events/s and no windowed aggregation | Managed Dataflow overhead and cold start may outweigh benefits | Cloud Run consumer + ClickHouse (HTTP inserts) with the same `ReplacingMergeTree` idempotency; or Pub/Sub push subscription to Cloud Run |
| Only raw landing, no real-time serving | ClickHouse unnecessary | Pub/Sub → BigQuery subscription / Cloud Storage subscription; or Pub/Sub → GCS + BigQuery external tables |
| Detail queries beyond 90 days become essential | ClickHouse TTL limits history | Extend retention + archive by quarter; or Iceberg + Trino/StarRocks/Dremel; or ClickHouse hot/cold tiering on object storage |
| Cross-region strong consistency / active-active | Single-region cannot meet RPO ≈ 0 | Multi-region GCS buckets + multi-region catalog + independent regional rebuild; or migrate to multi-region BigQuery |
| No team capacity to run GKE/ClickHouse | Self-hosted surface is just ClickHouse, but Keeper/replication/merges/backups still need operations | Fully managed BigQuery + Pub/Sub + Dataflow (gives up second-level custom queries and this cost structure) |
| Cost dominated by ClickHouse nodes with fixed query patterns | Low self-hosted utilization | Evaluate managed ClickHouse (e.g., ClickHouse Cloud) or managed SQL engines priced by query volume |

> No architecture is universally right; the repository's trade-off is **the minimal self-hosted surface (only ClickHouse) in exchange for second-level queries and cheap long-term GCS/Iceberg storage**, suitable for mid-size teams (millions of orders/day, tens to a few thousand events/s) needing real-time dashboards plus low-cost lake storage. Re-evaluate when scale, compliance, or team capability leaves that range.

---

## 14. Labs, Self-Test, Cheat Sheet, and Official References

### 14.1 Labs (6, with Checkpoints)

> All labs assume the §0.3 environment variables and §7.3 platform deployment are complete.

#### Lab 1: Unit Tests and Contract Verification (No GCP Needed)

```bash
make test 2>&1 | tail -n 15
python -m unittest tests.test_order_producer tests.test_transforms -v
python - <<'PY'
import random, json, sys
sys.path.insert(0, "examples/orders-realtime/producer")
from order_event_producer import plan_order
plan = plan_order(random.Random(42), seq=1, run_id="lab", refund_rate=1.0, cancel_rate=0.0)
print(json.dumps([ {k: e[k] for k in ("event_id","event_type","ts")} for e in plan.events ], indent=2))
PY
```

**Checkpoints**: (1) `make test` passes (30 cases); (2) the generated 4 events have `version` 1/2/3/4 and `event_id`s starting with `ord-lab-00000001:` and ending with `:version`; (3) explain why `refund_rate=1.0, cancel_rate=0.0` yields exactly 4 events.

#### Lab 2: Tables and Read-Only Queries

```bash
make e2e-schema
export CH_READER_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"
ch_reader "SHOW TABLES FROM lakehouse"
ch_reader "SELECT engine, name FROM system.tables WHERE database='lakehouse' AND name IN ('events','events_local','orders','orders_local','order_paid','order_paid_local','mv_events_to_orders','mv_events_to_order_paid') ORDER BY name"
# confirm reader cannot write (expect READONLY)
kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user reader --password "$CH_READER_PW" \
  --query "CREATE TABLE lakehouse.should_fail (x UInt8) ENGINE = Memory" || echo "reader was correctly rejected"
```

**Checkpoints**: (1) 8 objects listed; (2) `orders_local`/`order_paid_local` use `ReplicatedReplacingMergeTree`, `orders`/`order_paid` are `Distributed`; (3) writes as `reader` are rejected.

#### Lab 3: Produce → Verify in Seconds → Manual Dashboard

```bash
make e2e-produce E2E_ORDERS=500 E2E_RATE=250
make e2e-verify E2E_ARGS="--wait"
ch_reader "SELECT country, uniqExact(order_id) AS paid_orders, sum(amount_cents)/100.0 AS gmv_usd FROM lakehouse.order_paid FINAL WHERE paid_at >= now64(3) - INTERVAL 5 MINUTE GROUP BY country ORDER BY gmv_usd DESC"
ch_reader "SELECT status, count() AS orders FROM lakehouse.orders FINAL GROUP BY status ORDER BY orders DESC"
ch_reader "SELECT countIf(amount_cents = 0) FROM lakehouse.orders FINAL WHERE status IN ('paid','delivered','refunded')"
```

**Checkpoints**: (1) producer summary has `orders=500`, `events_failed=0`; (2) `verify` prints `E2E VERIFY PASSED`; (3) status counts sum to 500 (one row per order in the state table; if not, compare with `uniqExact(order_id)` and think about the §4.3 cross-shard boundary); (4) zero-amount result is `0`.

#### Lab 4: Offline Gold and Idempotent Rerun

```bash
sleep 90 && make batch-run          # bronze to silver
make gold-run                        # silver to gold (today)
make gold-run                        # rerun to observe idempotency
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud dataproc batches list --region="$REGION" --limit=5
```

**Checkpoints**: (1) `batch-run` succeeds with `lookback files: N` (N>0); (2) both `gold-run` driver logs print identical `rows_for_date`, `orders_paid`, and `paid_amount_cents`, only `updated_at` changes; (3) run gold for an empty day: `GOLD_DATE=2020-01-01 make gold-run` fails and mentions `--allow-empty`; (4) explain why `e2e-run` must wait ~90 s before `batch-run` (Dataflow's 60 s window flushes bronze), and how the 02:15 UTC daily batch makes gold work the next day.

#### Lab 5: Fault Injection (Optional, Dev Only)

Run D1 (bad messages) and D2 (drain/restart) from §11, plus either D3 or D6:

```bash
# D1 minimal: publish a bad JSON message, confirm it lands in GCS dead letter after the window
gcloud pubsub topics publish "${TOPIC}" --project "$PROJECT_ID" --message='{bad-json'
sleep 70
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 3
# D2 minimal: drain, resubmit, verify
JOB_ID="$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' | head -n 1)"
gcloud dataflow jobs drain "$JOB_ID" --region="$REGION" && make stream-deploy
make e2e-verify E2E_ARGS="--wait"
```

**Checkpoints**: (1) the dead-letter file has `error` and a truncated `raw`; (2) the job is `DRAINED` and the new job is `Running`; (3) `verify` passes and the baseline order count did not decrease; (4) explain why bad JSON never triggers the Pub/Sub DLQ (it was acked).

#### Lab 6: Production Producer on GKE (Optional)

Complete §8 (GSA + WI + image build/push + manifest with placeholders and digest replaced), then:

```bash
kubectl -n lakehouse get pods -l app.kubernetes.io/name=orders-producer -o wide
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=10
# Let it run 1–2 minutes, then watch real-time throughput (query 4 in 002)
ch_reader "SELECT toStartOfMinute(ts) AS minute, count() AS events FROM lakehouse.events FINAL WHERE ts >= now64(3) - INTERVAL 10 MINUTE GROUP BY minute ORDER BY minute DESC"
# Rolling restart (validates graceful shutdown)
kubectl -n lakehouse rollout restart deployment/orders-producer
kubectl -n lakehouse rollout status deployment/orders-producer --timeout=120s
kubectl -n lakehouse logs -l app.kubernetes.io/name=orders-producer --tail=50 | grep -E "received signal|waiting for in-flight|publish failed" || true
# Scale down afterwards to stop writing data and billing
kubectl -n lakehouse scale deployment/orders-producer --replicas=0
```

**Checkpoints**: (1) 2 pods `Running`, no `publish failed` in logs; (2) recent per-minute events around 2 × 100 orders/s × 3.03 ≈ 600 events/s; (3) rollout logs show `received signal=15` and `waiting for in-flight` with zero failures; (4) explain why the producer needs no `imagePullSecrets` (the node SA has `artifactregistry.reader`).

### 14.2 Self-Assessment Questions (with Answers)

**Q1: Which keys do `events_local`, `orders_local`, and `order_paid_local` deduplicate by, what are their version columns, and why do they differ?**

A: `events_local` dedups by `(event_type, ts, event_id)` with version `ingested_at` (duplicate events have identical content, last write wins); `orders_local` dedups by `order_id` with version `updated_at` (= event `ts`), because one order has multiple versions and must keep the latest event time; `order_paid_local` dedups by `event_id` with version `ingested_at`, because a payment event is an event-grain fact whose duplicates are identical. The difference: the state table needs "latest event time per business key"; fact tables need "dedup per event key".

**Q2: Why does `orders_local` partition by `created_at` instead of `updated_at`?**

A: `ReplacingMergeTree` only deduplicates within a partition. Partitioning by `updated_at` would put an order created at 23:59 and paid at 00:01 next day into different partitions, so `FINAL` could not merge them and the order would appear twice (old and new state). `created_at` is constant across all events of an order (`created_at_ms` comes from `order_created`), so all states stay in one partition and `FINAL` correctly keeps the latest.

**Q3: Why do the materialized views read `events_local` and write `orders_local` rather than reading the Distributed `lakehouse.events`?**

A: Reading the Distributed table fans out to all shards and triggers the MV on each, causing duplicate writes and write amplification (an anti-pattern). Attached to the local `events_local`, a Distributed insert is forwarded to one shard's local table, triggers the MV there, and writes the local `orders_local` — all within the same shard.

**Q4: What are the semantics and cost of `FINAL`? In a 2-shard production topology, what is the risk of `countIf(status='paid')` on `orders FINAL`?**

A: `FINAL` keeps the row with the largest version per sort key at query time, removing multi-version and duplicate rows caused by incomplete background merges; it reads shadowed old rows, so CPU and memory rise noticeably on large scans. Risk: `FINAL` on a Distributed table applies only within each shard and never dedups across shards; if `rand()` put different events of one order on different shards, `orders` can hold both `created` and `paid`, and `countIf` may overcount. Mitigations: `uniqExactIf(order_id, status='paid')`, cross-shard `argMax`, or aligning the sharding key with `order_id`.

**Q5: How do `--orders` and `--rate` relate? What does `--orders 0` mean?**

A: `--orders` is the total number of orders to generate; `--rate` is orders per second (paced per order, not per event); each order has 2–4 events. `--orders 0` runs continuously until SIGTERM/SIGINT, used for GKE continuous traffic.

**Q6: What are the two layers of producer backpressure? How does `BLOCK` differ from raising an exception?**

A: (1) Client `PublishFlowControl` (`message_limit=--max-outstanding` default 1000, `byte_limit=10MB`, `BLOCK`) blocks `publish()` when in-flight messages/bytes hit the caps; (2) the main loop's `pending` deque pops the oldest future and waits `result(timeout=120)` once it exceeds `max_outstanding`, bounding memory and adapting the rate. `BLOCK` waits for the flow-control window to free up instead of raising `FlowControlLimitError`, giving smoother production publishing; the calling thread may block and the rate drops.

**Q7: Where does a bad JSON message go? Why does it not trigger the Pub/Sub DLQ alert? When does the DLQ trigger?**

A: `ParseFn` catches `ParseError` and writes `{"error","raw"}` to `gs://<bucket>/deadletter/events/dead-letter-*.jsonl` (60 s window); the message is dropped from the main output and Dataflow acks it, so Pub/Sub neither retries nor dead-letters it. The DLQ only triggers when a message is **not acked** (e.g., `ClickHouseWriter` keeps failing, worker errors, ack deadline expiry) and reaches `max_delivery_attempts=5`; it then lands on the DLQ topic and triggers the `events DLQ has messages` alert (DLQ subscription undelivered > 0).

**Q8: Why does `orders_gold.py` fail by default on empty input? What does `--allow-empty` change?**

A: Empty input usually means broken upstream, an empty silver partition, a wrong date, or a batch that did not run; silent success would make monitoring believe metrics were produced when they are missing. Failing surfaces the problem immediately. `--allow-empty` only skips this gate: an empty-source MERGE writes and deletes nothing, and the read-back prints `merged=0 rows_for_date=<existing rows>`.

**Q9: Why is the gold MERGE idempotent, and what happens if `country`/`channel` are NULL?**

A: The match key is `(metric_date, country, channel)`; rerunning the same date hits `WHEN MATCHED THEN UPDATE SET *` for every row — same row count, metrics overwritten with the latest computation, only `updated_at` changes; new dimensions go through `WHEN NOT MATCHED THEN INSERT *`. With NULL dimensions, SQL `NULL = NULL` is not true, so rows cannot match and may duplicate or mis-join; `build_daily_metrics` uses `coalesce(country, "unknown")` to normalize NULLs into `unknown`, keeping keys comparable and the MERGE idempotent.

**Q10: Why may `gold-run` fail right after `make e2e-produce`? What is the right order?**

A: Gold reads only Iceberg silver; silver is merged from bronze by the daily batch (or manual `make batch-run`), and bronze files appear only after Dataflow's 60 s window closes. If silver has no data for the day, the empty-input gate fails. Correct order: `e2e-produce` → wait ≥ 60–90 s → `make batch-run` → `make gold-run` (or wait for the next 02:15 UTC batch). `make e2e-run` already chains the wait (`BATCH_FLUSH_WAIT`, default 90s), `batch-run`, and `gold-run`, so it runs end to end in one command; when running steps manually, add the wait and `batch-run` yourself.

**Q11: When do you use `make stream-update` vs `gcloud dataflow jobs drain` + `make stream-deploy`? Does drain lose data?**

A: `stream-update` replaces the job graph in place with the same job_name without interrupting consumption — for compatible changes (DoFn logic, run parameters like `STREAM_MAX_WORKERS`). Drain is for incompatible structural changes (windows, operator topology), secret/address switches, or resubmission: it stops pulling new messages, finishes in-flight work and windows, then ends `DRAINED`; unconsumed messages stay in the Pub/Sub subscription for up to 7 days, so nothing is lost. Unlike `cancel` (immediate, in-flight may be lost).

**Q12: During secret rotation, what happens if you restart ClickHouse before draining Dataflow with a big backlog? What is the right order?**

A: Once ClickHouse accepts the new password, the old one is immediately invalid; old Dataflow workers keep failing to write with the old password, batches retry, messages stay unacked and are redelivered — after 5 attempts they can land in the DLQ, creating a window of "apparent data loss" that is actually DLQ'd. Safer order: `gcloud dataflow jobs drain <JOB_ID>` (messages stay in Pub/Sub) → add a Secret version → `make secrets` → restart ClickHouse → `make stream-deploy` → `verify_e2e --wait`. Reader password rotation is unaffected (does not touch writes; the verification script reads the latest version).

**Q13: What is the impact of deleting `clickhouse-server-0` in dev (1×1) vs prod (2×2)? How does it recover?**

A: Dev single replica: it is the only server, so deleting it interrupts reads and writes; the StatefulSet recreates the same pod bound to the original PVC (data intact), and once Keeper metadata recovers the pod serves again without resync; Dataflow writes fail and retry, unacked messages stay in Pub/Sub, and the backlog drains afterwards. Prod 2×2: shard 0's peer `server-1` keeps serving; the new pod re-attaches its PVC and pulls missing parts from the same-shard peer's replication queue (`system.replicas`: `queue_size` rises then returns to 0, `is_readonly=0`); PDB `minAvailable: 2` prevents simultaneous eviction of multiple replicas.

**Q14: How do you estimate ClickHouse physical storage? What justifies a `500Gi` PVC?**

A: 6.06M events/day; 90-day TTL → ~545M rows in `events_local`; ~90–130 B compressed per row → ~60–85 GB logical; `orders_local`/`order_paid_local` add ~30–50 GB; total logical ~90–130 GB; physically each shard's data lives on two replicas → 2× logical = 180–260 GB; each pod holds one replica of one shard ≈ half the logical size × 1.5 safety for merges and uncollected TTL ≈ 110–160 GB. `500Gi` gives ~3× headroom for 90-day retention, replay redundancy, and growth.

**Q15: If orders grow 50× to 100M/day, what breaks first? In what order do you scale and redesign?**

A: Events become ~303M/day, ~3,500 events/s average and ~53,000 events/s peak. Bottlenecks in order: (1) Dataflow workers (from 4 to dozens or hundreds, or streaming-engine/machine-type changes; Pub/Sub throughput and egress approach quotas); (2) ClickHouse writes (the fixed 64 buckets × 2 s insert cadence cannot carry it — lower insert frequency, larger batches, more shards, async Distributed inserts with longer flush intervals); (3) storage (500Gi PVC insufficient; recompute 90-day capacity, shorten hot retention, or tier hot/cold); (4) gold/batch scan volume (silver grows tens of GB/day; scale Dataproc, prune by partition/event type, move to finer partitions or incremental models); (5) reconciliation and monitoring complexity. Also re-evaluate whether Dataflow (vs cheaper consumers/Kafka-like options), whether ClickHouse needs multiple clusters or hot/cold tiering, and where cost goes (Dataflow and ClickHouse grow linearly; bandwidth and Pub/Sub costs rise).

### 14.3 Glossary

| Term | Explanation |
| --- | --- |
| Order lifecycle event | `order_created → order_paid → shipment_delivered → (order_refunded)` or `order_created → order_cancelled` |
| Event contract | The outer five-field JSON structure (`event_id/event_type/ts/source/payload`) and field constraints |
| Ordering key | The key set at publish time for ordered delivery; `order_id` in the order example |
| `BatchSettings` / `PublishFlowControl` | Pub/Sub client batching and flow-control settings (`message_limit`/`byte_limit`/`BLOCK`) |
| Graceful shutdown | Stopping generation, draining in-flight futures, and stopping the client on SIGTERM/SIGINT |
| Same-shard materialized view | An MV reading a local source table and writing a local target, avoiding Distributed fan-out duplicates |
| `ReplicatedReplacingMergeTree` | Replicated deduplicating ClickHouse engine; `FINAL` keeps the max-version row per sort key at query time |
| `Distributed` table | Cross-shard query/write entry; `insert_distributed_sync=1` waits for all shards |
| Version column | The column `ReplacingMergeTree` uses to choose which row survives (`updated_at` / `ingested_at`) |
| State table vs fact table | `orders` stores latest state by `order_id`; `order_paid` stores payment facts by `event_id` |
| bronze / silver / gold | Raw Parquet / deduplicated Iceberg events / daily business metrics |
| `MERGE INTO` | Iceberg/Spark conditional update-or-insert; the basis of idempotent reruns |
| Quality gate | Gold's default failure on empty input (`--allow-empty` disables it) |
| Workload Identity | Binding a GKE KSA to a GSA for keyless GCP access |
| PodMonitoring / GMP | Configuration and platform for GKE Managed Prometheus to scrape ClickHouse 9363 `/metrics` |
| `verify_e2e.sh` | Read-only end-to-end verification (tables exist, terminal wait, non-empty, freshness, zero amount, summary) |
| SLO / SLI | Service level objective / indicator |
| at-least-once / idempotency | Delivery semantics that may repeat / repeated execution with the same result |

### 14.4 Command Cheat Sheet

```bash
# End-to-end (order example)
make e2e-schema && make publish-example
make e2e-produce E2E_ORDERS=1000 E2E_RATE=500
make e2e-verify E2E_ARGS="--wait"
sleep 90 && make batch-run && make gold-run
make gold-run GOLD_DATE=2026-12-20
make maintenance-run
make e2e-run

# Producer directly (continuous / reproducible)
python examples/orders-realtime/producer/order_event_producer.py \
  --project="$PROJECT_ID" --topic="lakehouse-${ENVIRONMENT}-events-raw" \
  --orders=0 --rate=200 --max-outstanding=1000 --log-level=INFO

# Read-only queries
export CH_READER_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-reader-password --project "$PROJECT_ID")"
ch_reader() { kubectl -n lakehouse exec -i clickhouse-server-0 -- clickhouse-client --user reader --password "$CH_READER_PW" --format PrettyCompact --query "$1"; }
ch_reader "SELECT status, count() FROM lakehouse.orders FINAL GROUP BY status"

# Operations inspection
kubectl -n lakehouse get pods -o wide
kubectl -n lakehouse get pvc
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs drain <JOB_ID> --region="$REGION"
gcloud workflows executions list "lakehouse-${ENVIRONMENT}-spark-batch" --location="$REGION" --limit=5
gcloud dataproc batches list --region="$REGION" --limit=5
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
gcloud pubsub subscriptions pull "lakehouse-${ENVIRONMENT}-events-dlq-sub" --project "$PROJECT_ID" --limit=10 --auto-ack

# Key SQL (reader or writer; DDL/writes are operations only)
# replicas:   SELECT database, table, is_readonly, queue_size, absolute_delay FROM system.replicas;
# parts:      SELECT table, partition, count() AS parts, sum(rows) FROM system.parts WHERE active GROUP BY table, partition ORDER BY parts DESC LIMIT 20;
# freshness:  SELECT dateDiff('second', max(ts), now64(3)) FROM lakehouse.events;
# zero amount:SELECT countIf(amount_cents = 0) FROM lakehouse.orders FINAL WHERE status IN ('paid','delivered','refunded');
```

### 14.5 Official References

**Google Cloud Pub/Sub**

- Documentation home: <https://cloud.google.com/pubsub/docs>
- Subscription properties (ack deadline / retention / retry / DLQ): <https://cloud.google.com/pubsub/docs/subscription-properties>
- Dead-letter topics: <https://cloud.google.com/pubsub/docs/dead-letter-topics>
- Message ordering (ordering keys): <https://cloud.google.com/pubsub/docs/ordering>
- Flow control: <https://cloud.google.com/pubsub/docs/flow-control>
- Schemas: <https://cloud.google.com/pubsub/docs/schemas>
- Quotas and limits: <https://cloud.google.com/pubsub/quotas>

**Apache Beam**

- Documentation home: <https://beam.apache.org/documentation>
- Programming guide: <https://beam.apache.org/documentation/programming-guide/>
- Execution model: <https://beam.apache.org/documentation/execution-model/>

**Google Cloud Dataflow**

- Documentation home: <https://cloud.google.com/dataflow/docs>
- Streaming pipeline concepts: <https://cloud.google.com/dataflow/docs/concepts/streaming-pipelines>
- Updating a pipeline: <https://cloud.google.com/dataflow/docs/guides/updating-a-pipeline>
- Stopping a pipeline (drain / cancel): <https://cloud.google.com/dataflow/docs/guides/stopping-a-pipeline>
- Quotas: <https://cloud.google.com/dataflow/quotas>

**ClickHouse**

- Documentation home: <https://clickhouse.com/docs>
- ReplacingMergeTree: <https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree>
- Materialized views: <https://clickhouse.com/docs/materialized-view>
- Distributed table engine: <https://clickhouse.com/docs/engines/table-engines/special/distributed>
- JSON functions: <https://clickhouse.com/docs/sql-reference/functions/json-functions>
- Keeper: <https://clickhouse.com/docs/guides/sre/keeper/clickhouse-keeper>

**Apache Iceberg**

- Documentation home: <https://iceberg.apache.org/docs/latest/>
- Spark writes: <https://iceberg.apache.org/docs/latest/spark-writes/>
- Spark procedures (rewrite_data_files / expire_snapshots): <https://iceberg.apache.org/docs/latest/spark-procedures/>

**Dataproc Serverless**

- Documentation home: <https://cloud.google.com/dataproc-serverless/docs>
- Spark batches: <https://cloud.google.com/dataproc-serverless/docs/guides/batch-in-spark>

**Cloud Workflows**

- Documentation home: <https://cloud.google.com/workflows/docs>
- Syntax reference: <https://cloud.google.com/workflows/docs/reference/syntax>

**Google Kubernetes Engine**

- Documentation home: <https://cloud.google.com/kubernetes-engine/docs>
- Workload Identity: <https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity>
- Internal load balancing: <https://cloud.google.com/kubernetes-engine/docs/how-to/internal-load-balancing>
- NetworkPolicy: <https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy>

**Secret Manager**

- Documentation home: <https://cloud.google.com/secret-manager/docs>
- Creating and accessing secret versions: <https://cloud.google.com/secret-manager/docs/creating-and-accessing-secrets>

**Artifact Registry and Artifact Analysis**

- Documentation home: <https://cloud.google.com/artifact-registry/docs>
- Pushing and pulling Docker images: <https://cloud.google.com/artifact-registry/docs/docker/pushing-and-pulling>
- Container vulnerability scanning (Artifact Analysis): <https://cloud.google.com/artifact-analysis/docs>

**Other**

- Cloud Monitoring alerts: <https://cloud.google.com/monitoring/alerts>
- Cloud Scheduler: <https://cloud.google.com/scheduler/docs>
- BigLake: <https://cloud.google.com/biglake/docs>
- Cloud NAT: <https://cloud.google.com/nat/docs>
- Apache Spark SQL MERGE: <https://spark.apache.org/docs/latest/sql-ref-syntax-dml-merge-table.html>

**Repository documents**

- [README.md](../../../README.md)
- [examples/orders-realtime/README.md](../../../examples/orders-realtime/README.md)
- [docs/operations.md](../../../docs/operations.md) (inspection, monitoring/alerts, backup/restore, release and rollback, secret rotation, scaling, fault playbooks, cost)
- [docs/security.md](../../../docs/security.md) (CVE governance, container and network hardening, IAM matrix, launch checklist)
- [examples/orders-realtime/producer/order_event_producer.py](../../../examples/orders-realtime/producer/order_event_producer.py), [producer/Dockerfile](../../../examples/orders-realtime/producer/Dockerfile), [k8s/producer-deployment.yaml](../../../examples/orders-realtime/k8s/producer-deployment.yaml)
- [examples/orders-realtime/sql/001_orders_schema.sql](../../../examples/orders-realtime/sql/001_orders_schema.sql), [002_dashboard_queries.sql](../../../examples/orders-realtime/sql/002_dashboard_queries.sql)
- [examples/orders-realtime/pipelines/orders_gold.py](../../../examples/orders-realtime/pipelines/orders_gold.py), [verify_e2e.sh](../../../examples/orders-realtime/verify_e2e.sh)
- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py), [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)
- [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py), [pipelines/batch/iceberg_maintenance.py](../../../pipelines/batch/iceberg_maintenance.py)
- [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql), [charts/clickhouse/values.yaml](../../../charts/clickhouse/values.yaml), [values-prod.yaml](../../../charts/clickhouse/values-prod.yaml)
- [infra/orchestration.tf](../../../infra/orchestration.tf), [infra/pubsub.tf](../../../infra/pubsub.tf), [infra/monitoring.tf](../../../infra/monitoring.tf), [infra/iam.tf](../../../infra/iam.tf), [infra/gke.tf](../../../infra/gke.tf), [infra/workflows/submit_batch.yaml](../../../infra/workflows/submit_batch.yaml)
- [tests/test_transforms.py](../../../tests/test_transforms.py), [tests/test_order_producer.py](../../../tests/test_order_producer.py)

---

> Maintenance note: all commands, schemas, and parameters in this course were verified against the repository files (`Makefile`, `examples/orders-realtime/`, `pipelines/`, `infra/`, `charts/clickhouse/`). If the code changes (e.g., `STREAM_ARGS`, `001_orders_schema.sql`, `orders_gold.py` flags), update this chapter and [zh.md](zh.md) together. All example outputs, numbers, and IDs are illustrative.





