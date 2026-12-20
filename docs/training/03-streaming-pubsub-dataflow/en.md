# 03 · Streaming Ingestion Layer: Cloud Pub/Sub + Apache Beam + Dataflow

> From zero to expert: a production-grade hands-on course (English version)
> 中文版: [zh.md](zh.md)
> Target repository: `data-lake-house` (a deployable GCP Lakehouse scaffold)
> Version baseline: `apache-beam[gcp]==2.78.0`, `clickhouse-connect==1.14.0` (see [pipelines/streaming/requirements.txt](../../../pipelines/streaming/requirements.txt))

This course is built around the real streaming path running in this repository:
**Pub/Sub → Dataflow (Apache Beam) → GCS bronze Parquet + ClickHouse (real-time serving layer)**.
Every code, Terraform and Makefile snippet is taken from the repository itself, so every command in the labs can be executed directly in a deployed environment.

---

## 0. Course Guide

### 0.1 What You Will Learn

| Chapter | Topic | Learning outcome |
| --- | --- | --- |
| 1 | Streaming fundamentals | Understand bounded vs. unbounded data, event time vs. processing time, watermarks, windows, triggers, delivery semantics and backpressure |
| 2 | Cloud Pub/Sub deep dive | Read and tune this repository's topic/subscription/DLQ/IAM/alerting configuration |
| 3 | Apache Beam programming model | Explain every PTransform and DoFn lifecycle in `ingest.py`, plus windowing and `GroupIntoBatches` |
| 4 | Dataflow runtime | Master Streaming Engine, Fusion, autoscaling, `--update`, drain/cancel, networking and cost |
| 5 | Line-by-line repo walkthrough | Understand `ingest.py` and `transforms.py` in detail, including dead letters, idempotency and unit-test strategy |
| 6 | Production engineering | Contract evolution, load testing and capacity planning, poison messages, secret rotation, release/rollback, replay, SLOs |
| 7 | Expert topics | Watermark/trigger internals, state and timers, ClickHouse sink tuning, alternatives |
| 8 | Lab manual | 8 executable labs: smoke test, subscription inspection, dead letters, job observability, schema errors, in-place update, unit tests, load test |
| 9 | Self-check and cheat sheet | 15 self-check questions with answers, gcloud/Beam cheat sheet, glossary, official links |

### 0.2 Prerequisites

- You have completed the quick start in [README.md](../../../README.md): `make tf-apply`, `make bootstrap`, `make pin-images`, `make helm-install`, `make ddl`, `make stream-deploy`.
- `gcloud` (logged in via `gcloud auth login`), `kubectl` and Python 3.12 are installed locally.
- Streaming dependencies are installed: `python -m pip install -r pipelines/streaming/requirements.txt` (submitting a Dataflow job requires `import apache_beam` to work locally).
- For the hands-on exercises that can break things (Lab 3B, Lab 6), run them in the **dev** environment only, and make sure the environment can be restored.

### 0.3 Shared Environment Variables

All later lab commands assume the following variables are exported (replace the project ID as needed):

```bash
export PROJECT_ID=your-gcp-project-id
export REGION=asia-east1
export ENVIRONMENT=dev
export BUCKET=${PROJECT_ID}-lakehouse-${ENVIRONMENT}
export TOPIC=lakehouse-${ENVIRONMENT}-events-raw
export DLQ_TOPIC=lakehouse-${ENVIRONMENT}-events-dlq
export SUB=lakehouse-${ENVIRONMENT}-events-stream
export DLQ_SUB=lakehouse-${ENVIRONMENT}-events-dlq-sub
export JOB=lakehouse-${ENVIRONMENT}-stream-ingest
export CH_PW="$(gcloud secrets versions access latest --secret lakehouse-${ENVIRONMENT}-clickhouse-password --project "$PROJECT_ID")"

# Convenience query helper (uses the writer account; labs/operations only)
ch_query() {
  kubectl -n lakehouse exec -i clickhouse-server-0 -- \
    clickhouse-client --user lakehouse --password "$CH_PW" --query "$1"
}
```

### 0.4 How the Course Maps to the Repository

```mermaid
flowchart LR
    subgraph DOC["Course chapters"]
        C1["Chapters 1-2<br/>Streaming basics + Pub/Sub"]
        C2["Chapters 3-4<br/>Beam model + Dataflow runtime"]
        C3["Chapter 5<br/>Line-by-line repo walkthrough"]
        C4["Chapters 6-8<br/>Production + expert topics + labs"]
    end
    subgraph REPO["Repository code"]
        R1["infra/pubsub.tf<br/>infra/iam.tf<br/>infra/monitoring.tf"]
        R2["pipelines/streaming/ingest.py<br/>pipelines/streaming/transforms.py"]
        R3["Makefile<br/>sql/clickhouse/001_init.sql<br/>charts/clickhouse"]
        R4["tests/test_transforms.py<br/>docs/operations.md<br/>docs/security.md"]
    end
    C1 --> R1
    C2 --> R2
    C3 --> R3
    C4 --> R4
```

---

## 1. Streaming Fundamentals

Streaming is not "running batch processing faster". It is a model for handling **unbounded data**, computing over the **time dimension**, and making explicit commitments about **failure and duplication**. This chapter establishes the vocabulary shared by every later chapter.

### 1.1 Bounded vs. Unbounded Data

| Dimension | Bounded data | Unbounded data |
| --- | --- | --- |
| Source shape | Static files, database tables, Iceberg snapshots | Pub/Sub, Kafka, log streams, sensor streams |
| Has an end? | Yes, a definite input end | Never ends (until the job is stopped) |
| Representation in Beam | `PCollection` marked bounded | `PCollection` marked unbounded |
| Result | Final result (batch) | Continuously updated results (driven by windows/triggers) |
| Example in this repo | Dataproc Serverless reads `gs://<bucket>/bronze/events/` and writes Iceberg | Dataflow continuously reads `lakehouse-<env>-events-stream` |
| Failure re-run | Naturally idempotent-friendly; can recompute the whole batch | Cannot "start over" unless a durable raw layer (bronze) or a replayable source exists |

```mermaid
flowchart LR
    subgraph B["Bounded data"]
        B1["Static files / table partitions"] --> B2["One-off batch job"] --> B3["Final aggregated result"]
    end
    subgraph U["Unbounded data"]
        U1["Continuous Pub/Sub event stream"] --> U2["Never-ending pipeline"] --> U3["Continuously updated window results"]
    end
    B2 -.->|"re-run means recompute"| B3
    U2 -.->|"watermark advances trigger output"| U3
```

> The repository combines both into a Lambda-style architecture: the **hot path** (unbounded stream) writes GCS bronze and ClickHouse at the same time; the **batch path** (bounded read) incrementally merges bronze into Iceberg silver every day. GCS bronze is the source of truth; ClickHouse is a derived serving layer.

### 1.2 Event Time, Processing Time and Watermarks

First, distinguish three time concepts:

- **Event time**: when the event actually happened; in this repository it is expressed by the `ts` field in the message body (after normalization it is written to ClickHouse `ts DateTime64(3, 'UTC')` and to the Parquet `ts` column).
- **Processing time**: the system clock time at which the pipeline processes the event.
- **Ingestion time**: when the event entered Pub/Sub; Beam's `ReadFromPubSub` sets the element timestamp to the Pub/Sub **publish time** by default.

Two things are important to keep separate:

1. **Windowing is based on element timestamps.** `ParseFn` in this repository does not reassign element timestamps, so both branches' `FixedWindows(60)` / `FixedWindows(4)` are based on **Pub/Sub publish time**, not on the `ts` field in the message body.
2. **The `ts` field is a data column**, used for downstream partitioning, sorting and business semantics; it does not participate in windowing in this pipeline.

The **watermark** is Beam's estimate of event-time progress: watermark `T` means the pipeline believes data with timestamps `< T` has most likely arrived. A window closes when the watermark passes the window end (with the default trigger). The watermark is a **heuristic estimate**, so late data is always possible.

```mermaid
flowchart LR
    subgraph ET["Event time"]
        E1["e1 ts=10:00:05"] --> E2["e2 ts=10:00:12"] --> E3["e3 ts=10:00:25"]
    end
    subgraph PT["Processing time"]
        P1["10:00:08 consume e1"] --> P2["10:00:16 consume e2"] --> P3["10:00:29 consume e3"] --> P4["10:00:40 redeliver e2"]
    end
    WM["Watermark = 10:00:30"] -->|"close window [10:00:00, 10:00:30)"| OUT["Trigger window output"]
    E2 -.->|"late copy arrives after watermark"| LATE["Late data"]
```

> Key takeaway: this repository windows on "publish time", so elements inside a window naturally gather in arrival order, avoiding clock skew/out-of-order problems of the business `ts`. The trade-off is that the watermark tracks Pub/Sub delivery progress; business-level "out-of-order" is absorbed by the storage layer's sort key and idempotent deduplication.

### 1.3 Window Types

Windows cut unbounded data into finite collections over time, which makes aggregation (sum, count, group) possible.

```mermaid
flowchart TB
    subgraph F["Fixed / Tumbling windows (60s, non-overlapping)"]
        F1["[10:00:00, 10:01:00)"] --- F2["[10:01:00, 10:02:00)"]
    end
    subgraph S["Sliding / Hopping windows (60s length, 30s period)"]
        S1["[10:00:00, 10:01:00)"] --- S2["[10:00:30, 10:01:30)"] --- S3["[10:01:00, 10:02:00)"]
    end
    subgraph SE["Session windows (gap=5min)"]
        SE1["User A active span"] --- SE2["gap > 5min starts new session"] --- SE3["User A new session"]
    end
    subgraph G["Global window"]
        G1["Entire unbounded stream = one window, requires a trigger"]
    end
```

| Window type | Beam Python API | Characteristics | Typical use | Used in this repo? |
| --- | --- | --- | --- | --- |
| Fixed | `beam.window.FixedWindows(size)` | Non-overlapping, equal length | Periodic flush/aggregation into batches | ✅ 60s (bronze/deadletter), 4s (ClickHouse) |
| Sliding | `SlidingWindows(size, period)` | Each element belongs to multiple overlapping windows | Moving averages, rolling metrics | ❌ |
| Session | `Sessions(gap_size)` | Dynamically merged by activity gaps | User behavior sessions | ❌ |
| Global | `GlobalWindows()` | All elements in one window | Requires custom triggers | ❌ (Beam's default window for streaming) |

> Note: if a streaming pipeline does not call `WindowInto` on a `PCollection`, elements land in the `GlobalWindow` by default and never fire without a custom trigger. This repository explicitly adds `FixedWindows` to both branches.

### 1.4 Triggers, Accumulation Modes and Allowed Lateness

A **trigger** decides "when a window emits a pane (a slice of results)"; the **accumulation mode** decides how later panes merge with earlier results; **allowed lateness** decides how long after a window closes late data is still accepted.

```mermaid
sequenceDiagram
    participant IN as Input elements
    participant W as Window state
    participant TR as Trigger
    participant SINK as Downstream sink
    IN->>W: Element enters [10:00:00, 10:01:00)
    Note over W: Store pane per accumulation mode (DISCARDING / ACCUMULATING / ACCUMULATING_AND_RETRACTING)
    IN->>W: Early element
    TR-->>SINK: First firing by AfterWatermark.pastEndOfWindow
    W->>SINK: Emit pane
    IN->>W: Late element (watermark already past window end)
    TR-->>SINK: Late firing (e.g. repeated AfterProcessingTime)
    W->>SINK: Emit another pane (bounded by allowed_lateness)
```

Explicit trigger/lateness configuration in Beam Python looks like this (this repository **does not** use it; it relies on defaults: fire once when the watermark passes the window end, `allowed_lateness=0`, late data discarded after the window closes):

```python
from apache_beam.transforms.window import FixedWindows
from apache_beam.transforms.trigger import (
    AccumulationMode,
    AfterProcessingTime,
    AfterWatermark,
    Repeatedly,
)

windowed = events | beam.WindowInto(
    FixedWindows(60),
    trigger=Repeatedly(AfterWatermark(early=AfterProcessingTime(10))),
    accumulation_mode=AccumulationMode.ACCUMULATING,
    allowed_lateness=300,
)
```

| Concept | Meaning | Value in this repo |
| --- | --- | --- |
| Default trigger | Fires once when the watermark passes the window end | Default |
| Accumulation mode | `DISCARDING` (default: later pane overwrites earlier one) | Default |
| `allowed_lateness` | How long after window close late data is still accepted | 0 (default) |
| `AfterWatermark` | Event-time trigger, supports early / late firings | Not set explicitly |
| `AfterProcessingTime` | Processing-time trigger (e.g. every 10s) | Not set explicitly; `GroupIntoBatches` uses a processing-time timer internally for max buffering |

**Practical impact on this pipeline**: `GroupIntoBatches`'s `max_buffering_duration_secs=2` is a processing-time buffering timer; the window itself only finishes after the 4s fixed window ends and the watermark advances. If a Pub/Sub message is redelivered after a failure and its publish time is older than the current watermark, it may be treated as late once the window has closed. In production, watch the lateness-related dropped counters in Dataflow metrics and DLQ/backlog; increase `allowed_lateness` or switch to processing-time triggers if needed.

### 1.5 Delivery Semantics, Idempotency and End-to-End Exactly-Once

| Semantics | Guarantee | Possible on failure | Where it appears in this repo |
| --- | --- | --- | --- |
| At-most-once | Processed at most once | Loss | Not used (would ack too early) |
| At-least-once | Processed at least once | Duplicates | Default Pub/Sub subscription semantics; Dataflow retries bundles; ClickHouseWriter throws to trigger retry |
| Exactly-once (single operator) | Exactly-once from source to state to sink | No loss/duplicates | Streaming Engine's internal exactly-once handling of state and shuffle |
| End-to-end exactly-once | Requires replayable source + idempotent/transactional sink + dedup key | Depends on the sink | The repo approaches it via "at-least-once + idempotent dedup key" |

**Idempotency** is the cornerstone that lets this repository stay correct under at-least-once delivery:

- Every event has a business primary key `event_id` (required by the contract, see [README.md](../../../README.md#数据契约)).
- The ClickHouse table `lakehouse.events_local` uses `ReplicatedReplacingMergeTree` with sort key `ORDER BY (event_type, ts, event_id)`; duplicate rows for the same primary key are deduplicated during background merges, keeping the version with the latest `ingested_at`. Queries use `FINAL` to obtain deduplicated results.
- The JSON serialization of event `payload` uses deterministic serialization with `sort_keys=True` (see [transforms.py](../../../pipelines/streaming/transforms.py)), so redeliveries of the same event produce byte-identical content.
- The write sharding key `crc32(event_id) % 64` is stable across processes, so the same event always lands in the same logical batch key (useful for state control and dedup analysis).
- Bronze Parquet is the raw layer; the batch job deduplicates by `event_id` and runs `MERGE INTO` into Iceberg (see the README data contract and [docs/operations.md](../../../docs/operations.md)).

```mermaid
flowchart LR
    SRC["Pub/Sub subscription (at-least-once)"] --> DF["Dataflow: parse + window"]
    DF -->|"bundle retry / message redelivery"| DF
    DF --> BZ["GCS bronze: per-window Parquet shards"]
    DF --> CHW["ClickHouseWriter batch insert"]
    CHW --> CH["ClickHouse Distributed table"]
    CH --> RMT["ReplicatedReplacingMergeTree<br/>dedup by (event_type, ts, event_id)"]
    RMT --> Q["Query with FINAL for dedup results"]
    CHW -.->|"insert failure throws and triggers bundle retry"| DF
```

> Expert note (see §5.7 and §7.3 for details): `ReplacingMergeTree` deduplicates **within a shard**; the repository's `Distributed` table shards by `rand()`, so retried batches may land on different shards and cross-shard duplicates are not removed by any single shard's merge. `SELECT ... FINAL` on a Distributed table applies `FINAL` per shard and also cannot deduplicate across shards. For strict global idempotency, change the Distributed sharding expression to a deterministic key (e.g. `cityHash64(event_id)`) or use `GROUP BY event_id` + `argMax` at query time.

### 1.6 Backpressure

The classic failure of a streaming system is not "data stops arriving" but "the downstream cannot keep up":

```mermaid
flowchart RL
    CH["ClickHouse writes slow / unavailable"] --> DF["Dataflow processing slows down"]
    DF -->|"in-flight bundles unacknowledged"| PS["Pub/Sub unacked message backlog"]
    PS -->|"StreamingPull flow control / redelivery"| DF
    DF -->|"rising System Lag / Backlog triggers autoscaling"| AUTOSCALE["Dataflow scales up to max_num_workers cap"]
    AUTOSCALE --> DF
```

- **Pub/Sub side**: unacknowledged messages stay in the subscription (retained for 7 days in this repo), growing `num_undelivered_messages` and `oldest_unacked_message_age`.
- **Dataflow side**: Streaming Engine limits in-flight elements via Pull flow control; backlog bytes/seconds drive streaming autoscaling, capped by `--max_num_workers` (default 2 in this repo).
- **ClickHouse side**: `ClickHouseWriter.process` performs synchronous HTTP inserts (`insert_distributed_sync=1` also waits for all shards to finish), so one slow insert blocks a bundle thread and slows consumption.
- **Net effect**: real-time query latency grows (freshness drops), but **no data is lost** as long as the 7-day retention and the 5-attempt dead-letter limit are not exceeded. See §6.3 for capacity planning.

---

## 2. Cloud Pub/Sub Deep Dive and Repository Deployment Architecture

### 2.1 Publish/Subscribe Model and Core Concepts

| Concept | Meaning | Instance in this repo |
| --- | --- | --- |
| Topic | Write target for publishers; messages are copied to all subscriptions once ingested | `lakehouse-<env>-events-raw` (business events), `lakehouse-<env>-events-dlq` (dead letters) |
| Subscription | A consumption view of a topic; each message's ack is tracked independently per subscription | `lakehouse-<env>-events-stream` (consumed by Dataflow), `lakehouse-<env>-events-dlq-sub` (troubleshooting/replay) |
| Message | `data` (bytes, ≤10 MB), `attributes` (key-value pairs), `message_id`, `publish_time`, `ordering_key` | JSON UTF-8 bytes; no attributes; no ordering key |
| Ack | Subscriber confirms processing; the message leaves the unacked set | Dataflow acks after a bundle completes successfully |
| Ack deadline | Time to wait for an ack after delivery, max 600s; expiry counts as failure and triggers redelivery | Terraform sets `ack_deadline_seconds = 60` |
| Nack | Client explicitly rejects, or the deadline expires | Dataflow redelivers when processing throws (incrementing delivery attempts) |
| Retention | How long messages are kept, max 31 days | `604800s` = 7 days |
| DLQ | Messages that hit the max delivery attempts are forwarded to a dead-letter topic | Forwarded to `events-dlq` after 5 attempts |

Pub/Sub is **at-least-once** by default and does not guarantee ordering; to get ordering you must use ordering keys and enable message ordering on the subscription; to get "no duplicates at the subscriber" you can enable exactly-once delivery (pull subscriptions only, with throughput and region limits; not enabled in this repo).

### 2.2 Full Flow of Publish, Ack, Redelivery and Dead Letter

```mermaid
flowchart TD
    PUB["Publisher publishes to events-raw"] --> TOPIC["Topic: lakehouse-env-events-raw"]
    TOPIC --> SUB["Subscription: lakehouse-env-events-stream<br/>ackDeadline 60s / retention 7d"]
    SUB --> DEL["StreamingPull delivers to Dataflow"]
    DEL --> DLR{"Acked within ack deadline?"}
    DLR -->|"Yes"| ACK["Message acknowledged, removed from subscription"]
    DLR -->|"No, deadline expired or nacked"| REDEL["Redeliver, delivery attempt increments"]
    REDEL --> RETRY{"Attempts fewer than 5?"}
    RETRY -->|"Yes"| DEL
    RETRY -->|"No, max_delivery_attempts=5 reached"| DLQ["Forward to DLQ topic: lakehouse-env-events-dlq"]
    DLQ --> DLQSUB["DLQ subscription: lakehouse-env-events-dlq-sub<br/>7-day retention, for troubleshooting/replay"]
    DEL -->|"ParseError captured by ParseFn"| SIDE["Beam side output dead_letter"]
    SIDE --> GCS["GCS: gs://bucket/deadletter/events/"]
```

The two "dead-letter" paths must be kept conceptually separate; this is one of the most easily confused topics in this course:

| Path | Trigger | Destination | Blocks the main path? | How to handle |
| --- | --- | --- | --- | --- |
| Beam dead-letter side output | `parse_event` raises `ParseError` (invalid JSON, missing fields, over-long fields, invalid ts, etc.) | GCS `gs://<bucket>/deadletter/events/dead-letter-*.jsonl` | No. The message is caught inside `ParseFn`, emitted as a side output, and then acked normally | Inspect the GCS dead-letter files, fix upstream and republish to `events-raw` |
| Pub/Sub DLQ | Message keeps being redelivered and never acked (e.g. ClickHouseWriter keeps throwing, worker crashes, bundle retries exhaust delivery attempts) | DLQ topic → `events-dlq-sub` | Yes (for that message; it has left the main subscription) | Inspect and alert on the DLQ subscription; after fixing, republish back to `events-raw` |

> Important detail: after `ParseFn` catches `ParseError` and `yield`s a `TaggedOutput`, Dataflow treats the Pub/Sub message as processed successfully and acks it — so **malformed messages do NOT go to the Pub/Sub DLQ and do NOT go through the 5-attempt retry loop**; only non-`ParseError` exceptions (e.g. an unexpected code bug) or persistent downstream failures reach the DLQ.

### 2.3 Field-by-Field Reading of the Repository's Terraform

[infra/pubsub.tf](../../../infra/pubsub.tf) defines two topics and two subscriptions (names derive from `local.name_prefix = "lakehouse-${var.environment}"` in [infra/main.tf](../../../infra/main.tf)):

```hcl
resource "google_pubsub_subscription" "events_stream" {
  project = var.project_id
  name    = local.subscription          # lakehouse-<env>-events-stream
  topic   = google_pubsub_topic.events.id
  labels  = var.labels

  ack_deadline_seconds       = 60
  retain_acked_messages      = false
  message_retention_duration = "604800s"

  expiration_policy {
    ttl = ""
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.events_dlq.id
    max_delivery_attempts = 5
  }

  retry_policy {
    minimum_backoff = "1s"
    maximum_backoff = "60s"
  }
}
```

| Setting | Value | Reading and production implications |
| --- | --- | --- |
| `ack_deadline_seconds` | 60 | Default 10s, max 600s. Dataflow StreamingPull extends the deadline automatically during processing; 60s leaves headroom for the ClickHouse HTTP write (client `send_receive_timeout=60`). If a single batch insert approaches or exceeds 60s, messages may be redelivered → duplicate writes (absorbed by the idempotency layer) and amplified load. |
| `message_retention_duration` | `604800s` (7 days) | Unacked messages are kept at most 7 days (limit 31 days). This is the upper bound for the recovery window during job outages, ClickHouse outages, and DLQ troubleshooting. |
| `retain_acked_messages` | false | Acked messages are removed from the subscription immediately; the subscription cannot seek back to acked messages. Replaying history relies on GCS bronze (source of truth), not on the Pub/Sub subscription. |
| `expiration_policy.ttl` | `""` | An empty string means the subscription never expires (by default it is deleted after 31 days of inactivity). Especially important for DR and long-idle scenarios. |
| `dead_letter_policy.dead_letter_topic` | `events-dlq` | A subscription on that topic is required for troubleshooting/replay (the repo uses the `events_dlq` subscription with `ack_deadline_seconds=60`, 7-day retention, no expiry). |
| `dead_letter_policy.max_delivery_attempts` | 5 | Official allowed range is 5–100; 5 means messages move to the DLQ quickly under persistent failure and are **never retried forever**. Production must pair this with DLQ alerting and a replay process. |
| `retry_policy` | min 1s / max 60s | The exponential backoff policy mainly affects **push** subscriptions; this subscription is pull (Dataflow StreamingPull), where redelivery pacing is driven by client nack and the ack deadline. The config is kept as a common baseline and for a future switch to push. |

> Production checklist item (not declared in Terraform; confirm in a real project): the Pub/Sub service agent `service-<PROJECT_NUMBER>@gcp-sa-pubsub.iam.gserviceaccount.com` needs `roles/pubsub.publisher` (on the DLQ topic) and `roles/pubsub.subscriber` (on the source subscription) to forward dead letters. If these are missing, configuring the dead-letter policy fails with a permission error. Check and add these two IAM bindings the first time you apply in a real project.

### 2.4 Ordering Keys, Flow Control, Schemas and Quotas

**Ordering Keys**

- Set `ordering_key` when publishing, and set `enable_message_ordering` on the subscription (Terraform's `enable_message_ordering` field, default false).
- Messages with the same ordering key are delivered in receive order within a region; no ordering guarantee across different keys.
- The repository currently **does not** enable ordered delivery: the subscription has no `enable_message_ordering`, and Dataflow's `ReadFromPubSub` consumes in parallel and does not guarantee serial per-key processing either. Business "state ordering" is expressed through `ts`, `version`, `event_id` and the storage layer's idempotent semantics.
- Reference: [examples/orders-realtime/producer/order_event_producer.py](../../../examples/orders-realtime/producer/order_event_producer.py) shows a production-grade publisher pattern (`BatchSettings`, `PublishFlowControl` blocking backpressure, ordering key per `order_id`, callback statistics, graceful SIGTERM shutdown). It sets an `ordering_key` on messages, and for Pub/Sub to actually preserve order you must also enable message ordering on the subscription — a typical case of "the example is reusable, but you must complete the configuration to match your target system's semantics".

**Flow Control**

- The high-water-mark Pub/Sub client libraries provide limits such as `max_outstanding_messages` and `max_outstanding_bytes`, blocking or dropping when exceeded; the publisher example uses `PublishFlowControl` with `BLOCK` behavior.
- On the subscriber side (Dataflow), flow control is built into Streaming Engine: it limits the Pull rate by in-flight elements and bytes and coordinates with autoscaling. Application code (`ReadFromPubSub`) exposes no per-message flow-control knob.

**Schema**

- Pub/Sub can bind an Avro or Protocol Buffer schema to a topic, validating messages at publish time and rejecting non-conforming publishes outright.
- This repository does not use Pub/Sub schemas; instead it performs **application-level validation** in `ParseFn`/`transforms.py`. Pros: flexible, incrementally evolvable, bad messages can go to the GCS dead-letter layer. Cons: the publisher may write invalid data first, and the problem only surfaces on the consumer side.
- If you adopt schemas later: they only constrain the format of the `data` field; the consumer should still keep defensive validation; schema changes use a revision mechanism (up to 20 revisions per schema).

**Quotas and limits (summary; refer to the official quotas page for exact numbers)**

| Item | Notes |
| --- | --- |
| Publish throughput | Project-level throughput quota units; quota increase can be requested |
| Subscribe throughput | Pull/push quota per subscription; StreamingPull long-lived streams have per-stream limits |
| Message size | 10 MB max per message (total publish request size is limited too) |
| Subscriptions per topic / topics per project | Limits on subscriptions per topic and topics/subscriptions per project |
| Retention | Subscription retention 10 minutes–31 days; topic retention is configurable too |
| Admin operations | Create/modify subscription and other admin operations have separate quotas |

### 2.5 Monitoring Metrics and Repository Alerts

Key Pub/Sub metrics (Cloud Monitoring `pubsub.googleapis.com/subscription/*`):

| Metric | Meaning | When to look at it |
| --- | --- | --- |
| `num_undelivered_messages` | Unacked messages in the subscription (backlog) | Starting point for backlog alerts and scaling decisions |
| `oldest_unacked_message_age` | Age of the oldest unacked message (seconds) | More directly reflects end-to-end latency / stuck pipeline than message count |
| `ack_message_count` | Count of acked messages (grouped by response_code) | Throughput and ack success rate |
| `send_message_count` | Count of delivered messages | Compare with publish to detect redelivery storms |
| `expired_ack_deadline_message_count` | Messages whose ack deadline expired unacked | Early signal of slow processing, stuck workers, slow downstream |
| `dead_letter_message_count` | Messages forwarded to the DLQ | DLQ alerting and troubleshooting |
| `delivery_latency_health_score` | Delivery latency health score (0–1) | Quick health check of the subscription (availability + delivery latency) |

[infra/monitoring.tf](../../../infra/monitoring.tf) defines two alert policies:

```hcl
# 1) Alert on any message in the DLQ
filter          = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${local.subscription_dlq}\" AND metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\""
comparison      = "COMPARISON_GT"
threshold_value = 0
duration        = "0s"

# 2) Streaming subscription backlog above threshold (default 10000) for 5 minutes
threshold_value = var.stream_backlog_alert_threshold   # variables.tf default 10000
duration        = "300s"
aggregations {
  alignment_period   = "60s"
  per_series_aligner = "ALIGN_MAX"
}
```

Notes:

- Notification channels come from `var.alert_notification_channel_ids`, default `[]` — Terraform creates the policies but **sends no notifications**; you must supply channel IDs and `make tf-apply`, or bind channels in the console.
- `num_undelivered_messages` is an instantaneous value; `ALIGN_MAX` + a 5-minute duration condition avoids false positives from spikes. But "10000 backlog" means different things at different throughputs; in production, add alerts for `oldest_unacked_message_age` and `expired_ack_deadline_message_count` (see §6.8).

### 2.6 Repository Deployment Architecture

```mermaid
flowchart TB
    subgraph PROD["Event producers"]
        APP["Business services / clients / load scripts"]
    end
    subgraph GCP["GCP project (private VPC lakehouse-env-vpc)"]
        PS["Pub/Sub<br/>events-raw / events-dlq"]
        DFW["Dataflow Streaming Workers<br/>SA: lakehouse-streaming<br/>subnet: lakehouse-env-subnet (10.10.0.0/20)"]
        SE["Dataflow Streaming Engine<br/>managed state / shuffle / backpressure"]
        SM["Secret Manager<br/>lakehouse-env-clickhouse-password"]
        GCS["GCS data bucket<br/>bronze/events + deadletter/events + temp/staging"]
        NAT["Cloud NAT<br/>egress only for image/dependency pulls etc."]
        MON["Cloud Monitoring<br/>DLQ alert + backlog alert"]
        subgraph GKE["GKE cluster (private nodes, Dataplane V2, Workload Identity)"]
            ILB["Service clickhouse<br/>GKE Internal LoadBalancer 8123/9000"]
            NP["NetworkPolicy<br/>allows only 10.0.0.0/8 and in-cluster components"]
            CH["StatefulSet clickhouse-server<br/>8123 / 9000 / 9363"]
            KP["StatefulSet clickhouse-keeper<br/>9181 / 9234"]
        end
    end
    APP -->|"publish JSON"| PS
    PS -->|"StreamingPull (subscription events-stream)"| DFW
    SE --- DFW
    DFW -->|"Zstd Parquet (bronze) / JSONL (deadletter)"| GCS
    DFW -->|"secretAccessor: read writer password"| SM
    DFW -->|"HTTP 8123 via ILB"| ILB
    ILB --> NP --> CH
    CH --> KP
    DFW -.->|"Private Google Access + NAT"| NAT
    PS --> MON
    GCS --> MON
```

Key design points (all from the repository):

- **Same VPC network**: the Makefile passes `--network=lakehouse-<env>-vpc` and the full `--subnetwork=https://www.googleapis.com/compute/v1/projects/<project>/regions/<region>/subnetworks/lakehouse-<env>-subnet` to the Dataflow job (see `STREAM_ARGS` in the [Makefile](../../../Makefile)). The subnet enables `private_ip_google_access = true` ([infra/network.tf](../../../infra/network.tf)), so workers reach Google APIs (Pub/Sub, GCS, Secret Manager) without public IPs; internet egress (e.g. PyPI dependency installs) goes through Cloud NAT.
- **ClickHouse exposure**: the `clickhouse` Service uses a GKE Internal LoadBalancer (Chart annotation `networking.gke.io/load-balancer-type: Internal`, see [charts/clickhouse/templates/server.yaml](../../../charts/clickhouse/templates/server.yaml)), reachable only within the VPC; the `NetworkPolicy` only allows `10.0.0.0/8` and in-cluster ClickHouse components to reach 8123/9000/9009/9010 ([charts/clickhouse/templates/networkpolicy.yaml](../../../charts/clickhouse/templates/networkpolicy.yaml)); the production overlay additionally sets `loadBalancerSourceRanges`.
- **When the address is resolved**: `CLICKHOUSE_HOST ?= $(shell kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}')`. This IP is frozen into `--clickhouse_host` **at job submission time**; if recreating the Service changes the ILB IP, run `make stream-update` (or resubmit) to refresh the parameter.
- **Least privilege**: workers run as the `lakehouse-streaming` service account, which only has `dataflow.worker`, `pubsub.subscriber`, `pubsub.viewer`, `storage.objectAdmin` on the lake bucket, and `secretmanager.secretAccessor` on the writer password secret (see [infra/iam.tf](../../../infra/iam.tf)).

### 2.7 Security and IAM Matrix (Streaming-Related)

| Principal | Role | Scope | Notes |
| --- | --- | --- | --- |
| `lakehouse-streaming@<project>.iam.gserviceaccount.com` | `roles/dataflow.worker` | Project | Required for Dataflow worker operation (logging, heartbeats, state) |
| Same | `roles/pubsub.subscriber` | Project | Pull from `events-stream` and ack/nack |
| Same | `roles/pubsub.viewer` | Project | Read subscription metadata (job validates the subscription at startup) |
| Same | `roles/storage.objectAdmin` | Lake bucket | Write bronze/deadletter and temp/staging |
| Same | `roles/secretmanager.secretAccessor` | **Only** `lakehouse-<env>-clickhouse-password` | `ClickHouseWriter.setup()` reads the latest password version |
| Pub/Sub service agent `service-<project-number>@gcp-sa-pubsub.iam.gserviceaccount.com` | `roles/pubsub.publisher` (DLQ topic) + `roles/pubsub.subscriber` (source subscription) | Project/resource level | **Not currently declared in Terraform**; confirm before enabling DLQ |

Additional security facts (from [docs/security.md](../../../docs/security.md)):

- No `roles/owner` / `roles/editor` grants; only `lakehouse-streaming` can access the writer password in Secret Manager.
- The ClickHouse data plane currently travels in plaintext inside the VPC (Internal LB + NetworkPolicy); TLS or Private Service Connect is required before crossing VPC boundaries or going hybrid-cloud.
- Possible evolution items: CMEK for GCS/Secret/PVC, VPC Service Controls to bring Pub/Sub/Dataflow/GCS inside a perimeter.

---

## 3. Apache Beam Programming Model

Apache Beam is "one model, many runners": you describe a dataflow graph (Pipeline), and a Runner (DataflowRunner in this repository) executes it in a distributed fashion on a cluster. Understanding Beam's abstractions is the prerequisite for reading `ingest.py`.

### 3.1 Five Core Abstractions

| Abstraction | Meaning | How it appears in `ingest.py` |
| --- | --- | --- |
| `Pipeline` | Container for one dataflow job; holds `PipelineOptions` and the job graph | `with beam.Pipeline(options=options) as pipeline:` |
| `PCollection` | Distributed, immutable dataset; carries element type, Coder, timestamp and windows | `raw` (bytes), `parsed` (dict), `parsed.dead_letter` (str), `events` (dict) |
| `PTransform` | A transformation on a `PCollection`; composable into subgraphs | `ReadFromPubSub`, `ParDo`, `WindowInto`, `Map`, `WriteToParquet`, `GroupIntoBatches.WithShardedKey`, `WriteToText` |
| `ParDo` / `DoFn` | Per-element/per-bundle user-defined processing; supports side outputs, state, timers | `ParseFn`, `ClickHouseWriter` |
| `Coder` | Element serialization, determining wire format across workers and state storage | Default `FastPrimitivesCoder` (handles dict, str, datetime, etc.) |

**Pipeline DAG (the actual topology in this repository)**:

```mermaid
flowchart LR
    PS["ReadFromPubSub<br/>subscription=projects/PROJECT/subscriptions/lakehouse-env-events-stream"] --> PARSE["Parse (ParDo ParseFn)<br/>with_outputs dead_letter, main=parsed"]
    PARSE -->|"main: parsed"| BW["BronzeWindow<br/>FixedWindows 60s"]
    PARSE -->|"side output: dead_letter"| DW["DeadLetterWindow<br/>FixedWindows 60s"]
    BW --> BR["BronzeRecord<br/>Map to_parquet_record"]
    BR --> WP["WriteBronze<br/>WriteToParquet zstd num_shards=1"]
    DW --> WT["WriteDeadLetter<br/>WriteToText .jsonl num_shards=1"]
    PARSE -->|"main: parsed"| CW["ClickHouseWindow<br/>FixedWindows 4s"]
    CW --> SK["ClickHouseShardKey<br/>crc32(event_id) % 64"]
    SK --> GIB["ClickHouseBatch<br/>GroupIntoBatches.WithShardedKey<br/>batch_size=5000, max_buffering=2s"]
    GIB --> WCH["WriteClickHouse<br/>ParDo ClickHouseWriter"]
```

Note the DAG is a branching tree: `parsed` feeds both the bronze branch and the ClickHouse branch, while `dead_letter` takes its own dead-letter branch. All three branches share the ack of the source Pub/Sub message — Dataflow considers processing complete and acks only after every downstream bundle triggered by that message succeeds.

### 3.2 DoFn Lifecycle: Why Connections Are Built in `setup()`

```mermaid
stateDiagram-v2
    [*] --> Deserialized: worker deserializes DoFn instance
    Deserialized --> Setup: setup() once per worker instance
    Setup --> StartBundle: start_bundle() per bundle
    StartBundle --> Process: process(element) loop per element
    Process --> Process: next element
    Process --> FinishBundle: bundle ends
    FinishBundle --> StartBundle: next bundle
    FinishBundle --> Teardown: worker shuts down or stage ends
    Teardown --> [*]
```

| Callback | Frequency | Correct usage | Implementation in `ClickHouseWriter` |
| --- | --- | --- | --- |
| `__init__` | When building the pipeline graph (driver side) | Only store serializable configuration; no I/O | Stores host/port/database/table/username/project/secret_id/password, `self._client = None` |
| `setup()` | Once per DoFn instance on each worker | Establish connections, load secrets, initialize libraries | Imports `clickhouse_connect`; reads `versions/latest` from Secret Manager when no direct password; `get_client(...)` |
| `start_bundle()` | Once per bundle | Lightweight initialization; do not recreate connections | Not overridden |
| `process(element)` | Once per element | Pure logic; exceptions trigger bundle retries | Converts `(key, events)` to row tuples and calls `insert` |
| `finish_bundle()` | Once per bundle | Good place for local batch flush (this pipeline batches earlier via `GroupIntoBatches`) | Not overridden |
| `teardown()` | When the worker shuts down | Release resources | Not overridden (relies on process exit to reclaim the connection) |

> Important: `__init__` may be called on the runner side while building the graph, so it **must not** connect to ClickHouse or access Secret Manager. Putting I/O in `setup()` is the correct practice in this repository and also keeps non-picklable client objects out of the graph definition.

### 3.3 Side Outputs and Error Routing

`ParseFn` uses a side output to peel "bad messages" away from the main stream, so poison messages cannot block the main path:

```python
class ParseFn(beam.DoFn):
    """解析成功走主输出，失败走 dead_letter 侧输出。"""

    def process(self, raw):
        try:
            yield parse_event(raw)
        except ParseError as exc:
            if isinstance(raw, (bytes, bytearray)):
                raw_text = raw.decode("utf-8", "replace")
            else:
                raw_text = str(raw)
            yield beam.pvalue.TaggedOutput(
                "dead_letter",
                json.dumps({"error": str(exc), "raw": raw_text[:2000]}, ensure_ascii=False),
            )
```

Key points:

- `ParDo(ParseFn()).with_outputs("dead_letter", main="parsed")` returns named results: the main output is `parsed.parsed` (because `main="parsed"`), the side output is `parsed.dead_letter`.
- Side-output elements share the same timestamp and window context as main-output elements, so the dead-letter branch also needs `WindowInto(FixedWindows(60))` to write per window correctly.
- `raw_text[:2000]` is a truncation guard to prevent one huge bad message from blowing up the dead-letter file; the original payload is not fully preserved in dead letters — a deliberate trade-off (for full investigation, go back to the Pub/Sub subscription or upstream logs).
- Only `ParseError` is caught: all validation failures inside `parse_event` are wrapped as `ParseError` (see [transforms.py](../../../pipelines/streaming/transforms.py)); unexpected exceptions are not swallowed, so the bundle retries and the problem surfaces eventually.

### 3.4 Coders, Schemas and Parquet Row Conversion

**Coder**: Beam Python defaults to `FastPrimitivesCoder`, which supports combinations of `str`, `bytes`, `int`, `float`, `bool`, `None`, `datetime`, `list`, `dict`, etc. `ParseFn` emits dicts containing `datetime` and `str`, which the default coder handles; `ClickHouseWriter` receives `(int, list[dict])` tuples, also serializable.

**Parquet schema** (see `ingest.py`):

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
CLICKHOUSE_COLUMNS = ["event_id", "event_type", "ts", "source", "payload"]
```

- **Row conversion**: `WriteToParquet` accepts Python `dict`s matching the schema fields (or `WriteToParquetBatched` to write `pa.Table` directly). `to_parquet_record` trims a parsed event to the 5 fields; `payload` is a compact JSON string (not a nested struct), consistent with the ClickHouse `String` column.
- **Type constraint**: `ts` is a timezone-aware UTC `datetime`, mapping to `timestamp("ms", tz="UTC")`; if `parse_event` returned a naive datetime the write would fail (unit tests cover UTC normalization).
- **Consequence of schema mismatch**: missing fields or wrong types when writing Parquet throw an exception, the bundle retries, and eventually the job may keep retrying or messages may reach the DLQ — so `EVENTS_SCHEMA`, `to_parquet_record` and `parse_event` must change in lockstep and pass unit tests.

### 3.5 Windowing, Stateful DoFns and Timers

Beam's windowing and state capabilities are the foundation of "unified batch and streaming":

- **WindowInto**: `beam.WindowInto(FixedWindows(60))` groups elements of subsequent PTransforms by window; windows are semantics attached to the `PCollection`, no materialization required.
- **Stateful DoFn**: when the input is `KV<K, V>`, you can keep mutable state per key (and window) using `ValueState`, `BagState`, `CombiningState`, `SetState`, etc., and register event-time or processing-time timers via `TimerSpec` to fire callbacks. Typical patterns:
  - Batch buffering: `BagState` holds elements + a processing-time timer flushes on expiry or threshold;
  - Deduplication: `ValueState`/`SetState` records seen IDs + a TTL timer cleans up;
  - Sessions/ordering: accumulate per key and register a timeout timer.
- **Key requirements**: state is bound to keys; keys must be encodable and have bounded cardinality; hot keys become bottlenecks.
- **Usage in this repository**: no hand-written stateful DoFn; instead it reuses the library PTransform `beam.GroupIntoBatches.WithShardedKey`, which is internally the standard "state + timer" implementation.

An intuitive example of "buffer per key + flush on timer" (this is **not repository code**; only for understanding how `GroupIntoBatches` works):

```python
from apache_beam.transforms.userstate import BagStateSpec, TimerSpec, CombiningStateSpec
from apache_beam.transforms.timeutil import TimeDomain

class BufferBatch(beam.DoFn):
    BUFFER = BagStateSpec("buffer", beam.coders.FastPrimitivesCoder())
    DEADLINE = TimerSpec("deadline", TimeDomain.PROCESSING_TIME)

    def process(self, element, buffer=beam.DoFn.StateParam(BUFFER),
                deadline=beam.DoFn.TimerParam(DEADLINE)):
        key, value = element
        buffer.add(value)
        deadline.set(1.0)  # flush after 1 second
        # Real production code would also keep a count state and emit immediately at batch_size
        yield key, value

    @beam.DoFn.on_timer(DEADLINE)
    def flush(self, key=beam.DoFn.KeyParam, buffer=beam.DoFn.StateParam(BUFFER)):
        yield key, list(buffer.read())
        buffer.clear()
```

### 3.6 `GroupIntoBatches` and `WithShardedKey`

`GroupIntoBatches` is Beam's "streaming batch accumulation" PTransform: it buffers elements by key and emits `(key, [values])` as soon as either condition holds:

1. The buffer reaches `batch_size` (5000 in this repository);
2. `max_buffering_duration_secs` has elapsed since the first element entered (2.0 seconds here, processing time).

Its output is constrained by the **current window**, so this repository applies `FixedWindows(4)` before `GroupIntoBatches`:

```python
(
    events
    | "ClickHouseWindow" >> beam.WindowInto(FixedWindows(known_args.clickhouse_window_seconds))
    | "ClickHouseShardKey" >> beam.Map(shard_event, num_shards=known_args.clickhouse_shards)
    | "ClickHouseBatch"
    >> beam.GroupIntoBatches.WithShardedKey(
        batch_size=known_args.clickhouse_batch_size,
        max_buffering_duration_secs=known_args.clickhouse_max_buffering_seconds,
    )
    | "WriteClickHouse" >> beam.ParDo(ClickHouseWriter(...))
)
```

- **What `WithShardedKey` solves**: plain `GroupIntoBatches` has only one state partition per key, so a hot key funnels all batches onto a single worker. `WithShardedKey` logically shards the key further, spreading batch state for the same key across multiple shards, relieving hot spots and improving parallelism; the output still carries the original key, so `ClickHouseWriter.process` simply discards it with `_, events = element` to take the batch list.
- **Why the repository still uses `crc32(event_id) % 64`**: events have no "natural grouping key" — ClickHouse writes do not need aggregation by business key. Mapping `event_id` via a stable hash into 64 logical buckets:
  - splits each 4s window's inserts into up to 64 parallel batches, so no single batch/connection becomes a bottleneck;
  - gives stable sharding (consistent across processes/workers, `zlib.crc32` is deterministic), so the same event lands in the same bucket on retries;
  - caps the input key cardinality of `WithShardedKey` at 64, keeping state size bounded.
- **When batches are sent to ClickHouse**: `ClickHouseWriter.process` calls `insert` once per `(key, events)`; i.e. one insert per window, per bucket, per flush.

### 3.7 `WriteToParquet` File Naming and Window Shards

`WriteToParquet` parameters (cross-checked against the 2.78.0 Python API docs):

```python
WriteToParquet(
    file_path_prefix,          # file path prefix; final file names start with it
    schema=EVENTS_SCHEMA,      # pyarrow.Schema
    file_name_suffix=".parquet",
    codec="zstd",              # block-level compression
    num_shards=1,              # shards written per window
    # row_group_buffer_size=64MB, record_batch_size=1000, shard_name_template=None, ...
)
```

For an unbounded PCollection in this repository, the default shard name template is `-W-SSSSS-of-NNNNN` (bounded default is `-SSSSS-of-NNNNN`), where `W` is replaced by the window interval, `S` by a zero-padded shard number and `N` by the total shard count. Bronze output therefore looks like:

```text
gs://<bucket>/bronze/events/events-[<window_start>, <window_end>)-00000-of-00001.parquet
```

(The exact rendering of the window string depends on the Beam version; use `gcloud storage ls` to observe actual file names. If you prefer compact UTC timestamps in file names, pass `shard_name_template="-V-SSSSS-of-NNNNN"` explicitly, where `V` is replaced by window start/end in `YYYY-MM-DDTHH-MM-SS` form.)

Write mechanics:

- FileBasedSink writes temporary files first and renames them to final files when the window finalizes; the final object set is one Parquet file per window per shard (`num_shards=1`, so typically one file per 60s window).
- `zstd` compression significantly lowers GCS storage and batch read costs; compression of the `payload` string column depends on the business content.
- The dead-letter branch uses `WriteToText` (the same `-W-SSSSS-of-NNNNN` unbounded default) writing `dead-letter-*.jsonl` with `num_shards=1` and suffix `.jsonl`; each line is a JSON string (`{"error": ..., "raw": ...}`).
- Including window information in the name lets batch processing (Dataproc) do incremental scans by file time range and lets operators quickly locate a specific time window during troubleshooting.

### 3.8 `ReadFromPubSub` Behavior and Common Parameters

The repository's call is minimal:

```python
| "ReadPubSub" >> ReadFromPubSub(subscription=known_args.input_subscription)
```

Behaviors to know:

| Parameter/behavior | Notes |
| --- | --- |
| `subscription` vs `topic` | In production strongly prefer the full subscription path (`projects/<p>/subscriptions/<s>`); with a topic, Dataflow creates a temporary subscription that is hard to manage and observe for backlog |
| Default output type | `bytes` (message data); with `with_attributes=True` outputs `PubsubMessage` (including attributes, message_id, publish_time) |
| Element timestamp | Defaults to the Pub/Sub message publish time; `timestamp_attribute` can designate a message attribute to read event time from |
| `id_label` | Puts the message ID into the element's record ID for Dataflow display and dedup semantics |
| Runtime requirement | Pub/Sub source only supports streaming pipelines + remote runners (DataflowRunner or DirectRunner in streaming mode) |
| Ack timing | Managed by the Dataflow runner: ack after all bundles triggered by the message succeed; on failure, retry/redeliver |

### 3.9 Runner-Agnostic Options vs Runner-Specific Options

`ingest.py` uses `parse_known_args` to split arguments into two groups: **application-defined arguments** (parsed by `build_parser()`, e.g. `--input_subscription`, `--clickhouse_secret`) and **pipeline runtime arguments** (all placed into `PipelineOptions(pipeline_args)` and parsed by Beam's Options classes). The Makefile's `STREAM_ARGS` mixes both in a single command.

| Option category | Representative flags | Source | Notes |
| --- | --- | --- | --- |
| Application args (custom) | `--input_subscription`, `--bronze_path`, `--dead_letter_path`, `--clickhouse_host/port/database/table/user/secret/project`, `--bronze_window_seconds`, `--bronze_num_shards`, `--clickhouse_window_seconds`, `--clickhouse_batch_size`, `--clickhouse_max_buffering_seconds`, `--clickhouse_shards` | `ingest.py::build_parser` | Read only by this pipeline; `--` prefix matches Beam style; separated automatically by `parse_known_args` |
| Runner common options | `--runner=DataflowRunner`, `--temp_location`, `--staging_location`, `--requirements_file`, `--setup_file`, `--update` | `StandardOptions` / `SetupOptions` / pipeline args | `--streaming` is not passed on the CLI; it is set in code via `options.view_as(StandardOptions).streaming = True` |
| Google Cloud options | `--project`, `--region`, `--job_name`, `--service_account_email`, `--network`, `--subnetwork`, `--labels` | `GoogleCloudOptions` / `DataflowOptions` | Decide which project/region creates the job and which SA/network workers use |
| Dataflow-specific options | `--max_num_workers`, `--worker_machine_type`, `--disk_size_gb`, `--autoscaling_algorithm`, `--use_public_ips`, `--enable_streaming_engine`, `--num_workers` | `DataflowOptions` | Only meaningful for DataflowRunner; DirectRunner ignores or errors on them |

Runtime arguments actually passed by the repository Makefile (excerpt):

```make
STREAM_ARGS := \
	--runner=DataflowRunner \
	--project=$(PROJECT_ID) \
	--region=$(REGION) \
	--temp_location=gs://$(BUCKET)/temp/streaming \
	--staging_location=gs://$(BUCKET)/temp/staging \
	--service_account_email=lakehouse-streaming@$(PROJECT_ID).iam.gserviceaccount.com \
	--network=lakehouse-$(ENVIRONMENT)-vpc \
	--subnetwork=https://www.googleapis.com/compute/v1/projects/$(PROJECT_ID)/regions/$(REGION)/subnetworks/lakehouse-$(ENVIRONMENT)-subnet \
	--input_subscription=projects/$(PROJECT_ID)/subscriptions/lakehouse-$(ENVIRONMENT)-events-stream \
	--bronze_path=gs://$(BUCKET)/bronze/events \
	--dead_letter_path=gs://$(BUCKET)/deadletter/events \
	--clickhouse_host=$(CLICKHOUSE_HOST) \
	--clickhouse_port=8123 \
	--clickhouse_database=lakehouse \
	--clickhouse_table=events \
	--clickhouse_user=lakehouse \
	--clickhouse_secret=$(CLICKHOUSE_SECRET) \
	--requirements_file=pipelines/streaming/requirements.txt \
	--setup_file=pipelines/streaming/setup.py \
	--job_name=$(STREAM_JOB_NAME) \
	--labels=app=lakehouse,env=$(ENVIRONMENT) \
	--max_num_workers=$(STREAM_MAX_WORKERS) \
	--worker_machine_type=$(STREAM_WORKER_MACHINE_TYPE) \
	--disk_size_gb=$(STREAM_DISK_GB)
```

> `--requirements_file` makes Dataflow `pip install` dependencies when workers start (PyPI needs internet egress via Cloud NAT); `--setup_file` makes `setup.py` package `transforms.py` as the `lakehouse-streaming` distribution uploaded to workers — otherwise `from transforms import ...` fails on workers. These two flags are the key mechanism that makes local Python files visible on Dataflow workers.

---

## 4. Dataflow Runtime and Operations

### 4.1 Dataflow Architecture and Service Components

```mermaid
flowchart LR
    subgraph CONTROL["Dataflow control plane (managed)"]
        API["Jobs API / console / gcloud"]
        GRAPH["Job graph and transform mapping<br/>compatibility checks"]
        SE["Streaming Engine<br/>state backend / shuffle / watermark coordination"]
    end
    subgraph DATA["Data plane"]
        W1["Worker VM 1<br/>SDK harness + DoFn instances"]
        W2["Worker VM 2<br/>SDK harness + DoFn instances"]
    end
    API --> GRAPH --> SE
    SE -->|"schedule bundles"| W1
    SE -->|"schedule bundles"| W2
    W1 -->|"state reads/writes / remote execution"| SE
    W2 -->|"state reads/writes / remote execution"| SE
    W1 -->|"Pub/Sub / GCS / ClickHouse / Secret Manager"| EXT["External services"]
    W2 --> EXT
```

- **Control plane**: job submission, graph validation, state machine, autoscaling decisions, metric aggregation.
- **Workers**: Compute Engine VMs (machine type set by `--worker_machine_type`, repository default `n1-standard-2`, 30GB disk) running the Beam SDK harness and executing DoFns; workers belong to your project and access GCP resources as `--service_account_email`.
- **Streaming Engine**: moves state, windows, timers, shuffle and watermark coordination for streaming pipelines into the Dataflow backend, leaving workers to run only user code (DoFns). For Pub/Sub streaming jobs, Dataflow enables Streaming Engine by default for newer SDKs (the repository does not pass `--enable_streaming_engine` explicitly; check the actual job properties from `gcloud dataflow jobs describe --full`).

### 4.2 Runner v2, Worker Lifecycle and Autoscaling

- **Runner v2**: Dataflow's current execution backend built on the Beam Portability Framework (workers run the SDK harness and receive bundles over gRPC); works well with Streaming Engine. Features like custom containers (`--sdk_container_image`) require Runner v2.
- **Worker lifecycle**: job submitted → VMs allocated/started (pulling the SDK image) → SDK harness started → `setup()` executed → bundles processed → scaled in when idle or terminated when the job ends. Starting a worker takes tens of seconds to minutes; `--requirements_file` dependency installation stretches cold start further, which is the main reason streaming scale-out is slow to respond.
- **Autoscaling**: streaming jobs adjust worker count based on Backlog (backlogged bytes and estimated processing time) and throughput; scale-up goes up to `--max_num_workers`, scale-down has a cooldown window. Tunable options:
  - `--max_num_workers`: default **2** in this repository (`Makefile`'s `STREAM_MAX_WORKERS ?= 2`); production should raise it substantially;
  - `--num_workers`: initial worker count (at least 1 for streaming);
  - `--autoscaling_algorithm`: `THROUGHPUT_BASED` (streaming default) or `NONE` (fixed workers);
  - scaling decisions rely on Backlog/System Lag, so slow ClickHouse → bundle backlog → autoscale (still capped).
- **Persistent disk**: `--disk_size_gb=30` is per worker; with Streaming Engine, state and shuffle are not on worker local disks, so disk needs are low; without Streaming Engine, streaming windows and state consume worker disk.

### 4.3 Fusion, Stage Boundaries and Shuffle

- **Fusion**: Dataflow fuses adjacent PTransforms that need no shuffle into one stage, executed in a pipelined fashion on the same worker in the same memory, avoiding serialization and network overhead. Fusion is a performance optimization but has side effects: one slow DoFn blocks other DoFns in the same fused stage; `setup()` is called once per DoFn instance on workers of the fused stage.
- **Stage boundaries (breaking fusion)**: `GroupByKey`, `GroupIntoBatches` (stateful/grouping), `Reshuffle`, window merging, certain sinks, and an explicit `beam.Reshuffle()` create materialization boundaries. In this repository:
  - `ReadFromPubSub → Parse → WindowInto` can usually fuse and execute near the source;
  - `ClickHouseShardKey → GroupIntoBatches` introduces a state/grouping boundary, routing data by key to stateful workers;
  - `WriteClickHouse` sits after `GroupIntoBatches` as its own stage (it receives grouped batches);
  - `WriteBronze`/`WriteDeadLetter` are sinks, each forming its own write stage.
- **Shuffle**: batch jobs use the Dataflow Shuffle service; streaming jobs get streaming shuffle and state storage from Streaming Engine (without it, worker-local storage such as RocksDB/Windmill handles it, affected by worker disk and CPU).
- **Practice**: if a fused stage becomes a hot spot (e.g. parsing and sink writing drag each other down in the same stage), use `beam.Reshuffle()` to deliberately break fusion, at the cost of one extra serialization and network hop.

### 4.4 Job State Machine, `--update`, Drain and Cancel

```mermaid
stateDiagram-v2
    [*] --> Pending: submit job
    Pending --> Running: workers ready
    Running --> Updating: submit --update with same job_name
    Updating --> Running: compatibility check passes and takes over
    Updating --> Failed: compatibility check fails or new job fails to start
    Running --> Draining: gcloud dataflow jobs drain
    Draining --> Drained: stop pulling, commit in-flight data and close windows
    Running --> Cancelling: gcloud dataflow jobs cancel
    Cancelling --> Cancelled: terminate immediately, in-flight data may be lost
    Running --> Failed: unrecoverable error or update failure
    Drained --> [*]
    Cancelled --> [*]
    Failed --> [*]
```

| Operation | Behavior | Effect on Pub/Sub | When to use |
| --- | --- | --- | --- |
| Direct submit (no job with that name) | Creates a new job that consumes the subscription's current backlog from the start | New job begins pulling and processing the backlog | First deployment, resubmitting after failure |
| `--update` (`make stream-update`) | Replaces the job graph in place under the **same job_name**, preserving job id and consumption progress | Subscription is not interrupted; messages keep being processed; requires old/new graph compatibility | Compatible code changes, runtime parameter changes such as `max_num_workers`/machine type |
| `drain` | Stops pulling new data from the source, waits for in-flight data and windows to finish emitting, then ends as `DRAINED` | Unconsumed messages stay in the subscription (7 days) and are consumed by the new job afterwards | Incompatible topology changes, key rotation, ClickHouse address change, region migration |
| `cancel` | Stops workers immediately, no guarantee for in-flight output | Unacked messages are redelivered after the deadline; acked but unwritten data may be lost | Emergency stop (e.g. a buggy job flooding bad data), accepting data risk |

**`--update` compatibility rules (practical summary)**:

- Streaming jobs only; must use the same `--job_name`, region and project; the updated job must still be streaming.
- Dataflow performs job graph compatibility checks and transform mapping: DoFn-internal logic changes, partial operator replacements, and runtime parameter changes are usually compatible; structural changes such as changing input/output source types, adding/removing stateful operators, or changing windowing are often rejected (refer to the official "Update an existing pipeline" doc and error messages for the exact compatibility description).
- A failed update does not automatically roll back to the old graph; the old job either keeps running or enters a failed state, handled per the runbook in §6.6.
- For versionable, rollback-friendly releases, consider Dataflow Flex Templates: build an immutable template + container image in CI and specify template version and job_name at startup (see §4.6).

### 4.5 Networking, Logs, Metrics and Cost

**Networking** (combined with the repository configuration):

- Workers live in `lakehouse-<env>-vpc` / `lakehouse-<env>-subnet` (`10.10.0.0/20`) with `private_ip_google_access=true`; Google API traffic uses private routes, internet egress goes through Cloud NAT.
- ClickHouse access: the `clickhouse` Service's Internal LoadBalancer IP (10.x), with NetworkPolicy allowing `10.0.0.0/8`; GKE cluster nodes are private with no public IPs.
- To forbid external IPs on workers in the future, set `--use_public_ips=false` in Dataflow options (not passed explicitly by the repository today; it relies on VPC/firewall policy); also confirm VPC firewall rules allow worker subnet → GKE Pod/ILB on port 8123 and necessary GKE node health-check traffic.

**Logs**: Dataflow worker logs have `resource.type` of `dataflow_step` (user code) or `dataflow_worker`-type resources; common queries (see [docs/operations.md](../../../docs/operations.md)):

```bash
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud logging read 'resource.type="dataflow_step" AND severity>=WARNING' --limit=50
```

Connection and insert errors thrown by `ClickHouseWriter` appear in `dataflow_step` logs; fused-stage log names usually contain several operator labels (compare against step names in the Dataflow console).

**Metrics (Dataflow console → job page, or Cloud Monitoring)**:

| Metric | Meaning | Judgment and action |
| --- | --- | --- |
| System Lag (s) | Max time a current data item has been processing or waiting (includes waiting at the source) | Sustained rise = pipeline can't keep up; check ClickHouse, worker count, fused-stage hot spots |
| Backlog (s / bytes) | Estimated backlog not yet processed in the input source | Main input to streaming autoscaling; compare with Pub/Sub `num_undelivered_messages` |
| Throughput | Elements/bytes processed per second | Compare with producer rate to see whether the job is catching up |
| Data Freshness | Freshness of output data | Compare with SLOs (see §6.8) |
| Duplicates | Dedup/duplicate-related counters (if applicable) | Observe the magnitude of at-least-once duplicates |
| Worker error log count | Count of worker error logs | Use with `dataflow_step` error logs to locate issues |
| DroppedDueToLateness | Elements dropped because the watermark had passed | If clearly greater than 0, review windowing and allowed-lateness config |

**Cost model** (Dataflow bills per second, 1-minute minimum; unit prices vary by region and billing mode; refer to the official pricing page):

- **Worker vCPU·hours + memory GiB·hours**: streaming workers run continuously and are the main cost. Example: default `max_num_workers=2`, `n1-standard-2` (2 vCPU / 7.5 GiB), running at full capacity for 30 days ≈ `2 × 2 × 720 = 2880 vCPU·h`, `2 × 7.5 × 720 = 10800 GiB·h`; even at tiny traffic, a streaming job keeps at least 1 worker.
- **Streaming Engine compute units**: enabling Streaming Engine bills by compute units (regions/billing modes may use other resource metering); typically trades fewer worker resources for lower overall cost; compare against "Streaming Engine off with bigger workers".
- **Persistent Disk**: worker boot disk and `--disk_size_gb`; low needs with Streaming Engine.
- **Dataflow Shuffle** (batch-related, out of scope) and **egress**: same-region traffic between workers and GCP services is usually free; cross-region access and internet access (PyPI, external APIs) incur charges.
- **Related costs**: Pub/Sub throughput and retained storage, GCS storage/operations, always-on ClickHouse nodes, Secret Manager access count. Cost levers: sensible `max_num_workers`, eliminating needless retries, smaller windows to reduce GCS small files and ClickHouse parts, using bronze lifecycle to cold-tier data (see [docs/operations.md](../../../docs/operations.md) §8).

### 4.6 Job Launch Options: Direct Submit, Classic Template, Flex Template and Custom Containers

The repository currently uses **direct submission of the Python entrypoint**: `python pipelines/streaming/ingest.py $(STREAM_ARGS)` (`make stream-deploy` / `make stream-update`). CI/CD can evolve toward templates:

| Option | Mechanism | Pros | Cons | When to choose |
| --- | --- | --- | --- | --- |
| Direct submit (repo status quo) | Local `ingest.py` + `--requirements_file` + `--setup_file` uploaded to Dataflow | Simple, submit on any code change, easy in CI | Dependencies install at worker startup (slow cold start, needs PyPI egress); job definition not versioned in GCS | Development and small-scale production, repository scaffold use cases |
| Classic Template | Pre-"stage" the job graph to GCS, pass `--templateLocation` with `ValueProvider` parameters at launch | Fast startup; template and code version can be archived; launch via `gcloud dataflow jobs run` with parameters | Graph fixed at template creation time; dynamic logic limited; Python SDK must expose runtime params via `ValueProvider` | Ops/scheduling systems needing unified templated launches |
| Flex Template | Package a container image + template spec to GCS, launch via `gcloud dataflow flex-template run` | Dependencies baked into a custom image (fast startup, reproducible, auditable); supports complex startup logic; versionable and rollback-friendly | Needs Docker/Artifact Registry/CI build pipeline; slightly higher cost | Large-scale production with supply-chain governance (fits the repo's Artifact Registry setup) |
| Custom container | Specify a dependency-containing image via `--sdk_container_image` (Runner v2) | Removes `pip install` startup overhead, pins dependencies and system libraries, easy vulnerability scanning | Must maintain image builds and digest pinning | Complex dependencies / startup-time-sensitive / strict security compliance |

Official guidance: attach `--labels` when launching template jobs; this repository's direct-submit approach already applies consistent labels via `--labels=app=lakehouse,env=<env>` (see §6.7).

---

## 5. Line-by-Line Walkthrough of the Repository's Production Pipeline

This section walks through [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) and [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py) in source order.

### 5.1 End-to-End Sequence

```mermaid
sequenceDiagram
    participant P as Producer
    participant PS as Pub/Sub events-raw
    participant SRC as ReadFromPubSub
    participant PF as ParseFn
    participant CHW as ClickHouseWriter
    participant SM as Secret Manager
    participant CH as ClickHouse (ILB 8123)
    participant GCS as GCS bronze / deadletter
    P->>PS: publish JSON event
    PS->>SRC: StreamingPull delivery, ack deadline 60s
    SRC->>PF: raw bytes (timestamp = publish time)
    PF->>PF: parse_event validation and normalization
    alt Parse succeeds
        PF-->>GCS: 60s window writes WriteToParquet Zstd
        PF-->>CHW: parsed events enter 4s window and bucket by crc32(event_id)%64
        Note over CHW: GroupIntoBatches buffers per bucket, up to 5000 rows or 2s
        CHW->>SM: setup() reads versions/latest password
        SM-->>CHW: writer account password
        CHW->>CH: insert row tuples, settings insert_distributed_sync=1
        CH-->>CHW: returns after all shards finish writing
    else ParseError
        PF-->>GCS: side output dead_letter written to .jsonl files
    end
    Note over SRC,PS: Dataflow acks the message after all downstream bundles succeed
```

### 5.2 Module Entrypoint and Dependency Injection

```python
from apache_beam.io import ReadFromPubSub, WriteToParquet, WriteToText
from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows
from transforms import DEFAULT_CLICKHOUSE_SHARDS, ParseError, parse_event, shard_key
```

- `transforms.py` depends only on the Python standard library (`json`, `zlib`, `datetime`), which makes unit testing and auditing easy; together with `ingest.py` it is packaged to workers via `setup.py`'s `py_modules=["transforms"]`.
- `EVENTS_SCHEMA` and `CLICKHOUSE_COLUMNS` define the column order/type contract for bronze and ClickHouse respectively (see §3.4).
- `to_parquet_record` trims to the 5 Parquet fields; `shard_event` returns `(crc32(event_id) % num_shards, event)`, providing KV input for `GroupIntoBatches`.

### 5.3 `ParseFn` and the Dead-Letter Branch

`ParseFn` catches `ParseError` and emits the `dead_letter` side output (code shown in §3.3). Its engineering properties:

- Bad messages do not cause infinite bundle retries, do not block later messages, and do not trigger the Pub/Sub DLQ.
- Dead-letter content is the JSON string `{"error": "...", "raw": "<first 2000 chars of raw text>"}`, written by `WriteToText` in 60s windows to `gs://<bucket>/deadletter/events/dead-letter-*.jsonl`.
- If `raw` is not valid UTF-8, `decode("utf-8", "replace")` keeps it readable with replacement characters; whereas `parse_event` raises `ParseError("payload is not valid UTF-8: ...")` for non-UTF-8 input.

```mermaid
flowchart LR
    MSG["Raw message"] --> PF["ParseFn"]
    PF -->|"validation passes"| OK["parsed main output"]
    PF -->|"ParseError: invalid JSON / non-object / missing field / over-long field / invalid ts / non-UTF-8"| DL["dead_letter side output<br/>{error, first 2000 chars of raw}"]
    DL --> WT["WriteToText<br/>FixedWindows 60s, num_shards=1"]
    WT --> GCSDL["gs://bucket/deadletter/events/dead-letter-*.jsonl"]
    MSG -->|"non-ParseError exception or persistent downstream failure, unacked 5 times"| PS["Pub/Sub DLQ topic events-dlq"]
    PS --> DLQSUB["events-dlq-sub (7-day retention)"]
    DLQSUB -->|"republish after fixing upstream"| RAW["events-raw topic"]
```

---

### 5.4 `ClickHouseWriter`: Connection Reuse, Secret Loading and Writes

```python
def setup(self):
    import clickhouse_connect

    password = self._password
    if not password and self._secret_id:
        from google.cloud import secretmanager

        sm_client = secretmanager.SecretManagerServiceClient()
        name = f"projects/{self._project}/secrets/{self._secret_id}/versions/latest"
        password = sm_client.access_secret_version(name=name).payload.data.decode("utf-8").strip()

    self._client = clickhouse_connect.get_client(
        host=self._host,
        port=self._port,
        username=self._username,
        password=password,
        database=self._database,
        connect_timeout=10,
        send_receive_timeout=60,
    )

def process(self, element):
    _, events = element
    rows = [
        (event["event_id"], event["event_type"], event["ts"], event["source"], event["payload"])
        for event in events
    ]
    if rows:
        self._client.insert(
            self._table,
            rows,
            column_names=CLICKHOUSE_COLUMNS,
            settings={"insert_distributed_sync": 1},
        )
```

Engineering reading:

| Design point | Rationale | Risk/boundary |
| --- | --- | --- |
| Lazy imports of `clickhouse_connect` and `secretmanager` | The driver side (local env submitting the job) need not install these libraries; they are imported only in worker `setup()` | If `--requirements_file` is ineffective, workers fail at startup with `ModuleNotFoundError` |
| Password from `--clickhouse_password` first, else Secret Manager `versions/latest` | Production does not put passwords on the command line/job description; local debugging can pass it explicitly | The password is read once at worker `setup()` and cached in the connection; see §6.5 for rotation |
| `project` falls back to `GoogleCloudOptions.project` | When `--clickhouse_project` is omitted, uses Dataflow's `--project` | If the secret lives in another project, pass `--clickhouse_project` explicitly and grant cross-project access |
| One `self._client` reused per worker | Avoids creating HTTP connections and TLS/auth handshakes per message/batch | One connection per DoFn instance per worker; concurrent connections ≈ worker count × parallelism |
| `connect_timeout=10`, `send_receive_timeout=60` | Prevents worker threads from hanging forever | `60s` equals the Pub/Sub ack deadline: if an insert takes close to 60s, messages may be redelivered, causing duplicate writes and retry amplification |
| `insert_distributed_sync=1` | When writing to the `Distributed` table, waits for all shards to persist before returning, so data is queryable right after the batch returns | Higher latency, lower throughput than async; for high throughput consider `0` and accept visibility delay |
| No explicit try/except, no retry loop | Exceptions propagate to Dataflow, which retries the bundle (at-least-once); idempotency is handled by `ReplacingMergeTree` | Persistent failure exhausts the 5 deliveries, enters the DLQ and fires alerts |

### 5.5 `build_parser` and `run()`: Arguments and Pipeline Assembly

All `build_parser()` arguments and defaults:

| Argument | Default | Notes |
| --- | --- | --- |
| `--input_subscription` | Required | Full Pub/Sub subscription path |
| `--bronze_path` | Required | `gs://<bucket>/bronze/events`; the actual prefix gets `/events` appended |
| `--dead_letter_path` | Required | `gs://<bucket>/deadletter/events`; the actual prefix gets `/dead-letter` appended |
| `--clickhouse_host` | Required | The Makefile resolves the IP from the ILB Service |
| `--clickhouse_port` | `8123` | ClickHouse HTTP port (clickhouse-connect uses the HTTP interface) |
| `--clickhouse_database` / `--clickhouse_table` | `lakehouse` / `events` | Writes to the `Distributed` table |
| `--clickhouse_user` | `lakehouse` | Writer account |
| `--clickhouse_secret` | `""` | Secret Manager secret ID (recommended) |
| `--clickhouse_password` | `""` | Local debugging only; at least one of password/secret is required, else `SystemExit` |
| `--clickhouse_project` | `""` | Defaults to the same as `--project` |
| `--bronze_window_seconds` | `60` | Fixed window for bronze and deadletter branches |
| `--bronze_num_shards` | `1` | Shards per window for bronze files |
| `--clickhouse_window_seconds` | `4` | Fixed window for the ClickHouse branch |
| `--clickhouse_batch_size` | `5000` | Max rows per batch |
| `--clickhouse_max_buffering_seconds` | `2.0` | Max buffering per batch (processing time) |
| `--clickhouse_shards` | `64` (`DEFAULT_CLICKHOUSE_SHARDS`) | Logical bucket count for `crc32(event_id) % N` |

Key steps in `run()`:

1. `known_args, pipeline_args = build_parser().parse_known_args(argv)`: known args go to the app; unknown args (`--runner`, `--project`, `--update`, etc.) go to Beam.
2. `options = PipelineOptions(pipeline_args)`; `options.view_as(StandardOptions).streaming = True` forces streaming mode (any job with an unbounded source must be streaming).
3. Validate secret source: neither `--clickhouse_secret` nor `--clickhouse_password` may be empty, otherwise exit.
4. `project = known_args.clickhouse_project or options.view_as(GoogleCloudOptions).project or ""`.
5. `with beam.Pipeline(options=options) as pipeline:` builds the three branches from §3.1; exiting the context submits/runs the job (with DataflowRunner it submits the remote job and blocks until it finishes).

### 5.6 `transforms.py`: Validation Rules and Boundaries

| Field | Rule | Example failure error message |
| --- | --- | --- |
| Input type | Must be `bytes`/`bytearray`/`str`; bytes must be valid UTF-8 | `payload is not valid UTF-8: ...`, `message must be bytes or str` |
| JSON | Must be valid JSON with an object at the top level | `invalid JSON: ...`, `event must be a JSON object` |
| Required fields | `event_id`, `event_type`, `ts` must exist and be non-`null` | `missing required field: ts` |
| `event_id` | `str` or `int` (`bool` rejected); stripped; non-empty; ≤ **256** chars; ints converted to str | `event_id must be a string or integer`, `event_id is empty`, `event_id exceeds 256 characters` |
| `event_type` | Non-empty string; stripped; ≤ **128** chars | `event_type must be a non-empty string`, `event_type exceeds 128 characters` |
| `source` | May be omitted/`null` → `"unknown"`; must be a string; blank falls back to `"unknown"`; ≤ **64** chars | `source must be a string`, `source exceeds 64 characters` |
| `payload` | `null` → `""`; strings kept as-is; other JSON compactly serialized via `json.dumps(..., separators=(",", ":"), ensure_ascii=False, sort_keys=True)`; UTF-8 byte length ≤ **1,000,000** | `payload exceeds 1000000 bytes` |
| `ts` | `int`/`float` (`bool` rejected): `> 1e11` treated as milliseconds, otherwise seconds; strings parsed as ISO-8601 (`Z` → `+00:00`), timezone-less treated as UTC; normalized to UTC `datetime` | `ts must be an epoch number or ISO-8601 string`, `ts out of range: ...`, `invalid ts: ...`, `ts is empty` |
| `shard_key` | `zlib.crc32(event_id.encode("utf-8")) % num_shards`; `num_shards <= 0` raises `ValueError` | — |

> Expert finding (a real production hazard): `_parse_ts` only checks whether Python `datetime` can represent the value; it does not bound it to ClickHouse `DateTime64(3)`'s valid range (roughly years 1900–2299). For example `ts = 20000000000000` (milliseconds, around year 2603) passes `parse_event` and the Parquet write, but inserting into `lakehouse.events` is rejected by ClickHouse, causing the **whole batch insert to fail**, bundle retries, and eventually the message entering the Pub/Sub DLQ. Recommendation: add a time range check in `parse_event` (e.g. clamp to 1970-01-01 through 2299-12-31, or a business-sensible window like ±10 years) and add corresponding unit tests. This is a textbook case of a poison message / batch poisoning.

### 5.7 Why `ReplacingMergeTree` Makes Retries Safe

DDL ([sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql)):

```sql
CREATE TABLE IF NOT EXISTS lakehouse.events_local ON CLUSTER lakehouse
(
    event_id    String,
    event_type  LowCardinality(String),
    ts          DateTime64(3, 'UTC'),
    source      LowCardinality(String),
    payload     String,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/lakehouse/events_local',
    '{replica}',
    ingested_at
)
PARTITION BY toYYYYMM(ts)
ORDER BY (event_type, ts, event_id)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS lakehouse.events ON CLUSTER lakehouse
AS lakehouse.events_local
ENGINE = Distributed(lakehouse, lakehouse, events_local, rand());
```

- **The sort key is the dedup key**: during background merges, `ReplacingMergeTree` keeps only the row with the maximum version column (`ingested_at`) among rows with the same `ORDER BY (event_type, ts, event_id)` within a partition. When a retry writes the same event, `payload` is identical thanks to deterministic serialization, `ingested_at` takes the latest value, and after merging there is still only one row.
- **Why `ingested_at` is the version column**: on retry the business fields are identical; selecting the latest by write time is enough; `FINAL` queries merge and return the latest row per version column.
- **Query-time dedup**: `SELECT ... FROM lakehouse.events FINAL` (both the README verification SQL and the labs use `FINAL`). `FINAL` has a performance cost; on large tables use the equivalent `GROUP BY event_id` + `argMax(payload, ingested_at)`, or rely on already-merged partitions.
- **Dedup scope and the multi-shard limitation**: dedup happens **within a single shard and single partition**; `Distributed(..., rand())` may place retried batches for the same `event_id` on different shards, and cross-shard duplicates are not automatically removed. For end-to-end dedup: change the Distributed sharding expression to a deterministic key (e.g. `cityHash64(event_id)` or `cityHash64(event_type, ts, event_id)`, requiring a new table/migration), or aggregate-dedup across shards at query time. The current repository's single-shard dev environment (`server.shards=1`) gets full dedup with `FINAL`; with production multi-shard setups this is a boundary to know (see §7.3).
- **Retry safety**: ClickHouseWriter throws → Dataflow retries the bundle → duplicate rows written → `ReplacingMergeTree` merges them away → `FINAL` queries are idempotent; even if cross-shard duplicates occur, event data is still not lost (at-least-once), though queries may see duplicates or need stronger dedup.

### 5.8 Test Strategy: `tests/test_transforms.py`

`transforms.py` is designed to be pure standard library with no Beam dependency, so plain `unittest` covers every validation boundary in milliseconds. [tests/test_transforms.py](../../../tests/test_transforms.py) currently contains 16 test methods (`make test` currently runs 30 tests repo-wide, including script gates and example producer tests):

| Test class | Coverage |
| --- | --- |
| `ParseEventTest` (13) | Millisecond epoch, second epoch (bytes input), ISO-8601 with `Z`, timezone-less ISO as UTC, deterministic payload object serialization (incl. Chinese text/key sorting/`source` blank trimming/timezone conversion), payload string kept verbatim, invalid JSON, non-object, missing required fields (loops over 3 fields), empty `event_id`/`event_type`, invalid `ts` types (bool/null/empty string/invalid date/object), over-limit fields (each of the four fields over-long), fields exactly at the limit are accepted |
| `ShardKeyTest` (3) | Stability and range, custom shard count, non-positive shard count raises |

Not currently covered (good exercises): `ParseFn.process` side-output behavior (can be covered with `apache_beam.testing.util.assert_that` + `TestPipeline`), `ClickHouseWriter.process` row projection (mock client), consistency tests between `EVENTS_SCHEMA` and `to_parquet_record`. CI (`.github/workflows/ci.yml`) also runs `make test`, `make cve` (`pip-audit`), `terraform fmt/validate`, and `helm lint`.

---

## 6. Production Engineering Practices

### 6.1 Schema / Contract Evolution

| Change type | Compatibility | Impact surface in the repo | Recommended process |
| --- | --- | --- | --- |
| Add fields inside `payload` | Compatible | `payload` is stored as a JSON string; bronze/ClickHouse schemas unchanged; downstream parsing (e.g. `from_json` in `orders_gold.py`) must tolerate new fields | Publish upstream first, then update downstream |
| Add a top-level field | Requires synchronized changes | `transforms.py` currently only retains 5 fields; new top-level fields are silently dropped (`parse_event` returns a fixed dict) | Change `transforms.py`, `EVENTS_SCHEMA`, `CLICKHOUSE_COLUMNS`, `to_parquet_record`, the ClickHouse DDL and tests; roll out via `--update` or drain + resubmit |
| Tighten validation (e.g. `event_id` 256 → 128) | Breaking | Previously valid messages suddenly land in the GCS dead-letter layer | Measure violation volume first, coordinate with upstream, roll out gradually and watch dead-letter alerts |
| Loosen validation (raise limits) | Compatible | Old data unchanged; downstream storage must absorb it | First assess column width and memory impact in ClickHouse/Parquet |
| Change `ts` parsing rules | High risk | Affects the `ts` data column and partitioning | Add unit tests and side-by-side dual-write verification first |
| Remove/rename a required field | Breaking | Massive dead-lettering of old messages | Version `event_type` or use a new topic + new pipeline; do not change in place |

### 6.2 JSON vs. Avro / Protobuf and Serialization Considerations

| Dimension | JSON (repo status quo) | Avro / Protobuf (supported by Pub/Sub schemas) |
| --- | --- | --- |
| Readability and debugging | Good; can be constructed directly with `gcloud publish` | Needs tooling to decode; higher troubleshooting cost |
| Size and parsing cost | Larger text, higher parsing CPU (but `transforms.py` pure stdlib is controllable) | Compact binary, fast parsing |
| Contract enforcement | Application-level validation (`parse_event`); invalid data goes to dead letters on the consumer side | Rejected at publish time by Pub/Sub per schema; problems surface earlier |
| Evolution capability | Flexible but easy to lose control | Strict schema evolution rules with revision management |
| Fit for this repo | `ParseFn` parses JSON directly; `payload` stored as a string in bronze | Requires Avro/Proto parsing dependencies; changes to `ParseFn`, `EVENTS_SCHEMA` (possibly struct/binary columns) and all downstream consumers |
| Recommendation | Keep JSON + strict application validation for small/medium volumes and fast team iteration | Consider Avro/Proto for multi-team shared production streams with strong contracts and bandwidth/parsing sensitivity |

Serialization considerations:

- DoFn instances and their constructor arguments must be picklable; never put client objects, generators or file handles in `__init__`.
- Element size affects shuffle and state memory; the `payload` limit of 1 MB is a per-message boundary, and a batch of 5000 rows could theoretically reach several GB (practically bounded by Pub/Sub's 10 MB per-message limit and traffic distribution); watch worker memory.
- Python `datetime` round-trips through Beam's default coder and PyArrow `timestamp("ms", tz="UTC")` timezone semantics must agree; normalize all times to UTC at the entrypoint.
- Deterministic `sort_keys=True` serialization of `payload` makes redelivered events byte-identical — a hidden prerequisite for idempotent dedup.

### 6.3 Load Testing and Capacity Planning

**Order-of-magnitude estimates (using the window and bucket parameters as an example)**:

- 4s fixed window, 2s max buffering, 64 logical buckets, 5000 max rows per batch:
  - Elements per bucket per window ≈ `event rate × 4s ÷ 64`. At 3,000 events/s: 12,000 per window, ~188 per bucket (far below 5000, so **batches are triggered mainly by the 2s buffering timer**, not by batch size).
  - Insert frequency: at most 64 inserts per window (one per bucket), one window every 4s → peak ~16 inserts/s; each `insert_distributed_sync=1` waits for all shards.
  - To trigger by batch size, each bucket needs ≥5000 rows per 2s → about `5000 × 64 ÷ 2 = 160,000 events/s`, far beyond typical scenarios; so tuning focuses on **reducing small inserts and parts pressure**, not increasing `batch_size`.
- Bronze: 60s window, 1 file per window → 1,440 files/day (regardless of traffic), scanned daily by batch; if file count grows under high traffic, consider raising `--bronze_window_seconds`.
- Workers: default `max_num_workers=2`, `n1-standard-2` (2 vCPU/7.5 GiB). CPU cost of parsing 10M events/day, HTTP insert threads for 64 parallel buckets, and PyArrow Parquet write memory all need real measurement; during load tests watch Dataflow System Lag, Backlog, worker CPU, ClickHouse `system.query_log` and `system.parts`, and raise `STREAM_MAX_WORKERS` and machine type gradually.
- ClickHouse: with `insert_distributed_sync=1`, each insert is a distributed write; concurrent connections/inserts ≈ number of running `ClickHouseWriter` instances across workers; ensure it stays within ClickHouse's `max_concurrent_queries`/connection capacity. Synchronous write latency directly affects bundle duration and throughput.

**Capacity lever table**:

| Lever | Direction | Effect | Cost |
| --- | --- | --- | --- |
| `STREAM_MAX_WORKERS` (`--max_num_workers`) | Increase | More parallel parsing and writes; higher autoscale ceiling | Linear cost increase; quota-limited |
| `--worker_machine_type` | Bigger machine | More vCPU/memory per worker | Higher unit price; slower startup |
| `--clickhouse_window_seconds` | Increase | Fewer inserts per window, less state and fewer parts | Higher real-time visibility latency |
| `--clickhouse_batch_size` | Increase | Larger batches amortize fixed overhead | Higher latency; costlier retry on batch failure |
| `--clickhouse_shards` | Increase | More parallel buckets; smaller single connection/batch | More state keys and more inserts (until limited by batch_size) |
| `--bronze_window_seconds` | Increase | Fewer GCS files | Higher bronze visibility latency; windows hold state longer |
| ClickHouse `server.shards` | Increase | Scale write and query parallelism | Deployment and resharding cost; cross-shard dedup boundary more visible |
| `insert_distributed_sync` | 0 | Faster writes | May not be queryable immediately after return; failure semantics change |

### 6.4 Poison Message Handling

| Type | Symptom | Current handling | Recommendation |
| --- | --- | --- | --- |
| Parse failure (invalid JSON, missing fields, over-long, invalid ts, non-UTF-8) | `ParseError` | GCS deadletter; main path unaffected and message acked normally | Keep; monitor dead-letter file volume and sample contents |
| Extreme `ts` rejected by ClickHouse | `parse_event` passes but `insert` reports `DateTime64` out of range | Whole batch fails and retries; eventually all messages in that batch (including good ones) go to the Pub/Sub DLQ | Add a time range check in `parse_event`; see §5.6 |
| Batch/row too large causing memory or ClickHouse limits | Worker OOM or insert errors | Bundle retries, possibly DLQ | Keep the `payload ≤ 1 MB` validation; monitor worker memory and retries |
| Downstream unavailable (ClickHouse outage/wrong password) | Connection failures, insert failures | Bundle retries until the 5-delivery limit, then DLQ | Alert + recover promptly; note replay from the DLQ is needed after 5 deliveries |
| Code bug (exception outside `ParseFn`) | Persistent failure | Retry → DLQ | Fix, then `make stream-deploy` or `--update`; replay the DLQ |

### 6.5 Impact of Secret Rotation on Workers

- `ClickHouseWriter.setup()` reads `versions/latest` and creates the connection only once at the start of a worker's lifetime; **running workers do not automatically pick up a new password**.
- The rotation order in [docs/operations.md](../../../docs/operations.md) §5: add a new Secret version → `make secrets` to sync the Kubernetes Secret → `rollout restart statefulset/clickhouse-server` (ClickHouse takes effect with the new password) → `drain` the old Dataflow job and `make stream-deploy` (new workers read the new password).
- **Critical risk window**: between the ClickHouse restart and the new Dataflow job becoming ready, old workers keep writing with the old password, failing and retrying; if failures persist until messages reach the 5-delivery limit, messages are forwarded to the DLQ (leaving the main subscription). So the safer production order is: **drain the Dataflow job first (stop pulling; Pub/Sub retains the backlog), then rotate the ClickHouse password, then `make stream-deploy`**, which avoids DLQ accumulation; alternatively accept a short failure window and replay the DLQ after recovery (§7.1 of operations). Either way, before rotating confirm the new Secret version is readable, and keep the old version (before `disable`) for rollback.
- Secret Manager read failures (IAM revoked) show up as worker `setup()` failures and a job that cannot become ready: check `lakehouse-streaming`'s `secretmanager.secretAccessor`.

### 6.6 Safe Release / Update / Rollback Runbook

```mermaid
sequenceDiagram
    participant OP as On-call engineer
    participant CI as CI (make test / make cve)
    participant CLI as Makefile
    participant OLD as Old job lakehouse-env-stream-ingest
    participant NEW as New job (same name)
    participant PS as Pub/Sub subscription
    OP->>CI: Submit PR, unit tests + pip-audit + lint all green
    OP->>CLI: make stream-update (compatible change)
    CLI->>NEW: ingest.py ... --update
    NEW->>OLD: compatibility check and state takeover
    alt Update succeeds
        NEW-->>PS: continue consuming the same subscription
        OP->>NEW: watch System Lag / Backlog / logs / ClickHouse writes
    else Update rejected or fails
        CLI-->>OP: compatibility error
        OP->>CLI: gcloud dataflow jobs drain JOB_ID
        OLD-->>PS: stop pulling, commit in-flight windows (messages retained 7 days)
        OP->>CLI: make stream-deploy (fixed/reverted code)
    end
```

- **Before release**: `make test`; `make cve`; confirm dependency changes are pinned; production changes go through PR review; confirm the Secret version and ClickHouse are available.
- **During release**: after `make stream-update`, watch for 10–15 minutes: job `currentState=RUNNING`, System Lag falling back, `num_undelivered_messages` not growing continuously, no ERROR in `dataflow_step`, no new messages in the DLQ subscription, new events visible in ClickHouse.
- **Rollback**:
  - Compatible update: run `make stream-update` again with the previous code version (provided the graphs remain compatible); if graphs are no longer compatible, "drain the old job + `make stream-deploy` with the previous code".
  - With templates: publish the previous Flex Template version and start with a new job_name; after verification drain the new-version job.
- **Job name reuse**: `--update` requires an active job with the same name; after `drain` completes, you can submit a new job with the same name via `make stream-deploy`. Never run two active jobs with different names consuming the same subscription (it splits messages and breaks processing completeness, unless you deliberately do blue/green verification with parallel consumption).

### 6.7 Multi-Environment, Naming and Labels

- All resources derive from `name_prefix = "lakehouse-${var.environment}"`: topics, subscriptions, DLQ, bucket (`<project>-lakehouse-<env>`), Secret (`lakehouse-<env>-clickhouse-password`), Dataflow job name (`lakehouse-<env>-stream-ingest`).
- Job labels: `--labels=app=lakehouse,env=<env>` (Makefile), used for cost allocation, Cloud Monitoring filtering and bulk operations; Terraform resources use `labels = var.labels` (default `{app = "lakehouse"}`).
- Use separate GCP projects per environment, or at least separate VPC/bucket/ClickHouse, so dev load-test traffic doesn't pollute prod data and billing.
- Job names include the environment, which naturally prevents `--update` from accidentally updating another environment.

### 6.8 Alerting and SLO Definitions

| SLO dimension | SLI definition | Measurement | Suggested target (example) | Alert |
| --- | --- | --- | --- | --- |
| Ingestion freshness | Latest ClickHouse event time vs. current time | `SELECT now64(3) - max(ingested_at) FROM lakehouse.events` (or compare with publish-side time) | P95 ≤ 15s (4s window + 2s buffering + watermark + insert) | Dataflow System Lag / Backlog; Pub/Sub `oldest_unacked_message_age` |
| End-to-end latency | Event publish time (Pub/Sub `publish_time`) to queryability in ClickHouse | Sampled timestamps, or compare publisher time with `ingested_at` | P99 ≤ 30s | Trend dashboards as above |
| Data completeness | Published count vs. deduplicated bronze/ClickHouse count | Publisher counters + `uniqExact(event_id)` comparison | ≥ 99.99% within 24h | Reconciliation job + dead-letter volume |
| Parse error rate | GCS dead-letter lines / total messages | `gcloud storage ls` counting or log statistics | Continuously 0 (brief rise allowed during publisher bugs) | DLQ alert + dead-letter file growth notification |
| Dead letter / delivery failure | Unacked messages in DLQ subscription, `dead_letter_message_count` | Existing repo alert (threshold 0, duration 0s) | 0 | `dlq_backlog` |
| Backlog | Main subscription `num_undelivered_messages` | Existing repo alert (default threshold 10000 for 5 minutes) | < 5 minutes of throughput | `stream_backlog` |
| Stability | Job restart/failure count | `gcloud dataflow jobs list` / logs | No frequent restarts | Job failure alert |

Existing alerting gaps and suggestions: add `oldest_unacked_message_age > 300s`, a rate alert on `expired_ack_deadline_message_count`, Dataflow job failure/stop alerts, ClickHouse `FailedInsertQuery` and `MaxPartCountForPartition` (see [docs/operations.md](../../../docs/operations.md) §2). All alerts only notify if `alert_notification_channel_ids` is bound.

---

## 7. Expert Topics

### 7.1 Internals of Windows, Triggers and Watermarks

- **Window assignment**: when an element enters `WindowInto`, the `WindowFn` computes its window set (`FixedWindows` one window, `SlidingWindows` several, `Sessions` one initially and merged as new elements arrive). Window state is stored keyed by `(key, window)`.
- **Watermark propagation**: the source (Pub/Sub subscription) maintains the input watermark; each stage's watermark is a function of upstream watermarks and its own processing progress, and is "held" when:
  - a bundle has not yet committed its outputs;
  - a grouping/stateful stage waits for state and timers on a key;
  - a window waits for the watermark to pass the window end to fire the default trigger.
  Downstream window closure depends on the watermark passing `window.end + allowed_lateness`; a slow stage drags downstream watermarks, showing up as rising System Lag.
- **Panes and triggers**: each trigger firing produces a pane; `AfterWatermark` can fire first when the watermark passes the window end, combining `early=...` / `late=...` for early/late firings; `Repeatedly` allows multiple firings. `GroupIntoBatches`'s internal state + processing-time timer flushes early within a window, but final window cleanup still depends on watermark progress.
- **Late data and retractions**: when an element's timestamp is earlier than the current input watermark and its window is past `allowed_lateness`, the element is dropped (observable via Dataflow metrics). Beam's `ACCUMULATING_AND_RETRACTING` model provides retraction semantics for old results, but Dataflow/Python ecosystem support is limited; production commonly uses **idempotent overwrite** (version columns in `ReplacingMergeTree`, Iceberg `MERGE`) instead of retractions.
- **Implications for this pipeline**: windows are based on Pub/Sub publish time, so lateness mainly comes from failure redeliveries and long delays; if business requires event-time windows on `ts`, after `ParseFn` reset element timestamps via `beam.Map(...).with_output_types(...)` (or use `ReadFromPubSub(timestamp_attribute=...)`), and pair it with `allowed_lateness` and lateness monitoring — but the repository deliberately keeps `ts` as a data column and uses publish time to guarantee low latency; that is an explicit architectural trade-off.

### 7.2 State and Timer Patterns

| Pattern | Mechanism | Notes |
| --- | --- | --- |
| Streaming batch accumulation | `BagState` + count/size + processing-time `TimerSpec` | The standard implementation inside `GroupIntoBatches`; reused directly by this repo |
| Deduplication | `ValueState[bool]` / `SetState` + event-time or processing-time TTL timer | State cardinality = unique keys per window; assess memory; the repo deduplicates in storage rather than in Beam state |
| Sessions / timeouts | Reset timer per element, emit aggregate in `on_timer` | Timer count is proportional to keys; watch for "timer storms" |
| Rate limiting / buffering to external systems | State records last flush time, timer delays writes | Suitable for external sinks like ClickHouse, though this repo already achieves a similar effect via `GroupIntoBatches` |

Practical points: state key cardinality must be bounded; use `GroupIntoBatches.WithShardedKey` or custom bucketing to avoid single-key hot spots; timers are persisted resources per key, and state/timers must remain compatible with the new graph across restore/update (`--update`); state cleanup depends on window closure and timer firing — without cleanup, Streaming Engine state and cost keep growing.

### 7.3 ClickHouse Sink Tuning

```mermaid
flowchart LR
    EV["parsed events"] --> WIN["FixedWindows 4s"]
    WIN --> KEY["key = crc32(event_id) % 64"]
    KEY --> GIB["GroupIntoBatches.WithShardedKey<br/>one state batch per key per window"]
    GIB -->|"reaches 5000 rows"| BATCH["batch"]
    GIB -->|"max buffering 2s timer expires"| BATCH
    BATCH --> INS["ClickHouseWriter.insert<br/>insert_distributed_sync=1"]
    INS --> DIST["lakehouse.events (Distributed, rand())"]
    DIST --> S1["shard 1 events_local"]
    DIST --> S2["shard 2 events_local"]
    S1 --> PART["ReplacingMergeTree background merge<br/>ORDER BY (event_type, ts, event_id)"]
    S2 --> PART
```

- **Why both a 4s window and a 2s buffer**: the window bounds state lifetime and sets the output cadence; `max_buffering_duration_secs=2` lets earlier elements in the window flush without waiting for window closure, lowering end-to-end latency while guaranteeing second-level visibility at low traffic.
- **`insert_distributed_sync=1`**: waits for all shards before returning, giving immediate read-after-write visibility; the cost is higher latency and sensitivity to inter-shard sync under concurrent writes. At high throughput you can switch to `0` (asynchronous distributed write); batch return then does not mean data is queryable, requiring acceptance of second-level visibility delay; failure semantics also become partially visible, but `ReplacingMergeTree` idempotency still holds.
- **Parts pressure**: each ClickHouse `MergeTree` insert creates one or more parts; too many parts trigger background merge pressure, `parts_to_delay_insert` insert delays, and `parts_to_throw_insert` insert rejections ("Too many parts"), which in turn cause bundle retries, rising latency, and even DLQ. The repo uses a relatively large `batch_size` (5000) and a 4s window to lower part creation rate; still monitor `MaxPartCountForPartition` and `system.parts` ([docs/operations.md](../../../docs/operations.md) §1). Mitigations:
  - Increase `--clickhouse_window_seconds` to reduce the number of windows (one insert per bucket per window);
  - Lower `--clickhouse_shards` (fewer concurrent buckets/inserts, but larger batches) or raise `--clickhouse_batch_size` so large batches absorb more elements;
  - Add `server.shards` to spread writes horizontally (also introducing the cross-shard dedup boundary);
  - Tune ClickHouse background merge threads and `parts_to_delay_insert` (requires capacity assessment; be cautious changing defaults).
- **Connections and concurrency**: each `ClickHouseWriter` instance holds one `clickhouse_connect` client; worker count × parallel instances = concurrent HTTP connections on the ClickHouse side; assess against `max_concurrent_queries`, network and CPU.
- **Cross-shard dedup**: as noted in §5.7, under `Distributed(..., rand())` duplicates of the same `event_id` may land on different shards; a thorough fix for strict idempotency is a deterministic sharding key + `ReplacingMergeTree`, or aggregating by `event_id` at query time; if changing the table is impractical, `optimize`/`FINAL` only deduplicates within a single shard, and you must tolerate cross-shard duplicates at the business layer (paired with `uniqExact` reconciliation).

### 7.4 Fusion, Stages and Performance

- Fusion reduces serialization overhead but makes slow DoFns block each other: if `ReadFromPubSub → ParseFn` fuse into one stage, slow parsing directly slows source pulling; after `GroupIntoBatches`, `WriteClickHouse` logic is usually independent.
- When isolation is needed, use `beam.Reshuffle()` to add a materialization boundary (cost: one shuffle serialization). In the Dataflow console, look at "Fused stages" and each step's System Lag and element counts to tell whether the hot spot is in parsing, grouping or writing.
- Python DoFn's GIL and threading model: `ClickHouseWriter` is I/O-bound (HTTP inserts), so parallel instances on the same worker can overlap network waits; `ParseFn` is CPU-bound, so worker vCPU count caps throughput. Before upgrading from `n1-standard-2` to `n2-standard-4`, confirm whether the bottleneck is CPU or ClickHouse I/O.

### 7.5 Autoscaling Heuristics and Streaming Engine Concepts

- **Heuristics**: Dataflow streaming scales by Backlog (estimated seconds to drain the backlog) and throughput; scale steps and cooldown times smooth changes. Because worker startup requires pulling images, installing dependencies and running `setup()`, scale-out response to bursts has minute-level latency; for known peaks raise `--max_num_workers` in advance or fix a minimum worker count (`--num_workers`).
- **Streaming Engine internals**: state, timers, watermarks and shuffle are hosted by the service backend (Windmill-like architecture); workers become stateless compute nodes, enabling faster scaling and less reliance on local disk; the backend partitions state by key range, persists it, and supports streaming shuffle; billing meters Streaming Engine compute units separately. It makes "small machines + autoscale-in" more economical, but be aware of network round-trips between workers and backend for ultra-low-latency scenarios.
- **Runner v2**: under the Portability framework, the SDK harness communicates with the runner over gRPC; Fusion, state access and bundle scheduling are implemented in the new architecture; custom containers require Runner v2.

### 7.6 `--update` Compatibility Rules (Practical Checklist)

1. `--update` is supported for streaming jobs only, and the updated job must remain streaming; use a new job for batch jobs.
2. Must share the same name and region; the job name comes from `--job_name` (Makefile's `STREAM_JOB_NAME`).
3. Changes to input/output types, windowing strategy, or adding/removing stateful operations are usually incompatible; DoFn implementations, resource parameters, and some operator replacements may be compatible.
4. During an update, state (such as `GroupIntoBatches` state and timers) must be recognizable by the new graph; this means after changing the key structure or bucket count of `ClickHouseShardKey`, or the window length, prefer drain + resubmit (accepting brief duplication/latency absorbed by the idempotency layer).
5. Before updating, back up the current job configuration and image/dependency versions via `gcloud dataflow jobs describe <JOB_ID> --full`; if the update fails, roll back per §6.6.

### 7.7 Cost/Performance Trade-off Cheat Sheet

| Choice | Performance/latency | Cost | Reliability impact |
| --- | --- | --- | --- |
| Small windows (4s vs. 60s) | Lower latency, more inserts/files | More GCS files, ClickHouse parts, state maintenance | Smaller batches mean smaller failure/retry blast radius, but more inserts |
| `insert_distributed_sync=1` vs. `0` | Sync is slower with instant visibility; async is faster with delayed visibility | Sync is more sensitive to ClickHouse concurrency/latency | Async failure makes "written or not" harder to define; idempotency still required |
| Streaming Engine on vs. off | On: lightweight workers, fast scaling; Off: depends on bigger workers | On: extra compute-unit billing; Off: more worker resources | On: state stored by managed backend, updates/recovery more robust |
| More workers (`max_num_workers`) | Higher parallelism | Linear cost increase | Over-scaling may overwhelm ClickHouse (assess in tandem) |
| Larger `--bronze_window_seconds` | Higher bronze visibility latency | Fewer files, lower batch overhead | Windows hold state longer; failure recompute granularity grows |
| JSON vs. Avro/Proto | Binary saves bandwidth/CPU | Migration and tooling cost | Strong schema reduces dirty data but weakens flexibility |

### 7.8 Alternatives Comparison

| Option | Mechanism | Strengths | Limitations | When it fits |
| --- | --- | --- | --- | --- |
| **Dataflow + Beam (repo status quo)** | Managed runner + Streaming Engine + autoscaling | Mature window/state/watermark model; serverless operations; deep integration with Pub/Sub/GCS/BigQuery; `--update` support | Steep learning curve and complex cost model; Python state/trigger capabilities less complete than Java; cross-shard idempotency must be built | Windowed aggregation, complex stream processing, on-demand scaling; team willing to invest in learning |
| **Spark Structured Streaming on Dataproc** | Spark micro-batch/continuous processing, cluster or Serverless (check latest docs) | Reuses Spark/Scala ecosystem and team skills; can reuse Iceberg connectors; unified code with batch | Always-on cluster or heavier runtime, high ops/tuning cost; micro-batch latency typically seconds; different autoscaling experience than GCP streaming | Large existing Spark assets; complex streaming SQL/ML pipelines |
| **Cloud Run consumers (Pub/Sub pull / Consumer Groups)** | Stateless container instances pull from Pub/Sub subscriptions (or push to Cloud Run), autoscaling by concurrency/CPU | Simple, fast startup, pay-per-use (scale to zero except min instances); language-agnostic; controllable containers | No Beam window/state/watermark abstractions; concurrency and ordering control must be self-built (ordering key + per-key serialization); long connections and graceful shutdown; limited local state | Simple "read events → write ClickHouse/API" ETL without windowed aggregation; teams preferring microservices |
| **Pub/Sub Cloud Storage subscription / BigQuery subscription** | Exports directly to GCS (Avro/Text etc.) or BigQuery without a compute engine | Minimal operations, no Dataflow needed | Cannot write ClickHouse directly; format/partitioning limited by subscription capabilities; no parse validation or dead-letter side output | Only raw landing (bronze) or direct BigQuery ingestion is needed |

> Selection advice: for this repository's "Parquet bronze + ClickHouse real-time layer + idempotent dedup" shape, Dataflow remains the best-fit managed option; if you only ever need simple ClickHouse writes without Beam state capabilities, consider a Cloud Run consumer + the same `ReplacingMergeTree` idempotency layer, using ordering keys to preserve per-entity order.

---

## 8. Lab Manual (Labs)

> All labs use repository commands and `gcloud`; complete the environment variables and `ch_query` definition in §0.3 first. Run Lab 3B and Lab 6 in the dev environment only.

### Lab 1: Smoke Event + ClickHouse Query

**Goal**: verify Pub/Sub → Dataflow → ClickHouse end to end and observe the end-to-end latency magnitude.

```bash
make smoke
# A few seconds later (4s window + 2s buffering + watermark + write):
ch_query "SELECT event_id, event_type, ts, source, payload FROM lakehouse.events FINAL WHERE event_id = 'smoke-1'"
```

**Expected observations**:

- `make smoke` prints `messageIds: [...]` (one message published to `lakehouse-<env>-events-raw`).
- The query returns one row within seconds: `smoke-1 | smoke | 2024-12-20 00:00:00.123 | cli | {"ok":true}`.
- Not finding it for the first few seconds is normal (waiting for window closure + write) — this illustrates the "ingestion freshness" baseline of §6.8 (starting around 5–10 seconds, depending on watermark progress and backlog).

### Lab 2: Inspect the Pub/Sub Subscription and DLQ Subscription

**Goal**: verify the subscription properties, DLQ policy and retention actually created by Terraform.

```bash
gcloud pubsub subscriptions describe "$SUB" --project="$PROJECT_ID"
gcloud pubsub subscriptions describe "$DLQ_SUB" --project="$PROJECT_ID"
gcloud pubsub topics list --project="$PROJECT_ID" --filter='name:lakehouse'
```

**Expected observations**:

- `ackDeadlineSeconds: 60`; `messageRetentionDuration: "604800s"`; `retainAckedMessages` false (may be omitted); `deadLetterPolicy` points to `lakehouse-<env>-events-dlq` with `maxDeliveryAttempts: 5`; `retryPolicy` 1s/60s; `expirationPolicy` empty (never expires).
- `DLQ_SUB` subscribes to the DLQ topic with 7-day retention.
- ⚠️ Do **not** casually run `subscriptions pull --auto-ack` on the main subscription that Dataflow is consuming: it competes with Dataflow and may ack messages directly, starving the main path. Read-only `describe` is safe; if you truly need to `pull`, use the DLQ subscription, or only do it in dev and accept that the message disappears from the main path.

### Lab 3: Dead-Letter Paths (GCS Dead Letters + Pub/Sub DLQ)

**Goal**: distinguish and observe the two dead-letter paths.

**A. Parse failure → GCS dead letter (does not go through Pub/Sub DLQ)**

```bash
# 1) Invalid JSON
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" --message='{not-json'
# 2) Missing required fields
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"bad-1","event_type":"click"}'
# 3) Over-long event_id
BAD_ID=$(python -c 'print("x"*300)')
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message="{\"event_id\":\"$BAD_ID\",\"event_type\":\"click\",\"ts\":1734652800}"

# Wait about 1 minute for the window file, then inspect; or inspect existing files directly
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
LATEST=$(gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 1)
gcloud storage cat "$LATEST" | tail -n 5
```

**Expected observations**:

- Dead-letter files appear under `gs://<bucket>/deadletter/events/` with file names containing the window interval (`-W-SSSSS-of-NNNNN` template) and a `.jsonl` suffix.
- Each line looks like `{"error": "invalid JSON: ...", "raw": "{not-json"}`, `{"error": "missing required field: ts", ...}`, `{"error": "event_id exceeds 256 characters", ...}`.
- The main subscription's DLQ subscription remains empty (`gcloud pubsub subscriptions pull "$DLQ_SUB" --project="$PROJECT_ID" --limit=5` returns nothing) — because `ParseFn` caught the error and acked the message normally.

**B. Persistent downstream failure → Pub/Sub DLQ (optional, dev only)**

```bash
# Make ClickHouse unwritable (DEV ONLY! Note the original replica count and restore at the end)
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=0
# Publish a few test events
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message="{\"event_id\":\"dlq-demo-1\",\"event_type\":\"dlq_demo\",\"ts\":$(date +%s000),\"source\":\"cli\"}"

# Watch error logs and the DLQ (may take several minutes depending on retries and ack deadline behavior)
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=20
gcloud pubsub subscriptions describe "$DLQ_SUB" --project="$PROJECT_ID"

# Restore ClickHouse
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=1
kubectl -n lakehouse rollout status statefulset/clickhouse-server

# Inspect and consume DLQ messages (use --auto-ack after confirming content; DATA output is usually base64)
gcloud pubsub subscriptions pull "$DLQ_SUB" --project="$PROJECT_ID" --limit=10 --auto-ack
```

**Expected observations**: while ClickHouse is unavailable, worker logs show connection/insert errors and System Lag and backlog rise; after 5 delivery attempts messages enter `lakehouse-<env>-events-dlq`, and `events-dlq-sub` shows unacked messages (triggering the `dlq_backlog` alert if notification channels are configured). After recovery, republish DLQ message data to `events-raw` to complete replay (`--format='value(message.data)'`, then `base64 -d`, fixing content as needed). Note: during the lab, messages whose bronze branch succeeded but ClickHouse branch failed are not lost, but repeated retries may create duplicate rows in bronze (the batch job deduplicates by `event_id`).

### Lab 4: Observe Dataflow Jobs, Metrics and Logs

**Goal**: use the CLI and console to inspect job status, System Lag, Backlog and error logs.

```bash
gcloud dataflow jobs list --region="$REGION" --status=active
JOB_ID=$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' --limit=1)
gcloud dataflow jobs describe "$JOB_ID" --region="$REGION" --full
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=20 --freshness=1h
gcloud logging read 'resource.type="dataflow_step"' --limit=5 --freshness=10m --format='table(timestamp,severity,textPayload)'
```

**Expected observations**:

- In `jobs list`, the job name is `lakehouse-<env>-stream-ingest`, state `Running`, type `Streaming`.
- `describe --full` shows `environment` (network, subnetwork, service account, machineType, maxWorkers, etc.), the `steps` list (labels like `ReadPubSub`, `Parse`, `BronzeWindow`, `WriteBronze`, `ClickHouseBatch`, `WriteClickHouse`), and current state timestamps.
- Console → Dataflow → job: watch System Lag, Backlog, Throughput, Data Freshness, worker count; error counts for the `WriteClickHouse` step.
- No ERROR logs is normal; if there are many `ClickHouseWriter` errors, troubleshoot per §7.4.

### Lab 5: Simulate Schema/Contract Errors and Verify Rejection

**Goal**: verify the validation boundaries and error messages in `transforms.py` and see which field problems get rejected.

```bash
# Non-object JSON
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" --message='[1,2,3]'
# Invalid ts type
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"bad-ts-1","event_type":"click","ts":true}'
# Invalid ISO ts
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"bad-ts-2","event_type":"click","ts":"not-a-date"}'
# Valid but extremely future time (around year 2603) -- expert challenge: will GCS dead letters or Pub/Sub DLQ catch it?
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"future-ts-1","event_type":"click","ts":20000000000000,"source":"lab"}'
```

**Expected observations**:

- The first three appear in the GCS dead-letter file of the next window with errors `event must be a JSON object`, `ts must be an epoch number or ISO-8601 string`, and `invalid ts: 'not-a-date'`.
- The fourth is the "expert challenge" from §5.6: `parse_event` passes and it enters both branches; bronze accepts the write (`ts` in year 2603), but ClickHouse `DateTime64(3)` is out of range, so `WriteClickHouse` insert fails → retries → eventually the message enters the Pub/Sub DLQ (not GCS dead letters). This verifies the risk of the "time range validation gap" and shows why complete contract validation must happen at the entrypoint.

### Lab 6: Update the Job In Place (`make stream-update`)

**Goal**: master the zero-downtime update procedure for compatible changes.

```bash
# 1) Inspect current jobs
gcloud dataflow jobs list --region="$REGION" --status=active

# 2) In-place update: change max_num_workers from default 2 to 4 (same job name + --update)
make stream-update STREAM_MAX_WORKERS=4

# 3) Verify: still only one active job, same name, eventually Running, worker cap changed
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs describe "$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' --limit=1)" \
  --region="$REGION" --full | grep -i -E 'maxWorkers|currentState|name'
# 4) Smoke test to confirm the pipeline was not interrupted
make smoke
ch_query "SELECT count() FROM lakehouse.events FINAL WHERE event_id = 'smoke-1'"
```

**Expected observations**:

- `make stream-update` prints job submission info; Dataflow creates a replacement job under the same `job_name` (new job id) and the old job is replaced; the console briefly shows `Updating` then returns to `Running`.
- `jobs list --status=active` should not show two active jobs with the same name; subscription consumption is uninterrupted.
- If code/graph changes are incompatible, the update reports a compatibility error: per §6.6, switch to `gcloud dataflow jobs drain <JOB_ID> --region="$REGION"` followed by `make stream-deploy`.

### Lab 7: Local Unit Tests (`make test`)

**Goal**: verify the validation boundaries of `transforms.py` and the repository quality gates.

```bash
make test
# Only the transforms subset:
python -m unittest discover -s tests -p "test_transforms.py" -v
# Dependency CVE gate (requires pip-audit)
make cve
```

**Expected observations**:

- `make test` passes completely; the repository currently has 30 tests (`Ran 30 tests ... OK`), of which `test_transforms.py` has 16 (`Ran 16 tests ... OK`).
- Tests cover every boundary in the §5.6 table (epoch seconds/milliseconds, ISO-8601, `Z`/timezone-less, deterministic payload serialization, required fields, over-long fields, exactly-at-limit fields, shard key stability).
- After changing validation rules in `transforms.py`, update/add tests accordingly; this is CI's first gate.

### Lab 8: Load Testing and Backlog Observation

**Goal**: publish events in bulk via a script and observe Dataflow scaling, Pub/Sub backlog and ClickHouse dedup counts.

```bash
# Use google-cloud-pubsub from the repo dependencies (installed with apache-beam[gcp])
python - <<'PY'
import json, os, time
from google.cloud import pubsub_v1

project = os.environ["PROJECT_ID"]
topic = os.environ.get("TOPIC", f"lakehouse-{os.environ.get('ENVIRONMENT', 'dev')}-events-raw")
publisher = pubsub_v1.PublisherClient(
    batch_settings=pubsub_v1.types.BatchSettings(max_messages=100, max_bytes=1_000_000, max_latency=0.05)
)
topic_path = publisher.topic_path(project, topic)
n = int(os.environ.get("N", "5000"))
futures = []
for i in range(n):
    event = {
        "event_id": f"load-{i}",
        "event_type": "load_test",
        "ts": int(time.time() * 1000),
        "source": "loadgen",
        "payload": {"seq": i},
    }
    futures.append(publisher.publish(topic_path, json.dumps(event).encode("utf-8")))
for f in futures:
    f.result(timeout=60)
publisher.stop()
print(f"published {n} events to {topic_path}")
PY

# Observe results (wait from seconds to tens of seconds depending on backlog)
ch_query "SELECT count() AS total, uniqExact(event_id) AS uniq, min(ts) AS min_ts, max(ts) AS max_ts FROM lakehouse.events FINAL WHERE event_type = 'load_test'"
ch_query "SELECT event_id, count() AS rows FROM lakehouse.events WHERE event_type = 'load_test' GROUP BY event_id HAVING rows > 1 LIMIT 5"
```

**Expected observations**:

- The script prints `published 5000 events ...`; in the Dataflow console Throughput rises and Backlog spikes briefly then falls; worker count scales within `max_num_workers`.
- The ClickHouse query returns `total = uniq = 5000` (single-shard dev environment dedupes fully with `FINAL`); under retries/multi-shard, the second query helps detect cross-shard duplicates (`events` without `FINAL` shows raw row counts).
- Alternative: use the repository's example producer `python examples/orders-realtime/producer/order_event_producer.py --project "$PROJECT_ID" --topic "$TOPIC" --orders 200 --rate 50` (requires `google-cloud-pubsub`; note its `ordering_key` has no effect while the current subscription does not enable message ordering).
- Cleanup: load-test data stays in ClickHouse (filterable by `event_type='load_test'`) and expires via the 90-day TTL; to clean up immediately, run `ALTER TABLE lakehouse.events_local ON CLUSTER lakehouse DELETE WHERE event_type = 'load_test'` in ClickHouse (a mutation; dev only).

### Lab 9 (Optional): DLQ Replay Loop

```bash
# Inspect a DLQ message, extract its data (base64), decode and check, then republish
gcloud pubsub subscriptions pull "$DLQ_SUB" --project="$PROJECT_ID" --limit=1 --format='value(message.data)' | base64 -d
# Fix the issue and republish to the main topic, e.g.:
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"replay-1","event_type":"smoke","ts":1734652800123,"source":"replay"}'
ch_query "SELECT event_id, event_type, source FROM lakehouse.events FINAL WHERE event_id = 'replay-1'"
```

**Expected observations**: replayed messages re-enter the main path and become queryable in ClickHouse within seconds; if the DLQ message format is corrupted, fix `raw` before publishing. After replay completes, `events-dlq-sub` should be empty (`dlq_backlog` alert resolves).

---

## 9. Self-Check, Cheat Sheet, Glossary and Official Links

### 9.1 Chapter Self-Check (with Answers)

**Q1: What is the essential difference between bounded and unbounded data? How does the repository use both?**
A: Bounded data has a definite end and can be recomputed as a whole; unbounded data arrives continuously and can only emit continuously via windows/triggers. The repository's hot path uses Dataflow to consume the unbounded Pub/Sub stream and write bronze and ClickHouse; the batch path boundedly reads GCS bronze increments and `MERGE`s them into Iceberg silver.

**Q2: Does windowing in this pipeline use event time or processing time? What is the evidence?**
A: Element timestamps default to the Pub/Sub publish time (ingestion/publish time); `ParseFn` does not reset timestamps, and `ts` in the message body is only a data column (used for ClickHouse sorting/partitioning and business semantics). Window firing progress is driven by the watermark; `GroupIntoBatches`'s max buffering timer uses processing time.

**Q3: What is a watermark? Why can late data still occur?**
A: A watermark is Beam's heuristic estimate of event-time progress, meaning "data with timestamps less than T has most likely arrived". Due to distributed delays, redeliveries and out-of-order arrival, real data may arrive after the watermark passes the window end (late data); with the default trigger and `allowed_lateness=0`, such data does not trigger further output for that window.

**Q4: What problems do `FixedWindows(60)` and `FixedWindows(4)` + `max_buffering_duration_secs=2` each solve?**
A: The 60s window controls bronze file granularity (one Parquet per window per shard, bounding file count and batch scan volume); the 4s window + 2s buffer controls ClickHouse write latency and batching: the window bounds state lifetime and organizes output, while the 2s buffer lets elements flush without waiting for the window end, giving second-level visibility at low traffic while batching by `batch_size=5000` at high traffic.

**Q5: Why use `crc32(event_id) % 64` as the key for `GroupIntoBatches`? What problems does it introduce?**
A: Events have no natural grouping key; a stable hash into 64 logical buckets enables parallel writes, bounds per-bucket state size, and ensures the same event lands in the same bucket on retries. The cost is at most 64 independent inserts per window (ClickHouse parts pressure), and with a fixed bucket count of 64, per-bucket traffic grows linearly with total traffic; adjust `--clickhouse_shards` based on throughput.

**Q6: Do invalid JSON messages go to the Pub/Sub DLQ? Why?**
A: No. `ParseFn` catches `ParseError` and writes it to GCS dead letters via the side output; the main output lacks that message; Dataflow considers the message successfully processed and acks it. The Pub/Sub DLQ triggers only when a message is not successfully acked and deliveries reach `max_delivery_attempts=5` (e.g. `ClickHouseWriter` keeps throwing, worker errors, non-`ParseError` exceptions, etc.).

**Q7: How does `ReplacingMergeTree` make at-least-once retries safe? What are the boundaries?**
A: The sort key `(event_type, ts, event_id)` is the dedup key, with `ingested_at` as the version column taking the latest value; duplicate rows within the same shard and partition are deduplicated during background merges, and queries with `FINAL` return deduplicated results. Boundaries: dedup is limited to a single shard and single partition; `Distributed` shards by `rand()`, so retried batches may land on different shards causing cross-shard duplicates; `FINAL` has query overhead; deterministic `payload` serialization is the prerequisite for identical content.

**Q8: Why does `ClickHouseWriter` build connections and read secrets in `setup()` rather than `__init__`?**
A: `__init__` runs while building the pipeline graph, and the instance must be serialized and shipped to workers — non-picklable clients or I/O are not allowed there; `setup()` runs once per DoFn instance per worker, making it the right place to establish connections, read secrets, and reuse them across bundles in `process()`.

**Q9: What do `--requirements_file` and `--setup_file` each do? What happens if you remove them?**
A: `requirements_file` makes workers install third-party dependencies such as `apache-beam[gcp]==2.78.0` and `clickhouse-connect==1.14.0` at startup; `setup_file` (`setup.py` with `py_modules=["transforms"]`) packages and uploads the local `transforms.py` to workers. Without the former, `import clickhouse_connect`/`google.cloud.secretmanager` raises `ModuleNotFoundError`; without the latter, `ModuleNotFoundError: transforms` (or module not found) causes job startup failure.

**Q10: What is the difference between `drain` and `cancel`? When do you use `--update`?**
A: `--update`: replaces the graph in place under the same job_name without interrupting subscription consumption; for compatible changes and runtime parameter adjustments. `drain`: stops pulling, finishes in-flight data and windows, then ends; unconsumed messages stay in the subscription (7 days); for incompatible topology changes, key rotation, ClickHouse address changes. `cancel`: stops immediately, in-flight data may be lost; emergency stop only. When an update is rejected by compatibility checks, use drain + `stream-deploy`.

**Q11: After rotating the ClickHouse password, why do old workers fail to write? How do you rotate safely?**
A: `ClickHouseWriter.setup()` reads `versions/latest` only once at worker startup and creates the connection; it does not hot-reload. Rotation requires adding a new Secret version → `make secrets` → restarting ClickHouse to activate the new password → restarting/resubmitting the Dataflow job. If ClickHouse restarts first, old workers keep failing and retrying with the old password during the window, possibly exhausting the 5 deliveries into the DLQ; the safer approach is to `drain` first (Pub/Sub keeps messages), complete rotation, then `make stream-deploy`, or accept a brief failure window and replay the DLQ after recovery.

**Q12: Why can this repository's Dataflow job reach ClickHouse behind an Internal LoadBalancer?**
A: Dataflow workers start in the same VPC/subnet as GKE via `--network`/`--subnetwork` (`lakehouse-<env>-vpc`/`-subnet`); the `ClickHouse` Service is a GKE Internal LoadBalancer (in-VPC IP), and the NetworkPolicy allows `10.0.0.0/8` (the `10.10.0.0/20` subnet falls inside). Workers reach Google APIs via `private_ip_google_access` and internet egress via Cloud NAT. The worker SA is `lakehouse-streaming` with least privilege.

**Q13: How do you estimate ClickHouse write load at 3,000 events/s? Where might the bottleneck be?**
A: A 4s window holds ~12,000 rows; across 64 buckets that is ~188 rows per bucket per window, below 5000, so batches are triggered by the 2s buffering timer; one insert per bucket per window, peaking around 16 inserts/s, each `insert_distributed_sync=1` waiting for all shards. Potential bottlenecks: worker parse CPU, `ClickHouseWriter` concurrent HTTP connections and sync write latency, ClickHouse parts/merge pressure; observe Dataflow System Lag/Backlog, worker CPU, `system.parts`, `system.query_log`, and tune `STREAM_MAX_WORKERS`/windows/buckets/ClickHouse shards accordingly.

**Q14: How should ingestion SLOs be defined and measured? What is lacking in the current alerts?**
A: Define SLIs/SLOs for ingestion freshness (e.g. `now64(3) - max(ingested_at)`, target P95 ≤ 15s), end-to-end latency (publish_time to queryable), completeness (published count vs. deduplicated count), and error rate (dead-letter volume/total). The existing `monitoring.tf` only covers DLQ > 0 and backlog > 10000 for 5 minutes, and notification channels default to empty; add alerts for `oldest_unacked_message_age`, `expired_ack_deadline_message_count`, Dataflow job failures, ClickHouse `FailedInsertQuery`/`MaxPartCountForPartition`, and configure notification channels.

**Q15: When should you consider alternatives?**
A: If you only need simple "read events → write ClickHouse/API" without windowed aggregation or Beam state, a Cloud Run consumer + the same `ReplacingMergeTree` idempotency layer is lighter; if the team has substantial Spark/Iceberg assets and can accept always-on cluster operations, consider Structured Streaming on Dataproc; if you only need raw landing, Pub/Sub Cloud Storage/BigQuery subscriptions remove the compute engine. For this repository, Dataflow is a reasonable choice because it needs bronze Parquet landing, dead-letter side output for parsing, windowed aggregation, and managed autoscaling.

### 9.2 Cheat Sheet

**Makefile targets (streaming-related)**

| Command | Purpose |
| --- | --- |
| `make stream-deploy` | Submit the Dataflow streaming job using `STREAM_ARGS` (requires local `import apache_beam`) |
| `make stream-update` | In-place update with the same `job_name` + `--update` |
| `make smoke` | Publish one test event to `lakehouse-<env>-events-raw` |
| `make test` | Run the `tests/` unit tests (currently 30) |
| `make cve` | `pip-audit -r pipelines/streaming/requirements.txt` |
| `make secrets` | Sync the ClickHouse read/write passwords from Secret Manager into Kubernetes Secrets |
| `make ddl` | Execute `sql/clickhouse/001_init.sql` in ClickHouse (`ON CLUSTER`) |

**Common variable overrides**: `STREAM_MAX_WORKERS` (default 2), `STREAM_WORKER_MACHINE_TYPE` (default `n1-standard-2`), `STREAM_DISK_GB` (default 30), `STREAM_JOB_NAME` (default `lakehouse-<env>-stream-ingest`), `ENVIRONMENT`, `PROJECT_ID`, `REGION`, `BUCKET`. Example runtime parameter change: `make stream-update STREAM_MAX_WORKERS=8`.

**gcloud cheat sheet**

```bash
# Publish an event
gcloud pubsub topics publish lakehouse-<env>-events-raw --project="$PROJECT_ID" --message='{"event_id":"e-1","event_type":"click","ts":1734652800123,"source":"cli"}'
# Inspect subscription / DLQ subscription
gcloud pubsub subscriptions describe lakehouse-<env>-events-stream --project="$PROJECT_ID"
gcloud pubsub subscriptions pull lakehouse-<env>-events-dlq-sub --project="$PROJECT_ID" --limit=10 --auto-ack
# Inspect jobs
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs describe <JOB_ID> --region="$REGION" --full
gcloud dataflow jobs drain <JOB_ID> --region="$REGION"
gcloud dataflow jobs cancel <JOB_ID> --region="$REGION"
# Logs and dead-letter files
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud storage ls "gs://<bucket>/deadletter/events/" | tail -n 5
gcloud storage ls "gs://<bucket>/bronze/events/" | tail -n 5
# Dataflow Flex Template launch (future evolution reference; not used by the repo today)
gcloud dataflow flex-template run lakehouse-<env>-stream-ingest --region="$REGION" --template-file-gcs-location=gs://<bucket>/templates/stream-ingest.json --parameters input_subscription=...
```

**Beam options cheat sheet (relevant to this repo)**

| Option | Category | Notes |
| --- | --- | --- |
| `--runner=DataflowRunner` | Common | Select Dataflow execution |
| `--streaming` | Common | Set in code via `StandardOptions.streaming = True` (equivalent) |
| `--project` / `--region` / `--job_name` | GCP | Job ownership and naming (`lakehouse-<env>-stream-ingest`) |
| `--temp_location` / `--staging_location` | Common | Dataflow staging directories (`gs://<bucket>/temp/...`) |
| `--service_account_email` | GCP | Worker SA (`lakehouse-streaming@...`) |
| `--network` / `--subnetwork` | GCP | Private VPC/subnet (full subnetwork URL) |
| `--labels=app=lakehouse,env=<env>` | Dataflow | Labels (cost and filtering) |
| `--max_num_workers` / `--worker_machine_type` / `--disk_size_gb` | Dataflow | Autoscale cap, machine type, disk |
| `--requirements_file` / `--setup_file` | Common | Worker dependencies and local module packaging |
| `--update` | Common/Dataflow | In-place update of the same-named streaming job |
| `--enable_streaming_engine` | Dataflow | Explicitly enable Streaming Engine (default policy follows actual job properties) |
| `--use_public_ips=false` | Dataflow | Forbid public IPs on workers (optional hardening) |
| `--autoscaling_algorithm=THROUGHPUT_BASED\|NONE` | Dataflow | Streaming autoscaling algorithm |

**ClickHouse verification SQL**

```sql
-- Real-time dedup query (concept)
SELECT event_id, event_type, ts, source, payload
FROM lakehouse.events FINAL
WHERE event_id = 'smoke-1';

-- Freshness (by write time)
SELECT now64(3) - max(ingested_at) AS freshness_seconds FROM lakehouse.events;

-- Event volume in the last minute (by business ts)
SELECT count() FROM lakehouse.events FINAL WHERE ts > now() - INTERVAL 1 MINUTE;

-- Part count per partition (watch for continuous growth)
SELECT table, partition, count() AS parts, sum(rows) AS rows
FROM system.parts WHERE active GROUP BY table, partition ORDER BY parts DESC LIMIT 10;

-- Replication health
SELECT database, table, is_readonly, queue_size, absolute_delay FROM system.replicas;
```

### 9.3 Glossary

| Term | Explanation |
| --- | --- |
| Bounded / Unbounded PCollection | Bounded/unbounded dataset abstractions |
| Event Time / Processing Time | When an event happened / the processing system's clock time |
| Watermark | Estimate of event-time progress that drives window closure |
| Window / Pane / Trigger | Window grouping, a slice of results per firing, trigger rules |
| Accumulation Mode / Allowed Lateness | How result panes accumulate / how long late data is tolerated after window close |
| Ack Deadline / Retention | Deadline to acknowledge a message / how long a subscription retains messages |
| StreamingPull | Pub/Sub's high-throughput bidirectional streaming API for pull subscriptions, used by Dataflow |
| Ordering Key / Message Ordering | Publish-side key + subscriber-side ordered delivery switch |
| Flow Control | Publisher/subscriber limits on in-flight messages/bytes |
| DLQ (Dead-Letter Queue) | Dead-letter topic and separate subscription that receive messages after max delivery attempts |
| Side Output | Named additional output of a Beam DoFn (this repo's `dead_letter`) |
| DoFn Lifecycle | `setup` → `start_bundle` → `process` → `finish_bundle` → `teardown` |
| Coder | Beam element serializer |
| Stateful DoFn / Timer | Per-key state and event-time/processing-time timers |
| GroupIntoBatches / WithShardedKey | Streaming batch accumulation PTransform / the version that re-shards keys |
| Fusion / Stage / Shuffle | Dataflow operator fusion, execution stage, cross-worker data redistribution |
| Streaming Engine | Dataflow's managed state/shuffle/watermark execution backend |
| Runner v2 | Dataflow execution backend based on the Portability framework |
| ReplacingMergeTree / FINAL | ClickHouse deduplicating engine / force merge-dedup at query time |
| `insert_distributed_sync` | Synchronous distributed write switch (waits for all shards) |
| ILB / Workload Identity | GKE internal load balancer / pods accessing GCP as a GSA |
| SLO / SLI | Service level objective / indicator |

### 9.4 Official Links

> The links below were checked for reachability via official documentation mirrors (`docs.cloud.google.cn` and `beam.apache.org`); if `cloud.google.com` is restricted in your network, replace the domain with `docs.cloud.google.cn` to view the same path.

**Cloud Pub/Sub**

- Overview: <https://cloud.google.com/pubsub/docs/overview>
- Subscription overview: <https://cloud.google.com/pubsub/docs/subscription-overview>
- Subscription properties (ack deadline, retention, retry, DLQ): <https://cloud.google.com/pubsub/docs/subscription-properties>
- Pull subscriptions and StreamingPull: <https://cloud.google.com/pubsub/docs/pull>
- Dead-letter topics: <https://cloud.google.com/pubsub/docs/dead-letter-topics>
- Message ordering (ordering keys): <https://cloud.google.com/pubsub/docs/ordering>
- Flow control: <https://cloud.google.com/pubsub/docs/flow-control>
- Schema overview: <https://cloud.google.com/pubsub/docs/schemas>
- Exactly-once delivery: <https://cloud.google.com/pubsub/docs/exactly-once-delivery>
- Replay and seek: <https://cloud.google.com/pubsub/docs/replay-overview>
- Quotas and limits: <https://cloud.google.com/pubsub/quotas>
- Monitoring and subscription monitoring: <https://cloud.google.com/pubsub/docs/monitoring>, <https://cloud.google.com/pubsub/docs/monitor-subscription>

**Cloud Dataflow**

- Streaming pipeline concepts (windows, watermark, triggers): <https://cloud.google.com/dataflow/docs/concepts/streaming-pipelines>
- Streaming Engine: <https://cloud.google.com/dataflow/docs/streaming-engine>
- Job metrics and monitoring interface (System Lag, Backlog, etc.): <https://cloud.google.com/dataflow/docs/guides/using-monitoring-intf>
- Updating an existing pipeline (`--update` compatibility): <https://cloud.google.com/dataflow/docs/guides/updating-a-pipeline>
- Stopping a pipeline (drain / cancel): <https://cloud.google.com/dataflow/docs/guides/stopping-a-pipeline>
- Templates (classic / Flex): <https://cloud.google.com/dataflow/docs/concepts/dataflow-templates>, <https://cloud.google.com/dataflow/docs/guides/templates/creating-templates>, <https://cloud.google.com/dataflow/docs/guides/templates/using-flex-templates>
- Custom containers: <https://cloud.google.com/dataflow/docs/guides/using-custom-containers>
- Quotas and limits: <https://cloud.google.com/dataflow/quotas>
- Pricing: <https://cloud.google.com/dataflow/pricing>
- Pub/Sub pricing: <https://cloud.google.com/pubsub/pricing>

**Apache Beam**

- Documentation home: <https://beam.apache.org/documentation/>
- Beam programming guide: <https://beam.apache.org/documentation/programming-guide/>
- Windowing and watermarks section: <https://beam.apache.org/documentation/programming-guide/#watermarks-and-late-data>
- Triggers section: <https://beam.apache.org/documentation/programming-guide/#triggers>
- Accumulation modes and late data: <https://beam.apache.org/documentation/programming-guide/#window-accumulation-modes>, <https://beam.apache.org/documentation/programming-guide/#handling-late-data>
- State and timers: <https://beam.apache.org/documentation/programming-guide/#state-and-timers>
- Execution model (Fusion, bundles, serialization): <https://beam.apache.org/documentation/execution-model/>
- Python API 2.78.0: `GroupIntoBatches`/utility PTransforms <https://beam.apache.org/releases/pydoc/2.78.0/apache_beam.transforms.util.html>; `WriteToParquet` <https://beam.apache.org/releases/pydoc/2.78.0/apache_beam.io.parquetio.html>; Pub/Sub IO <https://beam.apache.org/releases/pydoc/2.78.0/apache_beam.io.gcp.pubsub.html>

**Internal repository docs**

- [README.md](../../../README.md)
- [docs/operations.md](../../../docs/operations.md) (health checks, alerting, backups, release/rollback, secret rotation, scaling, incident playbooks, cost)
- [docs/security.md](../../../docs/security.md) (CVE governance, networking and IAM, go-live checklist)
- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py), [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)
- [tests/test_transforms.py](../../../tests/test_transforms.py)
- [infra/pubsub.tf](../../../infra/pubsub.tf), [infra/iam.tf](../../../infra/iam.tf), [infra/monitoring.tf](../../../infra/monitoring.tf)
- [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql), [charts/clickhouse/values.yaml](../../../charts/clickhouse/values.yaml)
