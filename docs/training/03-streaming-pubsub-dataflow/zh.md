# 03 · 流式接入层：Cloud Pub/Sub + Apache Beam + Dataflow

> 从零到专家的生产级实战课程（中文版）
> English version: [en.md](en.md)
> 适用仓库：`data-lake-house`（GCP Lakehouse 可部署脚手架）
> 版本基准：`apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0`（见 [pipelines/streaming/requirements.txt](../../../pipelines/streaming/requirements.txt)）

本课程围绕本仓库真实运行的流式链路：
**Pub/Sub → Dataflow（Apache Beam）→ GCS bronze Parquet + ClickHouse（实时服务层）**。
所有代码、Terraform、Makefile 片段都取自仓库本体，课程中的命令都可以在已部署环境直接执行。

---

## 0. 课程导读

### 0.1 你会学到什么

| 章节 | 主题 | 学习成果 |
| --- | --- | --- |
| 1 | 流式处理基础 | 理解有界/无界、事件时间与处理时间、水位线、窗口、触发器、投递语义与背压 |
| 2 | Cloud Pub/Sub 深入 | 能读懂并调优本仓库的 topic/subscription/DLQ/IAM/告警配置 |
| 3 | Apache Beam 编程模型 | 能解释 `ingest.py` 中每个 PTransform、DoFn 生命周期、窗口与 `GroupIntoBatches` |
| 4 | Dataflow 运行时 | 掌握 Streaming Engine、Fusion、扩缩容、`--update`、drain/cancel、网络、成本 |
| 5 | 仓库管道逐段剖析 | 逐行理解 `ingest.py` 与 `transforms.py`，掌握死信、幂等与单测策略 |
| 6 | 生产工程 | 契约演进、压测与容量规划、毒消息、密钥轮换、发布回滚、回放、SLO |
| 7 | 专家主题 | 深入 watermark/trigger 内部、状态与定时器、ClickHouse sink 调优、替代方案 |
| 8 | 实验手册 | 8 个可执行实验：冒烟、订阅检查、死信、作业观测、Schema 错误、原地更新、单测、压测 |
| 9 | 自测与速查 | 15 道自测题与答案、gcloud/Beam 速查表、术语表、官方链接 |

### 0.2 前置条件

- 已完成 [README.md](../../../README.md) 的快速开始：`make tf-apply`、`make bootstrap`、`make pin-images`、`make helm-install`、`make ddl`、`make stream-deploy`。
- 本地已安装 `gcloud`（已 `gcloud auth login`）、`kubectl`、Python 3.12。
- 已安装流式依赖：`python -m pip install -r pipelines/streaming/requirements.txt`（提交 Dataflow 作业需要本地能 `import apache_beam`）。
- 需要练手的部分（实验 3B、实验 6）请只在 **dev** 环境执行，并确保现场可恢复。

### 0.3 统一环境变量

后续所有实验命令都假设已导出以下变量（按需替换项目 ID）：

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

# 便捷查询函数（使用写入账号，仅限实验/运维）
ch_query() {
  kubectl -n lakehouse exec -i clickhouse-server-0 -- \
    clickhouse-client --user lakehouse --password "$CH_PW" --query "$1"
}
```

### 0.4 课程与仓库的对应关系

```mermaid
flowchart LR
    subgraph DOC["本课程章节"]
        C1["第 1-2 章<br/>流式基础 + Pub/Sub"]
        C2["第 3-4 章<br/>Beam 模型 + Dataflow 运行时"]
        C3["第 5 章<br/>仓库代码逐段剖析"]
        C4["第 6-8 章<br/>生产工程 + 专家主题 + 实验"]
    end
    subgraph REPO["仓库代码"]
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

## 1. 流式处理基础

流式处理不是“把批处理跑得更快”，而是一套处理**无界数据**、在**时间维度**上做计算、并对**失败与重复**作出承诺的模型。本章建立后续所有章节共享的语言。

### 1.1 有界数据与无界数据

| 维度 | 有界数据（Bounded） | 无界数据（Unbounded） |
| --- | --- | --- |
| 数据源形态 | 静态文件、数据库表、Iceberg 快照 | Pub/Sub、Kafka、日志流、传感器流 |
| 是否有终点 | 有明确的输入终点 | 永不结束（直到作业被停止） |
| Beam 中的表示 | `PCollection` 标记为 bounded | `PCollection` 标记为 unbounded |
| 计算结果 | 最终结果（批处理） | 持续更新的结果（窗口/触发驱动） |
| 仓库中的例子 | Dataproc Serverless 读取 `gs://<bucket>/bronze/events/` 写入 Iceberg | Dataflow 持续读取 `lakehouse-<env>-events-stream` |
| 失败重跑 | 天然幂等友好，可整批重算 | 无法“从头再来”除非有持久化原始层（bronze）或可回放源 |

```mermaid
flowchart LR
    subgraph B["有界数据 (bounded)"]
        B1["静态文件 / 表分区"] --> B2["一次性批处理"] --> B3["最终聚合结果"]
    end
    subgraph U["无界数据 (unbounded)"]
        U1["Pub/Sub 持续事件流"] --> U2["永不结束的管道"] --> U3["持续更新的窗口结果"]
    end
    B2 -.->|"重跑即重算"| B3
    U2 -.->|"水位线推进驱动输出"| U3
```

> 仓库把两者组合成 Lambda 式架构：**热路径**（无界流）同时写 GCS bronze 与 ClickHouse；**批路径**（有界读）每天从 bronze 增量合并进 Iceberg silver。其中 GCS bronze 是事实源，ClickHouse 是派生服务层。

### 1.2 事件时间、处理时间与水位线

先区分三个时间概念：

- **事件时间（Event Time）**：事件实际发生的时间，本仓库用消息体里的 `ts` 字段表达（归一化后写入 ClickHouse `ts DateTime64(3, 'UTC')` 与 Parquet `ts` 列）。
- **处理时间（Processing Time）**：事件被管道处理时的系统时钟时间。
- **摄入时间（Ingestion Time）**：事件进入 Pub/Sub 的时间；Beam 的 `ReadFromPubSub` 默认把元素的时间戳设为 Pub/Sub 的 **publish time**。

区分两件事非常重要：

1. **窗口（windowing）依据的是元素时间戳**。本仓库 `ParseFn` 没有给元素重新赋时间戳，因此两个分支的 `FixedWindows(60)` / `FixedWindows(4)` 都基于 **Pub/Sub 发布时间**，而不是消息体里的 `ts`。
2. **`ts` 字段是数据列**，用于下游分区、排序与业务语义，不参与本管道的窗口计算。

**水位线（Watermark）** 是 Beam 对“事件时间进度”的估计：水位线 `T` 表示管道认为时间戳 `< T` 的数据大概率已经到齐。窗口在水位线越过窗口结束时间时关闭（默认触发器）。水位线是**启发式估计**，因此总可能有迟到数据。

```mermaid
flowchart LR
    subgraph ET["事件时间 (event time)"]
        E1["e1 ts=10:00:05"] --> E2["e2 ts=10:00:12"] --> E3["e3 ts=10:00:25"]
    end
    subgraph PT["处理时间 (processing time)"]
        P1["10:00:08 消费 e1"] --> P2["10:00:16 消费 e2"] --> P3["10:00:29 消费 e3"] --> P4["10:00:40 重投 e2"]
    end
    WM["Watermark = 10:00:30"] -->|"关闭窗口 [10:00:00, 10:00:30)"| OUT["触发窗口输出"]
    E2 -.->|"迟到副本晚于水位线"| LATE["迟到数据 (late data)"]
```

> 关键推论：本仓库用“发布时间”做窗口，窗口内元素天然按到达顺序聚拢，避开了业务 `ts` 的时钟回拨/乱序问题；代价是水位线针对的是 Pub/Sub 投递进度，业务语义上的“乱序”由存储层的排序键与幂等去重兜底。

### 1.3 窗口类型

窗口把无界数据按时间切成有限集合，使聚合（sum、count、group）成为可能。

```mermaid
flowchart TB
    subgraph F["Fixed / Tumbling 固定窗口 (60s, 不重叠)"]
        F1["[10:00:00, 10:01:00)"] --- F2["[10:01:00, 10:02:00)"]
    end
    subgraph S["Sliding / Hopping 滑动窗口 (60s 长度, 30s 步长)"]
        S1["[10:00:00, 10:01:00)"] --- S2["[10:00:30, 10:01:30)"] --- S3["[10:01:00, 10:02:00)"]
    end
    subgraph SE["Session 会话窗口 (gap=5min)"]
        SE1["用户 A 活跃段"] --- SE2["间隔 > 5min 切新会话"] --- SE3["用户 A 新会话"]
    end
    subgraph G["Global 全局窗口"]
        G1["整个无界流 = 一个窗口, 必须配合触发器"]
    end
```

| 窗口类型 | Beam Python API | 特点 | 典型用途 | 仓库是否使用 |
| --- | --- | --- | --- | --- |
| 固定窗口 | `beam.window.FixedWindows(size)` | 不重叠、等长 | 周期性落盘/聚合成批 | ✅ 60s（bronze/deadletter）、4s（ClickHouse） |
| 滑动窗口 | `SlidingWindows(size, period)` | 每个元素属于多个窗口、可重叠 | 移动平均、滚动指标 | ❌ |
| 会话窗口 | `Sessions(gap_size)` | 按活动间隔动态合并 | 用户行为会话 | ❌ |
| 全局窗口 | `GlobalWindows()` | 所有元素同一窗口 | 需自定义触发器 | ❌（Beam 流式默认窗口） |

> 注意：流式管道若不对 `PCollection` 调用 `WindowInto`，默认落在 `GlobalWindow`，在不设触发器的情况下永远不会输出。本仓库对两条分支都显式加了 `FixedWindows`。

### 1.4 触发器、累积模式与允许迟到

**触发器（Trigger）** 决定“窗口何时输出一个 pane（结果片段）”；**累积模式（Accumulation Mode）** 决定后续 pane 如何与之前结果合并；**允许迟到（allowed lateness）** 决定窗口关闭后还接纳多久的迟到数据。

```mermaid
sequenceDiagram
    participant IN as 输入元素
    participant W as 窗口状态
    participant TR as 触发器
    participant SINK as 下游 Sink
    IN->>W: 元素进入 [10:00:00, 10:01:00)
    Note over W: 按累积模式保存 pane (DISCARDING / ACCUMULATING / ACCUMULATING_AND_RETRACTING)
    IN->>W: 早到元素
    TR-->>SINK: AfterWatermark.pastEndOfWindow 首次触发
    W->>SINK: 输出 pane
    IN->>W: 迟到元素 (水位线已越过窗口末)
    TR-->>SINK: late firing (例如 AfterProcessingTime 重复触发)
    W->>SINK: 再次输出 pane (受 allowed_lateness 约束)
```

Beam Python 中显式配置触发器/迟到容忍的写法如下（本仓库**没有**使用，采用默认配置：水位线越过窗口末触发一次、`allowed_lateness=0`、窗口关闭后迟到数据被丢弃）：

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

| 概念 | 含义 | 仓库取值 |
| --- | --- | --- |
| 默认触发器 | 水位线越过窗口结束时间时触发一次 | 默认 |
| 累积模式 | `DISCARDING`（默认，后一个 pane 覆盖前一个） | 默认 |
| `allowed_lateness` | 窗口关闭后继续接纳迟到数据的时间 | 0（默认） |
| `AfterWatermark` | 事件时间触发，可配 early / late firing | 未显式设置 |
| `AfterProcessingTime` | 处理时间触发（如每 10s） | 未显式设置；`GroupIntoBatches` 内部用处理时间定时器实现最长缓冲 |

**对本管道的实际影响**：`GroupIntoBatches` 的 `max_buffering_duration_secs=2` 使用的是处理时间缓冲定时器；而窗口本身在 4s 固定窗口结束后，待水位线推进才完成收尾。若 Pub/Sub 消息因失败重投递、且其发布时间早于当前水位线，该元素在窗口关闭后可能被视为迟到。生产上应通过监控步骤的迟到丢弃计数（Dataflow 指标中与 lateness 相关的 dropped 计数）与 DLQ/积压情况观察，必要时增大 `allowed_lateness` 或改用处理时间触发。

### 1.5 投递语义、幂等与端到端 Exactly-Once

| 语义 | 保证 | 失败时可能发生 | 仓库中的位置 |
| --- | --- | --- | --- |
| At-most-once | 最多处理一次 | 丢失 | 不使用（`ack` 过早） |
| At-least-once | 至少处理一次 | 重复 | Pub/Sub 订阅默认语义；Dataflow 重试 bundle；ClickHouseWriter 抛异常重试 |
| Exactly-once（单算子） | 源→状态→sink 的精确一次 | 无重复/丢失 | Dataflow Streaming Engine 内部状态与 shuffle 的精确一次处理 |
| 端到端 Exactly-once | 需要源可回放 + 幂等/事务 sink + 去重键 | 取决于 sink | 仓库通过“at-least-once + 幂等去重键”逼近 |

**幂等（Idempotency）** 是仓库能在 at-least-once 下保持结果正确的核心：

- 每条事件有业务主键 `event_id`（契约要求，见 [README.md](../../../README.md#数据契约)）。
- ClickHouse 表 `lakehouse.events_local` 使用 `ReplicatedReplacingMergeTree`，排序键 `ORDER BY (event_type, ts, event_id)`，重复写入同一主键的行会在后台合并时去重，保留 `ingested_at` 最新的版本；查询用 `FINAL` 获得去重后结果。
- 事件 `payload` 的 JSON 序列化使用 `sort_keys=True` 的确定性序列化（见 [transforms.py](../../../pipelines/streaming/transforms.py)），同一事件重复投递得到的内容字节一致。
- 写入分片键 `crc32(event_id) % 64` 是跨进程稳定的，保证同一事件每次落入同一个逻辑批次键（便于状态控制与去重分析）。
- bronze Parquet 是原始层，批处理入 Iceberg 时按 `event_id` 去重后 `MERGE INTO`（见 README 数据契约与 [docs/operations.md](../../../docs/operations.md)）。

```mermaid
flowchart LR
    SRC["Pub/Sub 订阅 (at-least-once)"] --> DF["Dataflow: 解析 + 窗口"]
    DF -->|"bundle 失败重试 / 消息重投递"| DF
    DF --> BZ["GCS bronze: 窗口分片 Parquet"]
    DF --> CHW["ClickHouseWriter 批量插入"]
    CHW --> CH["ClickHouse Distributed 表"]
    CH --> RMT["ReplicatedReplacingMergeTree<br/>按 (event_type, ts, event_id) 去重"]
    RMT --> Q["查询 FINAL 获得去重结果"]
    CHW -.->|"插入失败抛异常触发 bundle 重试"| DF
```

> 专家提示（详见 §5.7 与 §7.3）：`ReplacingMergeTree` 的去重发生在**分片内**；仓库 `Distributed` 表按 `rand()` 分片，重试批次可能落到不同 shard，跨 shard 的重复行不会被单个 shard 的 merge 消除。`SELECT ... FINAL` 对 Distributed 表是在各 shard 分别应用 `FINAL`，也不能跨 shard 去重。要获得严格全局幂等，可把 Distributed 分片表达式改为确定性键（如 `cityHash64(event_id)`）或在查询层 `GROUP BY event_id` + `argMax`。

### 1.6 背压（Backpressure）

流式系统的典型故障不是“数据不来”，而是“下游跟不上”：

```mermaid
flowchart RL
    CH["ClickHouse 写入变慢 / 不可用"] --> DF["Dataflow 处理变慢"]
    DF -->|"在途 bundle 未确认"| PS["Pub/Sub 未确认消息积压"]
    PS -->|"StreamingPull 流控 / 重投递"| DF
    DF -->|"System Lag / Backlog 上升触发自动扩容"| AUTOSCALE["Dataflow 扩缩容到 max_num_workers 上限"]
    AUTOSCALE --> DF
```

- **Pub/Sub 侧**：未确认消息留在订阅中（本仓库保留 7 天），形成积压 `num_undelivered_messages` 与 `oldest_unacked_message_age` 上升。
- **Dataflow 侧**：Streaming Engine 通过 Pull 流控限制在途元素数量；积压字节/秒数驱动流式自动扩缩容，但受 `--max_num_workers`（本仓库默认 2）约束。
- **ClickHouse 侧**：`ClickHouseWriter.process` 是同步 HTTP 插入（`insert_distributed_sync=1` 还会等待所有 shard 写入完成），一个慢插入会占住 bundle 线程，进而降低消费速率。
- **最终表现**：实时查询延迟上升（新鲜度下降），但**不丢数据**（只要未超过 7 天保留期与 5 次死信投递上限）。容量规划见 §6.3。

---

## 2. Cloud Pub/Sub 深入与仓库部署架构

### 2.1 发布/订阅模型与核心概念

| 概念 | 含义 | 仓库实例 |
| --- | --- | --- |
| Topic | 发布者的写入目标，消息进入后被多订阅者复制 | `lakehouse-<env>-events-raw`（业务事件）、`lakehouse-<env>-events-dlq`（死信） |
| Subscription | 订阅是 topic 的一个消费视图，每条消息在每个订阅中独立跟踪 ack | `lakehouse-<env>-events-stream`（Dataflow 消费）、`lakehouse-<env>-events-dlq-sub`（排障回放） |
| Message | `data`（字节，≤10 MB）、`attributes`（键值对）、`message_id`、`publish_time`、`ordering_key` | JSON UTF-8 字节；无 attributes；无 ordering key |
| Ack | 订阅者确认已处理，消息从未确认集合移除 | Dataflow 成功完成 bundle 后 ack |
| Ack deadline | 投递后等待 ack 的时间，最长 600s；到期未 ack 视为失败并重投递 | Terraform 配置 `ack_deadline_seconds = 60` |
| Nack | 客户端显式拒绝或 deadline 到期 | Dataflow 处理异常时重投递（并累计 delivery attempt） |
| Retention | 消息保留时长，最长 31 天 | `604800s` = 7 天 |
| DLQ | 达到最大投递次数的消息转发到死信 topic | 5 次后转发到 `events-dlq` |

Pub/Sub 默认是 **at-least-once** 且不保证顺序；需要顺序时必须使用 ordering key 并在订阅上开启有序投递；需要“订阅端不重复”时可开启 exactly-once delivery（仅 pull 订阅，有吞吐与地域限制，本仓库未启用）。

### 2.2 发布、确认、重投递与死信完整流程

```mermaid
flowchart TD
    PUB["发布者 publish 到 events-raw"] --> TOPIC["Topic: lakehouse-env-events-raw"]
    TOPIC --> SUB["Subscription: lakehouse-env-events-stream<br/>ackDeadline 60s / retention 7d"]
    SUB --> DEL["StreamingPull 投递给 Dataflow"]
    DEL --> DLR{"是否在 ack deadline 内 ack?"}
    DLR -->|"是"| ACK["消息已确认, 从订阅移除"]
    DLR -->|"否, 到期未确认或 nack"| REDEL["重投递, delivery attempt 增加"]
    REDEL --> RETRY{"尝试次数小于 5?"}
    RETRY -->|"是"| DEL
    RETRY -->|"否, 达到 max_delivery_attempts=5"| DLQ["转发到 DLQ Topic: lakehouse-env-events-dlq"]
    DLQ --> DLQSUB["DLQ Subscription: lakehouse-env-events-dlq-sub<br/>保留 7 天, 供排障回放"]
    DEL -->|"ParseError 由 ParseFn 捕获"| SIDE["Beam 侧输出 dead_letter"]
    SIDE --> GCS["GCS: gs://bucket/deadletter/events/"]
```

两条“死信”路径必须在概念上分开，这是本课程最容易混淆的知识点之一：

| 路径 | 触发条件 | 去向 | 是否阻塞主链路 | 如何处置 |
| --- | --- | --- | --- | --- |
| Beam 死信侧输出 | `parse_event` 抛出 `ParseError`（非法 JSON、缺字段、字段超长、非法 ts 等） | GCS `gs://<bucket>/deadletter/events/dead-letter-*.jsonl` | 否。消息在 `ParseFn` 内被捕获并输出侧输出，随后正常 ack | 查看 GCS 死信文件、修复上游后重发到 `events-raw` |
| Pub/Sub DLQ | 消息反复投递但始终未被 ack（例如 ClickHouseWriter 持续抛异常、worker 崩溃、bundle 重试耗尽投递次数） | DLQ topic → `events-dlq-sub` | 是（对这条消息而言，已脱离主订阅） | 查看 DLQ 订阅、告警；修复后重新发布回 `events-raw` |

> 重要细节：`ParseFn` 捕获 `ParseError` 后 `yield TaggedOutput`，Dataflow 会把这条 Pub/Sub 消息视为处理成功并 ack——所以**格式错误的消息不会进入 Pub/Sub DLQ，也不会按 5 次重试**；只有非 `ParseError` 的异常（比如意外的代码 bug）或下游持续失败才会走 DLQ。

### 2.3 仓库 Terraform 配置逐字段解读

[infra/pubsub.tf](../../../infra/pubsub.tf) 定义了两个 topic、两个订阅（名称来自 [infra/main.tf](../../../infra/main.tf) 的 `local.name_prefix = "lakehouse-${var.environment}"`）：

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

| 配置 | 取值 | 解读与生产含义 |
| --- | --- | --- |
| `ack_deadline_seconds` | 60 | 默认 10s，最大 600s。Dataflow StreamingPull 会在处理期间自动延长 deadline；60s 给 ClickHouse HTTP 写入（客户端 `send_receive_timeout=60`）留出余量。若单批插入接近或超过 60s，消息可能被重投递 → 重复写入（由幂等层兜底）并放大负载。 |
| `message_retention_duration` | `604800s`（7 天） | 未确认消息最长保留 7 天（上限 31 天）。这是作业故障、ClickHouse 故障、DLQ 排障窗口的上限。 |
| `retain_acked_messages` | false | 已 ack 的消息立即从订阅移除；该订阅不能 seek 回放已确认消息。回放历史数据依赖 GCS bronze（事实源），而不是 Pub/Sub 订阅。 |
| `expiration_policy.ttl` | `""` | 空串表示订阅永不过期（默认 31 天无活动会自动删除）。生产灾备/长时间停用场景尤其重要。 |
| `dead_letter_policy.dead_letter_topic` | `events-dlq` | 需要为该 topic 建订阅才能排障/回放（仓库用 `events_dlq` 订阅，`ack_deadline_seconds=60`、保留 7 天、永不过期）。 |
| `dead_letter_policy.max_delivery_attempts` | 5 | 官方允许范围 5–100；5 次意味着持续故障下消息较快进入 DLQ，**不会无限重试**。生产需配合 DLQ 告警与回放流程。 |
| `retry_policy` | min 1s / max 60s | 指数退避策略主要作用于 **push** 订阅；本订阅是 pull（Dataflow StreamingPull），重投递节奏由客户端 nack 与 deadline 驱动。保留配置作为统一下限与未来切换 push 的基线。 |

> 生产校验清单（Terraform 未声明、需要在真实项目中确认）：Pub/Sub 的服务代理 `service-<PROJECT_NUMBER>@gcp-sa-pubsub.iam.gserviceaccount.com` 需要 `roles/pubsub.publisher`（DLQ topic）与 `roles/pubsub.subscriber`（源订阅）才能转发死信。若缺失，配置 dead-letter policy 时会报权限错误。首次在真实项目 apply 时请检查并补齐这两条 IAM 绑定。

### 2.4 Ordering Keys、Flow Control、Schema 与配额

**Ordering Keys（有序投递）**

- 发布时设置 `ordering_key`，并在订阅上设置 `enable_message_ordering`（Terraform 的 `enable_message_ordering` 字段，默认 false）。
- 同一 ordering key 的消息在同一地域内按接收顺序投递；不同 key 之间无顺序保证。
- 仓库当前**未开启**有序投递：订阅没有 `enable_message_ordering`，且 Dataflow `ReadFromPubSub` 并行消费后也不保证按 key 串行处理。业务的“状态先后”由 `ts`、`version`、`event_id` 与存储层幂等语义表达。
- 参考：[examples/orders-realtime/producer/order_event_producer.py](../../../examples/orders-realtime/producer/order_event_producer.py) 展示了生产级发布器做法（`BatchSettings`、`PublishFlowControl` 阻塞背压、按 `order_id` 设置 ordering key、回调统计、SIGTERM 优雅退出）。它给消息设置了 `ordering_key`，而要让 Pub/Sub 真正保序，必须同时在订阅上开启 message ordering——这是“示例可复用、但需按目标系统语义补齐配置”的典型例子。

**Flow Control（流控）**

- Pub/Sub 高水位客户端库提供 `max_outstanding_messages`、`max_outstanding_bytes` 等限制，超限时阻塞或丢弃；发布端示例使用 `PublishFlowControl` 的 `BLOCK` 行为。
- 订阅端（Dataflow）的流控内建于 Streaming Engine：按在途元素与字节数限制 Pull 速率，并与自动扩缩容联动。应用代码（`ReadFromPubSub`）没有暴露逐消息的流控开关。

**Schema（消息模式）**

- Pub/Sub 支持为 topic 绑定 Avro 或 Protocol Buffer schema，发布时校验消息体，不合规直接拒绝发布。
- 本仓库未使用 Pub/Sub schema，而是在 `ParseFn`/`transforms.py` 做**应用层校验**：好处是灵活、可渐进演进、错误消息可进入 GCS 死信；坏处是发布端可能先写入非法数据，问题推迟到消费侧才暴露。
- 如果未来启用 schema：它只能约束 `data` 字段的格式；消费端仍应保留防御性校验；schema 变更有 revision 机制（单 schema 最多 20 个 revision）。

**配额与限制（摘要，具体数值以官方配额页为准）**

| 项 | 说明 |
| --- | --- |
| 发布吞吐 | 按项目计的吞吐配额（throughput quota units），可申请提额 |
| 订阅吞吐 | 拉取/推送按订阅计配额；StreamingPull 长连接有单流限制 |
| 消息大小 | 单条消息上限 10 MB（发布请求总大小同样受限） |
| 订阅数/topic 数 | 每个 topic 的订阅数、每项目 topic/订阅数量上限 |
| 保留时长 | 订阅保留 10 分钟–31 天；topic 保留同样可配置 |
| 管理操作 | 创建/修改订阅等管理操作单独计配额 |

### 2.5 监控指标与仓库告警

Pub/Sub 关键指标（Cloud Monitoring `pubsub.googleapis.com/subscription/*`）：

| 指标 | 含义 | 什么时候看它 |
| --- | --- | --- |
| `num_undelivered_messages` | 订阅中未确认消息数（积压） | 积压告警、扩缩容决策的起点 |
| `oldest_unacked_message_age` | 最老未确认消息的年龄（秒） | 比消息数更直接反映“端到端延迟/是否卡死” |
| `ack_message_count` | 已确认消息计数（按 response_code 分组） | 吞吐与 ack 成功率 |
| `send_message_count` | 已投递消息计数 | 与 publish 对比判断是否在重投递风暴中 |
| `expired_ack_deadline_message_count` | ack deadline 到期未确认的消息数 | 处理过慢、worker 卡住、下游慢的早期信号 |
| `dead_letter_message_count` | 转发到 DLQ 的消息数 | DLQ 告警与故障排查 |
| `delivery_latency_health_score` | 投递延迟健康评分（0–1） | 快速判断订阅是否健康（可用性、投递延迟综合） |

[infra/monitoring.tf](../../../infra/monitoring.tf) 定义了两条告警策略：

```hcl
# 1) DLQ 有任何消息就告警
filter          = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${local.subscription_dlq}\" AND metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\""
comparison      = "COMPARISON_GT"
threshold_value = 0
duration        = "0s"

# 2) 流式订阅积压超过阈值（默认 10000）持续 5 分钟
threshold_value = var.stream_backlog_alert_threshold   # variables.tf 默认 10000
duration        = "300s"
aggregations {
  alignment_period   = "60s"
  per_series_aligner = "ALIGN_MAX"
}
```

注意：

- 告警通知渠道来自 `var.alert_notification_channel_ids`，默认 `[]`——Terraform 会创建策略但**不发通知**；必须写入渠道 ID 并 `make tf-apply`，或在 Console 里绑定渠道。
- `num_undelivered_messages` 是瞬时值，`ALIGN_MAX` + 5 分钟持续条件可避免毛刺误报；但“积压 10000 条”对不同吞吐量含义不同，生产建议补充 `oldest_unacked_message_age` 和 `expired_ack_deadline_message_count` 告警（见 §6.8）。

### 2.6 仓库部署架构

```mermaid
flowchart TB
    subgraph PROD["事件生产方"]
        APP["业务服务 / 客户端 / 压测脚本"]
    end
    subgraph GCP["GCP 项目 (私有 VPC lakehouse-env-vpc)"]
        PS["Pub/Sub<br/>events-raw / events-dlq"]
        DFW["Dataflow Streaming Workers<br/>SA: lakehouse-streaming<br/>subnet: lakehouse-env-subnet (10.10.0.0/20)"]
        SE["Dataflow Streaming Engine<br/>托管状态 / shuffle / 背压"]
        SM["Secret Manager<br/>lakehouse-env-clickhouse-password"]
        GCS["GCS 数据桶<br/>bronze/events + deadletter/events + temp/staging"]
        NAT["Cloud NAT<br/>仅镜像/依赖拉取等出公网流量"]
        MON["Cloud Monitoring<br/>DLQ 告警 + 积压告警"]
        subgraph GKE["GKE 集群 (私有节点, Dataplane V2, Workload Identity)"]
            ILB["Service clickhouse<br/>GKE Internal LoadBalancer 8123/9000"]
            NP["NetworkPolicy<br/>仅放行 10.0.0.0/8 与集群内组件"]
            CH["StatefulSet clickhouse-server<br/>8123 / 9000 / 9363"]
            KP["StatefulSet clickhouse-keeper<br/>9181 / 9234"]
        end
    end
    APP -->|"publish JSON"| PS
    PS -->|"StreamingPull (订阅 events-stream)"| DFW
    SE --- DFW
    DFW -->|"Zstd Parquet (bronze) / JSONL (deadletter)"| GCS
    DFW -->|"secretAccessor: 写入账号密码"| SM
    DFW -->|"HTTP 8123 via ILB"| ILB
    ILB --> NP --> CH
    CH --> KP
    DFW -.->|"私有 Google 访问 + NAT"| NAT
    PS --> MON
    GCS --> MON
```

关键设计点（全部来自仓库）：

- **同 VPC 网络**：Dataflow 作业通过 Makefile 传入 `--network=lakehouse-<env>-vpc` 与完整 `--subnetwork=https://www.googleapis.com/compute/v1/projects/<project>/regions/<region>/subnetworks/lakehouse-<env>-subnet`（见 [Makefile](../../../Makefile) 的 `STREAM_ARGS`）。子网开启 `private_ip_google_access = true`（[infra/network.tf](../../../infra/network.tf)），worker 无需公网 IP 即可访问 Pub/Sub、GCS、Secret Manager 等 Google API；出公网（如 PyPI 拉依赖）走 Cloud NAT。
- **ClickHouse 暴露面**：Service `clickhouse` 使用 GKE Internal LoadBalancer（Chart 注解 `networking.gke.io/load-balancer-type: Internal`，见 [charts/clickhouse/templates/server.yaml](../../../charts/clickhouse/templates/server.yaml)），只对同 VPC 可达；`NetworkPolicy` 仅允许 `10.0.0.0/8` 与集群内 ClickHouse 组件访问 8123/9000/9009/9010（[charts/clickhouse/templates/networkpolicy.yaml](../../../charts/clickhouse/templates/networkpolicy.yaml)）；生产 overlay 另外设置 `loadBalancerSourceRanges`。
- **地址解析时机**：`CLICKHOUSE_HOST ?= $(shell kubectl -n lakehouse get svc clickhouse -o jsonpath='{.status.loadBalancer.ingress[0].ip}')`。这个 IP 在 **提交作业时** 被固化进 `--clickhouse_host`；如果重建 Service 导致 ILB IP 变化，需要 `make stream-update`（或重新提交）刷新参数。
- **最小权限**：worker 以 `lakehouse-streaming` 服务账号运行，只拥有 `dataflow.worker`、`pubsub.subscriber`、`pubsub.viewer`、lake 桶 `storage.objectAdmin`、以及写入账号 Secret 的 `secretmanager.secretAccessor`（详见 [infra/iam.tf](../../../infra/iam.tf)）。

### 2.7 安全与 IAM 矩阵（流式相关）

| 主体 | 角色 | 作用范围 | 说明 |
| --- | --- | --- | --- |
| `lakehouse-streaming@<project>.iam.gserviceaccount.com` | `roles/dataflow.worker` | 项目 | Dataflow worker 运行所需（日志、心跳、状态） |
| 同上 | `roles/pubsub.subscriber` | 项目 | 从 `events-stream` 拉取并 ack/nack |
| 同上 | `roles/pubsub.viewer` | 项目 | 读取订阅元数据（作业启动时校验订阅） |
| 同上 | `roles/storage.objectAdmin` | lake 桶 | 写 bronze/deadletter 与 temp/staging |
| 同上 | `roles/secretmanager.secretAccessor` | **仅** `lakehouse-<env>-clickhouse-password` | `ClickHouseWriter.setup()` 读取最新密码版本 |
| Pub/Sub 服务代理 `service-<project-number>@gcp-sa-pubsub.iam.gserviceaccount.com` | `roles/pubsub.publisher`（DLQ topic）+ `roles/pubsub.subscriber`（源订阅） | 项目/资源级 | **Terraform 当前未声明**，启用 DLQ 前需确认 |

补充安全事实（源自 [docs/security.md](../../../docs/security.md)）：

- 不授予 `roles/owner` / `roles/editor`；只有 `lakehouse-streaming` 可访问 Secret Manager 的写入账号密码。
- ClickHouse 数据面当前在 VPC 内明文传输（Internal LB + NetworkPolicy）；跨 VPC/混合云前需 TLS 或 Private Service Connect。
- 可演进项：CMEK 加密 GCS/Secret/PVC、VPC Service Controls 把 Pub/Sub/Dataflow/GCS 纳入边界。

---

## 3. Apache Beam 编程模型

Apache Beam 是“一个模型、多个 Runner”：你描述数据流图（Pipeline），由 Runner（本仓库是 DataflowRunner）负责在集群上分布式执行。理解 Beam 的抽象是读懂 `ingest.py` 的前提。

### 3.1 五个核心抽象

| 抽象 | 含义 | 在 `ingest.py` 中的体现 |
| --- | --- | --- |
| `Pipeline` | 一次数据流作业的容器；持有 `PipelineOptions` 与作业图 | `with beam.Pipeline(options=options) as pipeline:` |
| `PCollection` | 分布式、不可变的数据集；带有元素类型、Coder、时间戳与窗口 | `raw`（bytes）、`parsed`（dict）、`parsed.dead_letter`（str）、`events`（dict） |
| `PTransform` | 对 `PCollection` 的变换；可组合成子图 | `ReadFromPubSub`、`ParDo`、`WindowInto`、`Map`、`WriteToParquet`、`GroupIntoBatches.WithShardedKey`、`WriteToText` |
| `ParDo` / `DoFn` | 逐元素/逐 bundle 的用户自定义处理；支持侧输出、状态、定时器 | `ParseFn`、`ClickHouseWriter` |
| `Coder` | 元素序列化方式，决定跨 worker 传输与状态存储的编码 | 默认 `FastPrimitivesCoder`（处理 dict、str、datetime 等） |

**管道 DAG（本仓库实际拓扑）**：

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

注意 DAG 是一棵“分叉树”：`parsed` 同时喂给 bronze 分支和 ClickHouse 分支，`dead_letter` 走独立死信分支。三条分支共享源头的 Pub/Sub 消息 ack——只有该消息触发的所有下游 bundle 都成功，Dataflow 才认为处理完成并 ack。

### 3.2 DoFn 生命周期：为什么在 `setup()` 里建连接

```mermaid
stateDiagram-v2
    [*] --> Deserialized: worker 反序列化 DoFn 实例
    Deserialized --> Setup: setup() 每 worker 实例一次
    Setup --> StartBundle: start_bundle() 每个 bundle
    StartBundle --> Process: process(element) 逐元素循环
    Process --> Process: 下一个元素
    Process --> FinishBundle: bundle 结束
    FinishBundle --> StartBundle: 下一个 bundle
    FinishBundle --> Teardown: worker 关闭或阶段结束
    Teardown --> [*]
```

| 回调 | 调用频率 | 正确用法 | `ClickHouseWriter` 中的实现 |
| --- | --- | --- | --- |
| `__init__` | 构建 pipeline 图时（driver 端） | 只保存可序列化的配置参数；不做 I/O | 保存 host/port/database/table/username/project/secret_id/password，`self._client = None` |
| `setup()` | 每个 worker 上的每个 DoFn 实例一次 | 建立连接、加载密钥、初始化库 | 导入 `clickhouse_connect`；若无直接密码则从 Secret Manager 读取 `versions/latest`；`get_client(...)` |
| `start_bundle()` | 每个 bundle 一次 | 轻量初始化，不重复建连接 | 未重写 |
| `process(element)` | 每个元素一次 | 纯逻辑；异常会触发 bundle 重试 | 把 `(key, events)` 转成行元组并调用 `insert` |
| `finish_bundle()` | 每个 bundle 一次 | 适合做本地批量 flush（本管道用 `GroupIntoBatches` 提前成批） | 未重写 |
| `teardown()` | worker 关闭时 | 释放资源 | 未重写（依赖进程退出回收连接） |

> 重要：`__init__` 在 runner 端构建图时可能被调用，**不能**在 `__init__` 中连接 ClickHouse 或访问 Secret Manager。把 I/O 放在 `setup()` 是本仓库的正确实践，也避免了不可 pickle 的客户端对象进入图定义。

### 3.3 侧输出（Side Outputs）与错误分流

`ParseFn` 用侧输出把“坏消息”从主数据流中剥离，使主链路不被毒消息阻塞：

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

关键点：

- `ParDo(ParseFn()).with_outputs("dead_letter", main="parsed")` 返回带命名的结果，主输出用 `parsed.parsed`（因为 `main="parsed"`），侧输出用 `parsed.dead_letter`。
- 侧输出元素与主输出元素共享相同的时间戳与窗口上下文，因此死信分支也要 `WindowInto(FixedWindows(60))` 才能正常按窗口写入。
- `raw_text[:2000]` 是截断保护，避免一条超大坏消息把死信文件撑爆；原始数据不会完整保留在死信里，这是一个有意的取舍（完整排查可回到 Pub/Sub 订阅或上游日志）。
- 只捕获 `ParseError`：`parse_event` 内部所有校验失败都被包装成 `ParseError`（见 [transforms.py](../../../pipelines/streaming/transforms.py)）；意外异常不会被吞掉，而是让 bundle 重试并最终暴露问题。

### 3.4 Coder、Schema 与 Parquet 行转换

**Coder**：Beam Python 默认使用 `FastPrimitivesCoder`，支持 `str`、`bytes`、`int`、`float`、`bool`、`None`、`datetime`、`list`、`dict` 等基础类型组合。`ParseFn` 输出的是包含 `datetime`、`str` 的 dict，可被默认 Coder 处理；`ClickHouseWriter` 收到的元素是 `(int, list[dict])` 元组，同样可序列化。

**Parquet schema**（见 `ingest.py`）：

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

- **行格式转换**：`WriteToParquet` 接受与 schema 字段一致的 Python `dict`（也可用 `WriteToParquetBatched` 直接写 `pa.Table`）。`to_parquet_record` 把解析后的事件裁剪成 5 个字段，`payload` 是紧凑 JSON 字符串（而不是嵌套 struct），与 ClickHouse `String` 列保持一致。
- **类型约束**：`ts` 是带 UTC 时区的 `datetime`，对应 `timestamp("ms", tz="UTC")`；如果 `parse_event` 返回 naive datetime 会写入失败（单测覆盖了 UTC 归一化）。
- **Schema 不匹配的后果**：写 Parquet 时字段缺失/类型错误会抛异常，bundle 重试，最终可能触发作业持续重试或进入 DLQ——所以 `EVENTS_SCHEMA`、`to_parquet_record` 与 `parse_event` 必须同步变更并通过单元测试。

### 3.5 窗口、状态化 DoFn 与定时器

Beam 的窗口与状态能力是“流批统一”的基础：

- **WindowInto**：`beam.WindowInto(FixedWindows(60))` 把后续 PTransform 的元素按窗口分组；窗口是附加在 `PCollection` 上的语义，不需要元素被物化。
- **有状态 DoFn（Stateful DoFn）**：当输入是 `KV<K, V>` 时，可以用 `ValueState`、`BagState`、`CombiningState`、`SetState` 等按 key（及窗口）保存可变状态，并通过 `TimerSpec` 注册事件时间或处理时间定时器触发回调。典型模式：
  - 批量缓冲：`BagState` 存元素 + 处理时间定时器到期或达到阈值时 flush；
  - 去重：`ValueState`/`SetState` 记录已见 ID + TTL 定时器清理；
  - 会话/排序：按 key 累积并注册超时定时器。
- **键的要求**：状态与 key 绑定，key 必须可编码且基数可控；热 key 会成为瓶颈。
- **本仓库的用法**：没有手写 Stateful DoFn，而是复用库内 PTransform `beam.GroupIntoBatches.WithShardedKey`，它内部就是“状态 + 定时器”的标准实现。

一个直观的“按 key 攒批 + 定时 flush”示意外观（**不是仓库代码**，仅用于理解 `GroupIntoBatches` 原理）：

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
        deadline.set(1.0)  # 1 秒后 flush
        # 实际生产中还会配合计数状态，达到 batch_size 时立即输出
        yield key, value

    @beam.DoFn.on_timer(DEADLINE)
    def flush(self, key=beam.DoFn.KeyParam, buffer=beam.DoFn.StateParam(BUFFER)):
        yield key, list(buffer.read())
        buffer.clear()
```

### 3.6 `GroupIntoBatches` 与 `WithShardedKey`

`GroupIntoBatches` 是 Beam 提供的“流式攒批”PTransform，按 key 缓冲元素，满足任一条件即输出 `(key, [values])` 批次：

1. 缓冲数量达到 `batch_size`（本仓库 5000）；
2. 自第一条元素进入以来经过 `max_buffering_duration_secs`（本仓库 2.0 秒，处理时间）。

它的输出会受**当前窗口**约束，因此本仓库先做 `FixedWindows(4)` 再 `GroupIntoBatches`：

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

- **`WithShardedKey` 解决什么**：普通 `GroupIntoBatches` 每个 key 只有一个状态分区，热点 key 会把所有批次压到单个 worker。`WithShardedKey` 对 key 再做逻辑分片，把同一 key 的批量状态分散到多个 shard，缓解热点、提升并行度；输出仍携带原始 key，所以 `ClickHouseWriter.process` 里的 `_, events = element` 直接丢弃 key 取批次列表。
- **为什么仓库还要 `crc32(event_id) % 64`**：事件本身没有“天然分组键”——ClickHouse 写入不需要按业务 key 聚合。用 `event_id` 的稳定哈希映射到 64 个逻辑桶，可以：
  - 把每个 4s 窗口内的插入切成最多 64 个并行批次，避免单一批次/单连接成为瓶颈；
  - 稳定分片（跨进程/跨 worker 一致，`zlib.crc32` 确定性），同一事件在重试时落入同一桶；
  - 把 `WithShardedKey` 的输入 key 基数限制在 64，状态规模可控。
- **批次何时发给 ClickHouse**：`ClickHouseWriter.process` 对每个 `(key, events)` 调用一次 `insert`；即每个窗口、每个桶、每次 flush 产生一次插入。

### 3.7 `WriteToParquet` 的文件命名与窗口分片

`WriteToParquet` 的参数（经 2.78.0 Python API 文档核对）：

```python
WriteToParquet(
    file_path_prefix,          # 文件路径前缀，最终文件名以前缀开头
    schema=EVENTS_SCHEMA,      # pyarrow.Schema
    file_name_suffix=".parquet",
    codec="zstd",              # 块级压缩
    num_shards=1,              # 每个窗口写出的分片数
    # row_group_buffer_size=64MB, record_batch_size=1000, shard_name_template=None, ...
)
```

本仓库 unbounded PCollection 的默认分片命名模板是 `-W-SSSSS-of-NNNNN`（有界默认是 `-SSSSS-of-NNNNN`），其中 `W` 被替换为窗口区间、`S` 为补零的 shard 编号、`N` 为 shard 总数。因此 bronze 输出形如：

```text
gs://<bucket>/bronze/events/events-[<window_start>, <window_end>)-00000-of-00001.parquet
```

（窗口字符串的确切渲染由 Beam 版本决定，用 `gcloud storage ls` 观察实际文件名；若希望文件名是 UTC 紧凑时间格式，可显式传入 `shard_name_template="-V-SSSSS-of-NNNNN"`，`V` 会被替换为 `YYYY-MM-DDTHH-MM-SS` 形式的窗口起止时间。）

写入机制要点：

- FileBasedSink 先写临时文件，窗口 finalize 时 rename 成最终文件；最终对象是每个窗口、每个 shard 一个 Parquet 文件（`num_shards=1`，所以每个 60s 窗口通常 1 个文件）。
- `zstd` 压缩显著降低 GCS 存储与批处理读取成本；`payload` 作为字符串列压缩率取决于业务内容。
- 死信分支用 `WriteToText`（默认 unbounded 同样 `-W-SSSSS-of-NNNNN`）写 `dead-letter-*.jsonl`，`num_shards=1`、文件后缀 `.jsonl`，每行是一条 JSON 字符串（`{"error": ..., "raw": ...}`）。
- 命名中包含窗口信息让批处理（Dataproc）可以按文件时间范围做增量扫描，也让排障时能快速定位某个时间窗口。

### 3.8 `ReadFromPubSub` 的行为与常用参数

仓库的调用最简：

```python
| "ReadPubSub" >> ReadFromPubSub(subscription=known_args.input_subscription)
```

需要掌握的行为：

| 参数/行为 | 说明 |
| --- | --- |
| `subscription` vs `topic` | 生产强烈建议传完整订阅路径（`projects/<p>/subscriptions/<s>`）；传 topic 时 Dataflow 会创建临时订阅，不便于管理与积压观测 |
| 默认输出类型 | `bytes`（消息 data）；`with_attributes=True` 时输出 `PubsubMessage`（含 attributes、message_id、publish_time） |
| 元素时间戳 | 默认取 Pub/Sub 消息的 publish time；可用 `timestamp_attribute` 指定从消息属性读取事件时间 |
| `id_label` | 把消息 ID 放入元素的记录 ID，便于 Dataflow 展示与去重语义 |
| 运行要求 | Pub/Sub source 仅支持流式管道 + 远程 Runner（DataflowRunner 或 DirectRunner 流式模式） |
| Ack 时机 | 由 Dataflow runner 管理：消息触发的所有 bundle 成功后 ack，失败时重试/重投递 |

### 3.9 Runner 无关选项 vs Runner 专属选项

`ingest.py` 用 `parse_known_args` 把参数分成两类：**应用自定义参数**（由 `build_parser()` 解析，如 `--input_subscription`、`--clickhouse_secret`）与**管道运行参数**（全部塞进 `PipelineOptions(pipeline_args)`，由 Beam 各 Options 类解析）。Makefile 的 `STREAM_ARGS` 把它们混合在一条命令里。

| 选项类别 | 代表参数 | 来源 | 说明 |
| --- | --- | --- | --- |
| 应用参数（自定义） | `--input_subscription`、`--bronze_path`、`--dead_letter_path`、`--clickhouse_host/port/database/table/user/secret/project`、`--bronze_window_seconds`、`--bronze_num_shards`、`--clickhouse_window_seconds`、`--clickhouse_batch_size`、`--clickhouse_max_buffering_seconds`、`--clickhouse_shards` | `ingest.py::build_parser` | 只被本管道读取；`--` 前缀风格与 Beam 选项一致，靠 `parse_known_args` 自动分流 |
| Runner 通用选项 | `--runner=DataflowRunner`、`--temp_location`、`--staging_location`、`--requirements_file`、`--setup_file`、`--update` | `StandardOptions` / `SetupOptions` / pipeline args | `--streaming` 不是命令行传入，而是 `options.view_as(StandardOptions).streaming = True` 代码里设置 |
| Google Cloud 选项 | `--project`、`--region`、`--job_name`、`--service_account_email`、`--network`、`--subnetwork`、`--labels` | `GoogleCloudOptions` / `DataflowOptions` | 决定 Dataflow 在哪个项目/区域创建作业、worker 使用哪个 SA 与网络 |
| Dataflow 专属选项 | `--max_num_workers`、`--worker_machine_type`、`--disk_size_gb`、`--autoscaling_algorithm`、`--use_public_ips`、`--enable_streaming_engine`、`--num_workers` | `DataflowOptions` | 只对 DataflowRunner 有意义；DirectRunner 会忽略或报错 |

仓库 Makefile 中实际传入的运行参数（节选）：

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

> `--requirements_file` 让 Dataflow 在 worker 启动时 `pip install` 依赖（PyPI 需要出公网，依赖 Cloud NAT）；`--setup_file` 让 `setup.py` 把 `transforms.py` 打包成 `lakehouse-streaming` 分发包上传到 worker，否则 worker 上 `from transforms import ...` 会失败。这两个参数是“本地 Python 文件在 Dataflow worker 上可见”的关键机制。

---

## 4. Dataflow 运行时与运维

### 4.1 Dataflow 架构与服务组件

```mermaid
flowchart LR
    subgraph CONTROL["Dataflow 控制面 (托管)"]
        API["Jobs API / 控制台 / gcloud"]
        GRAPH["作业图与转换映射<br/>兼容性检查"]
        SE["Streaming Engine<br/>状态后端 / shuffle / watermark 协调"]
    end
    subgraph DATA["数据面"]
        W1["Worker VM 1<br/>SDK harness + DoFn 实例"]
        W2["Worker VM 2<br/>SDK harness + DoFn 实例"]
    end
    API --> GRAPH --> SE
    SE -->|"调度 bundle"| W1
    SE -->|"调度 bundle"| W2
    W1 -->|"读写状态 / 远程执行"| SE
    W2 -->|"读写状态 / 远程执行"| SE
    W1 -->|"Pub/Sub / GCS / ClickHouse / Secret Manager"| EXT["外部服务"]
    W2 --> EXT
```

- **控制面**：作业提交、图校验、状态机、扩缩容决策、指标聚合。
- **Worker**：Compute Engine VM（默认机型由 `--worker_machine_type` 指定，仓库默认 `n1-standard-2`，30GB 磁盘），运行 Beam SDK harness，执行 DoFn；worker 属于用户项目，以 `--service_account_email` 身份访问 GCP 资源。
- **Streaming Engine**：把流式管道的状态、窗口、定时器、shuffle 与 watermark 协调移到 Dataflow 后端执行，worker 只负责运行用户代码（DoFn）。对 Pub/Sub 流式作业，Dataflow 对新版 SDK 默认启用 Streaming Engine（仓库未显式传 `--enable_streaming_engine`，实际以 `gcloud dataflow jobs describe --full` 中的作业属性为准）。

### 4.2 Runner v2、Worker 生命周期与自动扩缩容

- **Runner v2**：Dataflow 当前基于 Beam Portability Framework 的执行后端（worker 运行 SDK harness，通过 gRPC 接收 bundle）；与 Streaming Engine 配合良好。自定义容器（`--sdk_container_image`）等能力依赖 Runner v2。
- **Worker 生命周期**：作业提交 → 分配/启动 VM（拉取 SDK 镜像）→ 启动 SDK harness → 执行 `setup()` → 处理 bundle → 空闲缩容或作业结束终止。启动 worker 需要几十秒到数分钟，`--requirements_file` 安装依赖会进一步拉长冷启动时间，这是流式扩容响应慢的主要原因。
- **自动扩缩容**：流式作业基于 Backlog（积压字节与估算处理时间）和吞吐自动调整 worker 数；向上扩到 `--max_num_workers` 为止，缩容有冷却窗口。可调选项：
  - `--max_num_workers`：本仓库默认 **2**（`Makefile` 的 `STREAM_MAX_WORKERS ?= 2`），生产应显著调大；
  - `--num_workers`：初始 worker 数（流式至少 1）；
  - `--autoscaling_algorithm`：`THROUGHPUT_BASED`（流式默认）或 `NONE`（固定 worker）；
  - 扩缩容决策依赖 Backlog/System Lag，故 ClickHouse 变慢 → bundle 积压 → 自动扩容（但也受上限约束）。
- **持久化磁盘**：`--disk_size_gb=30` 是每 worker 的磁盘；使用 Streaming Engine 时状态与 shuffle 不在 worker 本地磁盘，磁盘需求较低；未启用 Streaming Engine 时流式窗口与状态会占用 worker 磁盘。

### 4.3 Fusion、Stage 边界与 Shuffle

- **Fusion（融合）**：Dataflow 会把相邻、无需 shuffle 的 PTransform 融合成一个 stage，在同一 worker、同一内存中流水执行，避免序列化与网络传输开销。融合是性能优化，但也带来副作用：一个慢 DoFn 会阻塞同一融合 stage 的其他 DoFn；`setup()` 在融合 stage 的 worker 上按 DoFn 实例调用。
- **Stage 边界（打破融合）**：`GroupByKey`、`GroupIntoBatches`（有状态/分组）、`Reshuffle`、窗口合并、某些 sink 以及显式 `beam.Reshuffle()` 会创建物化边界。本仓库中：
  - `ReadFromPubSub → Parse → WindowInto` 通常可以融合在 source 附近执行；
  - `ClickHouseShardKey → GroupIntoBatches` 引入状态/分组边界，把数据按 key 路由到状态化的 worker；
  - `WriteClickHouse` 位于 `GroupIntoBatches` 之后，成为独立 stage（需要接收分组后的批次）；
  - `WriteBronze`/`WriteDeadLetter` 是 sink，会形成各自的写入 stage。
- **Shuffle**：批作业用 Dataflow Shuffle 服务；流式作业由 Streaming Engine 提供流式 shuffle 与状态存储（未启用时由 worker 本地 RocksDB/Windmill 等承担，受 worker 磁盘和 CPU 影响）。
- **实践**：若发现某个融合 stage 成为热点（例如解析与写 sink 在同一 stage 互相拖累），可用 `beam.Reshuffle()` 主动断开融合，代价是多一次序列化与网络传输。

### 4.4 作业状态机、`--update`、drain 与 cancel

```mermaid
stateDiagram-v2
    [*] --> Pending: 提交作业
    Pending --> Running: worker 就绪
    Running --> Updating: 同 job_name 提交 --update
    Updating --> Running: 兼容性检查通过并接管
    Updating --> Failed: 兼容性检查失败或新作业启动失败
    Running --> Draining: gcloud dataflow jobs drain
    Draining --> Drained: 停止拉取, 提交在途数据并关闭窗口
    Running --> Cancelling: gcloud dataflow jobs cancel
    Cancelling --> Cancelled: 立即终止, 在途数据可能丢失
    Running --> Failed: 不可恢复错误或更新失败
    Drained --> [*]
    Cancelled --> [*]
    Failed --> [*]
```

| 操作 | 行为 | 对 Pub/Sub 的影响 | 适用场景 |
| --- | --- | --- | --- |
| 直接提交（同名作业不存在） | 创建新作业，从头开始消费订阅当前积压 | 新作业开始拉取并处理积压 | 首次部署、作业失败后重提 |
| `--update`（`make stream-update`） | 以**同一 job_name** 原地替换作业图，保留 job id 与消费进度 | 订阅不被中断，消息持续处理；要求新旧图兼容 | 代码兼容变更、调整 `max_num_workers`/worker 机型等运行参数 |
| `drain` | 停止从源拉取新数据，等待在途数据与窗口完成输出，然后以 `DRAINED` 结束 | 未消费消息保留在订阅（7 天内），之后由新作业消费 | 不兼容拓扑变更、轮换密钥、切换 ClickHouse 地址、迁移区域 |
| `cancel` | 立即停止 worker，不保证在途数据输出 | 未 ack 的消息会在 deadline 后重投递；已 ack 但未写出的数据可能丢失 | 紧急止损（例如错误作业疯狂写坏数据），需接受数据风险 |

**`--update` 兼容性规则（实践总结）**：

- 仅支持流式作业；必须使用相同的 `--job_name`、相同区域与项目；更新后的作业必须仍是流式。
- Dataflow 会做作业图兼容性检查与转换映射：DoFn 内部逻辑变更、部分算子替换、运行参数调整通常兼容；改变输入/输出源类型、增删有状态算子、改变窗口方式等结构性变更常被拒绝（具体以官方 “Update an existing pipeline” 文档的兼容性说明与报错为准）。
- 更新失败不会自动回滚到旧图；旧作业要么仍在运行、要么进入失败状态，需要按 §6.6 的 runbook 处理。
- 想要可版本化、可回滚的发布方式，可改用 Dataflow Flex Template：每次 CI 构建不可变模板 + 容器镜像，启动时指定模板版本与 job_name（见 §4.6）。

### 4.5 网络、日志、指标与成本

**网络**（结合仓库配置）：

- worker 在 `lakehouse-<env>-vpc` / `lakehouse-<env>-subnet`（`10.10.0.0/20`），子网 `private_ip_google_access=true`；访问 Google API 走私有路由，出公网经 Cloud NAT。
- 访问 ClickHouse：`clickhouse` Service 的 Internal LoadBalancer IP（10.x），NetworkPolicy 放行 `10.0.0.0/8`；GKE 集群节点私有无公网 IP。
- 若未来要禁止 worker 分配外部 IP，可在 Dataflow 选项设置 `--use_public_ips=false`（仓库当前未显式传，依赖 VPC/防火墙策略控制）；同时确认 VPC 防火墙规则允许 worker 子网到 GKE Pod/ILB 的 8123 端口，并允许 GKE 节点性能检查等必要流量。

**日志**：Dataflow worker 日志的 `resource.type` 为 `dataflow_step`（用户代码）或 `dataflow_worker` 类资源；常用查询（见 [docs/operations.md](../../../docs/operations.md)）：

```bash
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud logging read 'resource.type="dataflow_step" AND severity>=WARNING' --limit=50
```

`ClickHouseWriter` 抛出的连接错误、插入错误会出现在 `dataflow_step` 日志中；融合 stage 的日志名称通常包含多个算子标签（用 Dataflow 控制台的步骤名对照）。

**指标（Dataflow 控制台 → 作业页面，或 Cloud Monitoring）**：

| 指标 | 含义 | 判定与动作 |
| --- | --- | --- |
| System Lag（秒） | 当前数据项在处理中或等待处理的最大耗时（包含在源端等待时间） | 持续上升 = 管道跟不上；检查 ClickHouse、worker 数、融合 stage 热点 |
| Backlog（秒 / 字节） | 输入源中尚未处理的积压估算 | 流式自动扩缩容的主要依据；与 Pub/Sub `num_undelivered_messages` 对照 |
| Throughput | 每秒处理元素数/字节数 | 对比生产方速率，判断是否在追赶 |
| Data Freshness | 输出数据的新鲜度 | 与 SLO 对比（见 §6.8） |
| Duplicates | 去重/重复相关计数（如适用） | 观察 at-least-once 重复量级 |
| Worker error log count | worker 错误日志计数 | 配合 `dataflow_step` 错误日志定位 |
| DroppedDueToLateness（迟到丢弃计数） | 因水位线已过而被丢弃的元素 | 若明显大于 0，检查窗口与迟到容忍配置 |

**成本模型**（Dataflow 按秒计费、最低 1 分钟，具体单价随区域与计费模式变化，以官方 pricing 页为准）：

- **Worker vCPU·小时 + 内存 GiB·小时**：流式 worker 持续运行，是主要成本。示例：默认 `max_num_workers=2`、`n1-standard-2`（2 vCPU / 7.5 GiB），满负荷运行 30 天 ≈ `2 × 2 × 720 = 2880 vCPU·h`、`2 × 7.5 × 720 = 10800 GiB·h`；即使流量很小，流式作业也至少保留 1 个 worker。
- **Streaming Engine 计算单元**：启用 Streaming Engine 时按计算单元（compute unit）计费（不同区域/计费模式另有资源计量方式），通常以更少的 worker 资源换取整体成本下降；需要与“关闭 Streaming Engine 用更大 worker”做对比。
- **Persistent Disk**：worker 启动磁盘与 `--disk_size_gb`；Streaming Engine 场景需求低。
- **Dataflow Shuffle**（批处理相关，本课程不展开）与 **网络出口**：worker 与 GCP 服务同区域通信通常不收出口费；跨区域访问、访问公网（PyPI、外部 API）产生费用。
- **关联成本**：Pub/Sub 吞吐与保留存储、GCS 存储/操作、ClickHouse 节点常驻、Secret Manager 访问次数。降本手段：合理 `max_num_workers`、消除无谓重试、缩小窗口以减少 GCS 小文件与 ClickHouse parts、使用 bronze 生命周期降冷（见 [docs/operations.md](../../../docs/operations.md) §8）。

### 4.6 作业启动方式：直接提交、Classic Template、Flex Template 与自定义容器

仓库当前采用**直接提交 Python 入口**：`python pipelines/streaming/ingest.py $(STREAM_ARGS)`（`make stream-deploy` / `make stream-update`）。CI/CD 阶段可演进为模板方式：

| 方式 | 机制 | 优点 | 缺点 | 何时选 |
| --- | --- | --- | --- | --- |
| 直接提交（仓库现状） | 本地 `ingest.py` + `--requirements_file` + `--setup_file` 上传到 Dataflow | 简单、改代码即提交、易在 CI 中执行 | 依赖在 worker 启动时安装（冷启动慢、需 PyPI 出口）；作业定义不在 GCS 中版本化 | 开发与小规模生产、仓库脚手架场景 |
| Classic Template | 预先“staging” 作业图到 GCS，启动时传 `--templateLocation` 参数（`ValueProvider`） | 启动快；模板与代码版本可归档；可用 `gcloud dataflow jobs run` 传参 | 图在模板创建时固定，动态逻辑受限；Python SDK 需用 `ValueProvider` 暴露运行参数 | 运维/调度系统需要统一模板化启动 |
| Flex Template | 打包容器镜像 + 模板 spec 到 GCS，`gcloud dataflow flex-template run` 启动 | 依赖烘焙进自定义镜像（启动快、可复现、可审计）；支持更复杂启动逻辑；可版本化与回滚 | 需要 Docker/Artifact Registry/CI 构建流程，成本略高 | 生产规模化、供应链治理要求高（与仓库 Artifact Registry 体系契合） |
| 自定义容器 | 通过 `--sdk_container_image`（Runner v2）指定包含依赖的镜像 | 消除 `pip install` 启动开销、固定依赖与系统库、便于漏洞扫描 | 需维护镜像构建与 digest 锁定 | 依赖复杂/启动时间敏感/安全合规要求高 |

官方文档建议：模板作业启动时附加 `--labels`；本仓库直接提交方式已通过 `--labels=app=lakehouse,env=<env>` 统一打标签（见 §6.7）。

---

## 5. 仓库生产管道逐段剖析

本节按 [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py) 与 [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py) 的源码顺序逐段讲解。

### 5.1 全链路时序

```mermaid
sequenceDiagram
    participant P as 生产方
    participant PS as Pub/Sub events-raw
    participant SRC as ReadFromPubSub
    participant PF as ParseFn
    participant CHW as ClickHouseWriter
    participant SM as Secret Manager
    participant CH as ClickHouse (ILB 8123)
    participant GCS as GCS bronze / deadletter
    P->>PS: publish JSON 事件
    PS->>SRC: StreamingPull 投递, ack deadline 60s
    SRC->>PF: bytes 原始消息 (时间戳为 publish time)
    PF->>PF: parse_event 校验与归一化
    alt 解析成功
        PF-->>GCS: 60s 窗口写出 WriteToParquet Zstd
        PF-->>CHW: parsed 事件进入 4s 窗口并按 crc32(event_id)%64 分桶
        Note over CHW: GroupIntoBatches 每桶攒批, 最多 5000 条或缓冲 2s
        CHW->>SM: setup() 读取 versions/latest 密码
        SM-->>CHW: 写入账号密码
        CHW->>CH: insert 行元组, settings insert_distributed_sync=1
        CH-->>CHW: 所有 shard 写入完成后返回
    else ParseError
        PF-->>GCS: side output dead_letter 写入 .jsonl 文件
    end
    Note over SRC,PS: 所有下游 bundle 成功后由 Dataflow ack 消息
```

### 5.2 模块入口与依赖注入

```python
from apache_beam.io import ReadFromPubSub, WriteToParquet, WriteToText
from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows
from transforms import DEFAULT_CLICKHOUSE_SHARDS, ParseError, parse_event, shard_key
```

- `transforms.py` 只依赖 Python 标准库（`json`、`zlib`、`datetime`），便于单测与审计；它与 `ingest.py` 一起通过 `setup.py` 的 `py_modules=["transforms"]` 打包上传到 worker。
- `EVENTS_SCHEMA` 与 `CLICKHOUSE_COLUMNS` 定义 bronze 与 ClickHouse 两侧的列顺序/类型契约（见 §3.4）。
- `to_parquet_record` 裁剪出 Parquet 的 5 个字段；`shard_event` 返回 `(crc32(event_id) % num_shards, event)`，为 `GroupIntoBatches` 提供 KV 输入。

### 5.3 `ParseFn` 与死信分支

`ParseFn` 捕获 `ParseError` 并输出 `dead_letter` 侧输出（代码已在 §3.3 展示）。它带来的工程性质：

- 坏消息不会导致 bundle 无限重试，不会阻塞后续消息，也不会触发 Pub/Sub DLQ。
- 死信内容是 JSON 字符串 `{"error": "...", "raw": "<原文前 2000 字符>"}`，由 `WriteToText` 按 60s 窗口写入 `gs://<bucket>/deadletter/events/dead-letter-*.jsonl`。
- 如果 `raw` 不是合法 UTF-8，`decode("utf-8", "replace")` 用替换字符保留可读性；而 `parse_event` 会对非 UTF-8 输入抛 `ParseError("payload is not valid UTF-8: ...")`。

```mermaid
flowchart LR
    MSG["原始消息"] --> PF["ParseFn"]
    PF -->|"校验通过"| OK["parsed 主输出"]
    PF -->|"ParseError: 非法 JSON / 非对象 / 缺字段 / 字段超长 / 非法 ts / 非 UTF-8"| DL["dead_letter 侧输出<br/>{error, raw 前 2000 字符}"]
    DL --> WT["WriteToText<br/>FixedWindows 60s, num_shards=1"]
    WT --> GCSDL["gs://bucket/deadletter/events/dead-letter-*.jsonl"]
    MSG -->|"非 ParseError 异常或下游持续失败, 未 ack 达 5 次"| PS["Pub/Sub DLQ Topic events-dlq"]
    PS --> DLQSUB["events-dlq-sub (保留 7 天)"]
    DLQSUB -->|"修复上游后重新发布"| RAW["events-raw Topic"]
```

### 5.4 `ClickHouseWriter`：连接复用、密钥读取与写入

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

工程解读：

| 设计点 | 原因 | 风险/边界 |
| --- | --- | --- |
| 延迟导入 `clickhouse_connect` 与 `secretmanager` | 驱动端（提交作业的本地环境）不必安装这些库；只在 worker 的 `setup()` 导入 | 若 `--requirements_file` 未生效，worker 启动即报 `ModuleNotFoundError` |
| 密码优先取 `--clickhouse_password`，否则用 Secret Manager `versions/latest` | 生产不把密码放进命令行参数/作业描述；本地调试可显式传参 | 密码只在 worker `setup()` 时读取一次并缓存在连接中，轮换见 §6.5 |
| `project` 缺省回退到 `GoogleCloudOptions.project` | 未传 `--clickhouse_project` 时默认使用 Dataflow 的 `--project` | 若 Secret 在另一个项目，必须显式传 `--clickhouse_project` 并授予跨项目访问权限 |
| 每个 worker 复用 `self._client` | 避免每条消息/每批次重复建 HTTP 连接与 TLS/认证握手 | 每个 worker 上的每个 DoFn 实例一条连接；并发连接数取决于 worker 数 × 并行度 |
| `connect_timeout=10`、`send_receive_timeout=60` | 防止 worker 线程无限挂起 | `60s` 等于 Pub/Sub ack deadline：若插入耗时接近 60s，消息可能被重投递，带来重复写入与重试放大 |
| `insert_distributed_sync=1` | 写入 `Distributed` 表时等待所有 shard 落盘后再返回，批次返回后立即可查 | 延迟更高、吞吐低于异步；高吞吐场景可评估设为 0 并接受可见性延迟 |
| 无显式 try/except、无重试循环 | 异常抛给 Dataflow，由 runner 重试 bundle（at-least-once）；幂等由 `ReplacingMergeTree` 承担 | 持续失败会耗尽 5 次投递进入 DLQ 并触发告警 |

### 5.5 `build_parser` 与 `run()`：参数与管道组装

`build_parser()` 的全部参数及默认值：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--input_subscription` | 必填 | Pub/Sub 订阅完整路径 |
| `--bronze_path` | 必填 | `gs://<bucket>/bronze/events`，实际前缀追加 `/events` |
| `--dead_letter_path` | 必填 | `gs://<bucket>/deadletter/events`，实际前缀追加 `/dead-letter` |
| `--clickhouse_host` | 必填 | Makefile 从 ILB Service 解析出 IP |
| `--clickhouse_port` | `8123` | ClickHouse HTTP 端口（clickhouse-connect 使用 HTTP 接口） |
| `--clickhouse_database` / `--clickhouse_table` | `lakehouse` / `events` | 写入 `Distributed` 表 |
| `--clickhouse_user` | `lakehouse` | 写入账号 |
| `--clickhouse_secret` | `""` | Secret Manager secret ID（推荐） |
| `--clickhouse_password` | `""` | 仅本地调试；与 secret 至少要有一个，否则 `SystemExit` |
| `--clickhouse_project` | `""` | 默认与 `--project` 相同 |
| `--bronze_window_seconds` | `60` | bronze 与 deadletter 分支的固定窗口 |
| `--bronze_num_shards` | `1` | bronze 每窗口文件分片数 |
| `--clickhouse_window_seconds` | `4` | ClickHouse 分支固定窗口 |
| `--clickhouse_batch_size` | `5000` | 单批最大行数 |
| `--clickhouse_max_buffering_seconds` | `2.0` | 单批最长缓冲（处理时间） |
| `--clickhouse_shards` | `64`（`DEFAULT_CLICKHOUSE_SHARDS`） | 逻辑分桶数，用于 `crc32(event_id) % N` |

`run()` 的关键步骤：

1. `known_args, pipeline_args = build_parser().parse_known_args(argv)`：已知参数归应用，未知参数（`--runner`、`--project`、`--update` 等）进入 Beam。
2. `options = PipelineOptions(pipeline_args)`；`options.view_as(StandardOptions).streaming = True` 强制流式模式（只要作业含有无界 source 就必须是流式）。
3. 校验密钥来源：`--clickhouse_secret` 与 `--clickhouse_password` 都不能为空，否则退出。
4. `project = known_args.clickhouse_project or options.view_as(GoogleCloudOptions).project or ""`。
5. `with beam.Pipeline(options=options) as pipeline:` 构建 §3.1 的三条分支；上下文退出时提交/运行作业（DataflowRunner 下是提交远程作业并阻塞等待结果）。

### 5.6 `transforms.py`：校验规则与边界

| 字段 | 规则 | 失败示例错误信息 |
| --- | --- | --- |
| 输入类型 | 必须是 `bytes`/`bytearray`/`str`；字节必须是合法 UTF-8 | `payload is not valid UTF-8: ...`、`message must be bytes or str` |
| JSON | 必须是合法 JSON 且顶层是对象 | `invalid JSON: ...`、`event must be a JSON object` |
| 必填字段 | `event_id`、`event_type`、`ts` 必须存在且非 `null` | `missing required field: ts` |
| `event_id` | `str` 或 `int`（拒绝 `bool`）；去首尾空白；非空；≤ **256** 字符；int 会转字符串 | `event_id must be a string or integer`、`event_id is empty`、`event_id exceeds 256 characters` |
| `event_type` | 非空字符串；去空白；≤ **128** 字符 | `event_type must be a non-empty string`、`event_type exceeds 128 characters` |
| `source` | 可省略/`null` → `"unknown"`；必须是字符串；空白回退 `"unknown"`；≤ **64** 字符 | `source must be a string`、`source exceeds 64 characters` |
| `payload` | `null` → `""`；字符串原样保留；其他 JSON 用 `json.dumps(..., separators=(",", ":"), ensure_ascii=False, sort_keys=True)` 紧凑序列化；UTF-8 字节数 ≤ **1,000,000** | `payload exceeds 1000000 bytes` |
| `ts` | `int`/`float`（拒绝 `bool`）：`> 1e11` 视为毫秒，否则视为秒；字符串按 ISO-8601（`Z` 转 `+00:00`），无时区按 UTC；统一转 UTC `datetime` | `ts must be an epoch number or ISO-8601 string`、`ts out of range: ...`、`invalid ts: ...`、`ts is empty` |
| `shard_key` | `zlib.crc32(event_id.encode("utf-8")) % num_shards`；`num_shards <= 0` 抛 `ValueError` | — |

> 专家发现（真实生产隐患）：`_parse_ts` 只检查 Python `datetime` 能否表示，没有限制 ClickHouse `DateTime64(3)` 的有效范围（约 1900–2299 年）。例如 `ts = 20000000000000`（毫秒，约公元 2603 年）能通过 `parse_event` 与 Parquet 写入，但插入 `lakehouse.events` 会被 ClickHouse 拒绝，导致**整批插入失败**、bundle 重试直至消息进入 Pub/Sub DLQ。建议在 `parse_event` 增加时间范围校验（例如限定在 1970-01-01 至 2299-12-31，或按业务合理窗口如 ±10 年），并补充对应单测。这属于“毒消息/批次投毒”的典型案例。

### 5.7 为什么 `ReplacingMergeTree` 让重试安全

DDL（[sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql)）：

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

- **排序键即去重键**：`ReplacingMergeTree` 在后台 merge 时，对同一分区内 `ORDER BY (event_type, ts, event_id)` 相同的行只保留版本列（`ingested_at`）最大的一行。重试写入相同事件时，`payload` 因确定性序列化而一致，`ingested_at` 取最新，合并后仍是一条。
- **为什么是 `ingested_at` 作版本列**：同一事件重试时业务字段完全相同，用写入时间 select 最新即可；查询 `FINAL` 时会按版本列合并结果返回最新行。
- **查询去重**：`SELECT ... FROM lakehouse.events FINAL`（README 验证 SQL 与实验都用 `FINAL`）。`FINAL` 有性能开销，大表查询可采用 `GROUP BY event_id` + `argMax(payload, ingested_at)` 等价写法，或依赖已合并的分区。
- **去重范围与多 shard 限制**：去重发生在**单个 shard、单个分区**内；`Distributed(..., rand())` 会让同一 `event_id` 的重试批次可能落到不同 shard，跨 shard 重复不会被自动消除。要端到端去重：把 Distributed 分片表达式改为确定性键（如 `cityHash64(event_id)` 或 `cityHash64(event_type, ts, event_id)`，需要新建表/迁移），或在查询层跨 shard 聚合去重。当前仓库在单 shard 开发环境（`server.shards=1`）下 `FINAL` 完全去重；生产多 shard 时这是需要知晓的边界（见 §7.3）。
- **重试安全性**：ClickHouseWriter 抛异常 → Dataflow 重试 bundle → 重复行写入 → `ReplacingMergeTree` 合并去重 → `FINAL` 查询幂等；即使多 shard 出现跨 shard 重复，Event 数据仍不丢（at-least-once），只是查询可能看到重复或需更强去重。

### 5.8 测试策略：`tests/test_transforms.py`

`transforms.py` 被设计为纯标准库、无 Beam 依赖，因此可以用标准 `unittest` 毫秒级覆盖全部校验边界。[tests/test_transforms.py](../../../tests/test_transforms.py) 当前包含 16 个测试方法（`make test` 全仓当前共 30 个用例，含脚本门禁与示例生产器测试）：

| 测试类 | 覆盖内容 |
| --- | --- |
| `ParseEventTest`（13 个） | 毫秒 epoch、秒 epoch（bytes 输入）、ISO-8601 带 `Z`、无时区 ISO 按 UTC、payload 对象确定性序列化（含中文/键排序/`source` 空白裁剪/时区换算）、payload 字符串原样保留、非法 JSON、非对象、缺必填字段（循环 3 个字段）、空 `event_id`/`event_type`、非法 `ts` 类型（bool/null/空串/非法日期/对象）、超限字段（四个字段各自超长）、恰好等于上限的字段可接受 |
| `ShardKeyTest`（3 个） | 稳定性与范围、自定义分片数、非正分片数抛错 |

当前未覆盖（可作为练习）：`ParseFn.process` 的侧输出行为（可用 `apache_beam.testing.util.assert_that` + `TestPipeline` 覆盖）、`ClickHouseWriter.process` 的行投影（mock client）、`EVENTS_SCHEMA` 与 `to_parquet_record` 的一致性测试。CI（`.github/workflows/ci.yml`）同时执行 `make test`、`make cve`（`pip-audit`）、`terraform fmt/validate`、`helm lint`。

---

## 6. 生产工程实践

### 6.1 Schema / 契约演进

| 变更类型 | 兼容性 | 仓库中的影响面 | 建议流程 |
| --- | --- | --- | --- |
| `payload` 内新增字段 | 兼容 | `payload` 存为 JSON 字符串；bronze/ClickHouse 无需改 schema；下游解析（如 `orders_gold.py` 的 `from_json`）需容忍新字段 | 上游先发布、再更新下游 |
| 新增顶层字段 | 需同步修改 | `transforms.py` 当前只保留 5 个字段，新增顶层字段会被静默丢弃（`parse_event` 返回固定 dict） | 修改 `transforms.py`、`EVENTS_SCHEMA`、`CLICKHOUSE_COLUMNS`、`to_parquet_record`、ClickHouse DDL 与测试，走 `--update` 或 drain 重发 |
| 收紧校验（如 `event_id` 从 256 降到 128） | 破坏性 | 之前合法的消息会突然进入 GCS 死信 | 先统计违规量，与上游协调，灰度发布并观察死信告警 |
| 放宽校验（提高上限） | 兼容 | 旧数据不变；下游存储需能承受 | 先评估 ClickHouse/Parquet 的列宽与内存影响 |
| 修改 `ts` 解析规则 | 高风险 | 影响 `ts` 数据列与分区 | 先加单测与并排双写验证 |
| 删除/重命名必填字段 | 破坏性 | 旧消息大量死信 | 版本化 `event_type` 或新 topic + 新管道，不建议原地改 |

### 6.2 JSON vs Avro / Protobuf 与序列化考量

| 维度 | JSON（仓库现状） | Avro / Protobuf（Pub/Sub Schema 支持） |
| --- | --- | --- |
| 可读性与调试 | 好，`gcloud publish` 可直接构造 | 需工具解码，排障成本高 |
| 体积与解析成本 | 文本较大，解析 CPU 较高（但 `transforms.py` 纯标准库可控） | 紧凑二进制，解析快 |
| 契约约束 | 应用层校验（`parse_event`），非法数据在消费侧进死信 | 发布时由 Pub/Sub 按 schema 拒绝，问题前置 |
| 演进能力 | 灵活但容易失控 | schema 演进规则严格，有 revision 管理 |
| 仓库适配 | `ParseFn` 直接 json 解析；bronze 中 `payload` 存字符串 | 需要引入 Avro/Proto 解析依赖，改动 `ParseFn`、`EVENTS_SCHEMA`（可能改成 struct/binary 列）与所有下游 |
| 推荐 | 事件体量中小、团队需要快速迭代时保持 JSON + 严格应用校验 | 多团队生产共享流、强契约与带宽/解析敏感场景考虑 Avro/Proto |

序列化注意事项：

- DoFn 实例与其构造参数必须可 pickle；不要把客户端对象、生成器、文件句柄放进 `__init__`。
- 元素大小影响 shuffle 与状态内存；`payload` 上限 1 MB 是单条边界，批次 5000 条时单批理论最大可达数 GB（实际受 Pub/Sub 单消息 10 MB 与流量分布约束），需留意 worker 内存。
- Python `datetime` 在 Beam 默认 Coder 中的往返、PyArrow `timestamp("ms", tz="UTC")` 的时区语义必须一致；所有时间在入口就归一化为 UTC。
- `payload` 的 `sort_keys=True` 确定性序列化使重复事件内容字节一致，是幂等去重的隐形前提。

### 6.3 压测与容量规划

**基本量级推算（以窗口与分桶参数为例）**：

- 4s 固定窗口、2s 最大缓冲、64 个逻辑桶、单批上限 5000：
  - 每桶每窗口元素数 ≈ `事件速率 × 4s ÷ 64`。以 3,000 events/s 为例：每窗口 12,000 条，每桶约 188 条（远低于 5000，因此**批次主要由 2s 缓冲定时器触发**，不是由批量大小触发）。
  - 插入频率：每窗口最多 64 次插入（每个桶一次），4s 一个窗口 → 峰值约 16 次插入/秒；每次 `insert_distributed_sync=1` 会等待所有 shard 完成。
  - 要实现“批量大小触发”，每桶每 2s 需 ≥5000 条 → 约 `5000 × 64 ÷ 2 = 160,000 events/s`，远超普通场景；所以调优重点是**减少小插入次数与 parts 压力**，而不是继续加大 `batch_size`。
- bronze：60s 窗口、每窗口 1 个文件 → 每天 1,440 个文件（无论流量大小），批处理按天扫描；文件数量增长与大流量下可评估增大 `--bronze_window_seconds`。
- Worker：默认 `max_num_workers=2`、`n1-standard-2`（2 vCPU/7.5 GiB）。解析 1,000 万事件/天的 CPU 开销、64 桶并行的 HTTP 插入线程需求、PyArrow 写 Parquet 的内存都需实测；建议压测时观察 Dataflow System Lag、Backlog、worker CPU、ClickHouse `system.query_log` 与 `system.parts`，逐步调大 `STREAM_MAX_WORKERS` 与机型。
- ClickHouse：`insert_distributed_sync=1` 下每个插入是一条分布式写，连接/并行插入数 ≈ worker 上运行的 `ClickHouseWriter` 实例数，需确保不超过 ClickHouse `max_concurrent_queries`/连接承载；同步写延迟直接影响 bundle 时长与吞吐。

**容量杠杆表**：

| 杠杆 | 调大/调小 | 效果 | 代价 |
| --- | --- | --- | --- |
| `STREAM_MAX_WORKERS`（`--max_num_workers`） | 调大 | 更多并行解析与写入、自动扩容上限更高 | 成本线性增加；受配额限制 |
| `--worker_machine_type` | 更大机型 | 单 worker 更多 vCPU/内存 | 单价更高；启动更慢 |
| `--clickhouse_window_seconds` | 调大 | 每窗口插入次数减少、状态与 part 更少 | 实时可见延迟增加 |
| `--clickhouse_batch_size` | 调大 | 大批次摊薄固定开销 | 延迟增加、单批失败重试成本高 |
| `--clickhouse_shards` | 调大 | 更多并行桶，降低单连接/单批次大小 | 状态 key 增多、插入次数增多（直到被 batch_size 限制） |
| `--bronze_window_seconds` | 调大 | GCS 文件更少 | 数据在 bronze 中可见延迟增加、窗口状态更久 |
| ClickHouse `server.shards` | 调大 | 写入与查询并行扩展 | 部署与 reshard 成本；跨 shard 去重边界更突出 |
| `insert_distributed_sync` | 0 | 写入更快 | 返回后不一定立即可查；失败语义变化 |

### 6.4 毒消息（Poison Messages）治理

| 类型 | 表现 | 当前处理 | 建议 |
| --- | --- | --- | --- |
| 解析失败（非法 JSON、缺字段、超长、非法 ts、非 UTF-8） | `ParseError` | 进 GCS deadletter，主链不受影响并正常 ack | 保留；监控死信文件量与抽样 |
| 极端 `ts` 导致 ClickHouse 拒绝 | `parse_event` 通过但 `insert` 报 `DateTime64` 越界 | 整批失败重试，最终该批次所有消息进 Pub/Sub DLQ（含正常消息） | 在 `parse_event` 增加时间范围校验；见 §5.6 |
| 批大小/单行过大导致内存或 ClickHouse 限制 | worker OOM 或插入报错 | bundle 重试，可能 DLQ | 保持 `payload ≤ 1 MB` 校验；监控 worker 内存与重试 |
| 下游不可用（ClickHouse 故障/密码错误） | 连接失败、插入失败 | bundle 重试直到 5 次投递上限后进 DLQ | 告警 + 尽快恢复；注意 5 次投递后需从 DLQ 回放 |
| 代码 bug（`ParseFn` 之外的异常） | 持续失败 | 重试 → DLQ | 修复后 `make stream-deploy` 或 `--update`，回放 DLQ |

### 6.5 密钥轮换对 Worker 的影响

- `ClickHouseWriter.setup()` 只在 worker 生命周期开始时读取 `versions/latest` 并创建连接；**已运行的 worker 不会自动感知新密码**。
- [docs/operations.md](../../../docs/operations.md) §5 的轮换顺序：新增 Secret 版本 → `make secrets` 同步 Kubernetes Secret → `rollout restart statefulset/clickhouse-server`（ClickHouse 生效新密码）→ `drain` 旧 Dataflow 作业并 `make stream-deploy`（新 worker 读取新密码）。
- **关键风险窗口**：ClickHouse 重启后、Dataflow 新作业就绪前，旧 worker 仍用旧密码写，会持续失败并重试；若失败持续到消息达到 5 次投递上限，消息会被转发到 DLQ（脱离主订阅）。因此生产中更稳妥的顺序是：**先将 Dataflow 作业 drain（停止拉取新消息，Pub/Sub 保留积压），再轮换 ClickHouse 密码，最后 `make stream-deploy`**，可避免 DLQ 产生；或者接受短暂失败窗口并在恢复后回放 DLQ（§7.1 of operations）。无论哪种，轮换前确认新 Secret 版本可读、旧版本先 `disable` 之前保留回滚版本。
- Secret Manager 读取失败（IAM 被收回）会表现为 worker `setup()` 失败、作业无法就绪：检查 `lakehouse-streaming` 的 `secretmanager.secretAccessor`。

### 6.6 安全发布 / 更新 / 回滚 Runbook

```mermaid
sequenceDiagram
    participant OP as 运维工程师
    participant CI as CI (make test / make cve)
    participant CLI as Makefile
    participant OLD as 旧作业 lakehouse-env-stream-ingest
    participant NEW as 新作业 (同名)
    participant PS as Pub/Sub 订阅
    OP->>CI: 提交 PR, 单测 + pip-audit + lint 全绿
    OP->>CLI: make stream-update (兼容变更)
    CLI->>NEW: ingest.py ... --update
    NEW->>OLD: 兼容性检查与状态接管
    alt 更新成功
        NEW-->>PS: 继续消费同一订阅
        OP->>NEW: 观察 System Lag / Backlog / 日志 / ClickHouse 写入
    else 更新被拒绝或失败
        CLI-->>OP: 报兼容性错误
        OP->>CLI: gcloud dataflow jobs drain JOB_ID
        OLD-->>PS: 停止拉取, 提交在途窗口 (消息保留 7 天)
        OP->>CLI: make stream-deploy (修复/回退后的代码)
    end
```

- **发布前**：`make test`；`make cve`；确认依赖变更已锁定版本；生产变更走 PR 审阅；确认 Secret 版本与 ClickHouse 可用。
- **发布中**：`make stream-update` 后观察 10–15 分钟：作业 `currentState=RUNNING`、System Lag 回落、`num_undelivered_messages` 不持续增长、`dataflow_step` 无 ERROR、DLQ 订阅无新消息、ClickHouse 能查到新事件。
- **回滚**：
  - 兼容更新：用上一版本代码再次 `make stream-update`（新旧图兼容前提下）；若图表已不再兼容，走“drain 旧作业 + 用上一版本代码 `make stream-deploy`”。
  - 模板化后可发布旧版本 Flex Template 并用新 job_name 启动，验证后 drain 新版本作业。
- **作业名复用**：`--update` 要求存在同名活动作业；`drain` 完成后可重新用同名 `make stream-deploy` 提交新作业。不要同时存在两个不同名作业消费同一订阅（会分流消息、破坏处理完整性，除非刻意的蓝绿验证与并行饮用）。

### 6.7 多环境、命名与标签

- 所有资源以 `name_prefix = "lakehouse-${var.environment}"` 派生：topic、订阅、DLQ、桶（`<project>-lakehouse-<env>`）、Secret（`lakehouse-<env>-clickhouse-password`）、Dataflow 作业名（`lakehouse-<env>-stream-ingest`）。
- 作业标签：`--labels=app=lakehouse,env=<env>`（Makefile），用于成本分摊、Cloud Monitoring 过滤与批量运维；Terraform 资源的 `labels = var.labels`（默认 `{app = "lakehouse"}`）。
- 不同环境建议使用不同 GCP 项目或至少不同 VPC/桶/ClickHouse，避免 dev 压测流量污染 prod 数据与账单。
- 同一项目内作业名包含环境，天然避免 `--update` 误更新其他环境。

### 6.8 告警与 SLO 定义

| SLO 维度 | SLI 定义 | 测量方式 | 建议目标（示例） | 告警 |
| --- | --- | --- | --- | --- |
| 接入新鲜度 | ClickHouse 最新事件时间 vs 当前时间 | `SELECT now64(3) - max(ingested_at) FROM lakehouse.events`（或发布侧时间对比） | P95 ≤ 15s（4s 窗口 + 2s 缓冲 + 水位线 + 插入） | Dataflow System Lag / Backlog；Pub/Sub `oldest_unacked_message_age` |
| 端到端延迟 | 事件发布时间（Pub/Sub `publish_time`）到 ClickHouse 可查时间 | 抽样埋点或对比发布端时间与 `ingested_at` | P99 ≤ 30s | 同上看板趋势 |
| 数据完整性 | 发布数 vs bronze/ClickHouse 去重后条数 | 发布端计数 + `uniqExact(event_id)` 对比 | 24h 内 ≥ 99.99% | 对账任务 + 死信量 |
| 解析错误率 | GCS 死信行数 / 总消息数 | `gcloud storage ls` 计数或日志统计 | 持续为 0（允许发布端 bug 时短暂上升） | DLQ 告警 + 死信文件增长通知 |
| 死信/投递失败 | DLQ 订阅未确认消息数、`dead_letter_message_count` | 仓库已有告警（threshold 0，duration 0s） | 0 | `dlq_backlog` |
| 积压 | 主订阅 `num_undelivered_messages` | 仓库已有告警（默认阈值 10000，持续 5 分钟） | < 5 分钟吞吐量 | `stream_backlog` |
| 稳定性 | 作业重启/失败次数 | `gcloud dataflow jobs list` / 日志 | 无频繁重启 | 作业失败告警 |

现有告警缺口与建议：补充 `oldest_unacked_message_age > 300s`、`expired_ack_deadline_message_count` 速率告警、Dataflow 作业失败/停止告警、ClickHouse `FailedInsertQuery` 与 `MaxPartCountForPartition`（见 [docs/operations.md](../../../docs/operations.md) §2）。所有告警必须绑定 `alert_notification_channel_ids` 才会真正通知。

---

## 7. 专家主题

### 7.1 窗口、触发器与 Watermark 内部机制

- **窗口分配**：元素进入 `WindowInto` 时由 `WindowFn` 计算其所属窗口集合（`FixedWindows` 一个、`SlidingWindows` 多个、`Sessions` 初始一个并在每次新元素到来时合并）。窗口状态以 `(key, window)` 为索引存储。
- **Watermark 传播**：源（Pub/Sub 订阅）维护输入 watermark；每个 stage 的 watermark 是上游 watermark 与自身处理进度的函数，并在以下情况被“hold”：
  - 有未完成的 bundle 尚未提交输出；
  - 分组/状态化 stage 等待 key 上的状态与定时器；
  - 窗口等待水位线越过窗口末以触发默认输出。
  下游关闭窗口依赖 watermark 越过 `window.end + allowed_lateness`；慢 stage 会拖住下游 watermark，表现为 System Lag 上升。
- **Panes 与触发**：触发器每次触发产生一个 pane；`AfterWatermark` 可在 watermark 越过窗口末时首次触发，通过 `early=...` / `late=...` 组合早到/迟到触发；`Repeatedly` 使触发可多次发生。`GroupIntoBatches` 内部的状态 + 处理时间定时器会在窗口内提前 flush，但窗口的最终清理仍取决于 watermark 推进。
- **迟到数据与撤回（Retractions）**：元素时间戳早于当前输入 watermark 且所属窗口已超过 `allowed_lateness` 时，元素被丢弃（可由 Dataflow 指标观察）。Beam 模型中的 `ACCUMULATING_AND_RETRACTING` 提供撤回旧结果的语义，但 Dataflow/Python 生态支持有限；生产上常用**幂等覆盖**（`ReplacingMergeTree` 的版本列、Iceberg `MERGE`）代替 Retraction。
- **本管道启示**：窗口基于 Pub/Sub 发布时间，迟到主要来自失败重投递与长延迟；若业务需要按 `ts` 做事件时间窗口，应在 `ParseFn` 后用 `beam.Map(...).with_output_types(...)` 元素重设时间戳（或 `ReadFromPubSub(timestamp_attribute=...)`），并配套 `allowed_lateness` 与迟到监控——但仓库有意把 `ts` 保留为数据列、用发布时间保证低延迟，这是一个明确的架构取舍。

### 7.2 状态与定时器模式

| 模式 | 机制 | 备注 |
| --- | --- | --- |
| 流式攒批 | `BagState` + 计数/大小 + 处理时间 `TimerSpec` | `GroupIntoBatches` 的标准实现；本仓库直接复用 |
| 去重 | `ValueState[bool]` / `SetState` + 事件时间或处理时间 TTL 定时器 | 状态基数 = 窗口内唯一 key 数，需评估内存；仓库选择在存储层去重而非 Beam 状态去重 |
| 会话化 / 超时 | 每元素重置定时器，`on_timer` 时输出聚合 | 定时器数量与 key 数成正比，注意“定时器风暴” |
| 限流 / 缓冲外部系统 | 状态记录最近 flush 时间，定时器延迟写入 | 适合 ClickHouse 等外部 sink，但本仓库通过 `GroupIntoBatches` 已达成类似效果 |

实践要点：状态 key 的基数必须可控；使用 `GroupIntoBatches.WithShardedKey` 或自定义分桶避免单 key 热点；定时器是每 key 持久化的资源，恢复/更新（`--update`）时状态与定时器需要与新图兼容；状态清理依赖窗口关闭与定时器触发，不清理会持续占用 Streaming Engine 状态与成本。

### 7.3 ClickHouse Sink 调优

```mermaid
flowchart LR
    EV["parsed 事件"] --> WIN["FixedWindows 4s"]
    WIN --> KEY["key = crc32(event_id) % 64"]
    KEY --> GIB["GroupIntoBatches.WithShardedKey<br/>每 key 每窗口一个状态批次"]
    GIB -->|"达到 5000 条"| BATCH["batch"]
    GIB -->|"最长缓冲 2s 定时器到期"| BATCH
    BATCH --> INS["ClickHouseWriter.insert<br/>insert_distributed_sync=1"]
    INS --> DIST["lakehouse.events (Distributed, rand())"]
    DIST --> S1["shard 1 events_local"]
    DIST --> S2["shard 2 events_local"]
    S1 --> PART["ReplacingMergeTree 后台 merge<br/>ORDER BY (event_type, ts, event_id)"]
    S2 --> PART
```

- **为什么同时有 4s 窗口与 2s 缓冲**：窗口限制状态生命周期并绑定输出节奏；`max_buffering_duration_secs=2` 让窗口内先到的元素不必等到窗口关闭才 flush，降低端到端延迟，同时在流量低时保证每秒级可见性。
- **`insert_distributed_sync=1`**：写入返回前等待所有 shard 完成，read-after-write 立即可见；代价是延迟高、并发写时对分片间同步敏感。高吞吐时可切换为 `0`（异步分布式写），此时批次返回不代表数据已可查，需接受秒级可见性延迟；失败语义也变为局部可查，但 `ReplacingMergeTree` 幂等仍成立。
- **Parts 压力**：ClickHouse `MergeTree` 每次 insert 生成一个或多个 part；part 过多会触发后台 merge 压力、`parts_to_delay_insert` 延迟插入、`parts_to_throw_insert` 拒绝插入（Too many parts），进而导致 bundle 重试、延迟上升甚至 DLQ。仓库用较大 `batch_size`（5000）与 4s 窗口聚合以降低 part 产生速率；仍需监控 `MaxPartCountForPartition` 与 `system.parts`（[docs/operations.md](../../../docs/operations.md) §1）。缓解手段：
  - 增大 `--clickhouse_window_seconds` 减少窗口数（每个桶每窗口一次插入）；
  - 降低 `--clickhouse_shards`（减少并发桶/插入数，但单批更大）或提高 `--clickhouse_batch_size` 让大批次吸收更多元素；
  - 增加 `server.shards` 横向分散写入（同时带来跨 shard 去重边界）；
  - 调优 ClickHouse 后台 merge 线程与 `parts_to_delay_insert`（需容量评估，慎改默认值）。
- **连接数与并发**：每个 `ClickHouseWriter` 实例持有一个 `clickhouse_connect` 客户端；worker 数 × 并行实例数是 ClickHouse 侧的并发 HTTP 连接数，需对照 `max_concurrent_queries`、网络与 CPU 评估。
- **跨 shard 去重**：如 §5.7 所述，`Distributed(..., rand())` 下同一 `event_id` 的重复可能分布在不同 shard；严格幂等的根治方案是确定性分片键 + `ReplacingMergeTree`，或者在查询侧按 `event_id` 聚合；若不便改表，可用 `optimize`/`FINAL` 仅在单 shard 内去重，并在业务层容忍跨 shard 重复（配 `uniqExact` 对账）。

### 7.4 Fusion、Stage 与性能

- 融合减少序列化开销，但使慢 DoFn 互相阻塞：`ReadFromPubSub → ParseFn` 若融合在同一 stage，解析慢会直接影响 source 拉取；`GroupIntoBatches` 后 `WriteClickHouse` 的逻辑通常独立。
- 需要隔离时用 `beam.Reshuffle()` 增加物化边界（代价：一次 shuffle 序列化）。在 Dataflow 控制台查看 “Fused stages” 与各 step 的 System Lag、元素计数，可判断热点在解析、分组还是写入。
- Python DoFn 的 GIL 与线程模型：`ClickHouseWriter` 是 I/O 密集型（HTTP 插入），同一 worker 并行实例可以重叠等待网络；`ParseFn` 是 CPU 密集型，worker vCPU 数是吞吐上限。机型从 `n1-standard-2` 升到 `n2-standard-4` 前先确认瓶颈是 CPU 还是 ClickHouse I/O。

### 7.5 自动扩缩容启发式与 Streaming Engine 概念

- **启发式**：Dataflow 流式按 Backlog（估算清空积压所需秒数）与吞吐决定扩容；扩容步长与冷却时间平滑变化。由于 worker 启动需拉镜像、装依赖、执行 `setup()`，突发流量的扩缩容响应存在分钟级延迟；对已知峰值应提前提高 `--max_num_workers` 或固定最小 worker（`--num_workers`）。
- **Streaming Engine 内部概念**：状态、定时器、watermark、shuffle 由服务后端托管（类似 Windmill 架构），worker 成为无状态计算节点，可更快扩缩容、更少依赖本地磁盘；后端按 key 范围分区并持久化状态，支持流式 shuffle；计费上单独计量 Streaming Engine 计算单元。它让“小机型 + 自动缩容”更经济，但需注意 worker 与后端之间的网络往返对超低延迟场景的影响。
- **Runner v2**：Portability 框架下 SDK harness 通过 gRPC 与 runner 通信；Fusion、状态访问、bundle 调度都在新架构下实现；自定义容器需 Runner v2。

### 7.6 `--update` 兼容性规则（实践清单）

1. 仅流式作业支持 `--update`，且更新后仍是流式；批作业请用新作业。
2. 必须同名同区域；作业名由 `--job_name`（Makefile 的 `STREAM_JOB_NAME`）决定。
3. 输入/输出类型变化、窗口策略变化、增删有状态操作通常不兼容；DoFn 实现、资源参数、部分算子替换可能兼容。
4. 更新期间状态（如 `GroupIntoBatches` 的状态与定时器）需要新图可识别；这意味着修改 `ClickHouseShardKey` 的 key 结构或分桶数、窗口长度后，应优先 drain + 重新提交（并接受短暂重复/延迟，由幂等层兜底）。
5. 更新前先 `gcloud dataflow jobs describe <JOB_ID> --full` 备份当前作业配置与镜像/依赖版本；更新失败时按 §6.6 回退。

### 7.7 成本/性能权衡速查

| 选择 | 性能/延迟 | 成本 | 可靠性影响 |
| --- | --- | --- | --- |
| 小窗口（4s vs 60s） | 低延迟，更多插入/文件 | 更多 GCS 文件、ClickHouse parts、状态维护 | 单批更小，失败重试影响面小，但插入次数多 |
| `insert_distributed_sync=1` vs `0` | 同步慢、可见性即时；异步快、可见性延迟 | 同步对 ClickHouse 并发/延迟更敏感 | 异步失败更难界定“已写/未写”，幂等仍需保留 |
| Streaming Engine 开 vs 关 | 开：worker 轻量化、扩缩快；关：取决于大 worker | 开：额外按计算单元计费；关：更多 worker 资源 | 开：状态由托管后端保存，更新/恢复更稳 |
| 更多 worker（`max_num_workers`） | 并行度提升 | 成本线性上升 | 过度扩容可能压垮 ClickHouse（需同步评估） |
| 更大 `--bronze_window_seconds` | bronze 可见性延迟增加 | 文件更少，批处理开销更低 | 窗口状态更久，失败重算粒度变大 |
| JSON vs Avro/Proto | 二进制更省带宽/CPU | 改造成本与工具链成本 | 强 schema 降低脏数据但削弱灵活性 |

### 7.8 替代方案对比

| 方案 | 机制 | 优势 | 局限 | 适用判断 |
| --- | --- | --- | --- | --- |
| **Dataflow + Beam（仓库现状）** | 托管 Runner + Streaming Engine + 自动扩缩容 | 窗口/状态/水位线模型成熟；无服务器运维；与 Pub/Sub/GCS/BigQuery 深度集成；`--update` 支持 | 学习曲线与成本模型复杂；Python 侧状态/触发能力不如 Java 完整；跨 shard 幂等需自建 | 需要窗口聚合、复杂流处理、按需扩缩容；团队愿意投入学习成本 |
| **Dataproc 上的 Spark Structured Streaming** | Spark 微批/连续处理，集群或 Serverless（以最新文档为准） | 复用 Spark/Scala 生态与团队技能；可复用 Iceberg 连接器；与批处理统一代码 | 常驻集群或较重的运行环境，运维与调优成本高；微批延迟通常在秒级；与 GCP 流式自动扩缩容体验不同 | 已有大量 Spark 资产、需要复杂流式 SQL/ML 管线 |
| **Cloud Run 消费者（Pub/Sub pull / Consumer Groups）** | 无状态容器实例从 Pub/Sub 订阅拉取（或 push 到 Cloud Run），按并发/CPU 自动扩缩 | 简单、启动快、按需计费（缩到零，除最低实例）；语言无关；容器可控 | 无 Beam 窗口/状态/水位线抽象；并发与顺序控制需自己实现（ordering key + 单 key 串行）；长连接与优雅停机需处理；本地状态有限 | 简单的“读事件→写 ClickHouse/API”ETL，无需窗口聚合，团队偏好微服务 |
| **Pub/Sub Cloud Storage 订阅 / BigQuery 订阅** | 直接导出到 GCS（Avro/Text 等）或 BigQuery，无需计算引擎 | 极低运维、无需 Dataflow | 不能直接写 ClickHouse；格式/分区按订阅能力受限；缺少解析校验与死信侧输出 | 只需要原始落地（bronze）或直接进 BigQuery 的场景 |

> 选型建议：本仓库的“Parquet bronze + ClickHouse 实时层 + 幂等去重”形态，Dataflow 仍是最匹配的托管方案；若未来只需要简单的 ClickHouse 写入、不需要 Beam 状态能力，可评估 Cloud Run 消费者 + 相同的 `ReplacingMergeTree` 幂等层，并用顺序键保证同一实体顺序。

---

## 8. 实验手册（Labs）

> 所有实验基于仓库命令与 `gcloud`；先完成 §0.3 环境变量与 `ch_query` 定义。实验 3B、6 仅在 dev 环境做。

### Lab 1：冒烟事件 + ClickHouse 查询

**目标**：验证 Pub/Sub → Dataflow → ClickHouse 全通，观察端到端延迟量级。

```bash
make smoke
# 数秒后（4s 窗口 + 2s 缓冲 + 水位线 + 写入）：
ch_query "SELECT event_id, event_type, ts, source, payload FROM lakehouse.events FINAL WHERE event_id = 'smoke-1'"
```

**预期观察**：

- `make smoke` 输出 `messageIds: [...]`（一条消息发布到 `lakehouse-<env>-events-raw`）。
- 查询在几秒内返回一行：`smoke-1 | smoke | 2024-12-20 00:00:00.123 | cli | {"ok":true}`。
- 初始几秒查不到属正常（等待窗口关闭 + 写入）——这正好体现 §6.8 的“接入新鲜度”基线（约 5–10 秒量级起步，取决于水位线推进与积压）。

### Lab 2：检查 Pub/Sub 订阅与 DLQ 订阅

**目标**：核对 Terraform 实际创建的订阅属性、DLQ 策略、保留期。

```bash
gcloud pubsub subscriptions describe "$SUB" --project="$PROJECT_ID"
gcloud pubsub subscriptions describe "$DLQ_SUB" --project="$PROJECT_ID"
gcloud pubsub topics list --project="$PROJECT_ID" --filter='name:lakehouse'
```

**预期观察**：

- `ackDeadlineSeconds: 60`；`messageRetentionDuration: "604800s"`；`retainAckedMessages` 为 false（可能省略）；`deadLetterPolicy` 指向 `lakehouse-<env>-events-dlq` 且 `maxDeliveryAttempts: 5`；`retryPolicy` 为 1s/60s；`expirationPolicy` 为空（永不过期）。
- `DLQ_SUB` 订阅的是 DLQ topic，保留 7 天。
- ⚠️ **不要**在正在消费的主订阅上随意执行 `subscriptions pull --auto-ack`：这会与 Dataflow 竞争消费并可能让消息被直接 ack 掉、造成主链路缺数据。只读 `describe` 是安全的；确需 `pull` 请使用 DLQ 订阅，或仅在 dev 环境并接受该消息从主链路消失。

### Lab 3：死信路径（GCS 死信 + Pub/Sub DLQ）

**目标**：区分并观察两条死信路径。

**A. 解析失败 → GCS 死信（不经过 Pub/Sub DLQ）**

```bash
# 1) 非法 JSON
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" --message='{not-json'
# 2) 缺必填字段
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"bad-1","event_type":"click"}'
# 3) 超长 event_id
BAD_ID=$(python -c 'print("x"*300)')
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message="{\"event_id\":\"$BAD_ID\",\"event_type\":\"click\",\"ts\":1734652800}"

# 等待约 1 分钟后查看窗口文件后再查看；或直接查看已有文件
gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 5
LATEST=$(gcloud storage ls "gs://${BUCKET}/deadletter/events/" | tail -n 1)
gcloud storage cat "$LATEST" | tail -n 5
```

**预期观察**：

- 死信文件出现在 `gs://<bucket>/deadletter/events/`，文件名包含窗口区间（`-W-SSSSS-of-NNNNN` 模板）与 `.jsonl` 后缀。
- 每行内容形如 `{"error": "invalid JSON: ...", "raw": "{not-json"}`、`{"error": "missing required field: ts", ...}`、`{"error": "event_id exceeds 256 characters", ...}`。
- 主订阅的 DLQ 订阅仍为空（`gcloud pubsub subscriptions pull "$DLQ_SUB" --project="$PROJECT_ID" --limit=5` 无消息）——因为 `ParseFn` 捕获后正常 ack 了消息。

**B. 下游持续失败 → Pub/Sub DLQ（可选，仅 dev）**

```bash
# 让 ClickHouse 不可写（dev 环境！记录原副本数，最后恢复）
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=0
# 发布几条测试事件
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message="{\"event_id\":\"dlq-demo-1\",\"event_type\":\"dlq_demo\",\"ts\":$(date +%s000),\"source\":\"cli\"}"

# 观察错误日志与 DLQ（可能需要数分钟，取决于重试与 ack deadline 行为）
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=20
gcloud pubsub subscriptions describe "$DLQ_SUB" --project="$PROJECT_ID"

# 恢复 ClickHouse
kubectl -n lakehouse scale statefulset/clickhouse-server --replicas=1
kubectl -n lakehouse rollout status statefulset/clickhouse-server

# 观察并消费 DLQ 消息（确认内容后使用 --auto-ack；输出 DATA 通常为 base64）
gcloud pubsub subscriptions pull "$DLQ_SUB" --project="$PROJECT_ID" --limit=10 --auto-ack
```

**预期观察**：ClickHouse 不可用期间 worker 日志出现连接/插入错误、System Lag 与积压上升；消息重试达到 5 次后进入 `lakehouse-<env>-events-dlq`，`events-dlq-sub` 出现未确认消息（触发 `dlq_backlog` 告警，如已配置通知渠道）。恢复后将 DLQ 中消息数据重新发布到 `events-raw` 完成回放（`--format='value(message.data)'` 再 `base64 -d` 解码后按需修复）。注意：实验期间 bronze 分支成功而 ClickHouse 分支失败的消息不会丢，但重复重试可能使 bronze 出现重复行（批处理按 `event_id` 去重）。

### Lab 4：观察 Dataflow 作业、指标与日志

**目标**：用 CLI 与控制台查看作业状态、System Lag、Backlog 与错误日志。

```bash
gcloud dataflow jobs list --region="$REGION" --status=active
JOB_ID=$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' --limit=1)
gcloud dataflow jobs describe "$JOB_ID" --region="$REGION" --full
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=20 --freshness=1h
gcloud logging read 'resource.type="dataflow_step"' --limit=5 --freshness=10m --format='table(timestamp,severity,textPayload)'
```

**预期观察**：

- `jobs list` 中作业名 `lakehouse-<env>-stream-ingest`，状态 `Running`，类型 `Streaming`。
- `describe --full` 可见 `environment`（网络、子网、服务账号、machineType、maxWorkers 等）、`steps` 列表（`ReadPubSub`、`Parse`、`BronzeWindow`、`WriteBronze`、`ClickHouseBatch`、`WriteClickHouse` 等标签）与当前状态时间。
- 控制台 → Dataflow → 作业：关注 System Lag、Backlog、Throughput、Data Freshness、Worker 数量；步骤 `WriteClickHouse` 的错误计数。
- 无 ERROR 日志时为正常；如果有大量 `ClickHouseWriter` 错误，结合 §7.4 排查。

### Lab 5：模拟 Schema/契约错误并验证拒绝行为

**目标**：验证 `transforms.py` 的校验边界与错误消息，观察哪些字段问题会被拒绝。

```bash
# 非对象 JSON
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" --message='[1,2,3]'
# 非法 ts 类型
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"bad-ts-1","event_type":"click","ts":true}'
# 非法 ISO ts
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"bad-ts-2","event_type":"click","ts":"not-a-date"}'
# 合法但极端未来时间（约公元 2603 年）——专家挑战：它会被 GCS 死信还是 Pub/Sub DLQ 接住？
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"future-ts-1","event_type":"click","ts":20000000000000,"source":"lab"}'
```

**预期观察**：

- 前三条在下一窗口出现在 GCS 死信文件中，错误分别为 `event must be a JSON object`、`ts must be an epoch number or ISO-8601 string`、`invalid ts: 'not-a-date'`。
- 第四条是 §5.6 的“专家挑战”：`parse_event` 通过并进入两条分支；bronze 中能写入（`ts` 为 2603 年），但 ClickHouse `DateTime64(3)` 超范围导致 `WriteClickHouse` 插入失败 → 重试 → 最终该消息进入 Pub/Sub DLQ（不是 GCS 死信）。这验证了“时间范围校验缺口”的风险，也说明了为什么要在入口做完整契约校验。

### Lab 6：原地更新作业（`make stream-update`）

**目标**：掌握兼容变更的零中断更新流程。

```bash
# 1) 查看当前作业
gcloud dataflow jobs list --region="$REGION" --status=active

# 2) 原地更新：把 max_num_workers 从默认 2 调整为 4（同一 job name + --update）
make stream-update STREAM_MAX_WORKERS=4

# 3) 验证：仍只有一个活动作业，同名，状态最终为 Running，worker 上限已变化
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs describe "$(gcloud dataflow jobs list --region="$REGION" --status=active --format='value(id)' --limit=1)" \
  --region="$REGION" --full | grep -i -E 'maxWorkers|currentState|name'
# 4) 冒烟验证链路未中断
make smoke
ch_query "SELECT count() FROM lakehouse.events FINAL WHERE event_id = 'smoke-1'"
```

**预期观察**：

- `make stream-update` 输出作业提交信息；Dataflow 以同一 `job_name` 创建替换作业（新的 job id），旧作业被替换；控制台可见短暂 `Updating` 阶段后恢复 `Running`。
- `jobs list --status=active` 不应出现两个同名活动作业；订阅消费不中断。
- 若代码/图结构变更不兼容，更新会报兼容性错误：按 §6.6 改为 `gcloud dataflow jobs drain <JOB_ID> --region="$REGION"` 后 `make stream-deploy`。

### Lab 7：本地单元测试（`make test`）

**目标**：验证 `transforms.py` 的校验边界与仓库质量门禁。

```bash
make test
# 仅看转换逻辑子集：
python -m unittest discover -s tests -p "test_transforms.py" -v
# 依赖 CVE 门禁（需安装 pip-audit）
make cve
```

**预期观察**：

- `make test` 全部通过，当前仓库共 30 个用例（`Ran 30 tests ... OK`）；其中 `test_transforms.py` 16 个用例（`Ran 16 tests ... OK`）。
- 用例覆盖 §5.6 表格中的每一条边界（epoch 秒/毫秒、ISO-8601、`Z`/无时区、payload 确定性序列化、必填字段、超长字段、恰好等于上限、分片键稳定性）。
- 修改 `transforms.py` 的校验规则后必须同步更新/新增测试；这是 CI 的第一道门禁。

### Lab 8：压测与积压观察

**目标**：用脚本批量发布事件，观察 Dataflow 扩缩容、Pub/Sub 积压与 ClickHouse 去重计数。

```bash
# 使用仓库依赖里的 google-cloud-pubsub（随 apache-beam[gcp] 安装）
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

# 观察写入结果（等待数秒到数十秒，视积压而定）
ch_query "SELECT count() AS total, uniqExact(event_id) AS uniq, min(ts) AS min_ts, max(ts) AS max_ts FROM lakehouse.events FINAL WHERE event_type = 'load_test'"
ch_query "SELECT event_id, count() AS rows FROM lakehouse.events WHERE event_type = 'load_test' GROUP BY event_id HAVING rows > 1 LIMIT 5"
```

**预期观察**：

- 脚本打印 `published 5000 events ...`；在 Dataflow 控制台观察到 Throughput 上升、Backlog 短时间内上升后回落，worker 数在 `max_num_workers` 内扩缩容。
- ClickHouse 查询 `total = uniq = 5000`（单 shard 开发环境 `FINAL` 完全去重）；若在重试/多 shard 场景，第二个查询可帮助识别跨 shard 重复（`events` 无 `FINAL` 时能看到原始行数）。
- 可选替代：使用仓库示例生产器 `python examples/orders-realtime/producer/order_event_producer.py --project "$PROJECT_ID" --topic "$TOPIC" --orders 200 --rate 50`（需 `google-cloud-pubsub`；注意其 `ordering_key` 在当前订阅未开启 message ordering 时不会生效）。
- 清理：压测数据保留在 ClickHouse（按 `event_type='load_test'` 可筛选），90 天 TTL 自动过期；如需立即清理可在 ClickHouse 执行 `ALTER TABLE lakehouse.events_local ON CLUSTER lakehouse DELETE WHERE event_type = 'load_test'`（变更操作，仅 dev）。

### Lab 9（选做）：DLQ 回放闭环

```bash
# 查看 DLQ 消息并取出 data（base64），解码检查后重新发布
gcloud pubsub subscriptions pull "$DLQ_SUB" --project="$PROJECT_ID" --limit=1 --format='value(message.data)' | base64 -d
# 修改问题后重新发布到主 topic，例如：
gcloud pubsub topics publish "$TOPIC" --project="$PROJECT_ID" \
  --message='{"event_id":"replay-1","event_type":"smoke","ts":1734652800123,"source":"replay"}'
ch_query "SELECT event_id, event_type, source FROM lakehouse.events FINAL WHERE event_id = 'replay-1'"
```

**预期观察**：回放消息重新进入主链路，数秒后可在 ClickHouse 查到；若 DLQ 消息格式已损坏，先修复 `raw` 再发布。回放完成后 `events-dlq-sub` 应清空（`dlq_backlog` 告警恢复）。

---

## 9. 自测题、速查表、术语表与官方链接

### 9.1 章节自测题（含答案）

**Q1：有界数据与无界数据的本质区别是什么？仓库如何同时利用两者？**
A：有界数据有确定终点，可整体重算；无界数据持续到达，只能按窗口/触发持续输出。仓库热路径用 Dataflow 消费无界 Pub/Sub 流写 bronze 与 ClickHouse；批路径有界读取 GCS bronze 增量 `MERGE` 进 Iceberg silver。

**Q2：本管道窗口使用的是事件时间还是处理时间？依据是什么？**
A：元素时间戳默认是 Pub/Sub 的 publish time（摄入/发布时间）；`ParseFn` 没有重置时间戳，消息体里的 `ts` 只是数据列（用于 ClickHouse 排序/分区与业务语义）。窗口的触发进度由 watermark 驱动，`GroupIntoBatches` 的最长缓冲定时器使用处理时间。

**Q3：Watermark 是什么？为什么迟到数据仍然可能出现？**
A：Watermark 是 Beam 对事件时间进度的启发式估计，表示“时间戳小于 T 的数据大概率已到齐”。由于分布式延迟、重投递、乱序，实际数据可能在 watermark 越过窗口末之后才到达（迟到数据）；默认触发器/`allowed_lateness=0` 下这些数据不会在该窗口再次触发输出。

**Q4：FixedWindows(60) 与 FixedWindows(4) + `max_buffering_duration_secs=2` 分别解决什么问题？**
A：60s 窗口控制 bronze 文件粒度（每窗口每 shard 一个 Parquet，控制文件数与批处理扫描量）；4s 窗口 + 2s 缓冲控制 ClickHouse 写入的延迟与批次：窗口限定状态生命周期并组织输出，2s 缓冲让元素不必等到窗口末、在低流量时也能秒级可见，同时在流量大时按 `batch_size=5000` 成批。

**Q5：为什么用 `crc32(event_id) % 64` 作为 `GroupIntoBatches` 的 key？会带来什么问题？**
A：事件没有天然分组键；用稳定哈希分 64 个逻辑桶可实现并行写入、限制每个桶的状态规模、保证重试时同一事件落同一桶。代价是每个窗口最多 64 次独立插入（ClickHouse parts 压力），且桶数固定为 64 时单桶流量随总流量线性增长；可按吞吐调整 `--clickhouse_shards`。

**Q6：非法 JSON 消息会进 Pub/Sub DLQ 吗？为什么？**
A：不会。`ParseFn` 捕获 `ParseError` 并通过侧输出写到 GCS 死信，主输出没有该消息；Dataflow 认为消息处理成功并 ack。Pub/Sub DLQ 只在消息未成功 ack 且投递达到 `max_delivery_attempts=5` 时触发（例如 `ClickHouseWriter` 持续抛异常、worker 异常、非 `ParseError` 异常等）。

**Q7：`ReplacingMergeTree` 如何让 at-least-once 重试变安全？有哪些边界？**
A：排序键 `(event_type, ts, event_id)` 即去重键，版本列 `ingested_at` 取最新；同一 shard 同一分区内重复行在后台 merge 去重，查询用 `FINAL` 得到去重结果。边界：去重仅限单 shard 单分区；`Distributed` 用 `rand()` 分片，重试批次可能落到不同 shard 造成跨 shard 重复；`FINAL` 有查询开销；`payload` 的确定性序列化是内容一致的前提。

**Q8：为什么 `ClickHouseWriter` 在 `setup()` 而不是 `__init__` 里建连接和读密钥？**
A：`__init__` 在构建管道图时执行，实例需要被序列化分发到 worker，不能放不可 pickle 的客户端或做 I/O；`setup()` 在每个 worker 上每个 DoFn 实例执行一次，适合建立连接、读取 Secret，并在 `process()` 中跨 bundle 复用。

**Q9：`--requirements_file` 与 `--setup_file` 分别做什么？删除会怎样？**
A：`requirements_file` 让 worker 启动时安装 `apache-beam[gcp]==2.78.0`、`clickhouse-connect==1.14.0` 等第三方依赖；`setup_file`（`setup.py` 的 `py_modules=["transforms"]`）把本地 `transforms.py` 打包上传到 worker。缺少前者会在 `import clickhouse_connect`/`google.cloud.secretmanager` 时报 `ModuleNotFoundError`；缺少后者会 `ModuleNotFoundError: transforms`（或找不到模块）导致作业启动失败。

**Q10：`drain` 与 `cancel` 的区别？什么时候用 `--update`？**
A：`--update`：同 job_name 原地替换图、不中断订阅消费，适用于兼容变更与运行参数调整；`drain`：停止拉取、处理完在途数据与窗口后结束，订阅保留未消费消息（7 天），适用于不兼容拓扑变更、密钥轮换、ClickHouse 地址变化；`cancel`：立即终止，在途数据可能丢失，仅用于紧急止损。更新被兼容性检查拒绝时走 drain + `stream-deploy`。

**Q11：ClickHouse 密码轮换后，为什么旧 worker 会写入失败？如何安全轮换？**
A：`ClickHouseWriter.setup()` 在 worker 启动时只读取一次 `versions/latest` 并创建连接，不会热更新。轮换需新增 Secret 版本 → `make secrets` → 重启 ClickHouse 使新密码生效 → 重启/重发 Dataflow 作业。若先重启 ClickHouse，旧 worker 会在窗口期内用旧密码持续失败重试，可能耗尽 5 次投递进 DLQ；更稳妥是先用 `drain` 停止拉取（Pub/Sub 保留消息），完成轮换后 `make stream-deploy`，或接受短暂失败并在恢复后回放 DLQ。

**Q12：为什么本仓库的 Dataflow 作业能访问 Internal LoadBalancer 的 ClickHouse？**
A：Dataflow worker 通过 `--network`/`--subnetwork` 启动在与 GKE 相同的 VPC/子网（`lakehouse-<env>-vpc`/`-subnet`），`ClickHouse` Service 是 GKE Internal LoadBalancer（VPC 内 IP），且 NetworkPolicy 放行 `10.0.0.0/8`（子网 `10.10.0.0/20` 属于该段）；worker 访问 Google API 走 `private_ip_google_access`，出公网走 Cloud NAT。worker 的 SA 是 `lakehouse-streaming`，最小权限。

**Q13：如何估计 3,000 events/s 时的 ClickHouse 写入负载？瓶颈可能在哪？**
A：4s 窗口约 12,000 条、64 桶 → 每桶约 188 条/窗口，低于 5000，批次由 2s 缓冲定时器触发，每桶每窗口一次插入、峰值约 16 次/秒，每次 `insert_distributed_sync=1` 等待所有 shard。瓶颈可能在：worker 解析 CPU、`ClickHouseWriter` 并发 HTTP 连接与同步写延迟、ClickHouse parts/merge 压力；应观察 Dataflow System Lag/Backlog、worker CPU、`system.parts`、`system.query_log`，并据此调 `STREAM_MAX_WORKERS`/窗口/分桶/ClickHouse shard。

**Q14：接入 SLO 应如何定义与度量？现有告警有什么不足？**
A：可从接入新鲜度（如 `now64(3) - max(ingested_at)`，目标 P95 ≤ 15s）、端到端延迟（publish_time 到可查）、完整性（发布数 vs 去重后条数）、错误率（死信量/总量）定义 SLI/SLO。现有 `monitoring.tf` 仅覆盖 DLQ>0 与积压>10000 持续 5 分钟，且通知渠道默认为空；建议补充 `oldest_unacked_message_age`、`expired_ack_deadline_message_count`、Dataflow 作业失败、ClickHouse `FailedInsertQuery`/`MaxPartCountForPartition` 告警，并配置通知渠道。

**Q15：什么情况下应该考虑替代方案？**
A：如果只需要简单“读事件→写 ClickHouse/API”、无需窗口聚合与 Beam 状态，Cloud Run 消费者 + 相同的 `ReplacingMergeTree` 幂等层更轻；如果团队已有大量 Spark/Iceberg 资产、能接受常驻集群运维，可考虑 Dataproc 上的 Structured Streaming；如果只需原始落地，Pub/Sub Cloud Storage/BigQuery 订阅可省掉计算引擎。本仓库因需要 bronze Parquet 落地、解析死信侧输出、窗口聚合与托管扩缩容，Dataflow 是合理选择。

### 9.2 速查表

**Makefile 目标（流式相关）**

| 命令 | 作用 |
| --- | --- |
| `make stream-deploy` | 用 `STREAM_ARGS` 提交 Dataflow 流式作业（本地需可 `import apache_beam`） |
| `make stream-update` | 同 `job_name` + `--update` 原地更新 |
| `make smoke` | 向 `lakehouse-<env>-events-raw` 发布一条测试事件 |
| `make test` | 运行 `tests/` 单元测试（当前 30 个） |
| `make cve` | `pip-audit -r pipelines/streaming/requirements.txt` |
| `make secrets` | 从 Secret Manager 同步 ClickHouse 读写密码到 K8s Secret |
| `make ddl` | 在 ClickHouse 执行 `sql/clickhouse/001_init.sql`（`ON CLUSTER`） |

**常用变量覆盖**：`STREAM_MAX_WORKERS`（默认 2）、`STREAM_WORKER_MACHINE_TYPE`（默认 `n1-standard-2`）、`STREAM_DISK_GB`（默认 30）、`STREAM_JOB_NAME`（默认 `lakehouse-<env>-stream-ingest`）、`ENVIRONMENT`、`PROJECT_ID`、`REGION`、`BUCKET`。修改运行参数示例：`make stream-update STREAM_MAX_WORKERS=8`。

**gcloud 速查**

```bash
# 发布事件
gcloud pubsub topics publish lakehouse-<env>-events-raw --project="$PROJECT_ID" --message='{"event_id":"e-1","event_type":"click","ts":1734652800123,"source":"cli"}'
# 查看订阅 / DLQ 订阅
gcloud pubsub subscriptions describe lakehouse-<env>-events-stream --project="$PROJECT_ID"
gcloud pubsub subscriptions pull lakehouse-<env>-events-dlq-sub --project="$PROJECT_ID" --limit=10 --auto-ack
# 查看作业
gcloud dataflow jobs list --region="$REGION" --status=active
gcloud dataflow jobs describe <JOB_ID> --region="$REGION" --full
gcloud dataflow jobs drain <JOB_ID> --region="$REGION"
gcloud dataflow jobs cancel <JOB_ID> --region="$REGION"
# 日志与死信文件
gcloud logging read 'resource.type="dataflow_step" AND severity>=ERROR' --limit=50
gcloud storage ls "gs://<bucket>/deadletter/events/" | tail -n 5
gcloud storage ls "gs://<bucket>/bronze/events/" | tail -n 5
# Dataflow Flex Template 启动方式（未来演进参考，仓库当前未使用）
gcloud dataflow flex-template run lakehouse-<env>-stream-ingest --region="$REGION" --template-file-gcs-location=gs://<bucket>/templates/stream-ingest.json --parameters input_subscription=...
```

**Beam 选项速查（本仓库相关）**

| 选项 | 类别 | 说明 |
| --- | --- | --- |
| `--runner=DataflowRunner` | 通用 | 指定 Dataflow 执行 |
| `--streaming` | 通用 | 由代码设置 `StandardOptions.streaming = True`（等价） |
| `--project` / `--region` / `--job_name` | GCP | 作业归属与命名（`lakehouse-<env>-stream-ingest`） |
| `--temp_location` / `--staging_location` | 通用 | Dataflow 暂存目录（`gs://<bucket>/temp/...`） |
| `--service_account_email` | GCP | worker SA（`lakehouse-streaming@...`） |
| `--network` / `--subnetwork` | GCP | 私有 VPC/子网（完整子网 URL） |
| `--labels=app=lakehouse,env=<env>` | Dataflow | 标签（成本与筛选） |
| `--max_num_workers` / `--worker_machine_type` / `--disk_size_gb` | Dataflow | 扩缩容上限、机型、磁盘 |
| `--requirements_file` / `--setup_file` | 通用 | worker 依赖与本地模块打包 |
| `--update` | 通用/Dataflow | 原地更新同名流式作业 |
| `--enable_streaming_engine` | Dataflow | 显式启用 Streaming Engine（默认策略以作业实际属性为准） |
| `--use_public_ips=false` | Dataflow | 禁止 worker 分配公网 IP（可选加固） |
| `--autoscaling_algorithm=THROUGHPUT_BASED\|NONE` | Dataflow | 流式自动扩缩容算法 |

**ClickHouse 验证 SQL**

```sql
-- 实时去重查询（概念）
SELECT event_id, event_type, ts, source, payload
FROM lakehouse.events FINAL
WHERE event_id = 'smoke-1';

-- 新鲜度（按写入时间）
SELECT now64(3) - max(ingested_at) AS freshness_seconds FROM lakehouse.events;

-- 最近 1 分钟事件量（按业务 ts）
SELECT count() FROM lakehouse.events FINAL WHERE ts > now() - INTERVAL 1 MINUTE;

-- 分区 part 数量（需关注是否持续增长）
SELECT table, partition, count() AS parts, sum(rows) AS rows
FROM system.parts WHERE active GROUP BY table, partition ORDER BY parts DESC LIMIT 10;

-- 复制健康
SELECT database, table, is_readonly, queue_size, absolute_delay FROM system.replicas;
```

### 9.3 术语表

| 术语 | 解释 |
| --- | --- |
| Bounded / Unbounded PCollection | 有界/无界数据集抽象 |
| Event Time / Processing Time | 事件发生时间 / 处理系统时钟时间 |
| Watermark | 事件时间进度估计，驱动窗口关闭 |
| Window / Pane / Trigger | 窗口分组、一次触发的结果片段、触发规则 |
| Accumulation Mode / Allowed Lateness | 结果片段累积方式 / 窗口关闭后容忍迟到的时间 |
| Ack Deadline / Retention | 消息确认期限 / 订阅保留消息时长 |
| StreamingPull | Pub/Sub 拉取式订阅的高吞吐双向流 API，Dataflow 使用 |
| Ordering Key / Message Ordering | 发布端键 + 订阅端有序投递开关 |
| Flow Control | 发布/订阅端在途消息/字节上限控制 |
| DLQ（Dead-Letter Queue） | 达到最大投递次数后转发到的死信 topic 及独立订阅 |
| Side Output | Beam DoFn 的命名附加输出（本仓库 `dead_letter`） |
| DoFn Lifecycle | `setup` → `start_bundle` → `process` → `finish_bundle` → `teardown` |
| Coder | Beam 元素序列化器 |
| Stateful DoFn / Timer | 按 key 维护状态与事件/处理时间定时器 |
| GroupIntoBatches / WithShardedKey | 流式攒批 PTransform / 对 key 再分片的版本 |
| Fusion / Stage / Shuffle | Dataflow 算子融合、执行阶段、跨 worker 数据重分布 |
| Streaming Engine | Dataflow 托管状态/shuffle/watermark 执行后端 |
| Runner v2 | 基于 Portability 框架的 Dataflow 执行后端 |
| ReplacingMergeTree / FINAL | ClickHouse 去重引擎 / 查询时强制合并去重 |
| `insert_distributed_sync` | 分布式表同步写入开关（等待所有 shard） |
| ILB / Workload Identity | GKE 内部负载均衡 / Pod 以 GSA 身份访问 GCP |
| SLO / SLI | 服务级别目标 / 指标 |

### 9.4 官方链接

> 下列链接已通过官方文档镜像（`docs.cloud.google.cn` 与 `beam.apache.org`）核对可达；若 `cloud.google.com` 访问受限，可将域名替换为 `docs.cloud.google.cn` 查看同路径内容。

**Cloud Pub/Sub**

- 概览：<https://cloud.google.com/pubsub/docs/overview>
- 订阅概览：<https://cloud.google.com/pubsub/docs/subscription-overview>
- 订阅属性（ack deadline、retention、retry、DLQ）：<https://cloud.google.com/pubsub/docs/subscription-properties>
- Pull 订阅与 StreamingPull：<https://cloud.google.com/pubsub/docs/pull>
- 死信主题：<https://cloud.google.com/pubsub/docs/dead-letter-topics>
- 消息顺序（ordering keys）：<https://cloud.google.com/pubsub/docs/ordering>
- 流控：<https://cloud.google.com/pubsub/docs/flow-control>
- Schema 概览：<https://cloud.google.com/pubsub/docs/schemas>
- Exactly-once delivery：<https://cloud.google.com/pubsub/docs/exactly-once-delivery>
- 回放与 seek：<https://cloud.google.com/pubsub/docs/replay-overview>
- 配额与限制：<https://cloud.google.com/pubsub/quotas>
- 监控与订阅监控：<https://cloud.google.com/pubsub/docs/monitoring>、<https://cloud.google.com/pubsub/docs/monitor-subscription>

**Cloud Dataflow**

- 流式管道概念（窗口、watermark、触发器）：<https://cloud.google.com/dataflow/docs/concepts/streaming-pipelines>
- Streaming Engine：<https://cloud.google.com/dataflow/docs/streaming-engine>
- 作业指标与监控界面（System Lag、Backlog 等）：<https://cloud.google.com/dataflow/docs/guides/using-monitoring-intf>
- 更新现有管道（`--update` 兼容性）：<https://cloud.google.com/dataflow/docs/guides/updating-a-pipeline>
- 停止管道（drain / cancel）：<https://cloud.google.com/dataflow/docs/guides/stopping-a-pipeline>
- 模板（经典 / Flex）：<https://cloud.google.com/dataflow/docs/concepts/dataflow-templates>、<https://cloud.google.com/dataflow/docs/guides/templates/creating-templates>、<https://cloud.google.com/dataflow/docs/guides/templates/using-flex-templates>
- 自定义容器：<https://cloud.google.com/dataflow/docs/guides/using-custom-containers>
- 配额与限制：<https://cloud.google.com/dataflow/quotas>
- 定价：<https://cloud.google.com/dataflow/pricing>
- Pub/Sub 定价：<https://cloud.google.com/pubsub/pricing>

**Apache Beam**

- 文档首页：<https://beam.apache.org/documentation/>
- Beam 编程指南：<https://beam.apache.org/documentation/programming-guide/>
- 窗口与 watermark 章节：<https://beam.apache.org/documentation/programming-guide/#watermarks-and-late-data>
- 触发器章节：<https://beam.apache.org/documentation/programming-guide/#triggers>
- 累积模式与迟到数据：<https://beam.apache.org/documentation/programming-guide/#window-accumulation-modes>、<https://beam.apache.org/documentation/programming-guide/#handling-late-data>
- 状态与定时器：<https://beam.apache.org/documentation/programming-guide/#state-and-timers>
- 执行模型（Fusion、bundle、序列化）：<https://beam.apache.org/documentation/execution-model/>
- Python API 2.78.0：`GroupIntoBatches`/工具 PTransform <https://beam.apache.org/releases/pydoc/2.78.0/apache_beam.transforms.util.html>；`WriteToParquet` <https://beam.apache.org/releases/pydoc/2.78.0/apache_beam.io.parquetio.html>；Pub/Sub IO <https://beam.apache.org/releases/pydoc/2.78.0/apache_beam.io.gcp.pubsub.html>

**仓库内部文档**

- [README.md](../../../README.md)
- [docs/operations.md](../../../docs/operations.md)（巡检、告警、备份、发布回滚、密钥轮换、扩容、故障 Playbook、成本）
- [docs/security.md](../../../docs/security.md)（CVE 治理、网络与 IAM、上线检查清单）
- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)、[pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)
- [tests/test_transforms.py](../../../tests/test_transforms.py)
- [infra/pubsub.tf](../../../infra/pubsub.tf)、[infra/iam.tf](../../../infra/iam.tf)、[infra/monitoring.tf](../../../infra/monitoring.tf)
- [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql)、[charts/clickhouse/values.yaml](../../../charts/clickhouse/values.yaml)

