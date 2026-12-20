# ADR-004：Pub/Sub + Dataflow 双写 bronze 与 ClickHouse

- 状态：Accepted
- 日期：2026-12
- 关联：[02-technology-selection.md](../02-technology-selection.md) §3.4、§3.5；[01-system-overview.md](../01-system-overview.md) §3.1

## 背景

事件需要同时满足三种消费形态：

1. **秒级可查**：运营看板、订单状态查询（P95 ≤ 15s）；
2. **原始留存与重放**：离线批处理、审计、回刷需要不可变的原始事件；
3. **低成本与低运维**：团队不希望维护 Kafka + Flink/Spark Streaming 集群。

上游投递语义为 at-least-once，可能重复、乱序、迟到，且需要隔离非法消息。

## 决策

采用 **Pub/Sub + Dataflow（Apache Beam）** 作为统一流式入口：

- Pub/Sub：`events-raw` topic + Pull 订阅 `events-stream`（ack 60s、保留 7 天、`enable_message_ordering = true`、DLQ 5 次投递、重试 1s–60s）+ `events-dlq` 及 `events-dlq-sub`；
- Dataflow 作业（`pipelines/streaming/ingest.py`）：
  - `ParseFn` 校验/归一化，失败经 `dead_letter` 侧输出写 `deadletter/events/*.jsonl`；
  - **Bronze 分支**：60s 固定窗口 `WriteToParquet`（Zstd，`num_shards=1`）到 `gs://<bucket>/bronze/events`；
  - **ClickHouse 分支**：4s 固定窗口 → `shard_key = crc32(event_id) % 64` → `GroupIntoBatches(batch_size=5000, max_buffering_duration_secs=2)` → 通过 Secret Manager 读取写入密码 → `insert(settings={"insert_distributed_sync": 1})` 到 `lakehouse.events`；
- 幂等由下游保证：ClickHouse `ReplacingMergeTree(ingested_at)`、Iceberg silver `MERGE`（见 ADR-007、ADR-001）。

## 候选方案与权衡

### 消息层

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| Cloud Pub/Sub | 全托管、自动扩缩、7 天保留、DLQ/重试/ordering key/监控原生 | 消息级保留有限；非 Kafka 协议 | **采用** |
| 自建 Kafka | 长期日志回放、生态丰富 | broker/ZK/KRaft 运维、容量规划、补丁与监控自担 | 不选（演进备选） |
| Confluent Cloud | 托管 Kafka | 采购成本、网络/认证集成额外工作 | 备选 |

### 流处理层

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| Dataflow / Apache Beam | 托管 worker、窗口/攒批/侧输出/自动扩缩原生、支持 `--update` 原地升级 | Beam 编程模型门槛；按资源计费 | **采用** |
| Spark Structured Streaming | 团队可能熟悉 Spark | 需常驻集群/持续资源，低延迟与双写攒批需调优 | 不选 |
| Flink | 事件时间/状态/CEP 最强 | GCP 无原生托管，自建或采购运维成本高 | 备选（复杂状态/毫秒级时） |
| Cloud Run 自写消费者 | 托管、弹性 | 需自己实现窗口、攒批、重试、checkpoint 与双写 | 不选（简单场景可用） |

### 为什么不直接写 ClickHouse

直接由 Pub/Sub 触发器/消费者逐条写 ClickHouse 会产生高频小 insert、parts 爆炸与缺乏缓冲；同时缺少原始留存。双写方案让同一条已验证事件同时进入低成本湖存储与实时服务层，并用攒批保护 ClickHouse。

## 结果

### 正面

- 秒级延迟可控（窗口 4s + 攒批 ≤2s + 同步写）。
- 坏消息不阻塞主链路，DLQ 与 deadletter 双通道可观测。
- 无自建 Kafka/Flink 集群，运维面小；`make stream-update` 支持兼容变更原地更新。

### 代价与风险 / 缓解

- at-least-once：重复由 ClickHouse 版本列与 Iceberg MERGE 收敛；跨 shard 去重边界见 ADR-007。
- ordering key 不等于端到端有序：正确性依赖事件时间戳/version；ordering 仅降低短期乱序抖动。
- 成本随 worker/流量增长：`STREAM_MAX_WORKERS`、窗口与批次参数可调；需压测校准。
- 7 天 Pub/Sub 保留上限：长期重放走 bronze。

## 重评触发条件

- 需要 >7 天消息级重放、多团队独立消费进度、Kafka 协议生态；
- 延迟目标进入毫秒级或需要复杂跨事件长状态机（评估 Flink）；
- Dataflow 成本显著高于替代方案且吞吐模型发生根本变化。

## 相关文件

- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)
- [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)
- [infra/pubsub.tf](../../../infra/pubsub.tf)
- [Makefile](../../../Makefile)（`stream-deploy`、`stream-update`）
