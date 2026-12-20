# ADR-012：统一事件信封契约 + payload 字符串承载

- 状态：Accepted
- 日期：2026-12
- 关联：[03-data-architecture.md](../03-data-architecture.md) §2、[pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)

## 背景

平台需要接入多种事件类型（订单、支付、物流、用户行为等）并长期演进业务字段。若平台层为每种事件建强类型表/列：

- 每新增字段都要改 bronze/silver/ClickHouse DDL 并处理兼容；
- 多引擎表结构漂移风险高；
- 不同业务域的字段语义冲突。

但完全无校验的原始 JSON 也会带来脏数据、超大消息、排序键污染等问题。

## 决策

采用**固定信封 + 灵活 payload** 的两层契约：

- 顶层信封字段强校验并归一化：
  - `event_id`（必填，≤256，string/int 转 string、trim 非空）——幂等键；
  - `event_type`（必填，≤128）——路由、排序键与业务分类；
  - `ts`（必填，秒/毫秒自动识别或 ISO-8601，统一 UTC `timestamp(ms)`）；
  - `source`（缺省 `unknown`，≤64）；
  - `payload`（可选，object 确定性排序序列化 / string 原样保留，UTF-8 ≤1,000,000 字节）。
- 写入 bronze、silver、ClickHouse `events` 的 schema 统一为 5 列（payload 字符串）；业务实体查询通过 ClickHouse MV + `JSONExtract*` 物化到实体表（`orders`、`order_paid`）或 Spark 显式 `StructType`（`orders_gold.py`）解析。
- 解析失败的消息经 `TaggedOutput("dead_letter")` 写 `deadletter/events/*.jsonl`（含 `error` 与截断原始消息），不阻塞主链路。

## 候选方案与权衡

| 方案 | 优势 | 劣势 | 结论 |
| --- | --- | --- | --- |
| 统一信封 + payload 字符串 | 平台 schema 稳定、可容纳任意事件；原始数据可回放；演进不动平台层 | payload 字段查询需 JSON 解析；业务字段完整性需下游保证 | **采用** |
| 每类事件强类型表 | 查询性能与类型安全好 | DDL/代码/回放复杂，字段演进成本高，跨引擎协调难 | 不选（高价值实体用 MV 物化折中） |
| 完全原始透传（不校验） | 零约束 | 脏数据/超大消息污染排序键与存储；无法统一时间语义 | 不选 |
| Schema Registry / Avro/Protobuf | 强契约、紧凑、演进规则明确 | 引入额外组件与二进制依赖，当前 JSON + 信封足够且调试友好 | 备选演进 |

## 结果

### 正面

- 平台层契约稳定、可测试（`tests/test_transforms.py` 覆盖缺字段、非法 JSON、类型/长度边界等）。
- 业务演进（新增字段）不要求改 bronze/silver/ClickHouse 平台表；实体表按需增列/改 MV 并可从 bronze 重放。
- deadletter 隔离坏消息，DLQ/告警可观测。

### 代价与风险 / 缓解

- 业务字段解析在查询/作业侧（JSON 解析成本）：高频查询字段通过物化视图转为列存，避免每次解析 `events`。
- 业务 schema 约束弱：由业务文档/契约、Gold 质量门禁、`verify_e2e.sh` 不变量与后续 Schema Registry 补充。
- payload 大小上限 1MB：超大消息被拒绝进 deadletter（防止污染存储与排序键）。

## 重评触发条件

- 事件类型/生产者数量快速增长，JSON 解析成本或字段一致性成为主要问题 → 评估 Schema Registry、Avro/Protobuf 或按事件类型分表；
- 需要平台层强制业务字段级校验与演进兼容性检查；
- 需要更严格的列级权限/脱敏，payload 黑盒不利于治理 → 评估结构化存储与字段级安全。

## 相关文件

- [pipelines/streaming/transforms.py](../../../pipelines/streaming/transforms.py)
- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)
- [tests/test_transforms.py](../../../tests/test_transforms.py)
- [pipelines/batch/bronze_to_iceberg.py](../../../pipelines/batch/bronze_to_iceberg.py)
