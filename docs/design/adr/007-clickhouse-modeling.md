# ADR-007：ClickHouse ReplacingMergeTree + Distributed + 本地表 MV

- 状态：Accepted
- 日期：2026-12
- 关联：[03-data-architecture.md](../03-data-architecture.md) §4.1、§6.3

## 背景

Dataflow 以 at-least-once 方式向 ClickHouse 批量写入事件（失败会重试，可能重复），需要：

- 在重复/乱序/迟到下查询结果可收敛为“每个 event_id 最新一条”；
- 支持 MySQL 认证与写/读账号隔离；
- 多 shard 水平扩展与统一查询入口；
- 订单等业务实体查询足够快，同时不需要为每个业务字段改平台事件表。

## 决策

1. **本地表**：`lakehouse.events_local` 使用 `ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/lakehouse/events_local', '{replica}', ingested_at)`：
   - `PARTITION BY toYYYYMM(ts)`；
   - `ORDER BY (event_type, ts, event_id)`；
   - `TTL toDateTime(ts) + INTERVAL 90 DAY DELETE`；
   - `index_granularity = 8192`。
2. **分布式入口**：`lakehouse.events` 为 `Distributed(lakehouse, lakehouse, events_local, rand())`，Dataflow 写入该表并设置 `insert_distributed_sync=1`；所有 DDL 使用 `ON CLUSTER lakehouse`。
3. **物化视图挂在本地表**（而非 Distributed 表）：
   - 订单实例 `mv_events_to_orders` / `mv_events_to_order_paid` 从 `events_local` 读取，`TO` 目标为本地 `orders_local`/`order_paid_local`；
   - `orders_local` 以事件时间 `updated_at` 为版本、`order_paid_local` 以 `ingested_at` 为版本；
   - 查询使用 `FINAL` 或跨 shard 聚合。

## 候选方案与权衡

| 决策点 | 选定方案 | 替代方案 | 理由 |
| --- | --- | --- | --- |
| 去重引擎 | `ReplacingMergeTree(ingested_at)` | MergeTree + 查询层去重 / 应用层去重 | 数据库内自动合并去重，`FINAL` 立即可见；避免应用层状态与 MQ 重试竞争 |
| 分布式入口 | `Distributed(..., rand())` | 按业务键哈希分片 | `rand()` 实现简单、均匀；按 `order_id` 对齐能解决跨 shard 状态去重但需改变平台表分片语义与数据分布（列为演进，见 §边界） |
| MV 挂载位置 | 本地表 `events_local` | Distributed 表 `events` | 写 Distributed 后数据路由到某 shard 本地表，在本地触发 MV 写本地派生表，避免跨分片写放大与重复触发 |
| 业务字段抽取 | MV + JSONExtract 到独立实体表 | 全部展开到 events 宽表 / 查询时实时解析 events | events 结构稳定、写入窄；实体表物化高频查询字段，兼顾灵活性与性能 |
| 分区 | `toYYYYMM(ts)` | 按天分区 / 不分区 | 月分区平衡分区数量与裁剪；按天易产生过多 parts，不分区无法 TTL/裁剪 |
| 排序键 | `(event_type, ts, event_id)` | `(event_id)` / `(ts, event_id)` | 看板主要按 `event_type` + 时间范围过滤；`event_id` 补齐唯一性与版本收敛 |
| TTL | 90 天（events_local） | 永久 / 更短 | 热数据窗口可控成本；湖是事实源可重建；90 天覆盖大部分实时分析需求 |

## 结果

### 正面

- at-least-once 下写入无需分布式事务，查询用 `FINAL` 即可得到去重结果。
- 批量写入（4s 窗口 + 2s/5000 行攒批）显著降低 insert 次数与 parts 压力。
- 跨 shard 扩展可通过增加 shard 实现，DDL 与查询接口不变。

### 代价与风险 / 缓解

- `FINAL` 是查询时合并，范围大时成本高 → BI 查询必须带时间条件，必要时预聚合/Projection。
- 多 shard 状态分裂：`events` 用 `rand()`，同一订单事件可能落到不同 shard，`orders_local` 去重只在 shard 内 → `orders FINAL` 在多 shard 下可能一个订单多行。缓解：统计用 `uniqExact(order_id)`/全局聚合；长期方案：将 events 分片键改为业务键表达式并重分布（见 03 文档 §6.3）。
- 派生表 `orders_local`/`order_paid_local` 当前无 TTL：长期增长，需按业务保留加 TTL 或分区清理。
- 业务 payload 字段合法性依赖上游/质量检查（`JSONExtract*` 对缺失字段返回空/0）。

## 重评触发条件

- 生产多 shard 且订单状态统计口径需要严格逐单最新 → 必须实施分片键与业务键对齐方案；
- 实时保留期超过 90 天或历史查询需求增长 → 评估冷热分层/TTL 调整或扩展湖查询层；
- 写入量增长导致 parts/合并压力显著 → 调整批次/窗口/Skip Index/物化预聚合或扩容 shard。

## 相关文件

- [sql/clickhouse/001_init.sql](../../../sql/clickhouse/001_init.sql)
- [examples/orders-realtime/sql/001_orders_schema.sql](../../../examples/orders-realtime/sql/001_orders_schema.sql)
- [examples/orders-realtime/sql/002_dashboard_queries.sql](../../../examples/orders-realtime/sql/002_dashboard_queries.sql)
- [pipelines/streaming/ingest.py](../../../pipelines/streaming/ingest.py)
