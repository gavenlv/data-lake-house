# 03 数据架构设计（Data Architecture）

本文档描述数据从事件产生到可查询、可对账、可回放的全过程：分层模型、事件契约与 Schema 演进、一致性/幂等/乱序处理、存储建模与生命周期、数据质量与治理。

## 1. 数据分层模型

```mermaid
flowchart TB
    subgraph Source["源数据"]
        EV["业务事件 JSON<br/>信封: event_id/event_type/ts/source/payload"]
    end

    subgraph Bronze["Bronze 原始层（GCS + Parquet/Zstd）"]
        B1["bronze/events/*.parquet<br/>60s 窗口 · 原始事件 · 可按文件重放"]
        B2["deadletter/events/*.jsonl<br/>解析失败消息 + 错误原因"]
    end

    subgraph Silver["Silver 清洗层（Iceberg）"]
        S1["lakehouse.silver.events<br/>PARTITIONED BY days(ts)<br/>按 event_id 去重 · MERGE 幂等"]
    end

    subgraph Gold["Gold 应用层（Iceberg）"]
        G1["lakehouse.gold.daily_order_metrics<br/>按 metric_date 分区<br/>按 country,channel 聚合 · MERGE 幂等"]
    end

    subgraph Serving["服务层（ClickHouse）"]
        C1["lakehouse.events<br/>明细 + TTL 90d"]
        C2["lakehouse.orders<br/>订单最新状态（扩展实例）"]
        C3["lakehouse.order_paid<br/>支付事实（扩展实例）"]
    end

    subgraph Lifecycle["外围"]
        L1["GCS 生命周期：30d Nearline → 90d Coldline<br/>版本保留最近 3 个非当前版本"]
        L2["Iceberg 维护：每周合并小文件 128MB<br/>过期 7 天前快照（至少留 5 个）"]
        L3["ClickHouse TTL：events_local 90 天<br/>（orders/order_paid 属扩展保留项）"]
        L4["gold 永久保留（体量小、可回刷）"]
    end

    EV --> B1
    EV --> B2
    EV --> C1
    B1 --> S1
    S1 --> G1
    C1 --> C2
    C1 --> C3
    B1 --- L1
    S1 --- L2
    C1 --- L3
    G1 --- L4
```

### 1.1 各层职责与属性

| 层 | 物理形态 | 写入方 | 语义 | 保留策略 | 事实源地位 |
| --- | --- | --- | --- | --- | --- |
| Deadletter | `gs://<bucket>/deadletter/events/*.jsonl` | Dataflow 侧输出 | 无法解析/校验失败的消息 + 错误原因（截断前 2000 字符） | 人工治理/按需清理（当前无自动 TTL） | 坏消息现场 |
| Bronze | `gs://<bucket>/bronze/events/*.parquet` Zstd | Dataflow（60s 固定窗口） | 原始事件（已做字段归一化与长度边界校验），未去重 | 永久保留（30d Nearline、90d Coldline）；版本化 | **长期原始事实源** |
| Silver | Iceberg `lakehouse.silver.events`（Parquet/Zstd，`days(ts)` 分区） | Dataproc Serverless `bronze_to_iceberg.py` | 去重后、可 MERGE 的标准事件表；字段强类型（ts 为 TIMESTAMP） | 快照 7 天/至少 5 个；表数据长期保留 | **权威清洗事实源** |
| Gold | Iceberg `lakehouse.gold.daily_order_metrics`（`metric_date` 分区） | Dataproc Serverless `orders_gold.py`（通用 Workflows 提交） | 面向业务口径的聚合指标，幂等 MERGE | 长期保留（体积小） | 权威指标结果 |
| Serving | ClickHouse `lakehouse.events` + 实例表/MV | Dataflow 直接写入 | 热数据保留 90 天（events），支持秒级查询与状态派生 | TTL 90 天；可随时从 bronze 回灌 | 派生、可重建 |

### 1.2 命名与路径约定

| 类型 | 约定 | 示例 |
| --- | --- | --- |
| GCP 资源前缀 | `lakehouse-<environment>` | `lakehouse-prod-events-raw` |
| 数据桶 | `<project>-lakehouse-<environment>` | `myproj-lakehouse-prod` |
| GCS 前缀 | `bronze/events/`、`deadletter/events/`、`lakehouse/`（warehouse）、`pipelines/`、`temp/` | — |
| Iceberg 命名空间 | `silver` / `gold` | `lakehouse.silver.events` |
| ClickHouse 库表 | 库 `lakehouse`；本地表 `<name>_local`；分布式入口 `<name>`；物化视图 `mv_` 前缀 | `lakehouse.events`、`lakehouse.events_local` |
| 事件 ID（订单示例） | `{order_id}:{event_type}:{version}` | `ord-20261220010101-00000001:order_paid:2` |
| 订单 ID（订单示例） | `ord-{run_id}-{seq:08d}` | `ord-20261220010101-00000001` |

## 2. 事件契约与 Schema 演进

### 2.1 信封契约（平台层，强约束）

| 字段 | 类型 | 必填 | 规范化规则 | 失败处理 |
| --- | --- | --- | --- | --- |
| `event_id` | string / integer | 是 | 转 string、trim、非空、≤256 字符 | 进 deadletter |
| `event_type` | string | 是 | trim、非空、≤128 字符 | 进 deadletter |
| `ts` | number / ISO-8601 string | 是 | 秒/毫秒自动识别（阈值 1e11），字符串解析为 UTC（无时区按 UTC）；输出 `DateTime(ms, UTC)` | 进 deadletter |
| `source` | string | 否 | 缺省/空为 `unknown`，≤64 字符 | 超长进 deadletter |
| `payload` | object / string / 省略 | 否 | 对象用 `json.dumps(sort_keys=True, separators=(",",":"))` 确定性序列化；字符串原样保留；UTF-8 字节数 ≤1,000,000 | 超限进 deadletter |

- 解析实现集中在 [pipelines/streaming/transforms.py](../../pipelines/streaming/transforms.py)，仅依赖 Python 标准库，便于审计与单测（`tests/test_transforms.py`）。
- 未知顶层字段被忽略（向前兼容）；所有写入 bronze/silver/ClickHouse 的记录都使用同一套规范化后的 5 个字段，保证三层一致。

### 2.2 业务负载契约（订单实例，payload 内约定）

| 字段 | 类型 | 语义 |
| --- | --- | --- |
| `order_id` | string | 订单主键，同时作为 Pub/Sub ordering key |
| `user_id` | string | 假名化买家标识（非直接 PII；生产需按合规要求映射/脱敏/限制访问） |
| `status` | string | `created / paid / delivered / cancelled / refunded` |
| `amount_cents` | int | 金额（分，USD），整数避免浮点误差；范围 500～2,000,000 |
| `currency` | string | 当前实例固定 `USD`（多币种为演进项） |
| `country` / `channel` | string | 国家（US/DE/GB/JP/SG）与渠道（web/app/marketplace） |
| `created_at_ms` | int | 订单创建时间（UTC epoch ms），同订单所有事件恒定 |
| `version` | int | 生命周期版本：created=1、paid/cancelled=2、delivered=3、refunded=4 |

事件类型与版本：`order_created(1)` → `order_paid(2)` → `shipment_delivered(3)` → 可选 `order_refunded(4)`；或 `order_created(1)` → `order_cancelled(2)`。`event_id = {order_id}:{event_type}:{version}` 全局唯一。

### 2.3 Schema 演进策略

```mermaid
flowchart LR
    subgraph ProducerEvolve["上游新增业务字段"]
        A1["payload 增加可选字段<br/>例如 coupon_code"] --> A2["平台层无感：payload 仍是 JSON 字符串<br/>bronze/silver 不改表结构"]
    end
    A2 --> B1["ClickHouse MV：新字段通过 JSONExtract* 按需提取<br/>或新建/修改 MV（重放 bronze 回填历史）"]
    A2 --> C1["Gold 作业：显式 StructType 增加字段<br/>旧数据该字段为 null，可安全忽略/默认值"]
    B1 --> D1["历史数据一致性：按 backfill 重放 bronze"]
    C1 --> E1["新字段上线评审：指标口径 + 空值语义"]
```

- **平台层（信封）**：只允许**新增可选字段**或放宽限制；删除/改语义属于破坏性变更，需要新 `event_type`/新字段版本策略，并同步升级 `transforms.py`、单测与文档。
- **业务 payload**：平台层不感知业务字段变化；演进约束在业务契约文档与消费端（结构化解析/物化视图/Gold Schema）。
- **Iceberg**：依赖 Iceberg schema evolution；新增列可安全读取旧文件（null）；列重命名/类型变更需走 Iceberg 支持的类型提升规则并回刷。
- **ClickHouse**：`events` 表结构保持稳定；业务实体字段通过 MV 物化到独立表，新字段变化通常意味着改 MV/表并重放（从 bronze 或 `events_local` 回填）。
- **向后兼容验证**：灰度新字段时保持旧字段不变；通过 `tests/test_transforms.py` 回归契约边界；数据质量检查（空金额、空订单号）作为发布门禁。

## 3. 一致性与幂等设计

### 3.1 端到端 at-least-once 传播与收敛机制

```mermaid
flowchart LR
    P["Producer<br/>重试/重发"] -->|"可能重复"| PS["Pub/Sub<br/>至少一次投递"]
    PS -->|"redelivery"| DF["Dataflow<br/>bundle 重试 · 窗口重触发"]
    DF -->|"重复文件/行"| BR["bronze Parquet<br/>(可能包含重复事件)"]
    DF -->|"重复 insert"| CH["ClickHouse ReplacingMergeTree<br/>同一 event_id 按 ingested_at 版本收敛"]
    BR --> DP["Spark bronze→silver<br/>批内 row_number 去重 + MERGE<br/>MATCHED AND source.ts >= target.ts"]
    SILVER["Iceberg silver.events<br/>每个 event_id 一行（最终）"] --> GOLD["Gold MERGE<br/>按 metric_date,country,channel 覆盖"]
    DP --> SILVER
    CH --> MV["订单 MV：ReplacingMergeTree<br/>orders 按 updated_at 版本取最新"]
```

| 层/组件 | 幂等机制 | 版本/比较字段 | 保证的语义 | 注意事项 |
| --- | --- | --- | --- | --- |
| Producer | 固定 run_id + 订单序号生成可复现 `event_id`；发布失败重试沿用相同事件体 | — | 重发产生相同 `event_id`，不产生逻辑新事件 | `ordering_key=order_id` 仅辅助顺序，不作正确性依赖 |
| Pub/Sub | 订阅至少一次；`enable_message_ordering=true`；DLQ 5 次后隔离 | — | 不丢（保留 7 天），可能重复 | 消息级顺序在 shuffle/重试后不保证；业务以 `ts`/version 为准 |
| Dataflow | 重试幂等依赖下游；bronze 文件允许重复 | — | 不丢，可能重复写 | 失败的 bundle 重新执行；解析失败走侧输出 |
| ClickHouse | `ReplicatedReplacingMergeTree(ingested_at)`；MV 派生 `orders` 用 `updated_at` 作为版本；查询 `FINAL` 或按需聚合 | `ingested_at`（写入时间）/ `updated_at`（事件时间） | 同一主键最终保留版本最大的一行；`FINAL` 时立即可见 | `FINAL` 是查询时合并，有成本；合并后台异步；多 shard 时 `FINAL` 仅在 shard 内去重（见 §6.3） |
| Bronze | 不主动去重（保留原始事实便于审计） | — | 原始事件可追查 | 重复由 silver 去重 |
| Silver MERGE | 批内 `row_number() over(partition by event_id order by ts desc)` 去重；MERGE 按 `event_id` | `source.ts >= target.ts` 才更新 | 每个 `event_id` 一行，且不会用旧版本覆盖新版本 | 并发写同一表需 Iceberg 乐观并发重试；当前单作业串行 |
| Gold MERGE | 按 `(metric_date, country, channel)` 覆盖全部指标列 | `UPDATE SET *` | 同一天重复运行结果一致（幂等），可回刷 | 空输入默认失败，防止误清空/漏数 |
| ClickHouse 订单表（实例） | `orders_local` 以 `updated_at`（事件时间）为版本；`order_paid_local` 以 `ingested_at` 为版本 | `updated_at` / `ingested_at` | 状态按事件时间取最新，与到达顺序无关；支付事实按 event_id 去重 | 跨 shard 状态分裂边界见 §6.3；扩展表 TTL 为待办项 |

### 3.2 乱序、迟到与订正

- **乱序**：
  - ClickHouse `orders` 使用事件时间 `ts` 作为 `ReplacingMergeTree` 版本，因此 `created` 晚到不会覆盖 `delivered`；
  - 离线 silver 以 `ts` 比较更新，晚到的旧数据不会回退新数据；
  - ordering key 提升同订单到达顺序的可预期性（降低短期中间态抖动），但不承担正确性。
- **迟到（超出实时/批窗口）**：
  - 实时无迟到窗口限制，ClickHouse 按到达即写入与版本收敛；
  - 离线 `bronze_to_iceberg.py` 默认 `--lookback-hours=24`，每次重扫最近 24 小时修改的 bronze 文件，MERGE 容忍晚到；超过 24 小时的补数需手动调大 lookback 或按日期范围回刷（从 bronze 重放）。
- **业务订正（例如退款状态更正）**：通过同一 `event_id` 或更高版本 `ts` 的新事件表达，由版本规则收敛；Gold 回刷 `GOLD_DATE=YYYY-MM-DD make gold-run`。
- **跨 UTC 日边界**：增量按文件修改时间选择、按事件 `ts` 分区与聚合；迟到事件归属其事件时间所在 UTC 日（需重跑相应日期 Gold）。

### 3.3 批流口径一致性

实时（ClickHouse）与离线（Iceberg Gold）是同一份事件契约的两种派生，但**口径与时效天然不同**，需显式定义并在对账时考虑：

| 差异维度 | ClickHouse 实时层 | Iceberg Gold 离线层 | 处理方式 |
| --- | --- | --- | --- |
| 数据范围 | 近 90 天热数据（events TTL） | 全量历史（bronze 长期保留） | 对账限定同一日期窗口（≤90 天） |
| 过滤语义 | 订单事件物化到 orders/order_paid；查询用 `FINAL` | silver 按 `event_id` 去重后按日聚合 | 明确指标口径（事件计数 vs 订单计数、支付事件唯一键） |
| 时间归属 | 实时事件 `ts`；看板按滚动窗口（5m/1h） | 按 UTC 日 `[date, date+1)` | 对比日级指标时，ClickHouse 需按事件时间截断到 UTC 日 |
| 重复事件 | ReplacingMergeTree 最终一致；跨 shard 边界需注意 | 批内 + MERGE 幂等去重 | 多 shard 场景查询使用 `uniqExact`/全局 `argMax`；单 shard 无影响 |
| 迟到事件 | 到达即更新 | 下次 lookback 或回刷后更新 | 日级对账放在批处理完成后；差异异常进入排查 |
| 状态变化事件 | `orders` 状态表体现最新态；`order_paid` 支付事实只增不改 | `orders_paid` 等计数基于 silver | 状态分布与累计事件数不要混为同一指标 |

**Backfill / 重放路径**：
1. 上游补发/订正事件 → 实时层自动收敛；bronze 新文件落盘。
2. 离线 `make batch-run`（可调大 lookback 或按补数时间窗）→ silver MERGE。
3. `make gold-run GOLD_DATE=YYYY-MM-DD`（可并行多个日期）→ gold 幂等覆盖。
4. ClickHouse 若需重建：从 bronze Parquet 回放（Dataflow 不参与也可用独立回灌任务/ClickHouse 导入），或依赖生产副本恢复；90 天外历史仅以湖为准。

## 4. 存储建模与物理布局

### 4.1 ClickHouse 事件模型（`sql/clickhouse/001_init.sql`）

```mermaid
erDiagram
    EVENTS_LOCAL {
        String event_id "排序键之一"
        LowCardinality event_type "排序键之一"
        DateTime64 ts "排序键之一 + 分区源"
        LowCardinality source
        String payload "JSON 字符串"
        DateTime64 ingested_at "版本列 默认 now"
    }
    EVENTS_DIST {
        same_as "Distributed(lakehouse, lakehouse, events_local, rand())"
    }
    ORDERS_LOCAL {
        String order_id "排序键"
        LowCardinality status
        UInt64 amount_cents
        UInt32 version
        DateTime64 created_at "分区源 toYYYYMM"
        DateTime64 updated_at "版本列 = 事件 ts"
    }
    ORDER_PAID_LOCAL {
        String event_id "排序键"
        String order_id
        UInt64 amount_cents
        DateTime64 paid_at "分区源 toYYYYMM"
        DateTime64 ingested_at "版本列"
    }

    EVENTS_DIST ||--|| EVENTS_LOCAL : "按 shard 路由写入"
    EVENTS_LOCAL ||--o{ ORDERS_LOCAL : "MV mv_events_to_orders 同 shard 写入"
    EVENTS_LOCAL ||--o{ ORDER_PAID_LOCAL : "MV mv_events_to_order_paid 同 shard 写入"
```

**设计解析**：

| 决策 | 选择 | 理由 | 代价 |
| --- | --- | --- | --- |
| 引擎 | `ReplicatedReplacingMergeTree( ingested_at )` | 重复写入（at-least-once）按 `ORDER BY` 键最终去重并保留版本最新；副本由 Keeper 协调 | 去重是后台合并，查询需 `FINAL` 或 `argMax`；版本列差异需使用事件时间时在派生表指定 |
| 排序键 | `(event_type, ts, event_id)` | 看板查询通常带 `event_type` + 时间范围，前缀匹配稀疏索引；`event_id` 保证唯一性 | 不按实体查询会扫描更多 granule（访问模式决定排序键） |
| 分区键 | `PARTITION BY toYYYYMM(ts)` | 月度分区便于分区裁剪与整月 TTL/归档；避免按天产生过多 part | 单月数据量大时单分区 part 数需监控（`system.parts`） |
| TTL | `toDateTime(ts) + INTERVAL 90 DAY DELETE` | 控制热数据存储成本，与“湖是事实源，实时层可重建”一致 | 超过 90 天历史查询走湖/离线引擎 |
| 分布式入口 | `Distributed(lakehouse, lakehouse, events_local, rand())` | 写入与查询统一入口；无状态扇出聚合；开发单 shard 与生产多 shard 同一 DDL | `rand()` 不按业务键对齐（跨 shard 状态边界，见 §6.3）；扩容需考虑重分布 |
| 列编码 | `LowCardinality(String)` 用于枚举型（event_type/source/status/country/channel） | 字典编码降低存储与扫描成本 | 高基数列不适用 |
| 物化视图挂载 | 挂在**本地表** `events_local` 而非 Distributed 表 | 数据写入 Distributed 路由到某个 shard 的本地表后，在该 shard 内触发 MV 并写本地派生表，避免跨分片写放大与重复触发 | 派生表数据分布与源事件同 shard；跨 shard 全局最新态需聚合处理 |

### 4.2 订单实例模型（`examples/orders-realtime/sql/001_orders_schema.sql`）

- `orders_local`：`ReplicatedReplacingMergeTree(updated_at)`，`ORDER BY order_id`，`PARTITION BY toYYYYMM(created_at)`，主键同订单但状态演进由 `updated_at = ts` 版本决定最新状态。按 `created_at` 分区保证同订单整个生命周期在同一分区（`created_at_ms` 恒定），避免跨月更新跨分区重复。
- `order_paid_local`：`ReplicatedReplacingMergeTree(ingested_at)`，`ORDER BY event_id`，`PARTITION BY toYYYYMM(paid_at)`，作为只增支付事实，天然支持 GMV 聚合与按 `event_id` 幂等。
- 两个 MV：`mv_events_to_orders`（所有订单事件 → orders_local，`JSONExtractString/UInt/Int + fromUnixTimestamp64Milli(..., 'UTC')`）与 `mv_events_to_order_paid`（仅 `order_paid` → order_paid_local）。
- 查询规范（`002_dashboard_queries.sql`）：状态表使用 `FINAL` 或跨 shard 聚合；支付事实用 `FINAL` 聚合；时间窗口查询带 `ts/paid_at` 过滤实现分区裁剪。

**反模式规避**：
- 不在 Distributed 表上建 MV（会扇出触发并重复写入）。
- 不把状态表行数直接当作“发生过某状态的订单数”做漏斗而不指定口径（状态表每订单一行最新态；漏斗需要跨阶段事件事实，或使用 `order_paid`/事件表）。
- 不对状态表做无界长范围 `FINAL` 扫描；BI 查询必须带时间条件与合适过滤，预聚合可加物化视图/Projection。

### 4.3 Iceberg 表布局

| 表 | 列 | 分区 | 写入与更新 | 维护 |
| --- | --- | --- | --- | --- |
| `silver.events` | `event_id STRING NOT NULL, event_type STRING NOT NULL, ts TIMESTAMP NOT NULL, source STRING NOT NULL, payload STRING NOT NULL` | `days(ts)`（隐藏分区，按事件时间） | Spark MERGE（按 event_id） | 每周 `rewrite_data_files`（binpack，128MB，min-input-files=5，partial-progress，max 4 并发组）+ `expire_snapshots`（older_than 7 天，retain_last 5） |
| `gold.daily_order_metrics` | `metric_date DATE NOT NULL, country STRING NOT NULL, channel STRING NOT NULL, orders_created/paid/cancelled/refunded/delivered BIGINT, paid_amount_cents BIGINT, refund_amount_cents BIGINT, unique_buyers BIGINT, updated_at TIMESTAMP NOT NULL` | `metric_date` | Spark MERGE（按 metric_date,country,channel） | 规模小，可与 silver 同一维护作业扩展覆盖 |

**为什么 silver 按 `days(ts)` 分区**：按事件时间分区让增量入湖与按日聚合（Gold）天然裁剪，且 `days(ts)` 隐藏分区避免用户写入错误值；流式写 bronze 是 60s 窗口文件，批量合并进 silver 后由维护任务压到 ~128MB，兼顾写入吞吐与查询文件数。**为什么 format-version=2 + Parquet/Zstd**：支持行级 MERGE/删除与更高效的元数据，Zstd 压缩率优于 Snappy 且 Spark/ClickHouse 生态支持好。

## 5. 生命周期、保留与成本（数据侧）

| 数据 | 保留/降冷策略 | 理由 | 可恢复性 |
| --- | --- | --- | --- |
| GCS 对象版本 | 每个对象保留当前版本 + 最近 3 个非当前版本 | 防误删/覆盖，控制版本存储成本 | 版本回滚/恢复误删 |
| Bronze | 30 天后 Nearline，90 天后 Coldline；不自动删除 | 长期审计与重放的事实源；冷数据读少，降冷显著降本 | 冷取回后可重跑批处理/回灌 |
| Deadletter | 当前保留，由运维评估是否加生命周期 | 便于排障回放，量通常很小 | 修上游/修复后回放 |
| Temp | 7 天自动删除 | Spark/Dataflow 临时文件 | 可重算 |
| Iceberg 快照 | 7 天前且保留最近 5 个 | 支持时间旅行/回滚，同时控制元数据与小文件成本 | 快照回滚（7 天内） |
| ClickHouse events | 90 天 TTL（按 `ts` 月分区删除） | 控制热存储与内存/合并压力；历史走湖 | 从 bronze 重放 |
| ClickHouse orders/order_paid | 当前无 TTL（文档记录的扩展项，建议 180 天或与业务保留对齐） | 状态/支付事实查询价值高；需评估合规与成本 | 从 bronze/events 重放重建 MV |
| Gold | 长期保留 | 财务对账需要历史；体量小 | 可从 silver 重算任意日期 |

**数据保留与合规**：当前示例 `user_id` 为假名化标识、未含姓名/地址/支付卡号等直接 PII；生产若引入 PII，需在接入前完成分类分级、脱敏/加密、访问审批与保留期限设计（例如在 bronze 之前字段级脱敏，或隔离高敏字段到受控表），并遵循 [05-security-architecture.md](05-security-architecture.md) 与 `docs/security.md`。

## 6. 数据质量与建模边界

### 6.1 质量门禁分层

| 层次 | 检查 | 实现位置 | 失败行为 |
| --- | --- | --- | --- |
| 接入 | JSON 合法、必填字段、类型、长度、payload 大小 | `transforms.py` + `tests/test_transforms.py` | 侧输出 deadletter，主链路继续 |
| 流式端到端 | 表存在、终态订单数等待、orders/order_paid 非空、GMV > 0、新鲜度 ≤120s、零金额不变量 | `examples/orders-realtime/verify_e2e.sh` | 非零退出，CI/手动运行可见 |
| 批处理 | 空输入默认失败（`--allow-empty` 才放行）；`--table` 与 `--catalog` 一致性校验；读回行数与金额 | `pipelines/batch/`、`orders_gold.py` | 作业失败，Workflow 返回错误 |
| 运维 | `system.replicas` 只读/queue/delay；`system.parts` 与慢查询；DLQ/积压告警 | `docs/operations.md`、`infra/monitoring.tf` | 告警通知 |
| CI | 单测、CVE 扫描、helm/terraform 校验、镜像检查 | `.github/workflows/ci.yml` | 阻断合并 |

### 6.2 数据契约治理流程

1. **契约文档化**：公共信封字段与业务 payload 字段在本文档与 [docs/training/03-streaming-pubsub-dataflow](../training/03-streaming-pubsub-dataflow/zh.md) 中维护；变更需在 PR 中说明兼容性与回填方案。
2. **版本控制**：破坏性业务变化优先通过新字段/新 `event_type` 表达，而非重新解释旧字段。
3. **变更验证**：接入层单测覆盖边界；生产变更先在 dev 环境用 `make e2e-run` / 影子流量验证；必要时从 bronze 重放。
4. **指标口径**：Gold 指标定义、时间范围、去重规则写入作业 docstring 与培训文档；口径变更需同时回刷历史分区并在变更记录中注明。

### 6.3 已知建模边界与演进方向（专家须知）

1. **多 shard 状态表跨 shard 边界**：`events` 分片键为 `rand()`，同一订单的不同事件可能落到不同 shard；`orders_local` 的 `ReplacingMergeTree` 只在 shard 内去重，因此多 shard 时 `orders FINAL` 可能同一 `order_id` 出现多行（不同状态）。当前应对：统计类查询用 `uniqExact(order_id)`、跨 shard 用 `argMax`/聚合后再判最新；长期方案：将 `events` 分片键改为基于业务键的表达式（如 `order_id` 哈希，非订单事件退回 `event_id` 哈希），并同步调整 Dataflow 分桶键——这会改变 DDL 并需重分布重建（见 06 培训文档专家章节）。
2. **派生表 TTL**：`orders_local`/`order_paid_local` 当前无 TTL，长期会随订单量线性增长；建议按业务保留期限加 TTL 或按月 `DROP PARTITION`，并与合规保留策略一致。
3. **MV JSON 解析的默认值**：`JSONExtract*` 对缺失/非法字段返回空串/0；平台层只保证信封合法，业务字段完整性需由业务校验或质量检查保证（例如 `verify_e2e.sh` 的零金额检查）；生产可在进入 MV 前增加专用事件类型过滤与业务校验。
4. **冷数据回放工具化**：当前回放依赖手动/重建流程，未来可提供“按时间范围从 bronze 回灌 ClickHouse”的标准作业，以缩短 RTO。
5. **多币种与维度变化**：当前订单实例固定 USD、国家/渠道直接编码在事件中；多币种需引入汇率维度表与折算口径，Gold 指标需在聚合前按事件时间关联汇率（或由上游写入折算金额）。
