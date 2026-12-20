-- 生产实例：跨境电商订单实时分析（ClickHouse 实时服务层）
-- 数据来源：lakehouse.events（由 Dataflow 从 Pub/Sub 写入的通用事件表）
-- 通过 Materialized View 在同一 shard 内把订单生命周期事件物化为：
--   1) lakehouse.orders      订单最新状态（ReplacingMergeTree, version = updated_at）
--   2) lakehouse.order_paid  支付事实表（ReplacingMergeTree, 按 event_id 去重）
-- 所有表使用 ON CLUSTER，自动下发到每个 shard/replica；Distributed 表作为查询/写入入口。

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

-- 订单事件 -> 订单最新状态（同一 shard 内完成，避免跨分片写入）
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
    'order_created',
    'order_paid',
    'shipment_delivered',
    'order_cancelled',
    'order_refunded'
);

-- 支付事件 -> 支付事实表（event_id 去重，支持 at-least-once 重放）
CREATE MATERIALIZED VIEW IF NOT EXISTS lakehouse.mv_events_to_order_paid ON CLUSTER lakehouse
TO lakehouse.order_paid_local
AS
SELECT
    event_id,
    JSONExtractString(payload, 'order_id') AS order_id,
    JSONExtractString(payload, 'user_id') AS user_id,
    JSONExtractUInt(payload, 'amount_cents') AS amount_cents,
    JSONExtractString(payload, 'currency') AS currency,
    JSONExtractString(payload, 'country') AS country,
    JSONExtractString(payload, 'channel') AS channel,
    ts AS paid_at
FROM lakehouse.events_local
WHERE event_type = 'order_paid';
