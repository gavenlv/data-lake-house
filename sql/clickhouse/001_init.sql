-- Lakehouse 实时服务层（ClickHouse）初始化 DDL
-- 通过 `make ddl` 在集群内执行：ON CLUSTER 会把 DDL 下发到所有 shard/replica。

CREATE DATABASE IF NOT EXISTS lakehouse ON CLUSTER lakehouse;

-- 本地表：每个 shard 一份，ReplicatedReplacingMergeTree 按 ORDER BY 键去重，
-- 配合流式管道的 at-least-once 投递实现幂等（查询时用 FINAL 或 argMax 保证最新）。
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

-- 分布式表：写入入口与查询入口，按 rand() 均匀分散到各 shard
CREATE TABLE IF NOT EXISTS lakehouse.events ON CLUSTER lakehouse
AS lakehouse.events_local
ENGINE = Distributed(lakehouse, lakehouse, events_local, rand());
