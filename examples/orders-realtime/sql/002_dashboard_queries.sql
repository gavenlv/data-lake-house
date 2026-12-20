-- 生产实例：订单实时看板与数据质量常用查询（只读账号 reader 执行）
-- 说明：ReplacingMergeTree 在后台合并完成前可能存在多版本，精确口径必须使用 FINAL。

-- 1) 最近 5 分钟按国家实时 GMV（支付成功口径）
SELECT
    country,
    uniqExact(order_id) AS paid_orders,
    sum(amount_cents) / 100.0 AS gmv_usd
FROM lakehouse.order_paid FINAL
WHERE paid_at >= now64(3) - INTERVAL 5 MINUTE
GROUP BY country
ORDER BY gmv_usd DESC;

-- 2) 最近 1 小时订单漏斗（按订单最新状态去重）
SELECT
    countIf(status = 'created')   AS created_orders,
    countIf(status = 'paid')      AS paid_orders,
    countIf(status = 'delivered') AS delivered_orders,
    countIf(status = 'refunded')  AS refunded_orders,
    countIf(status = 'cancelled') AS cancelled_orders
FROM lakehouse.orders FINAL
WHERE updated_at >= now64(3) - INTERVAL 1 HOUR;

-- 3) 订单状态分布与金额（最近 24 小时创建）
SELECT
    status,
    count() AS orders,
    round(sum(amount_cents) / 100.0, 2) AS amount_usd,
    round(avg(amount_cents) / 100.0, 2) AS avg_order_value_usd
FROM lakehouse.orders FINAL
WHERE created_at >= now64(3) - INTERVAL 24 HOUR
GROUP BY status
ORDER BY orders DESC;

-- 4) 实时摄入吞吐与新鲜度（最近 15 分钟按分钟统计）
SELECT
    toStartOfMinute(ts) AS minute,
    count() AS events,
    uniqExact(event_id) AS distinct_events
FROM lakehouse.events FINAL
WHERE ts >= now64(3) - INTERVAL 15 MINUTE
GROUP BY minute
ORDER BY minute DESC;

-- 5) 渠道营收 Top 5（最近 24 小时支付成功）
SELECT
    country,
    channel,
    uniqExact(order_id) AS paid_orders,
    sum(amount_cents) / 100.0 AS gmv_usd
FROM lakehouse.order_paid FINAL
WHERE paid_at >= now64(3) - INTERVAL 24 HOUR
GROUP BY country, channel
ORDER BY gmv_usd DESC
LIMIT 5;

-- 6) 数据质量不变量：已支付/已发货/已退款订单金额必须大于 0
SELECT countIf(amount_cents = 0) AS zero_amount_paid_orders
FROM lakehouse.orders FINAL
WHERE status IN ('paid', 'delivered', 'refunded');

-- 7) 端到端新鲜度（秒）：最新事件时间与当前时间的差值
SELECT dateDiff('second', max(ts), now64(3)) AS freshness_lag_seconds
FROM lakehouse.events;
