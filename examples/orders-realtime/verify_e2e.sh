#!/usr/bin/env bash
# 端到端生产实例校验：验证 Pub/Sub -> Dataflow -> ClickHouse（events/orders/order_paid）
# 以及数据质量不变量。仅使用只读账号 reader 查询。
#
# 用法：
#   E2E_ORDERS=1000 bash examples/orders-realtime/verify_e2e.sh --wait
#   bash examples/orders-realtime/verify_e2e.sh            # 不等待，直接校验当前状态
set -euo pipefail

PROJECT_ID="${PROJECT_ID:?PROJECT_ID is required}"
ENVIRONMENT="${ENVIRONMENT:-dev}"
NAMESPACE="${NAMESPACE:-lakehouse}"
RELEASE="${RELEASE:-clickhouse}"
READER_SECRET="${CLICKHOUSE_READER_SECRET:-lakehouse-${ENVIRONMENT}-clickhouse-reader-password}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-180}"
SLEEP_SECONDS="${SLEEP_SECONDS:-5}"
E2E_ORDERS="${E2E_ORDERS:-0}"
WAIT=false

if [ "${1:-}" = "--wait" ]; then
  WAIT=true
fi

fail() {
  echo "E2E VERIFY FAILED: $*" >&2
  exit 1
}

READER_PW="$(gcloud secrets versions access latest --secret "${READER_SECRET}" --project "${PROJECT_ID}")"

ch() {
  kubectl -n "${NAMESPACE}" exec -i "${RELEASE}-server-0" -- \
    clickhouse-client --user reader --password "${READER_PW}" --format TSV --query "$1"
}

echo "==> [1/5] 检查 ClickHouse 表是否存在"
table_count="$(ch "SELECT count() FROM system.tables WHERE database = 'lakehouse' AND name IN ('events','orders','order_paid')")"
[ "${table_count}" = "3" ] || fail "需要先执行 make ddl 与 make e2e-schema（当前匹配表数量=${table_count}）"

if [ "${WAIT}" = "true" ] && [ "${E2E_ORDERS}" -gt 0 ]; then
  echo "==> [2/5] 等待订单生命周期完成（目标订单数=${E2E_ORDERS}，超时=${WAIT_TIMEOUT}s）"
  deadline=$(( $(date +%s) + WAIT_TIMEOUT ))
  while true; do
    terminal="$(ch "SELECT countIf(status IN ('delivered','refunded','cancelled')) FROM lakehouse.orders FINAL")"
    total_orders="$(ch "SELECT uniqExact(order_id) FROM lakehouse.orders FINAL")"
    echo "    orders=${total_orders} terminal_orders=${terminal} / ${E2E_ORDERS}"
    if [ "${terminal}" -ge "${E2E_ORDERS}" ]; then
      break
    fi
    if [ "$(date +%s)" -ge "${deadline}" ]; then
      fail "等待超时：仅 ${terminal}/${E2E_ORDERS} 个订单到达终态（检查 Dataflow 作业与 ClickHouse 写入）"
    fi
    sleep "${SLEEP_SECONDS}"
  done
else
  echo "==> [2/5] 跳过等待"
fi

echo "==> [3/5] 校验订单状态与数据量"
total_orders="$(ch "SELECT uniqExact(order_id) FROM lakehouse.orders FINAL")"
paid_orders="$(ch "SELECT uniqExact(event_id) FROM lakehouse.order_paid FINAL")"
gmv_cents="$(ch "SELECT sum(amount_cents) FROM lakehouse.order_paid FINAL")"
[ "${total_orders}" -gt 0 ] || fail "orders 表为空"
[ "${paid_orders}" -gt 0 ] || fail "order_paid 表为空"
[ "${gmv_cents}" -gt 0 ] || fail "支付金额合计为 0"
echo "    orders=${total_orders} paid_events=${paid_orders} gmv_usd=$(( gmv_cents / 100 ))"

echo "==> [4/5] 校验新鲜度与数据质量不变量"
if [ "${SKIP_FRESHNESS:-0}" = "1" ]; then
  echo "    已跳过新鲜度检查（SKIP_FRESHNESS=1）"
else
  freshness="$(ch "SELECT dateDiff('second', max(ts), now64(3)) FROM lakehouse.events")"
  echo "    freshness_lag_seconds=${freshness}"
  if [ "${freshness}" -gt 120 ]; then
    fail "数据新鲜度超过 120s（当前 ${freshness}s；长时间空闲后复验可设 SKIP_FRESHNESS=1）"
  fi
fi

zero_amount="$(ch "SELECT countIf(amount_cents = 0) FROM lakehouse.orders FINAL WHERE status IN ('paid','delivered','refunded')")"
[ "${zero_amount}" = "0" ] || fail "存在已支付但金额为 0 的订单：${zero_amount}"

echo "==> [5/5] 汇总"
echo "    状态分布："
ch "SELECT status, count() AS orders, round(sum(amount_cents)/100.0, 2) AS amount_usd FROM lakehouse.orders FINAL GROUP BY status ORDER BY orders DESC" \
  | sed 's/^/      /'
echo "    实时 GMV（最近 5 分钟，按国家）："
ch "SELECT country, sum(amount_cents)/100.0 AS gmv_usd FROM lakehouse.order_paid FINAL WHERE paid_at >= now64(3) - INTERVAL 5 MINUTE GROUP BY country ORDER BY gmv_usd DESC" \
  | sed 's/^/      /'

echo "E2E VERIFY PASSED"
