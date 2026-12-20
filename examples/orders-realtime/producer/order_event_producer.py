"""跨境电商订单事件生产器（生产级 Pub/Sub 发布参考实现）。

真实业务中该角色由订单/支付/物流服务承担；本脚本以与生产一致的方式发布事件：
  - 批量发送（BatchSettings）+ 流控背压（PublishFlowControl BLOCK）
  - 按 order_id 设置 ordering key（enable_message_ordering）
  - 回调统计成功/失败，优雅处理 SIGTERM/SIGINT
  - 结构化日志与可复现的订单生命周期数据（created → paid → delivered → refunded / cancelled）
用于端到端联调、压测与数据质量验证；不会写任何假数据到非事件通道。

消息体与平台事件契约一致：
  {"event_id": "...", "event_type": "...", "ts": <epoch_ms>, "source": "orders-producer", "payload": {...}}

用法：
  python order_event_producer.py --project PROJECT --topic TOPIC --orders 1000 --rate 500
  python order_event_producer.py --project PROJECT --topic TOPIC --orders 0 --rate 200   # 持续压测
"""
from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import json
import logging
import random
import signal
import threading
import time

LOGGER = logging.getLogger("orders-producer")

COUNTRIES = [("US", 0.40), ("DE", 0.20), ("GB", 0.15), ("JP", 0.15), ("SG", 0.10)]
CHANNELS = [("web", 0.55), ("app", 0.35), ("marketplace", 0.10)]
ORDER_EVENT_TYPES = (
    "order_created",
    "order_paid",
    "shipment_delivered",
    "order_cancelled",
    "order_refunded",
)


def weighted_choice(rng: random.Random, options: list[tuple[str, float]]) -> str:
    threshold = rng.random()
    cumulative = 0.0
    for value, weight in options:
        cumulative += weight
        if threshold <= cumulative:
            return value
    return options[-1][0]


@dataclass(frozen=True)
class OrderPlan:
    order_id: str
    events: list[dict]


def plan_order(
    rng: random.Random,
    seq: int,
    run_id: str,
    refund_rate: float,
    cancel_rate: float,
) -> OrderPlan:
    """生成一单完整生命周期的有序事件（event time 递增，version 递增）。"""
    created_ms = int(time.time() * 1000)
    order_id = f"ord-{run_id}-{seq:08d}"
    user_id = f"usr-{rng.randrange(1, 200_000):06d}"
    # 对数正态分布模拟真实客单价，限制在 $5 ~ $20000 之间
    amount_cents = int(rng.lognormvariate(9.2, 0.8))
    amount_cents = max(500, min(amount_cents, 2_000_000))
    base = {
        "order_id": order_id,
        "user_id": user_id,
        "amount_cents": amount_cents,
        "currency": "USD",
        "country": weighted_choice(rng, COUNTRIES),
        "channel": weighted_choice(rng, CHANNELS),
        "created_at_ms": created_ms,
    }

    events: list[dict] = []

    def add_event(event_type: str, status: str, offset_ms: int, version: int) -> None:
        payload = dict(base, status=status, version=version)
        events.append(
            {
                "event_id": f"{order_id}:{event_type}:{version}",
                "event_type": event_type,
                "ts": created_ms + offset_ms,
                "source": "orders-producer",
                "payload": payload,
            }
        )

    add_event("order_created", "created", 0, 1)
    if rng.random() < cancel_rate:
        add_event("order_cancelled", "cancelled", rng.randrange(200, 1200), 2)
        return OrderPlan(order_id=order_id, events=events)

    add_event("order_paid", "paid", rng.randrange(100, 800), 2)
    delivered_offset = rng.randrange(600, 2000)
    add_event("shipment_delivered", "delivered", delivered_offset, 3)
    if rng.random() < refund_rate:
        add_event(
            "order_refunded",
            "refunded",
            delivered_offset + rng.randrange(200, 1000),
            4,
        )
    return OrderPlan(order_id=order_id, events=events)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Orders lifecycle event producer (Pub/Sub)")
    parser.add_argument("--project", required=True)
    parser.add_argument("--topic", required=True, help="topic ID（非完整路径）")
    parser.add_argument("--orders", type=int, default=1000, help="订单数；0 表示持续运行直到收到信号")
    parser.add_argument("--rate", type=float, default=500.0, help="每秒订单数（按订单限速）")
    parser.add_argument("--run-id", default="")
    parser.add_argument("--refund-rate", type=float, default=0.05)
    parser.add_argument("--cancel-rate", type=float, default=0.02)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--max-outstanding", type=int, default=1000)
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if args.orders < 0:
        raise SystemExit("--orders must be >= 0")
    if args.rate <= 0:
        raise SystemExit("--rate must be > 0")

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format='{"level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
    )

    run_id = args.run_id or time.strftime("%Y%m%d%H%M%S", time.gmtime())
    rng = random.Random(args.seed)

    # 延迟导入：让生命周期生成逻辑可在无 google-cloud-pubsub 依赖的环境下单测
    from google.cloud import pubsub_v1

    topic_path = pubsub_v1.PublisherClient.topic_path(args.project, args.topic)
    publisher = pubsub_v1.PublisherClient(
        batch_settings=pubsub_v1.types.BatchSettings(
            max_messages=100,
            max_bytes=1_000_000,
            max_latency=0.05,
        ),
        publisher_options=pubsub_v1.types.PublisherOptions(
            enable_message_ordering=True,
            flow_control=pubsub_v1.types.PublishFlowControl(
                message_limit=args.max_outstanding,
                byte_limit=10 * 1024 * 1024,
                limit_exceeded_behavior=pubsub_v1.types.LimitExceededBehavior.BLOCK,
            ),
        ),
    )

    lock = threading.Lock()
    stats = {"success": 0, "failed": 0, "by_type": {t: 0 for t in ORDER_EVENT_TYPES}}

    def on_publish(future, event_type: str) -> None:
        try:
            future.result()
        except Exception as exc:  # noqa: BLE001 - 生产发布需要计数并记录所有失败
            with lock:
                stats["failed"] += 1
            LOGGER.error("publish failed event_type=%s error=%s", event_type, exc)
            return
        with lock:
            stats["success"] += 1
            stats["by_type"][event_type] += 1

    stop_event = threading.Event()

    def request_stop(signum, _frame) -> None:
        LOGGER.info("received signal=%s, shutting down gracefully", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    pending: deque = deque()
    published_orders = 0
    started = time.monotonic()
    interval = 1.0 / args.rate
    next_order_at = time.monotonic()

    LOGGER.info(
        "starting run_id=%s topic=%s orders=%s rate=%s refund_rate=%s cancel_rate=%s seed=%s",
        run_id,
        topic_path,
        args.orders or "continuous",
        args.rate,
        args.refund_rate,
        args.cancel_rate,
        args.seed,
    )

    try:
        while not stop_event.is_set() and (args.orders == 0 or published_orders < args.orders):
            now = time.monotonic()
            if now < next_order_at:
                stop_event.wait(min(next_order_at - now, 0.5))
                continue
            next_order_at = max(next_order_at + interval, now - interval)

            plan = plan_order(rng, published_orders, run_id, args.refund_rate, args.cancel_rate)
            for event in plan.events:
                data = json.dumps(event, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
                future = publisher.publish(
                    topic_path,
                    data,
                    ordering_key=plan.order_id,
                    event_type=event["event_type"],
                )
                future.add_done_callback(lambda f, et=event["event_type"]: on_publish(f, et))
                pending.append(future)
            published_orders += 1

            # 背压：保持未完成 future 数量有上限，同时防止内存无限增长
            while len(pending) > args.max_outstanding:
                oldest = pending.popleft()
                try:
                    oldest.result(timeout=120)
                except Exception:  # noqa: BLE001 - 失败由回调统一计数
                    pass
    finally:
        LOGGER.info("waiting for in-flight publishes, run_id=%s", run_id)
        for future in list(pending):
            try:
                future.result(timeout=120)
            except Exception:  # noqa: BLE001 - 失败由回调统一计数
                pass
        publisher.stop()

    elapsed = max(time.monotonic() - started, 1e-6)
    summary = {
        "run_id": run_id,
        "orders": published_orders,
        "events_ok": stats["success"],
        "events_failed": stats["failed"],
        "events_by_type": stats["by_type"],
        "duration_seconds": round(elapsed, 3),
        "orders_per_second": round(published_orders / elapsed, 1),
    }
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return 1 if stats["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
