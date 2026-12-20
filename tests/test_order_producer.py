from pathlib import Path
import random
import sys
import unittest

PRODUCER_DIR = (
    Path(__file__).resolve().parents[1] / "examples" / "orders-realtime" / "producer"
)
sys.path.insert(0, str(PRODUCER_DIR))

from order_event_producer import ORDER_EVENT_TYPES, plan_order, weighted_choice  # noqa: E402


class OrderPlanTest(unittest.TestCase):
    def make_plan(self, seed=7, refund_rate=0.0, cancel_rate=0.0, seq=1):
        return plan_order(
            random.Random(seed),
            seq=seq,
            run_id="20260101000000",
            refund_rate=refund_rate,
            cancel_rate=cancel_rate,
        )

    def test_happy_path_lifecycle(self):
        plan = self.make_plan()
        types = [e["event_type"] for e in plan.events]
        self.assertEqual(types, ["order_created", "order_paid", "shipment_delivered"])
        self.assertEqual(plan.order_id, "ord-20260101000000-00000001")

    def test_cancelled_order_stops_after_cancel(self):
        plan = self.make_plan(cancel_rate=1.0)
        types = [e["event_type"] for e in plan.events]
        self.assertEqual(types, ["order_created", "order_cancelled"])

    def test_refunded_order_has_four_events(self):
        plan = self.make_plan(refund_rate=1.0, cancel_rate=0.0)
        types = [e["event_type"] for e in plan.events]
        self.assertEqual(
            types,
            ["order_created", "order_paid", "shipment_delivered", "order_refunded"],
        )

    def test_contract_invariants(self):
        plan = self.make_plan(seed=42, refund_rate=1.0, cancel_rate=0.0)
        created_at = plan.events[0]["payload"]["created_at_ms"]
        versions = []
        timestamps = []
        for event in plan.events:
            self.assertIn(event["event_type"], ORDER_EVENT_TYPES)
            self.assertEqual(event["source"], "orders-producer")
            payload = event["payload"]
            self.assertEqual(payload["order_id"], plan.order_id)
            self.assertEqual(payload["created_at_ms"], created_at)
            self.assertEqual(payload["currency"], "USD")
            self.assertGreaterEqual(payload["amount_cents"], 500)
            self.assertLessEqual(payload["amount_cents"], 2_000_000)
            self.assertEqual(payload["status"], event["event_type"].replace("order_", "") if event["event_type"] != "shipment_delivered" else "delivered")
            self.assertEqual(
                event["event_id"],
                f"{plan.order_id}:{event['event_type']}:{payload['version']}",
            )
            versions.append(payload["version"])
            timestamps.append(event["ts"])
        self.assertEqual(versions, sorted(versions))
        self.assertEqual(len(set(versions)), len(versions))
        self.assertEqual(timestamps, sorted(timestamps))
        self.assertEqual(len({e["event_id"] for e in plan.events}), len(plan.events))

    def test_is_deterministic_for_same_seed(self):
        first = self.make_plan(seed=123)
        second = self.make_plan(seed=123)
        self.assertEqual(
            [(e["event_type"], e["payload"]["amount_cents"]) for e in first.events],
            [(e["event_type"], e["payload"]["amount_cents"]) for e in second.events],
        )

    def test_weighted_choice_respects_distribution_ranges(self):
        rng = random.Random(0)
        values = {weighted_choice(rng, [("A", 0.9), ("B", 0.1)]) for _ in range(200)}
        self.assertTrue(values.issubset({"A", "B"}))
        self.assertIn("A", values)


if __name__ == "__main__":
    unittest.main()
