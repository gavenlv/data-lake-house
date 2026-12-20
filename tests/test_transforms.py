from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines" / "streaming"))

from transforms import (  # noqa: E402
    DEFAULT_CLICKHOUSE_SHARDS,
    MAX_EVENT_ID_LENGTH,
    MAX_EVENT_TYPE_LENGTH,
    MAX_PAYLOAD_BYTES,
    MAX_SOURCE_LENGTH,
    ParseError,
    parse_event,
    shard_key,
)


class ParseEventTest(unittest.TestCase):
    def test_parses_minimal_event_with_ms_epoch(self):
        event = parse_event(
            json.dumps({"event_id": "e-1", "event_type": "page_view", "ts": 1734652800123})
        )

        self.assertEqual(event["event_id"], "e-1")
        self.assertEqual(event["event_type"], "page_view")
        self.assertEqual(event["source"], "unknown")
        self.assertEqual(event["payload"], "")
        self.assertEqual(event["ts"], datetime(2024, 12, 20, 0, 0, 0, 123000, tzinfo=timezone.utc))

    def test_accepts_epoch_seconds_on_bytes(self):
        event = parse_event(b'{"event_id": 42, "event_type": "click", "ts": 1734652800}')

        self.assertEqual(event["event_id"], "42")
        self.assertEqual(event["ts"], datetime(2024, 12, 20, 0, 0, 0, tzinfo=timezone.utc))

    def test_normalizes_iso8601_with_z(self):
        event = parse_event(
            '{"event_id": "e-2", "event_type": "click", "ts": "2024-12-20T08:00:00.500Z"}'
        )

        self.assertEqual(event["ts"], datetime(2024, 12, 20, 8, 0, 0, 500000, tzinfo=timezone.utc))

    def test_naive_iso8601_is_treated_as_utc(self):
        event = parse_event(
            '{"event_id": "e-3", "event_type": "click", "ts": "2024-12-20T08:00:00"}'
        )

        self.assertEqual(event["ts"].tzinfo, timezone.utc)
        self.assertEqual(event["ts"].hour, 8)

    def test_payload_object_is_serialized_deterministically(self):
        event = parse_event(
            json.dumps(
                {
                    "event_id": "e-4",
                    "event_type": "order",
                    "ts": "2024-12-20T08:00:00+08:00",
                    "source": " app ",
                    "payload": {"b": 1, "a": "中文"},
                }
            )
        )

        self.assertEqual(event["source"], "app")
        self.assertEqual(event["payload"], '{"a":"中文","b":1}')
        self.assertEqual(event["ts"], datetime(2024, 12, 20, 0, 0, 0, tzinfo=timezone.utc))

    def test_payload_string_is_kept_as_is(self):
        event = parse_event(
            json.dumps(
                {
                    "event_id": "e-5",
                    "event_type": "order",
                    "ts": 1734652800,
                    "payload": "raw-text",
                }
            )
        )

        self.assertEqual(event["payload"], "raw-text")

    def test_rejects_invalid_json(self):
        with self.assertRaises(ParseError):
            parse_event(b"{not-json")

    def test_rejects_non_object(self):
        with self.assertRaises(ParseError):
            parse_event("[1, 2, 3]")

    def test_rejects_missing_required_field(self):
        for field in ("event_id", "event_type", "ts"):
            payload = {"event_id": "e-1", "event_type": "click", "ts": 1734652800}
            payload.pop(field)
            with self.subTest(field=field), self.assertRaises(ParseError):
                parse_event(json.dumps(payload))

    def test_rejects_empty_event_id_and_event_type(self):
        with self.assertRaises(ParseError):
            parse_event('{"event_id": "  ", "event_type": "click", "ts": 1734652800}')
        with self.assertRaises(ParseError):
            parse_event('{"event_id": "e-1", "event_type": "", "ts": 1734652800}')

    def test_rejects_bad_ts_types(self):
        for bad_ts in (True, None, "", "not-a-date", {"a": 1}):
            payload = {"event_id": "e-1", "event_type": "click", "ts": bad_ts}
            with self.subTest(ts=bad_ts), self.assertRaises(ParseError):
                parse_event(json.dumps(payload))

    def test_rejects_oversized_fields(self):
        base = {"event_id": "e-1", "event_type": "click", "ts": 1734652800}
        cases = [
            {**base, "event_id": "x" * (MAX_EVENT_ID_LENGTH + 1)},
            {**base, "event_type": "x" * (MAX_EVENT_TYPE_LENGTH + 1)},
            {**base, "source": "x" * (MAX_SOURCE_LENGTH + 1)},
            {**base, "payload": "x" * (MAX_PAYLOAD_BYTES + 1)},
        ]
        for payload in cases:
            with self.assertRaises(ParseError):
                parse_event(json.dumps(payload))

    def test_accepts_fields_at_limits(self):
        event = parse_event(
            json.dumps(
                {
                    "event_id": "x" * MAX_EVENT_ID_LENGTH,
                    "event_type": "y" * MAX_EVENT_TYPE_LENGTH,
                    "ts": 1734652800,
                    "source": "s" * MAX_SOURCE_LENGTH,
                    "payload": "p" * MAX_PAYLOAD_BYTES,
                }
            )
        )
        self.assertEqual(len(event["event_id"]), MAX_EVENT_ID_LENGTH)


class ShardKeyTest(unittest.TestCase):
    def test_is_stable_and_in_range(self):
        key = shard_key("e-1")
        self.assertEqual(key, shard_key("e-1"))
        self.assertEqual(key, shard_key("e-1", DEFAULT_CLICKHOUSE_SHARDS))
        self.assertGreaterEqual(key, 0)
        self.assertLess(key, DEFAULT_CLICKHOUSE_SHARDS)

    def test_respects_custom_shard_count(self):
        self.assertLess(shard_key("e-1", 8), 8)

    def test_rejects_non_positive_shards(self):
        with self.assertRaises(ValueError):
            shard_key("e-1", 0)


if __name__ == "__main__":
    unittest.main()
