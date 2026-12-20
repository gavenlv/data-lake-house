"""Streaming ingest 的纯 Python 转换逻辑（仅依赖标准库，便于单测与审计）。

约定的事件 JSON：
    {"event_id": "e-1", "event_type": "page_view", "ts": 1734652800123, "source": "web", "payload": {...}}
- event_id / event_type / ts 必填
- ts 支持 epoch 秒、epoch 毫秒或 ISO-8601 字符串，统一归一化为 UTC datetime
- payload 任意 JSON，统一序列化为紧凑字符串
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import zlib

REQUIRED_FIELDS = ("event_id", "event_type", "ts")
DEFAULT_SOURCE = "unknown"
DEFAULT_CLICKHOUSE_SHARDS = 64

# 字段长度上限：避免超长 key / 超大 payload 写入 ClickHouse 排序键与 bronze 文件
MAX_EVENT_ID_LENGTH = 256
MAX_EVENT_TYPE_LENGTH = 128
MAX_SOURCE_LENGTH = 64
MAX_PAYLOAD_BYTES = 1_000_000

# 1973-03 之后的毫秒时间戳都大于 1e11；秒级时间戳要到公元 5138 年才会超过它
_EPOCH_MS_THRESHOLD = 1e11


class ParseError(ValueError):
    """入站消息无法解析或校验失败。"""


def _parse_ts(value) -> datetime:
    if isinstance(value, bool):
        raise ParseError("ts must be an epoch number or ISO-8601 string")
    if isinstance(value, (int, float)):
        seconds = value / 1000.0 if value > _EPOCH_MS_THRESHOLD else float(value)
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError) as exc:
            raise ParseError(f"ts out of range: {value!r}") from exc
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ParseError("ts is empty")
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ParseError(f"invalid ts: {value!r}") from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    raise ParseError("ts must be an epoch number or ISO-8601 string")


def parse_event(raw: bytes | bytearray | str) -> dict:
    """校验并归一化一条事件；失败抛出 ParseError。"""
    if isinstance(raw, (bytes, bytearray)):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ParseError(f"payload is not valid UTF-8: {exc}") from exc
    elif isinstance(raw, str):
        text = raw
    else:
        raise ParseError("message must be bytes or str")

    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ParseError(f"invalid JSON: {exc}") from exc

    if not isinstance(obj, dict):
        raise ParseError("event must be a JSON object")

    for field in REQUIRED_FIELDS:
        if field not in obj or obj[field] is None:
            raise ParseError(f"missing required field: {field}")

    event_id = obj["event_id"]
    if isinstance(event_id, bool) or not isinstance(event_id, (str, int)):
        raise ParseError("event_id must be a string or integer")
    event_id = str(event_id).strip()
    if not event_id:
        raise ParseError("event_id is empty")
    if len(event_id) > MAX_EVENT_ID_LENGTH:
        raise ParseError(f"event_id exceeds {MAX_EVENT_ID_LENGTH} characters")

    event_type = obj["event_type"]
    if not isinstance(event_type, str) or not event_type.strip():
        raise ParseError("event_type must be a non-empty string")
    event_type = event_type.strip()
    if len(event_type) > MAX_EVENT_TYPE_LENGTH:
        raise ParseError(f"event_type exceeds {MAX_EVENT_TYPE_LENGTH} characters")

    source = obj.get("source")
    if source is None:
        source = DEFAULT_SOURCE
    elif not isinstance(source, str):
        raise ParseError("source must be a string")
    source = source.strip() or DEFAULT_SOURCE
    if len(source) > MAX_SOURCE_LENGTH:
        raise ParseError(f"source exceeds {MAX_SOURCE_LENGTH} characters")

    payload = obj.get("payload")
    if payload is None:
        payload_str = ""
    elif isinstance(payload, str):
        payload_str = payload
    else:
        payload_str = json.dumps(
            payload, separators=(",", ":"), ensure_ascii=False, sort_keys=True
        )
    if len(payload_str.encode("utf-8")) > MAX_PAYLOAD_BYTES:
        raise ParseError(f"payload exceeds {MAX_PAYLOAD_BYTES} bytes")

    return {
        "event_id": event_id,
        "event_type": event_type,
        "ts": _parse_ts(obj["ts"]),
        "source": source,
        "payload": payload_str,
    }


def shard_key(event_id: str, num_shards: int = DEFAULT_CLICKHOUSE_SHARDS) -> int:
    """稳定的写入分片键（CRC32，跨进程/跨 worker 一致）。"""
    if num_shards <= 0:
        raise ValueError("num_shards must be positive")
    return zlib.crc32(event_id.encode("utf-8")) % num_shards
