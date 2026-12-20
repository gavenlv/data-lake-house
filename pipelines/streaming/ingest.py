"""实时管道：Pub/Sub -> Dataflow -> GCS bronze (Parquet) + ClickHouse（秒级可查）。

- 解析失败的消息写到 GCS deadletter 前缀，不阻塞主链路
- bronze 分支按窗口写 Zstd Parquet，由批处理任务增量合并进 Iceberg silver 表
- ClickHouse 分支按 4s 窗口 + 2s 缓冲聚合成批，单批次最多 5000 行，
  通过 Secret Manager 读取密码，at-least-once + ReplacingMergeTree 保证幂等

启动命令见仓库根目录 Makefile 的 `stream-deploy`。
"""
from __future__ import annotations

import argparse
import json

import apache_beam as beam
import pyarrow as pa
from apache_beam.io import ReadFromPubSub, WriteToParquet, WriteToText
from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows

from transforms import DEFAULT_CLICKHOUSE_SHARDS, ParseError, parse_event, shard_key

EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("ts", pa.timestamp("ms", tz="UTC"), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
    ]
)

CLICKHOUSE_COLUMNS = ["event_id", "event_type", "ts", "source", "payload"]


def to_parquet_record(event: dict) -> dict:
    return {
        "event_id": event["event_id"],
        "event_type": event["event_type"],
        "ts": event["ts"],
        "source": event["source"],
        "payload": event["payload"],
    }


def shard_event(event: dict, num_shards: int):
    return shard_key(event["event_id"], num_shards), event


class ParseFn(beam.DoFn):
    """解析成功走主输出，失败走 dead_letter 侧输出。"""

    def process(self, raw):
        try:
            yield parse_event(raw)
        except ParseError as exc:
            if isinstance(raw, (bytes, bytearray)):
                raw_text = raw.decode("utf-8", "replace")
            else:
                raw_text = str(raw)
            yield beam.pvalue.TaggedOutput(
                "dead_letter",
                json.dumps({"error": str(exc), "raw": raw_text[:2000]}, ensure_ascii=False),
            )


class ClickHouseWriter(beam.DoFn):
    """把一批事件写入 ClickHouse（HTTP 接口），连接在每个 worker 复用。"""

    def __init__(
        self,
        host: str,
        port: int,
        database: str,
        table: str,
        username: str,
        project: str,
        secret_id: str = "",
        password: str = "",
    ):
        self._host = host
        self._port = port
        self._database = database
        self._table = table
        self._username = username
        self._project = project
        self._secret_id = secret_id
        self._password = password
        self._client = None

    def setup(self):
        import clickhouse_connect

        password = self._password
        if not password and self._secret_id:
            from google.cloud import secretmanager

            sm_client = secretmanager.SecretManagerServiceClient()
            name = f"projects/{self._project}/secrets/{self._secret_id}/versions/latest"
            password = sm_client.access_secret_version(name=name).payload.data.decode("utf-8").strip()

        self._client = clickhouse_connect.get_client(
            host=self._host,
            port=self._port,
            username=self._username,
            password=password,
            database=self._database,
            connect_timeout=10,
            send_receive_timeout=60,
        )

    def process(self, element):
        _, events = element
        rows = [
            (event["event_id"], event["event_type"], event["ts"], event["source"], event["payload"])
            for event in events
        ]
        if rows:
            # insert_distributed_sync=1：等待数据写入所有 shard 后再确认，
            # 保证批次返回后立即可查；事件量很大时可改为异步分布式写入。
            self._client.insert(
                self._table,
                rows,
                column_names=CLICKHOUSE_COLUMNS,
                settings={"insert_distributed_sync": 1},
            )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Lakehouse streaming ingest (Dataflow)")
    parser.add_argument("--input_subscription", required=True, help="Pub/Sub 订阅完整路径")
    parser.add_argument("--bronze_path", required=True, help="gs://<bucket>/bronze/events")
    parser.add_argument("--dead_letter_path", required=True, help="gs://<bucket>/deadletter/events")
    parser.add_argument("--clickhouse_host", required=True)
    parser.add_argument("--clickhouse_port", type=int, default=8123)
    parser.add_argument("--clickhouse_database", default="lakehouse")
    parser.add_argument("--clickhouse_table", default="events")
    parser.add_argument("--clickhouse_user", default="lakehouse")
    parser.add_argument("--clickhouse_secret", default="", help="Secret Manager secret ID（推荐）")
    parser.add_argument("--clickhouse_password", default="", help="仅本地调试；生产请用 --clickhouse_secret")
    parser.add_argument("--clickhouse_project", default="", help="Secret 所在项目，默认与 --project 相同")
    parser.add_argument("--bronze_window_seconds", type=int, default=60)
    parser.add_argument("--bronze_num_shards", type=int, default=1)
    parser.add_argument("--clickhouse_window_seconds", type=int, default=4)
    parser.add_argument("--clickhouse_batch_size", type=int, default=5000)
    parser.add_argument("--clickhouse_max_buffering_seconds", type=float, default=2.0)
    parser.add_argument("--clickhouse_shards", type=int, default=DEFAULT_CLICKHOUSE_SHARDS)
    return parser


def run(argv=None):
    known_args, pipeline_args = build_parser().parse_known_args(argv)
    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True

    if not known_args.clickhouse_secret and not known_args.clickhouse_password:
        raise SystemExit(
            "必须提供 --clickhouse_secret（推荐）或仅用于本地调试的 --clickhouse_password"
        )

    project = known_args.clickhouse_project or options.view_as(GoogleCloudOptions).project or ""

    with beam.Pipeline(options=options) as pipeline:
        parsed = (
            pipeline
            | "ReadPubSub" >> ReadFromPubSub(subscription=known_args.input_subscription)
            | "Parse" >> beam.ParDo(ParseFn()).with_outputs("dead_letter", main="parsed")
        )
        events = parsed.parsed

        (
            events
            | "BronzeWindow" >> beam.WindowInto(FixedWindows(known_args.bronze_window_seconds))
            | "BronzeRecord" >> beam.Map(to_parquet_record)
            | "WriteBronze"
            >> WriteToParquet(
                file_path_prefix=known_args.bronze_path.rstrip("/") + "/events",
                schema=EVENTS_SCHEMA,
                file_name_suffix=".parquet",
                codec="zstd",
                num_shards=known_args.bronze_num_shards,
            )
        )

        (
            parsed.dead_letter
            | "DeadLetterWindow" >> beam.WindowInto(FixedWindows(known_args.bronze_window_seconds))
            | "WriteDeadLetter"
            >> WriteToText(
                file_path_prefix=known_args.dead_letter_path.rstrip("/") + "/dead-letter",
                file_name_suffix=".jsonl",
                num_shards=1,
            )
        )

        (
            events
            | "ClickHouseWindow" >> beam.WindowInto(FixedWindows(known_args.clickhouse_window_seconds))
            | "ClickHouseShardKey" >> beam.Map(shard_event, num_shards=known_args.clickhouse_shards)
            | "ClickHouseBatch"
            >> beam.GroupIntoBatches.WithShardedKey(
                batch_size=known_args.clickhouse_batch_size,
                max_buffering_duration_secs=known_args.clickhouse_max_buffering_seconds,
            )
            | "WriteClickHouse"
            >> beam.ParDo(
                ClickHouseWriter(
                    host=known_args.clickhouse_host,
                    port=known_args.clickhouse_port,
                    database=known_args.clickhouse_database,
                    table=known_args.clickhouse_table,
                    username=known_args.clickhouse_user,
                    project=project,
                    secret_id=known_args.clickhouse_secret,
                    password=known_args.clickhouse_password,
                )
            )
        )


if __name__ == "__main__":
    run()
