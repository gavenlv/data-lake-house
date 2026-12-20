"""Dataproc Serverless PySpark：GCS bronze Parquet -> BigLake Iceberg silver 表。

增量策略：
  - 只读取最近 --lookback-hours 小时内修改过的 bronze Parquet 文件（Hadoop FS 列目录）
  - 批内按 event_id 去重（保留 ts 最新的一条）
  - MERGE INTO 目标 Iceberg 表，按 event_id 幂等更新，窗口重叠/重跑都安全

Spark / Iceberg / REST catalog 依赖由提交参数 runtimeConfig.properties 注入，
见 infra/orchestration.tf 与 Makefile 的 batch-run。
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="bronze Parquet -> Iceberg silver")
    parser.add_argument("--catalog", required=True, help="Iceberg REST catalog 名")
    parser.add_argument("--warehouse", required=True, help="bl://projects/<project>/catalogs/<catalog>")
    parser.add_argument("--project", required=True, help="GCP 项目 ID（REST catalog 计费/配额项目）")
    parser.add_argument("--bronze-path", required=True, help="gs://<bucket>/bronze/events")
    parser.add_argument("--table", required=True, help="<catalog>.<namespace>.<table>")
    parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    parser.add_argument("--lookback-hours", type=int, default=24)
    return parser.parse_args(argv)


def build_spark(args) -> SparkSession:
    return (
        SparkSession.builder.appName("lakehouse-bronze-to-iceberg")
        .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
        .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
        .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
        .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
        .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
        .config("spark.sql.defaultCatalog", args.catalog)
        .getOrCreate()
    )


def list_recent_parquet(spark: SparkSession, path: str, start_ms: int, end_ms: int) -> list[str]:
    """列出修改时间落在 [start_ms, end_ms) 的 Parquet 文件。"""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(hadoop_conf)

    files = []
    for status in fs.listStatus(fs_path):
        if not status.isFile():
            continue
        modified_ms = status.getModificationTime()
        name = status.getPath().getName()
        if start_ms <= modified_ms < end_ms and name.endswith(".parquet"):
            files.append(status.getPath().toString())
    return files


def ensure_table(spark: SparkSession, catalog: str, namespace: str, qualified_table: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qualified_table} (
            event_id STRING NOT NULL,
            event_type STRING NOT NULL,
            ts TIMESTAMP NOT NULL,
            source STRING NOT NULL,
            payload STRING NOT NULL
        )
        USING iceberg
        PARTITIONED BY (days(ts))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )


def dedupe_batch(raw_df):
    window = Window.partitionBy("event_id").orderBy(F.col("ts").desc())
    return (
        raw_df.select("event_id", "event_type", "ts", "source", "payload")
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def main(argv=None):
    args = parse_args(argv)

    table_parts = args.table.split(".")
    if len(table_parts) != 3:
        raise SystemExit(f"--table 必须是 <catalog>.<namespace>.<table>，当前为 {args.table}")
    catalog, namespace, _ = table_parts
    if catalog != args.catalog:
        raise SystemExit(f"--table 的 catalog ({catalog}) 与 --catalog ({args.catalog}) 不一致")

    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")

    try:
        now = datetime.now(timezone.utc)
        start_ms = int((now - timedelta(hours=args.lookback_hours)).timestamp() * 1000)
        end_ms = int((now + timedelta(minutes=5)).timestamp() * 1000)

        files = list_recent_parquet(spark, args.bronze_path.rstrip("/"), start_ms, end_ms)
        print(f"[bronze-to-iceberg] lookback files: {len(files)}", flush=True)
        if not files:
            return

        ensure_table(spark, catalog, namespace, args.table)

        raw_df = spark.read.parquet(*files)
        staged_df = dedupe_batch(raw_df)
        staged_df.createOrReplaceTempView("staged_events")

        # 只有来源记录更新（ts 不早于目标）才覆盖，避免并发/重跑把新数据回退成旧数据
        spark.sql(
            f"""
            MERGE INTO {args.table} AS target
            USING staged_events AS source
            ON target.event_id = source.event_id
            WHEN MATCHED AND source.ts >= target.ts THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        total = spark.table(args.table).count()
        print(f"[bronze-to-iceberg] merged into {args.table}, total rows: {total}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
