"""Dataproc Serverless PySpark：Iceberg silver 表维护。

执行两项操作（每周由 Cloud Scheduler -> Cloud Workflows 触发，也可手动运行）：
  1. rewrite_data_files：合并流式写入产生的小文件（binpack），目标 128MB/文件
  2. expire_snapshots：清理过期快照与孤儿元数据，控制元数据与存储成本

注意：依赖 Iceberg REST Catalog（BigLake Metastore）支持 Spark 存储过程
`rewrite_data_files` / `expire_snapshots`；如目录服务暂不支持某个过程，作业会以非零退出码失败，
可在 Cloud Workflows 日志中看到错误，或先注释掉对应步骤单独执行。
"""
from __future__ import annotations

import argparse

from pyspark.sql import SparkSession


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Iceberg table maintenance")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--table", required=True, help="<catalog>.<namespace>.<table>")
    parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    parser.add_argument("--retain-days", type=int, default=7, help="删除早于 N 天的快照")
    parser.add_argument("--retain-last-snapshots", type=int, default=5)
    parser.add_argument("--min-input-files", type=int, default=5)
    parser.add_argument("--target-file-size-bytes", type=int, default=134217728)
    return parser.parse_args(argv)


def build_spark(args) -> SparkSession:
    return (
        SparkSession.builder.appName("lakehouse-iceberg-maintenance")
        .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
        .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
        .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
        .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
        .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
        .config("spark.sql.defaultCatalog", args.catalog)
        .getOrCreate()
    )


def main(argv=None):
    args = parse_args(argv)

    parts = args.table.split(".")
    if len(parts) != 3:
        raise SystemExit(f"--table 必须是 <catalog>.<namespace>.<table>，当前为 {args.table}")
    catalog, namespace, table_name = parts
    if catalog != args.catalog:
        raise SystemExit(f"--table 的 catalog ({catalog}) 与 --catalog ({args.catalog}) 不一致")

    qualified = f"{namespace}.{table_name}"
    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")

    try:
        rewrite_sql = f"""
            CALL {catalog}.system.rewrite_data_files(
                table => '{qualified}',
                strategy => 'binpack',
                options => map(
                    'min-input-files', '{args.min_input_files}',
                    'target-file-size-bytes', '{args.target_file_size_bytes}',
                    'partial-progress.enabled', 'true',
                    'max-concurrent-file-group-rewrites', '4'
                )
            )
        """
        rewrite_result = spark.sql(rewrite_sql).collect()
        print(f"[maintenance] rewrite_data_files: {rewrite_result}", flush=True)

        expire_sql = f"""
            CALL {catalog}.system.expire_snapshots(
                table => '{qualified}',
                older_than => TIMESTAMPADD(DAY, -{args.retain_days}, current_timestamp()),
                retain_last => {args.retain_last_snapshots}
            )
        """
        expire_result = spark.sql(expire_sql).collect()
        print(f"[maintenance] expire_snapshots: {expire_result}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
