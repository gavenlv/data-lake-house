"""Dataproc Serverless PySpark：Iceberg silver 事件 -> gold 每日订单经营指标。

生产语义：
  - 输入：lakehouse.silver.events（Iceberg，按天分区，事件来自 Pub/Sub -> Dataflow -> bronze -> MERGE）
  - 去重：按 event_id 去重，容忍 at-least-once 重放
  - 聚合：按 metric_date / country / channel 计算订单数、支付金额、退款金额、买家数等经营指标
  - 输出：lakehouse.gold.daily_order_metrics（按 metric_date 分区），MERGE 幂等可重跑
  - 质量门禁：输入或聚合结果为空时默认失败（可用 --allow-empty 关闭），防止静默产出空数据

由通用 Cloud Workflows（infra/workflows/submit_batch.yaml）以 PySparkBatch 方式提交，
依赖（Iceberg jars）通过 runtimeConfig.properties 注入，与 bronze_to_iceberg.py 一致。
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

ORDER_EVENT_TYPES = (
    "order_created",
    "order_paid",
    "shipment_delivered",
    "order_cancelled",
    "order_refunded",
)

ORDER_PAYLOAD_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("user_id", StringType()),
        StructField("status", StringType()),
        StructField("amount_cents", LongType()),
        StructField("currency", StringType()),
        StructField("country", StringType()),
        StructField("channel", StringType()),
        StructField("version", IntegerType()),
        StructField("created_at_ms", LongType()),
    ]
)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="silver events -> gold daily order metrics")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--table", default="lakehouse.gold.daily_order_metrics")
    parser.add_argument("--source-table", default="lakehouse.silver.events")
    parser.add_argument("--date", default="", help="UTC 日期 YYYY-MM-DD，默认当天")
    parser.add_argument("--rest-uri", default="https://biglake.googleapis.com/iceberg/v1/restcatalog")
    parser.add_argument("--allow-empty", action="store_true", help="允许当天无订单数据（默认失败）")
    return parser.parse_args(argv)


def build_spark(args) -> SparkSession:
    return (
        SparkSession.builder.appName("lakehouse-orders-gold")
        .config(f"spark.sql.catalog.{args.catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{args.catalog}.type", "rest")
        .config(f"spark.sql.catalog.{args.catalog}.uri", args.rest_uri)
        .config(f"spark.sql.catalog.{args.catalog}.warehouse", args.warehouse)
        .config(f"spark.sql.catalog.{args.catalog}.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")
        .config(f"spark.sql.catalog.{args.catalog}.header.x-goog-user-project", args.project)
        .config("spark.sql.defaultCatalog", args.catalog)
        .getOrCreate()
    )


def ensure_gold_table(spark: SparkSession, catalog: str, namespace: str, qualified: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qualified} (
            metric_date DATE NOT NULL,
            country STRING NOT NULL,
            channel STRING NOT NULL,
            orders_created BIGINT NOT NULL,
            orders_paid BIGINT NOT NULL,
            orders_cancelled BIGINT NOT NULL,
            orders_refunded BIGINT NOT NULL,
            orders_delivered BIGINT NOT NULL,
            paid_amount_cents BIGINT NOT NULL,
            refund_amount_cents BIGINT NOT NULL,
            unique_buyers BIGINT NOT NULL,
            updated_at TIMESTAMP NOT NULL
        )
        USING iceberg
        PARTITIONED BY (metric_date)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )


def build_daily_metrics(events_df, metric_date: date):
    parsed = (
        events_df.filter(F.col("event_type").isin(*ORDER_EVENT_TYPES))
        .dropDuplicates(["event_id"])
        .select("event_id", "event_type", "ts", F.from_json("payload", ORDER_PAYLOAD_SCHEMA).alias("p"))
        .filter(F.col("p.order_id").isNotNull())
        .select(
            "event_id",
            "event_type",
            F.col("p.order_id").alias("order_id"),
            F.col("p.user_id").alias("user_id"),
            F.col("p.amount_cents").alias("amount_cents"),
            F.col("p.country").alias("country"),
            F.col("p.channel").alias("channel"),
        )
    )

    def count_orders(event_type: str):
        return F.countDistinct(F.when(F.col("event_type") == event_type, F.col("order_id")))

    def sum_amount(event_type: str):
        return F.sum(F.when(F.col("event_type") == event_type, F.col("amount_cents")).otherwise(0))

    return parsed.groupBy("country", "channel").agg(
        count_orders("order_created").alias("orders_created"),
        count_orders("order_paid").alias("orders_paid"),
        count_orders("order_cancelled").alias("orders_cancelled"),
        count_orders("order_refunded").alias("orders_refunded"),
        count_orders("shipment_delivered").alias("orders_delivered"),
        sum_amount("order_paid").cast("bigint").alias("paid_amount_cents"),
        sum_amount("order_refunded").cast("bigint").alias("refund_amount_cents"),
        F.countDistinct(
            F.when(F.col("event_type") == "order_paid", F.col("user_id"))
        ).alias("unique_buyers"),
    ).select(
        F.lit(metric_date).cast("date").alias("metric_date"),
        F.coalesce(F.col("country"), F.lit("unknown")).alias("country"),
        F.coalesce(F.col("channel"), F.lit("unknown")).alias("channel"),
        F.col("orders_created"),
        F.col("orders_paid"),
        F.col("orders_cancelled"),
        F.col("orders_refunded"),
        F.col("orders_delivered"),
        F.col("paid_amount_cents"),
        F.col("refund_amount_cents"),
        F.col("unique_buyers"),
        F.current_timestamp().alias("updated_at"),
    )


def main(argv=None):
    args = parse_args(argv)

    table_parts = args.table.split(".")
    if len(table_parts) != 3:
        raise SystemExit(f"--table 必须是 <catalog>.<namespace>.<table>，当前为 {args.table}")
    catalog, namespace, _ = table_parts
    if catalog != args.catalog:
        raise SystemExit(f"--table 的 catalog ({catalog}) 与 --catalog ({args.catalog}) 不一致")

    metric_date = date.fromisoformat(args.date) if args.date else datetime.now(timezone.utc).date()
    start = datetime(metric_date.year, metric_date.month, metric_date.day, tzinfo=timezone.utc)
    end = start + timedelta(days=1)

    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")

    try:
        events_df = spark.table(args.source_table).filter(
            (F.col("ts") >= F.lit(start).cast("timestamp"))
            & (F.col("ts") < F.lit(end).cast("timestamp"))
        ).cache()
        input_count = events_df.count()
        print(
            f"[orders-gold] source={args.source_table} date={metric_date} events={input_count}",
            flush=True,
        )

        metrics_df = build_daily_metrics(events_df, metric_date).cache()
        metrics_count = metrics_df.count()
        if metrics_count == 0 and not args.allow_empty:
            raise SystemExit(
                f"[orders-gold] no order metrics for {metric_date} in {args.source_table}; "
                "check upstream pipeline or pass --allow-empty"
            )

        ensure_gold_table(spark, catalog, namespace, args.table)
        metrics_df.createOrReplaceTempView("staged_daily_order_metrics")

        spark.sql(
            f"""
            MERGE INTO {args.table} AS target
            USING staged_daily_order_metrics AS source
            ON target.metric_date = source.metric_date
               AND target.country = source.country
               AND target.channel = source.channel
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )

        verified = (
            spark.table(args.table)
            .filter(F.col("metric_date") == F.lit(metric_date).cast("date"))
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.coalesce(F.sum("paid_amount_cents"), F.lit(0)).alias("paid_amount_cents"),
                F.coalesce(F.sum("orders_paid"), F.lit(0)).alias("orders_paid"),
            )
            .collect()[0]
        )
        print(
            f"[orders-gold] merged={metrics_count} rows_for_date={verified['rows']} "
            f"orders_paid={verified['orders_paid']} paid_amount_cents={verified['paid_amount_cents']}",
            flush=True,
        )
        metrics_df.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
