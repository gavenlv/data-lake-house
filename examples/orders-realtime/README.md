# 跨境电商订单实时分析平台（生产级端到端实例）

> 中文实战课程：[docs/training/06-e2e-orders-production/zh.md](../../docs/training/06-e2e-orders-production/zh.md)
> Chinese guide: [docs/training/06-e2e-orders-production/zh.md](../../docs/training/06-e2e-orders-production/zh.md)
> English guide: [docs/training/06-e2e-orders-production/en.md](../../docs/training/06-e2e-orders-production/en.md)

本目录把仓库中的全部技术串成一条真实可运行的生产链路：
**订单事件 Producer → Pub/Sub → Dataflow(Beam) → GCS bronze Parquet + ClickHouse on GKE（订单状态表 / 支付事实表 / 物化视图）→ Dataproc Serverless PySpark → Iceberg silver/gold（BigLake REST Catalog）→ Cloud Workflows → 端到端校验**。

This directory is a production-grade end-to-end example that connects every component of the lakehouse: an order-lifecycle event producer, Pub/Sub, Dataflow (Apache Beam), GCS bronze Parquet, ClickHouse on GKE (ReplacingMergeTree state tables + materialized views), Dataproc Serverless PySpark writing Iceberg gold tables through the BigLake REST catalog, Cloud Workflows orchestration, and read-only end-to-end verification.

## 目录结构 / Layout

| 路径 | 说明 |
| --- | --- |
| [producer/order_event_producer.py](producer/order_event_producer.py) | 生产级事件发布器：批量、流控背压、ordering key、回调统计、SIGTERM 优雅退出、可复现的订单生命周期 |
| [producer/Dockerfile](producer/Dockerfile) | 非 root 精简容器镜像，用于 GKE 持续流量生产部署 |
| [producer/requirements.txt](producer/requirements.txt) | `google-cloud-pubsub==2.44.1` |
| [k8s/producer-deployment.yaml](k8s/producer-deployment.yaml) | GKE 生产部署：Workload Identity、非 root、只读根文件系统、持续模式 |
| [sql/001_orders_schema.sql](sql/001_orders_schema.sql) | ClickHouse 订单表、支付事实表与物化视图（`ON CLUSTER lakehouse`） |
| [sql/002_dashboard_queries.sql](sql/002_dashboard_queries.sql) | 实时看板与数据质量查询（5 分钟 GMV、漏斗、新鲜度等） |
| [pipelines/orders_gold.py](pipelines/orders_gold.py) | Dataproc Serverless PySpark：Iceberg silver → gold 每日经营指标（幂等 MERGE + 质量门禁） |
| [verify_e2e.sh](verify_e2e.sh) | 使用只读账号执行端到端校验与质量不变量检查 |

## 快速开始 / Quickstart

前置条件：已按根 [README](../../README.md) 完成 `terraform apply`、`make bootstrap`、`make pin-images`、`make helm-install`、`make ddl`、`make stream-deploy`。

```bash
# 1. 创建 ClickHouse 订单表与物化视图
make e2e-schema

# 2. 发布订单 Gold 作业到 GCS
make publish-example

# 3. 发布订单生命周期事件（默认 1000 单，500 单/秒）
make e2e-produce
#   或：python examples/orders-realtime/producer/order_event_producer.py \
#         --project="$PROJECT_ID" --topic="lakehouse-prod-events-raw" \
#         --orders=1000 --rate=500

# 4. 等待并校验实时链路（只读账号）
make e2e-verify E2E_ARGS="--wait"

# 5. 运行 Gold 每日经营指标（默认 UTC 当天，可指定 GOLD_DATE=YYYY-MM-DD 回刷）
make gold-run

# 6. 或一键串联全部步骤
make e2e-run
```

English quickstart: run `make e2e-schema`, `make publish-example`, `make e2e-produce`, `make e2e-verify E2E_ARGS="--wait"`, `make gold-run`, or simply `make e2e-run`. Override volume and rate with `E2E_ORDERS` and `E2E_RATE`, and the gold partition date with `GOLD_DATE`.

## 生产部署 Producer（GKE 持续流量）

```bash
PROJECT_ID=$(gcloud config get-value project)
REGION=asia-east1

gcloud iam service-accounts create orders-producer --project="$PROJECT_ID"
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:orders-producer@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/pubsub.publisher"
gcloud iam service-accounts add-iam-policy-binding \
  "orders-producer@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/iam.workloadIdentityUser" \
  --member="serviceAccount:${PROJECT_ID}.svc.id.goog[lakehouse/orders-producer]"

gcloud artifacts repositories create lakehouse --repository-format=docker \
  --location="$REGION" --project="$PROJECT_ID" 2>/dev/null || true
gcloud auth configure-docker "${REGION}-docker.pkg.dev"
docker build -t "${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse/orders-producer:1.0.0" \
  examples/orders-realtime/producer
docker push "${REGION}-docker.pkg.dev/${PROJECT_ID}/lakehouse/orders-producer:1.0.0"

# 将 k8s/producer-deployment.yaml 中的 PROJECT_ID 与镜像替换为实际值（并固定 digest）后：
kubectl apply -f examples/orders-realtime/k8s/producer-deployment.yaml
```
