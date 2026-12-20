SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

# ---------------------------------------------------------------------------
# 可覆盖变量（命令行传入：make helm-install VALUES_FILE=charts/clickhouse/values-prod.yaml）
# ---------------------------------------------------------------------------
PROJECT_ID ?= $(shell gcloud config get-value project 2>/dev/null | tr -d '\r')
REGION ?= asia-east1
ZONE ?= asia-east1-a
ENVIRONMENT ?= dev
CLUSTER_NAME ?= lakehouse
BUCKET ?= $(PROJECT_ID)-lakehouse-$(ENVIRONMENT)
NAMESPACE ?= lakehouse
RELEASE ?= clickhouse
CATALOG_ID ?= lakehouse
# 留空使用 chart 默认 values.yaml；生产传 charts/clickhouse/values-prod.yaml
VALUES_FILE ?=

CLICKHOUSE_SECRET ?= lakehouse-$(ENVIRONMENT)-clickhouse-password
CLICKHOUSE_READER_SECRET ?= lakehouse-$(ENVIRONMENT)-clickhouse-reader-password

STREAM_JOB_NAME ?= lakehouse-$(ENVIRONMENT)-stream-ingest
STREAM_MAX_WORKERS ?= 2
STREAM_WORKER_MACHINE_TYPE ?= n1-standard-2
STREAM_DISK_GB ?= 30

TF_DIR := infra
TF_VARS := \
	-var="project_id=$(PROJECT_ID)" \
	-var="region=$(REGION)" \
	-var="zone=$(ZONE)" \
	-var="environment=$(ENVIRONMENT)" \
	-var="bucket_name=$(BUCKET)" \
	-var="cluster_name=$(CLUSTER_NAME)"

CLICKHOUSE_HOST ?= $(shell kubectl -n $(NAMESPACE) get svc $(RELEASE) -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null)

WORKFLOW_NAME := lakehouse-$(ENVIRONMENT)-spark-batch

WORKFLOW_COMMON := "project_id":"$(PROJECT_ID)","region":"$(REGION)","runtime_version":"2.3","runtime_service_account":"lakehouse-batch@$(PROJECT_ID).iam.gserviceaccount.com"
WORKFLOW_PROPERTIES := "spark.jars.packages":"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1","spark.sql.extensions":"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions","spark.sql.defaultCatalog":"$(CATALOG_ID)","spark.sql.catalog.$(CATALOG_ID)":"org.apache.iceberg.spark.SparkCatalog","spark.sql.catalog.$(CATALOG_ID).type":"rest","spark.sql.catalog.$(CATALOG_ID).uri":"https://biglake.googleapis.com/iceberg/v1/restcatalog","spark.sql.catalog.$(CATALOG_ID).warehouse":"bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","spark.sql.catalog.$(CATALOG_ID).io-impl":"org.apache.iceberg.gcp.gcs.GCSFileIO","spark.sql.catalog.$(CATALOG_ID).header.x-goog-user-project":"$(PROJECT_ID)"
BATCH_ARGS := "--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","--project=$(PROJECT_ID)","--bronze-path=gs://$(BUCKET)/bronze/events","--table=$(CATALOG_ID).silver.events","--lookback-hours=24"
MAINTENANCE_ARGS := "--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","--project=$(PROJECT_ID)","--table=$(CATALOG_ID).silver.events","--retain-days=7","--retain-last-snapshots=5"

BATCH_WORKFLOW_DATA := {$(WORKFLOW_COMMON),"main_python_file_uri":"gs://$(BUCKET)/pipelines/bronze_to_iceberg.py","batch_args":[$(BATCH_ARGS)],"properties":{$(WORKFLOW_PROPERTIES)}}
MAINTENANCE_WORKFLOW_DATA := {$(WORKFLOW_COMMON),"main_python_file_uri":"gs://$(BUCKET)/pipelines/iceberg_maintenance.py","batch_args":[$(MAINTENANCE_ARGS)],"properties":{$(WORKFLOW_PROPERTIES)}}

# 生产端到端实例（跨境电商订单实时分析）
GOLD_DATE ?= $(shell date -u +%F)
E2E_ORDERS ?= 1000
E2E_RATE ?= 500
BATCH_FLUSH_WAIT ?= 90
GOLD_WORKFLOW_DATA := {$(WORKFLOW_COMMON),"main_python_file_uri":"gs://$(BUCKET)/pipelines/orders_gold.py","batch_args":["--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","--project=$(PROJECT_ID)","--table=$(CATALOG_ID).gold.daily_order_metrics","--source-table=$(CATALOG_ID).silver.events","--date=$(GOLD_DATE)"],"properties":{$(WORKFLOW_PROPERTIES)}}

STREAM_ARGS := \
	--runner=DataflowRunner \
	--project=$(PROJECT_ID) \
	--region=$(REGION) \
	--temp_location=gs://$(BUCKET)/temp/streaming \
	--staging_location=gs://$(BUCKET)/temp/staging \
	--service_account_email=lakehouse-streaming@$(PROJECT_ID).iam.gserviceaccount.com \
	--network=lakehouse-$(ENVIRONMENT)-vpc \
	--subnetwork=https://www.googleapis.com/compute/v1/projects/$(PROJECT_ID)/regions/$(REGION)/subnetworks/lakehouse-$(ENVIRONMENT)-subnet \
	--input_subscription=projects/$(PROJECT_ID)/subscriptions/lakehouse-$(ENVIRONMENT)-events-stream \
	--bronze_path=gs://$(BUCKET)/bronze/events \
	--dead_letter_path=gs://$(BUCKET)/deadletter/events \
	--clickhouse_host=$(CLICKHOUSE_HOST) \
	--clickhouse_port=8123 \
	--clickhouse_database=lakehouse \
	--clickhouse_table=events \
	--clickhouse_user=lakehouse \
	--clickhouse_secret=$(CLICKHOUSE_SECRET) \
	--requirements_file=pipelines/streaming/requirements.txt \
	--setup_file=pipelines/streaming/setup.py \
	--job_name=$(STREAM_JOB_NAME) \
	--labels=app=lakehouse,env=$(ENVIRONMENT) \
	--max_num_workers=$(STREAM_MAX_WORKERS) \
	--worker_machine_type=$(STREAM_WORKER_MACHINE_TYPE) \
	--disk_size_gb=$(STREAM_DISK_GB)

.PHONY: help tf-init tf-plan tf-apply tf-destroy bootstrap kubeconfig secrets pin-images \
	helm-install ddl publish-batch stream-deploy stream-update batch-run maintenance-run \
	publish-example e2e-schema e2e-produce gold-run e2e-verify e2e-run \
	smoke test lint cve

help: ## 显示可用目标
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

tf-init: ## terraform init
	terraform -chdir=$(TF_DIR) init

tf-plan: tf-init ## terraform plan
	terraform -chdir=$(TF_DIR) plan $(TF_VARS) -out=tfplan

tf-apply: tf-init ## terraform apply（创建/更新 GCP 基础设施）
	terraform -chdir=$(TF_DIR) apply $(TF_VARS) -auto-approve

tf-destroy: ## 销毁基础设施（数据桶 force_destroy=false，不会被删）
	terraform -chdir=$(TF_DIR) destroy $(TF_VARS)

bootstrap: ## 创建 BigLake catalog、生成 ClickHouse 读写账号密码、发布批处理代码
	PROJECT_ID=$(PROJECT_ID) REGION=$(REGION) BUCKET=$(BUCKET) CATALOG_ID=$(CATALOG_ID) \
	ENVIRONMENT=$(ENVIRONMENT) CLICKHOUSE_SECRET=$(CLICKHOUSE_SECRET) \
	CLICKHOUSE_READER_SECRET=$(CLICKHOUSE_READER_SECRET) bash scripts/bootstrap.sh

kubeconfig: ## 获取 GKE 凭据
	gcloud container clusters get-credentials $(CLUSTER_NAME) --zone $(ZONE) --project $(PROJECT_ID)

secrets: kubeconfig ## 从 Secret Manager 同步 ClickHouse 读写账号密码到 Kubernetes Secret
	kubectl create namespace $(NAMESPACE) --dry-run=client -o yaml | kubectl apply -f -
	@WRITER_PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_SECRET) --project $(PROJECT_ID))"; \
	READER_PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_READER_SECRET) --project $(PROJECT_ID))"; \
	kubectl -n $(NAMESPACE) create secret generic clickhouse-credentials \
		--from-literal=password="$$WRITER_PW" \
		--from-literal=reader_password="$$READER_PW" \
		--dry-run=client -o yaml | kubectl apply -f -

pin-images: ## 解析上游镜像 digest 并写回 charts/clickhouse/values.yaml（需外网）
	python scripts/pin-images.py charts/clickhouse/values.yaml

helm-install: secrets ## 安装/升级 ClickHouse（生产：VALUES_FILE=charts/clickhouse/values-prod.yaml）
	helm upgrade --install $(RELEASE) charts/clickhouse --namespace $(NAMESPACE) --wait --timeout 15m \
		$(if $(VALUES_FILE),-f $(VALUES_FILE),) \
		--set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@$(PROJECT_ID).iam.gserviceaccount.com

ddl: kubeconfig ## 初始化 ClickHouse 库表（ON CLUSTER）
	@PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_SECRET) --project $(PROJECT_ID))"; \
	kubectl -n $(NAMESPACE) exec -i $(RELEASE)-server-0 -- clickhouse-client \
		--user lakehouse --password "$$PW" --multiquery < sql/clickhouse/001_init.sql

publish-batch: ## 发布批处理与维护代码到 GCS
	gcloud storage cp pipelines/batch/bronze_to_iceberg.py gs://$(BUCKET)/pipelines/bronze_to_iceberg.py
	gcloud storage cp pipelines/batch/iceberg_maintenance.py gs://$(BUCKET)/pipelines/iceberg_maintenance.py

stream-deploy: ## 提交 Dataflow 流式作业（本地需先安装 pipelines/streaming/requirements.txt）
	python pipelines/streaming/ingest.py $(STREAM_ARGS)

stream-update: ## 原地更新正在运行的 Dataflow 流式作业（同 --job_name + --update）
	python pipelines/streaming/ingest.py $(STREAM_ARGS) --update

batch-run: ## 手动触发一次每日批处理 workflow（bronze → Iceberg）
	gcloud workflows run $(WORKFLOW_NAME) --location=$(REGION) --project=$(PROJECT_ID) --data='$(BATCH_WORKFLOW_DATA)'

maintenance-run: ## 手动触发一次 Iceberg 维护 workflow（合并小文件 + 过期快照）
	gcloud workflows run $(WORKFLOW_NAME) --location=$(REGION) --project=$(PROJECT_ID) --data='$(MAINTENANCE_WORKFLOW_DATA)'

# --- 生产端到端实例：跨境电商订单实时分析 -------------------------------------

publish-example: ## 发布订单 Gold 作业到 GCS
	gcloud storage cp examples/orders-realtime/pipelines/orders_gold.py gs://$(BUCKET)/pipelines/orders_gold.py

e2e-schema: kubeconfig ## 创建订单实时表与物化视图（orders / order_paid）
	@PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_SECRET) --project $(PROJECT_ID))"; \
	kubectl -n $(NAMESPACE) exec -i $(RELEASE)-server-0 -- clickhouse-client \
		--user lakehouse --password "$$PW" --multiquery < examples/orders-realtime/sql/001_orders_schema.sql

e2e-produce: ## 向 Pub/Sub 发布订单生命周期事件（生产级 Producer）
	python examples/orders-realtime/producer/order_event_producer.py \
		--project=$(PROJECT_ID) --topic=lakehouse-$(ENVIRONMENT)-events-raw \
		--orders=$(E2E_ORDERS) --rate=$(E2E_RATE)

gold-run: ## 运行 Gold 作业（Iceberg silver -> gold 每日订单经营指标）
	gcloud workflows run $(WORKFLOW_NAME) --location=$(REGION) --project=$(PROJECT_ID) --data='$(GOLD_WORKFLOW_DATA)'

e2e-verify: ## 校验端到端链路与数据质量（E2E_ARGS="--wait" 可等待数据到达）
	PROJECT_ID=$(PROJECT_ID) ENVIRONMENT=$(ENVIRONMENT) NAMESPACE=$(NAMESPACE) RELEASE=$(RELEASE) \
	E2E_ORDERS=$(E2E_ORDERS) CLICKHOUSE_READER_SECRET=$(CLICKHOUSE_READER_SECRET) \
	bash examples/orders-realtime/verify_e2e.sh $(E2E_ARGS)

e2e-run: e2e-schema publish-example ## 一键端到端演练：事件生产 -> 秒级入库校验 -> 批处理/Gold -> 复验
	python examples/orders-realtime/producer/order_event_producer.py \
		--project=$(PROJECT_ID) --topic=lakehouse-$(ENVIRONMENT)-events-raw \
		--orders=$(E2E_ORDERS) --rate=$(E2E_RATE)
	PROJECT_ID=$(PROJECT_ID) ENVIRONMENT=$(ENVIRONMENT) NAMESPACE=$(NAMESPACE) RELEASE=$(RELEASE) \
	E2E_ORDERS=$(E2E_ORDERS) CLICKHOUSE_READER_SECRET=$(CLICKHOUSE_READER_SECRET) \
	bash examples/orders-realtime/verify_e2e.sh --wait
	@echo "==> 等待 Dataflow 60s 窗口将 bronze Parquet 落盘（$(BATCH_FLUSH_WAIT)s）后运行批处理与 Gold"
	sleep $(BATCH_FLUSH_WAIT)
	$(MAKE) batch-run
	$(MAKE) gold-run GOLD_DATE=$(GOLD_DATE)
	PROJECT_ID=$(PROJECT_ID) ENVIRONMENT=$(ENVIRONMENT) NAMESPACE=$(NAMESPACE) RELEASE=$(RELEASE) \
	E2E_ORDERS=$(E2E_ORDERS) CLICKHOUSE_READER_SECRET=$(CLICKHOUSE_READER_SECRET) \
	SKIP_FRESHNESS=1 bash examples/orders-realtime/verify_e2e.sh

smoke: ## 向 Pub/Sub 发布一条测试事件
	gcloud pubsub topics publish lakehouse-$(ENVIRONMENT)-events-raw --project=$(PROJECT_ID) \
		--message='{"event_id":"smoke-1","event_type":"smoke","ts":1734652800123,"source":"cli","payload":{"ok":true}}'

test: ## 运行 Python 单元测试
	python -m unittest discover -s tests -v

lint: ## 静态检查：terraform fmt、helm lint/template、镜像 tag/digest 检查
	terraform -chdir=$(TF_DIR) fmt -check -recursive
	helm lint charts/clickhouse
	helm lint charts/clickhouse -f charts/clickhouse/values-prod.yaml
	helm template clickhouse charts/clickhouse > /dev/null
	helm template clickhouse charts/clickhouse -f charts/clickhouse/values-prod.yaml > /dev/null
	python scripts/check-images.py charts/clickhouse/values.yaml

cve: ## 依赖 CVE 门禁（需安装 pip-audit）
	pip-audit -r pipelines/streaming/requirements.txt
