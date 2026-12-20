SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

# ---------------------------------------------------------------------------
# 可覆盖变量（也可在命令行传入：make tf-apply ENVIRONMENT=prod）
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

TF_DIR := infra
TF_VARS := \
	-var="project_id=$(PROJECT_ID)" \
	-var="region=$(REGION)" \
	-var="zone=$(ZONE)" \
	-var="environment=$(ENVIRONMENT)" \
	-var="bucket_name=$(BUCKET)" \
	-var="cluster_name=$(CLUSTER_NAME)"

CLICKHOUSE_HOST ?= $(shell kubectl -n $(NAMESPACE) get svc $(RELEASE) -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null)
CLICKHOUSE_SECRET ?= lakehouse-$(ENVIRONMENT)-clickhouse-password

WORKFLOW_DATA := {"project_id":"$(PROJECT_ID)","region":"$(REGION)","runtime_version":"2.3","runtime_service_account":"lakehouse-batch@$(PROJECT_ID).iam.gserviceaccount.com","main_python_file_uri":"gs://$(BUCKET)/pipelines/bronze_to_iceberg.py","batch_args":["--catalog=$(CATALOG_ID)","--warehouse=bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","--project=$(PROJECT_ID)","--bronze-path=gs://$(BUCKET)/bronze/events","--table=$(CATALOG_ID).silver.events","--lookback-hours=24"],"properties":{"spark.jars.packages":"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.iceberg:iceberg-gcp-bundle:1.10.1","spark.sql.extensions":"org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions","spark.sql.defaultCatalog":"$(CATALOG_ID)","spark.sql.catalog.$(CATALOG_ID)":"org.apache.iceberg.spark.SparkCatalog","spark.sql.catalog.$(CATALOG_ID).type":"rest","spark.sql.catalog.$(CATALOG_ID).uri":"https://biglake.googleapis.com/iceberg/v1/restcatalog","spark.sql.catalog.$(CATALOG_ID).warehouse":"bl://projects/$(PROJECT_ID)/catalogs/$(CATALOG_ID)","spark.sql.catalog.$(CATALOG_ID).io-impl":"org.apache.iceberg.gcp.gcs.GCSFileIO","spark.sql.catalog.$(CATALOG_ID).header.x-goog-user-project":"$(PROJECT_ID)"}}

.PHONY: help tf-init tf-plan tf-apply tf-destroy bootstrap kubeconfig secrets pin-images \
	helm-install ddl publish-batch stream-deploy batch-run smoke test lint cve

help: ## 显示可用目标
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

tf-init: ## terraform init
	terraform -chdir=$(TF_DIR) init

tf-plan: tf-init ## terraform plan
	terraform -chdir=$(TF_DIR) plan $(TF_VARS) -out=tfplan

tf-apply: tf-init ## terraform apply（创建 VPC/GKE/GCS/PubSub/IAM/Artifact Registry/Workflows）
	terraform -chdir=$(TF_DIR) apply $(TF_VARS) -auto-approve

tf-destroy: ## 销毁基础设施（保留数据桶，force_destroy=false）
	terraform -chdir=$(TF_DIR) destroy $(TF_VARS)

bootstrap: ## 创建 BigLake catalog、生成 ClickHouse 密码、发布批处理代码
	PROJECT_ID=$(PROJECT_ID) REGION=$(REGION) BUCKET=$(BUCKET) CATALOG_ID=$(CATALOG_ID) \
	ENVIRONMENT=$(ENVIRONMENT) CLICKHOUSE_SECRET=$(CLICKHOUSE_SECRET) bash scripts/bootstrap.sh

kubeconfig: ## 获取 GKE 凭据
	gcloud container clusters get-credentials $(CLUSTER_NAME) --zone $(ZONE) --project $(PROJECT_ID)

secrets: kubeconfig ## 把 ClickHouse 密码从 Secret Manager 同步为 Kubernetes Secret
	kubectl create namespace $(NAMESPACE) --dry-run=client -o yaml | kubectl apply -f -
	@PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_SECRET) --project $(PROJECT_ID))"; \
	kubectl -n $(NAMESPACE) create secret generic clickhouse-credentials \
		--from-literal=password="$$PW" --dry-run=client -o yaml | kubectl apply -f -

pin-images: ## 解析上游镜像 digest 并写回 charts/clickhouse/values.yaml（需外网）
	python scripts/pin-images.py charts/clickhouse/values.yaml

helm-install: secrets ## 安装/升级 ClickHouse（先同步密码 Secret）
	helm upgrade --install $(RELEASE) charts/clickhouse --namespace $(NAMESPACE) --wait --timeout 10m \
		--set serviceAccount.gcpServiceAccount=lakehouse-clickhouse@$(PROJECT_ID).iam.gserviceaccount.com

ddl: kubeconfig ## 初始化 ClickHouse 库表（ON CLUSTER）
	@PW="$$(gcloud secrets versions access latest --secret $(CLICKHOUSE_SECRET) --project $(PROJECT_ID))"; \
	kubectl -n $(NAMESPACE) exec -i $(RELEASE)-server-0 -- clickhouse-client \
		--user lakehouse --password "$$PW" --multiquery < sql/clickhouse/001_init.sql

publish-batch: ## 发布批处理代码到 GCS
	gcloud storage cp pipelines/batch/bronze_to_iceberg.py gs://$(BUCKET)/pipelines/bronze_to_iceberg.py

stream-deploy: ## 提交 Dataflow 流式作业（本地需先安装 pipelines/streaming/requirements.txt）
	python pipelines/streaming/ingest.py \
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
		--max_num_workers=2 \
		--worker_machine_type=n1-standard-2 \
		--disk_size_gb=30

batch-run: ## 手动触发一次每日批处理 workflow
	gcloud workflows run lakehouse-$(ENVIRONMENT)-daily-batch --location=$(REGION) --project=$(PROJECT_ID) --data='$(WORKFLOW_DATA)'

smoke: ## 向 Pub/Sub 发布一条测试事件
	gcloud pubsub topics publish lakehouse-$(ENVIRONMENT)-events-raw --project=$(PROJECT_ID) \
		--message='{"event_id":"smoke-1","event_type":"smoke","ts":1734652800123,"source":"cli","payload":{"ok":true}}'

test: ## 运行 Python 单元测试
	python -m unittest discover -s tests -v

lint: ## 静态检查：terraform fmt、helm lint、镜像 tag/digest 检查
	terraform -chdir=$(TF_DIR) fmt -check -recursive
	helm lint charts/clickhouse
	python scripts/check-images.py charts/clickhouse/values.yaml

cve: ## 依赖 CVE 门禁（需安装 pip-audit）
	pip-audit -r pipelines/streaming/requirements.txt
