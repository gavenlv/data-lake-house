locals {
  name_prefix = "lakehouse-${var.environment}"
  bucket_name = var.bucket_name != "" ? var.bucket_name : "${var.project_id}-${local.name_prefix}"

  # 所有启用的 API。托管服务承担补丁责任，是控制 CVE 暴露面的第一层。
  required_apis = [
    "artifactregistry.googleapis.com",
    "biglake.googleapis.com",
    "bigquery.googleapis.com",
    "cloudscheduler.googleapis.com",
    "compute.googleapis.com",
    "container.googleapis.com",
    "containeranalysis.googleapis.com",
    "containerscanning.googleapis.com",
    "dataflow.googleapis.com",
    "dataproc.googleapis.com",
    "iam.googleapis.com",
    "pubsub.googleapis.com",
    "secretmanager.googleapis.com",
    "storage.googleapis.com",
    "workflows.googleapis.com",
  ]

  topic_events             = "${local.name_prefix}-events-raw"
  topic_dlq                = "${local.name_prefix}-events-dlq"
  subscription             = "${local.name_prefix}-events-stream"
  subscription_dlq         = "${local.name_prefix}-events-dlq-sub"
  clickhouse_secret        = "${local.name_prefix}-clickhouse-password"
  clickhouse_reader_secret = "${local.name_prefix}-clickhouse-reader-password"
}

resource "google_project_service" "apis" {
  for_each = toset(local.required_apis)

  project                    = var.project_id
  service                    = each.value
  disable_dependent_services = false
  disable_on_destroy         = false
}
