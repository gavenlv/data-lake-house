locals {
  catalog_warehouse = "bl://projects/${var.project_id}/catalogs/${var.catalog_id}"

  batch_properties = {
    "spark.jars.packages"                                            = "${var.iceberg_spark_runtime},${var.iceberg_gcp_bundle}"
    "spark.sql.extensions"                                           = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "spark.sql.defaultCatalog"                                       = var.catalog_id
    "spark.sql.catalog.${var.catalog_id}"                            = "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.${var.catalog_id}.type"                       = "rest"
    "spark.sql.catalog.${var.catalog_id}.uri"                        = "https://biglake.googleapis.com/iceberg/v1/restcatalog"
    "spark.sql.catalog.${var.catalog_id}.warehouse"                  = local.catalog_warehouse
    "spark.sql.catalog.${var.catalog_id}.io-impl"                    = "org.apache.iceberg.gcp.gcs.GCSFileIO"
    "spark.sql.catalog.${var.catalog_id}.header.x-goog-user-project" = var.project_id
  }

  batch_args = [
    "--catalog=${var.catalog_id}",
    "--warehouse=${local.catalog_warehouse}",
    "--project=${var.project_id}",
    "--bronze-path=gs://${google_storage_bucket.lake.name}/bronze/events",
    "--table=${var.catalog_id}.silver.events",
    "--lookback-hours=${var.batch_lookback_hours}",
  ]

  workflow_args = jsonencode({
    project_id              = var.project_id
    region                  = var.region
    runtime_version         = var.dataproc_runtime_version
    runtime_service_account = google_service_account.batch.email
    main_python_file_uri    = "gs://${google_storage_bucket.lake.name}/pipelines/bronze_to_iceberg.py"
    batch_args              = local.batch_args
    properties              = local.batch_properties
  })
}

# 每日批处理：Cloud Scheduler -> Cloud Workflows -> Dataproc Serverless (PySpark -> Iceberg)
resource "google_workflows_workflow" "daily_batch" {
  project             = var.project_id
  name                = "${local.name_prefix}-daily-batch"
  region              = var.region
  description         = "Submit bronze -> Iceberg silver batch on Dataproc Serverless and wait for completion"
  service_account     = google_service_account.orchestrator.email
  source_contents     = file("${path.module}/workflows/daily_batch.yaml")
  deletion_protection = false
  labels              = var.labels

  depends_on = [google_project_service.apis]
}

resource "google_cloud_scheduler_job" "daily_batch" {
  project   = var.project_id
  name      = "${local.name_prefix}-daily-batch"
  region    = var.region
  schedule  = var.batch_schedule
  time_zone = "Etc/UTC"

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.daily_batch.name}/executions"

    headers = {
      "Content-Type" = "application/json"
    }

    body = base64encode(jsonencode({
      argument = local.workflow_args
    }))

    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }

  retry_config {
    retry_count          = 1
    max_retry_duration   = "300s"
    min_backoff_duration = "30s"
    max_backoff_duration = "120s"
  }

  depends_on = [google_project_service.apis]
}
