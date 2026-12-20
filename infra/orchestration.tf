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

  common_batch_args = [
    "--catalog=${var.catalog_id}",
    "--warehouse=${local.catalog_warehouse}",
    "--project=${var.project_id}",
    "--table=${var.catalog_id}.silver.events",
  ]

  batch_args = concat(local.common_batch_args, [
    "--bronze-path=gs://${google_storage_bucket.lake.name}/bronze/events",
    "--lookback-hours=${var.batch_lookback_hours}",
  ])

  maintenance_args = concat(local.common_batch_args, [
    "--retain-days=${var.iceberg_retain_days}",
    "--retain-last-snapshots=${var.iceberg_retain_last_snapshots}",
  ])

  batch_workflow_args = jsonencode({
    project_id              = var.project_id
    region                  = var.region
    runtime_version         = var.dataproc_runtime_version
    runtime_service_account = google_service_account.batch.email
    main_python_file_uri    = "gs://${google_storage_bucket.lake.name}/pipelines/bronze_to_iceberg.py"
    batch_args              = local.batch_args
    properties              = local.batch_properties
  })

  maintenance_workflow_args = jsonencode({
    project_id              = var.project_id
    region                  = var.region
    runtime_version         = var.dataproc_runtime_version
    runtime_service_account = google_service_account.batch.email
    main_python_file_uri    = "gs://${google_storage_bucket.lake.name}/pipelines/iceberg_maintenance.py"
    batch_args              = local.maintenance_args
    properties              = local.batch_properties
  })
}

# 通用 Spark 批处理工作流：Cloud Scheduler -> Cloud Workflows -> Dataproc Serverless
# 同一个工作流被「每日 bronze→silver」与「每周 Iceberg 维护」两个调度复用，参数在提交时传入。
resource "google_workflows_workflow" "spark_batch" {
  project             = var.project_id
  name                = "${local.name_prefix}-spark-batch"
  region              = var.region
  description         = "Submit a Dataproc Serverless PySpark batch and wait for completion"
  service_account     = google_service_account.orchestrator.email
  source_contents     = file("${path.module}/workflows/submit_batch.yaml")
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
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"

    headers = {
      "Content-Type" = "application/json"
    }

    body = base64encode(jsonencode({
      argument = local.batch_workflow_args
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

resource "google_cloud_scheduler_job" "weekly_maintenance" {
  project   = var.project_id
  name      = "${local.name_prefix}-iceberg-maintenance"
  region    = var.region
  schedule  = var.weekly_maintenance_schedule
  time_zone = "Etc/UTC"

  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.region}/workflows/${google_workflows_workflow.spark_batch.name}/executions"

    headers = {
      "Content-Type" = "application/json"
    }

    body = base64encode(jsonencode({
      argument = local.maintenance_workflow_args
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
