# ---------------------------------------------------------------------------
# 最小权限服务账号：每个组件一个独立 SA，权限按需授予
# ---------------------------------------------------------------------------

resource "google_service_account" "nodes" {
  project      = var.project_id
  account_id   = "lakehouse-nodes"
  display_name = "Lakehouse GKE nodes"
}

resource "google_service_account" "streaming" {
  project      = var.project_id
  account_id   = "lakehouse-streaming"
  display_name = "Lakehouse streaming pipeline (Dataflow)"
}

resource "google_service_account" "batch" {
  project      = var.project_id
  account_id   = "lakehouse-batch"
  display_name = "Lakehouse batch pipeline (Dataproc Serverless)"
}

resource "google_service_account" "orchestrator" {
  project      = var.project_id
  account_id   = "lakehouse-orchestrator"
  display_name = "Lakehouse workflow orchestrator"
}

resource "google_service_account" "scheduler" {
  project      = var.project_id
  account_id   = "lakehouse-scheduler"
  display_name = "Lakehouse Cloud Scheduler invoker"
}

resource "google_service_account" "clickhouse" {
  project      = var.project_id
  account_id   = "lakehouse-clickhouse"
  display_name = "Lakehouse ClickHouse workload (Workload Identity)"
}

locals {
  sa_nodes        = "serviceAccount:${google_service_account.nodes.email}"
  sa_streaming    = "serviceAccount:${google_service_account.streaming.email}"
  sa_batch        = "serviceAccount:${google_service_account.batch.email}"
  sa_orchestrator = "serviceAccount:${google_service_account.orchestrator.email}"
  sa_scheduler    = "serviceAccount:${google_service_account.scheduler.email}"
  sa_clickhouse   = "serviceAccount:${google_service_account.clickhouse.email}"
}

# --- nodes -----------------------------------------------------------------

resource "google_project_iam_member" "nodes_logging" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = local.sa_nodes
}

resource "google_project_iam_member" "nodes_metrics" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = local.sa_nodes
}

resource "google_project_iam_member" "nodes_monitoring_viewer" {
  project = var.project_id
  role    = "roles/monitoring.viewer"
  member  = local.sa_nodes
}

resource "google_project_iam_member" "nodes_metadata" {
  project = var.project_id
  role    = "roles/stackdriver.resourceMetadata.writer"
  member  = local.sa_nodes
}

resource "google_project_iam_member" "nodes_artifact_reader" {
  project = var.project_id
  role    = "roles/artifactregistry.reader"
  member  = local.sa_nodes
}

# --- streaming (Dataflow) ---------------------------------------------------

resource "google_project_iam_member" "streaming_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = local.sa_streaming
}

resource "google_project_iam_member" "streaming_pubsub_subscriber" {
  project = var.project_id
  role    = "roles/pubsub.subscriber"
  member  = local.sa_streaming
}

resource "google_project_iam_member" "streaming_pubsub_viewer" {
  project = var.project_id
  role    = "roles/pubsub.viewer"
  member  = local.sa_streaming
}

resource "google_storage_bucket_iam_member" "streaming_objects" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = local.sa_streaming
}

resource "google_secret_manager_secret_iam_member" "streaming_clickhouse_password" {
  project   = var.project_id
  secret_id = google_secret_manager_secret.clickhouse_password.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = local.sa_streaming
}

# --- batch (Dataproc Serverless) -------------------------------------------

resource "google_project_iam_member" "batch_worker" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = local.sa_batch
}

# BigLake Iceberg REST catalog 读写（含 vended credentials 模式）
resource "google_project_iam_member" "batch_biglake_editor" {
  project = var.project_id
  role    = "roles/biglake.editor"
  member  = local.sa_batch
}

resource "google_storage_bucket_iam_member" "batch_objects" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = local.sa_batch
}

# --- orchestrator / scheduler ----------------------------------------------

resource "google_project_iam_member" "orchestrator_dataproc_editor" {
  project = var.project_id
  role    = "roles/dataproc.editor"
  member  = local.sa_orchestrator
}

# 提交批处理时需要校验 mainPythonFileUri 可读
resource "google_storage_bucket_iam_member" "orchestrator_bucket_viewer" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectViewer"
  member = local.sa_orchestrator
}

resource "google_service_account_iam_member" "orchestrator_acts_as_batch" {
  service_account_id = google_service_account.batch.name
  role               = "roles/iam.serviceAccountUser"
  member             = local.sa_orchestrator
}

resource "google_project_iam_member" "scheduler_workflows_invoker" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = local.sa_scheduler
}

resource "google_service_account_iam_member" "scheduler_acts_as_orchestrator" {
  service_account_id = google_service_account.orchestrator.name
  role               = "roles/iam.serviceAccountUser"
  member             = local.sa_scheduler
}

# --- clickhouse (GKE Workload Identity) ------------------------------------

resource "google_storage_bucket_iam_member" "clickhouse_bucket_reader" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectViewer"
  member = local.sa_clickhouse
}

resource "google_service_account_iam_member" "clickhouse_workload_identity" {
  service_account_id = google_service_account.clickhouse.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[${var.clickhouse_namespace}/clickhouse]"
}
