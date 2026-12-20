output "bucket_name" {
  description = "Lakehouse 数据桶"
  value       = google_storage_bucket.lake.name
}

output "cluster_name" {
  description = "GKE 集群名"
  value       = google_container_cluster.lakehouse.name
}

output "cluster_zone" {
  description = "GKE 集群所在可用区"
  value       = var.zone
}

output "get_credentials_command" {
  description = "获取 GKE kubeconfig 的命令"
  value       = "gcloud container clusters get-credentials ${google_container_cluster.lakehouse.name} --zone ${var.zone} --project ${var.project_id}"
}

output "stream_subscription" {
  description = "流式管道订阅（完整路径）"
  value       = google_pubsub_subscription.events_stream.id
}

output "events_topic" {
  description = "实时事件接入 topic"
  value       = google_pubsub_topic.events.id
}

output "dataflow_subnetwork" {
  description = "Dataflow worker 使用的子网（与 GKE 同 VPC，可访问 ClickHouse 内部负载均衡）"
  value       = "projects/${var.project_id}/regions/${var.region}/subnetworks/${google_compute_subnetwork.subnet.name}"
}

output "dataflow_network" {
  description = "Dataflow worker 使用的 VPC"
  value       = google_compute_network.vpc.name
}

output "streaming_service_account" {
  description = "Dataflow 运行服务账号"
  value       = google_service_account.streaming.email
}

output "batch_service_account" {
  description = "Dataproc Serverless 运行服务账号"
  value       = google_service_account.batch.email
}

output "clickhouse_secret_id" {
  description = "ClickHouse 写入账号密码的 Secret Manager secret ID"
  value       = google_secret_manager_secret.clickhouse_password.secret_id
}

output "clickhouse_reader_secret_id" {
  description = "ClickHouse 只读账号密码的 Secret Manager secret ID"
  value       = google_secret_manager_secret.clickhouse_reader_password.secret_id
}

output "dlq_subscription" {
  description = "死信队列订阅（排障回放/告警）"
  value       = google_pubsub_subscription.events_dlq.id
}

output "clickhouse_gcp_service_account" {
  description = "ClickHouse Pod 通过 Workload Identity 绑定的 GSA"
  value       = google_service_account.clickhouse.email
}

output "catalog_warehouse" {
  description = "BigLake Iceberg REST catalog warehouse 标识"
  value       = local.catalog_warehouse
}

output "artifact_registry_repository" {
  description = "私有镜像仓库"
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

output "workflow_name" {
  description = "Spark 批处理 workflow 名（每日入湖 + 每周维护复用）"
  value       = google_workflows_workflow.spark_batch.name
}
