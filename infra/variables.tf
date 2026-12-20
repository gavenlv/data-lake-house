variable "project_id" {
  description = "GCP 项目 ID"
  type        = string
}

variable "region" {
  description = "主区域（GKE、Dataproc Serverless、Dataflow、Artifact Registry）"
  type        = string
  default     = "asia-east1"
}

variable "zone" {
  description = "GKE 单可用区（zonal 集群比 regional 集群省一个控制面管理费与节点副本）"
  type        = string
  default     = "asia-east1-a"
}

variable "environment" {
  description = "环境名，用于资源命名与标签"
  type        = string
  default     = "dev"
}

variable "bucket_name" {
  description = "Lakehouse 数据桶名；留空则使用 <project_id>-lakehouse-<environment>"
  type        = string
  default     = ""
}

variable "cluster_name" {
  description = "GKE 集群名"
  type        = string
  default     = "lakehouse"
}

variable "kubernetes_release_channel" {
  description = "GKE release channel：RAPID/REGULAR/STABLE"
  type        = string
  default     = "REGULAR"
}

variable "subnet_cidr" {
  description = "节点子网 CIDR"
  type        = string
  default     = "10.10.0.0/20"
}

variable "pods_cidr" {
  description = "GKE Pod 第二网段 CIDR"
  type        = string
  default     = "10.20.0.0/16"
}

variable "services_cidr" {
  description = "GKE Service 第二网段 CIDR"
  type        = string
  default     = "10.21.0.0/20"
}

variable "master_ipv4_cidr_block" {
  description = "GKE 私有控制面 /28 网段"
  type        = string
  default     = "172.16.0.0/28"
}

variable "master_authorized_cidrs" {
  description = "允许访问 GKE 控制面的管理网段，生产环境务必收紧"
  type        = list(string)
  default     = ["0.0.0.0/0"]
}

variable "general_machine_type" {
  description = "通用节点池机型"
  type        = string
  default     = "e2-standard-2"
}

variable "general_min_nodes" {
  description = "通用节点池最小节点数"
  type        = number
  default     = 1
}

variable "general_max_nodes" {
  description = "通用节点池最大节点数"
  type        = number
  default     = 3
}

variable "general_spot" {
  description = "通用节点池是否使用 Spot 实例（低成本，适合非核心负载）"
  type        = bool
  default     = true
}

variable "clickhouse_machine_type" {
  description = "ClickHouse 专用节点池机型"
  type        = string
  default     = "n2-standard-4"
}

variable "clickhouse_min_nodes" {
  description = "ClickHouse 节点池最小节点数（需 >= ClickHouse 所需节点数）"
  type        = number
  default     = 1
}

variable "clickhouse_max_nodes" {
  description = "ClickHouse 节点池最大节点数"
  type        = number
  default     = 3
}

variable "clickhouse_namespace" {
  description = "ClickHouse 所在的 Kubernetes 命名空间（用于 Workload Identity 绑定）"
  type        = string
  default     = "lakehouse"
}

variable "catalog_id" {
  description = "BigLake Iceberg REST catalog ID"
  type        = string
  default     = "lakehouse"
}

variable "dataproc_runtime_version" {
  description = "Dataproc Serverless runtime 版本（2.3 对应 Spark 4.0 / Scala 2.13）"
  type        = string
  default     = "2.3"
}

variable "iceberg_spark_runtime" {
  description = "与 Dataproc runtime 匹配的 iceberg-spark-runtime 坐标"
  type        = string
  default     = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1"
}

variable "iceberg_gcp_bundle" {
  description = "Iceberg GCP bundle（GCSFileIO 与 GCP 认证）"
  type        = string
  default     = "org.apache.iceberg:iceberg-gcp-bundle:1.10.1"
}

variable "batch_schedule" {
  description = "每日批处理调度（cron，UTC）"
  type        = string
  default     = "15 2 * * *"
}

variable "batch_lookback_hours" {
  description = "批处理每次回看的小时数（容忍延迟数据，MERGE 幂等）"
  type        = number
  default     = 24
}

variable "labels" {
  description = "通用资源标签"
  type        = map(string)
  default = {
    app = "lakehouse"
  }
}
