resource "google_storage_bucket" "lake" {
  name                        = local.bucket_name
  project                     = var.project_id
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  versioning {
    enabled = true
  }

  # bronze 原始区 30 天后转 Nearline，90 天后转 Coldline，压低 PB 级存储成本
  lifecycle_rule {
    condition {
      age            = 30
      matches_prefix = ["bronze/"]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age            = 90
      matches_prefix = ["bronze/"]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "COLDLINE"
    }
  }

  lifecycle_rule {
    condition {
      age            = 7
      matches_prefix = ["temp/"]
    }
    action {
      type = "Delete"
    }
  }

  # 只保留最近 3 个非当前版本，控制版本化成本
  lifecycle_rule {
    condition {
      num_newer_versions = 3
      with_state         = "ARCHIVED"
    }
    action {
      type = "Delete"
    }
  }

  labels = var.labels

  depends_on = [google_project_service.apis]
}

resource "google_artifact_registry_repository" "images" {
  project       = var.project_id
  location      = var.region
  repository_id = "lakehouse"
  description   = "Lakehouse 容器镜像仓库（配合 Artifact Analysis 漏洞扫描）"
  format        = "DOCKER"
  mode          = "STANDARD_REPOSITORY"
  labels        = var.labels

  depends_on = [google_project_service.apis]
}

# ClickHouse 密码只存 Secret Manager；版本由 scripts/bootstrap.sh 注入，不进 Terraform state
resource "google_secret_manager_secret" "clickhouse_password" {
  project   = var.project_id
  secret_id = local.clickhouse_secret

  replication {
    auto {}
  }

  labels = var.labels

  depends_on = [google_project_service.apis]
}

# 只读账号密码，供 BI / 临时查询使用，与写入账号隔离
resource "google_secret_manager_secret" "clickhouse_reader_password" {
  project   = var.project_id
  secret_id = local.clickhouse_reader_secret

  replication {
    auto {}
  }

  labels = var.labels

  depends_on = [google_project_service.apis]
}
