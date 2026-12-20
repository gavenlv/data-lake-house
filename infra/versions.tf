terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }

  # 生产环境建议使用 GCS 远端 state（取消注释并替换 bucket）。
  # backend "gcs" {
  #   bucket = "<your-tfstate-bucket>"
  #   prefix = "data-lake-house"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region
  zone    = var.zone
}
