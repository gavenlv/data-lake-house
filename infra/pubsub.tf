resource "google_pubsub_topic" "events" {
  project = var.project_id
  name    = local.topic_events
  labels  = var.labels

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_topic" "events_dlq" {
  project = var.project_id
  name    = local.topic_dlq
  labels  = var.labels

  depends_on = [google_project_service.apis]
}

# DLQ 订阅：用于排障回放与告警，保留 7 天
resource "google_pubsub_subscription" "events_dlq" {
  project = var.project_id
  name    = local.subscription_dlq
  topic   = google_pubsub_topic.events_dlq.id
  labels  = var.labels

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_subscription" "events_stream" {
  project = var.project_id
  name    = local.subscription
  topic   = google_pubsub_topic.events.id
  labels  = var.labels

  ack_deadline_seconds       = 60
  retain_acked_messages      = false
  enable_message_ordering    = true
  message_retention_duration = "604800s"

  expiration_policy {
    ttl = ""
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.events_dlq.id
    max_delivery_attempts = 5
  }

  retry_policy {
    minimum_backoff = "1s"
    maximum_backoff = "60s"
  }
}
