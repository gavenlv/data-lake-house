# 生产告警：DLQ 有消息、流式订阅积压。
# 通知渠道通过 var.alert_notification_channel_ids 注入（例如 Cloud Monitoring email/PagerDuty channel ID）。

resource "google_monitoring_alert_policy" "dlq_backlog" {
  project      = var.project_id
  display_name = "${local.name_prefix}: events DLQ has messages"
  combiner     = "OR"

  conditions {
    display_name = "DLQ undelivered messages > 0"
    condition_threshold {
      filter          = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${local.subscription_dlq}\" AND metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    content   = "流式管道有消息进入死信队列（解析失败或重试耗尽）。请检查 GCS 前缀 deadletter/events/ 以及 DLQ 订阅 ${local.subscription_dlq}。"
    mime_type = "text/markdown"
  }

  notification_channels = var.alert_notification_channel_ids

  depends_on = [google_project_service.apis]
}

resource "google_monitoring_alert_policy" "stream_backlog" {
  project      = var.project_id
  display_name = "${local.name_prefix}: stream subscription backlog high"
  combiner     = "OR"

  conditions {
    display_name = "Stream subscription undelivered messages above threshold"
    condition_threshold {
      filter          = "resource.type=\"pubsub_subscription\" AND resource.labels.subscription_id=\"${local.subscription}\" AND metric.type=\"pubsub.googleapis.com/subscription/num_undelivered_messages\""
      comparison      = "COMPARISON_GT"
      threshold_value = var.stream_backlog_alert_threshold
      duration        = "300s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    content   = "流式订阅 ${local.subscription} 积压超过阈值，可能导致实时查询延迟。检查 Dataflow 作业是否健康、worker 是否不足或 ClickHouse 写入是否失败。"
    mime_type = "text/markdown"
  }

  notification_channels = var.alert_notification_channel_ids

  depends_on = [google_project_service.apis]
}
