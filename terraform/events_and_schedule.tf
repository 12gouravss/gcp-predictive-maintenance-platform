resource "google_pubsub_topic" "events" {
  name       = "${var.prefix}-events-topic"
  depends_on = [google_project_service.api]
}

# Events that failed five times wait here instead of getting lost
resource "google_pubsub_topic" "failed" {
  name       = "${var.prefix}-events-dlq"
  depends_on = [google_project_service.api]
}

resource "google_pubsub_subscription" "failed" {
  name                       = "${var.prefix}-events-dlq-sub"
  topic                      = google_pubsub_topic.failed.id
  message_retention_duration = "604800s"
}

resource "google_pubsub_subscription" "push" {
  name                       = "${var.prefix}-events-push-sub"
  topic                      = google_pubsub_topic.events.id
  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"

  push_config {
    push_endpoint = "${google_cloud_run_v2_service.consumer.uri}/events"

    oidc_token {
      service_account_email = google_service_account.this["invoker"].email
      audience              = google_cloud_run_v2_service.consumer.uri
    }
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.failed.id
    max_delivery_attempts = 5
  }
}

# Pub/Sub itself moves the failed events, so its own account needs these two rights
locals {
  pubsub_account = "serviceAccount:service-${data.google_project.this.number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_topic_iam_member" "write_failed" {
  topic  = google_pubsub_topic.failed.name
  role   = "roles/pubsub.publisher"
  member = local.pubsub_account
}

resource "google_pubsub_subscription_iam_member" "take_from_push" {
  subscription = google_pubsub_subscription.push.name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_account
}

resource "google_pubsub_topic_iam_member" "consumer_publishes" {
  topic  = google_pubsub_topic.events.name
  role   = "roles/pubsub.publisher"
  member = local.account["consumer"]
}

resource "google_cloud_scheduler_job" "this" {
  for_each = {
    generator-job     = { when = "*/10 * * * *", path = "/generate?count=1" }
    daily-summary-job = { when = "0 8 * * *", path = "/summary" }
  }

  name             = "${var.prefix}-${each.key}"
  schedule         = each.value.when
  time_zone        = "Europe/Berlin"
  attempt_deadline = "180s"
  paused           = var.schedules_paused

  http_target {
    http_method = "POST"
    uri         = "${google_cloud_run_v2_service.consumer.uri}${each.value.path}"

    oidc_token {
      service_account_email = google_service_account.this["invoker"].email
      audience              = google_cloud_run_v2_service.consumer.uri
    }
  }
}
