# Plans everything against a pretend Google Cloud: no account, no cost.
mock_provider "google" {
  mock_data "google_project" {
    defaults = { number = "123456789" }
  }
  mock_resource "google_cloud_run_v2_service" {
    defaults = { uri = "https://consumer.example" }
  }
  mock_resource "google_service_account" {
    defaults = {
      email = "test@example.iam.gserviceaccount.com"
      name  = "projects/test/serviceAccounts/test@example.iam.gserviceaccount.com"
    }
  }
}

variables {
  project         = "test-project"
  consumer_image  = "example/consumer"
  dashboard_image = "example/dashboard"
}

run "everything_fits_together" {
  command = apply

  assert {
    condition     = length(google_bigquery_table.plain) + length(google_bigquery_table.view) + 1 == 13
    error_message = "8 tables and 5 views are expected"
  }
  assert {
    condition     = google_bigquery_table.fact.time_partitioning[0].field == "cycle_date"
    error_message = "Without the partition every question reads the whole table"
  }
  assert {
    condition     = google_bigquery_dataset_iam_member.warehouse["dashboard"].role == "roles/bigquery.dataViewer"
    error_message = "The dashboard must not be able to change data"
  }
  assert {
    condition     = google_cloud_run_v2_service_iam_member.call_consumer.member != "allUsers"
    error_message = "The consumer must not be public"
  }
  assert {
    condition     = google_pubsub_subscription.push.dead_letter_policy[0].max_delivery_attempts == 5
    error_message = "Bad events must go to the dead-letter topic"
  }
  assert {
    condition     = alltrue([for job in google_cloud_scheduler_job.this : job.paused])
    error_message = "Schedules must start paused"
  }
}
