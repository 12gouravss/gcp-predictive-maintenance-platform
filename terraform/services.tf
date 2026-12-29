# One identity per job, each with only the rights it needs
resource "google_service_account" "this" {
  for_each = {
    consumer  = "Writes events to the warehouse"
    dashboard = "Reads the warehouse, nothing else"
    invoker   = "Lets Pub/Sub and the scheduler call the consumer"
  }

  account_id   = "${var.prefix}-${each.key}-sa"
  display_name = each.value
}

locals {
  account = { for name, sa in google_service_account.this : name => "serviceAccount:${sa.email}" }
}

resource "google_bigquery_dataset_iam_member" "warehouse" {
  for_each = {
    consumer  = "roles/bigquery.dataEditor"
    dashboard = "roles/bigquery.dataViewer"
  }

  dataset_id = google_bigquery_dataset.warehouse.dataset_id
  role       = each.value
  member     = local.account[each.key]
}

resource "google_project_iam_member" "run_queries" {
  for_each = toset(["consumer", "dashboard"])

  project = var.project
  role    = "roles/bigquery.jobUser"
  member  = local.account[each.key]
}

resource "google_cloud_run_v2_service" "consumer" {
  name                = "${var.prefix}-consumer"
  location            = var.region
  deletion_protection = false

  template {
    service_account = google_service_account.this["consumer"].email
    timeout         = "300s"

    scaling {
      max_instance_count = 3
    }

    containers {
      image = var.consumer_image

      resources {
        limits = { cpu = "1000m", memory = "512Mi" }
      }

      env {
        name  = "GCP_PROJECT"
        value = var.project
      }
      env {
        name  = "PUBSUB_TOPIC"
        value = google_pubsub_topic.events.name
      }
    }
  }

  depends_on = [google_project_service.api]
}

resource "google_cloud_run_v2_service" "dashboard" {
  name                = "${var.prefix}-dashboard"
  location            = var.region
  deletion_protection = false

  template {
    service_account  = google_service_account.this["dashboard"].email
    timeout          = "3600s"
    session_affinity = true

    scaling {
      max_instance_count = 2
    }

    containers {
      image = var.dashboard_image

      resources {
        limits = { cpu = "1000m", memory = "1Gi" }
      }

      env {
        name  = "GCP_PROJECT"
        value = var.project
      }
    }
  }

  depends_on = [google_project_service.api]
}

# The consumer is not public: only the invoker may call it. The dashboard is open to everyone.
resource "google_cloud_run_v2_service_iam_member" "call_consumer" {
  name     = google_cloud_run_v2_service.consumer.name
  location = var.region
  role     = "roles/run.invoker"
  member   = local.account["invoker"]
}

resource "google_cloud_run_v2_service_iam_member" "open_dashboard" {
  name     = google_cloud_run_v2_service.dashboard.name
  location = var.region
  role     = "roles/run.invoker"
  member   = "allUsers"
}
