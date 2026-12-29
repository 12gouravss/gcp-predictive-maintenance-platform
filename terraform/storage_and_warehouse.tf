data "google_project" "this" {}

resource "google_project_service" "api" {
  for_each = toset(["bigquery", "cloudscheduler", "dataproc", "pubsub", "run", "storage"])

  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false
}

# raw = the original file, processed = cleaned, curated = ready for the warehouse
resource "google_storage_bucket" "zone" {
  for_each = toset(["raw", "processed", "curated"])

  name                        = "${var.project}-${var.prefix}-${each.key}"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = each.key == "raw"
  }
}

resource "google_bigquery_dataset" "warehouse" {
  dataset_id = "ai4i_warehouse"
  location   = var.region
  depends_on = [google_project_service.api]
}

locals {
  schemas = "${path.module}/../sql/schemas"
  views   = "${path.module}/../sql/views"

  plain_tables = toset([
    "daily_machine_summary", "dim_date", "dim_failure_mode", "dim_machine",
    "dim_product_type", "dim_wear_band", "stg_fact_machine_cycle",
  ])
}

resource "google_bigquery_table" "plain" {
  for_each = local.plain_tables

  dataset_id = google_bigquery_dataset.warehouse.dataset_id
  table_id   = each.key
  schema     = file("${local.schemas}/${each.key}.json")
}

resource "google_bigquery_table" "fact" {
  dataset_id  = google_bigquery_dataset.warehouse.dataset_id
  table_id    = "fact_machine_cycle"
  description = "One row per machine cycle. Batch rows have no event_id, live rows have one."
  schema      = file("${local.schemas}/fact_machine_cycle.json")
  clustering  = ["machine_id", "product_type", "risk_level", "shift"]

  time_partitioning {
    type  = "DAY"
    field = "cycle_date"
  }
}

resource "google_bigquery_table" "view" {
  for_each = { for f in fileset(local.views, "*.sql") : trimsuffix(f, ".sql") => f }

  dataset_id          = google_bigquery_dataset.warehouse.dataset_id
  table_id            = each.key
  deletion_protection = false

  view {
    query          = file("${local.views}/${each.value}")
    use_legacy_sql = false
  }

  depends_on = [google_bigquery_table.fact, google_bigquery_table.plain]
}
