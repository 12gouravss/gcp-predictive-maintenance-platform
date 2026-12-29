output "dashboard_url" {
  value = google_cloud_run_v2_service.dashboard.uri
}

output "buckets" {
  value = { for zone, b in google_storage_bucket.zone : zone => b.name }
}
