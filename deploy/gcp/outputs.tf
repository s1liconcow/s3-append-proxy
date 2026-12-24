output "url" {
  value = "https://${var.ha ? google_compute_address.service[0].address : local.public ? google_compute_address.node["1"].address : local.nodes["1"].address}:8443"
}

output "bucket" {
  value = "gs://${google_storage_bucket.main.name}"
}

output "shell" {
  description = "Open a shell on each node."
  value       = { for id, node in google_compute_instance.node : id => "gcloud compute ssh --tunnel-through-iap --project ${var.project} --zone ${node.zone} ${node.name}" }
}
