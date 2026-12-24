# Plans and applies against mocks. No account is needed, and nothing is created.
mock_provider "google" {
  mock_data "google_compute_zones" {
    defaults = { names = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"] }
  }
  mock_resource "google_compute_address" {
    defaults = { address = "203.0.113.7" }
  }
  mock_resource "google_service_account" {
    defaults = { email = "append-proxy@mock.iam.gserviceaccount.com" }
  }
}

variables {
  project = "mock-project"
}

run "single" {
  assert {
    condition     = length(google_compute_instance.node) == 1 && length(google_compute_disk.data) == 1 && length(google_compute_forwarding_rule.main) == 0
    error_message = "A single node needs one disk and no load balancer."
  }
  assert {
    condition     = output.url == "https://10.87.0.10:8443" && startswith(output.bucket, "gs://append-proxy-")
    error_message = "A single node is private and uses the native storage client."
  }
}

run "ha" {
  variables {
    ha = true
  }
  assert {
    condition     = length(distinct([for n in google_compute_instance.node : n.zone])) == 3 && length(google_compute_region_backend_service.main[0].backend) == 3
    error_message = "Each voter needs a zone of its own and a place behind the load balancer."
  }
  assert {
    condition     = google_compute_forwarding_rule.main[0].load_balancing_scheme == "INTERNAL"
    error_message = "The service is private by default."
  }
}

run "ha_local_ssd_public" {
  variables {
    ha            = true
    local_ssd     = true
    allowed_cidrs = ["198.51.100.0/24"]
  }
  assert {
    condition     = length(google_compute_disk.data) == 0 && length(google_compute_instance.node["2"].scratch_disk) == 1
    error_message = "Local disks replace the persistent disks."
  }
  assert {
    condition     = google_compute_forwarding_rule.main[0].load_balancing_scheme == "EXTERNAL" && output.url == "https://203.0.113.7:8443"
    error_message = "Clients use the public load balancer."
  }
}
