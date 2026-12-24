terraform {
  required_version = ">= 1.9"
  required_providers {
    google = { source = "hashicorp/google", version = ">= 7.0, < 9.0" }
    random = { source = "hashicorp/random", version = "~> 3.7" }
  }
}

provider "google" {
  project = var.project
  region  = var.region
}

data "google_compute_zones" "available" {
  region = var.region
}

locals {
  zones = coalesce(var.zones, slice(sort(data.google_compute_zones.available.names), 0, 3))
  ids   = var.ha ? ["1", "2", "3"] : ["1"]
  # Fixed addresses, so that voters and certificates know them in advance.
  nodes = {
    for index, id in local.ids : id => {
      zone    = local.zones[index]
      address = cidrhost(var.network_cidr, 10 + index)
    }
  }
  public = length(var.allowed_cidrs) > 0
}

resource "google_project_service" "main" {
  for_each           = toset(["compute.googleapis.com", "iam.googleapis.com", "storage.googleapis.com"])
  service            = each.value
  disable_on_destroy = false
}

# Network

resource "google_compute_network" "main" {
  name                    = var.name
  auto_create_subnetworks = false
  depends_on              = [google_project_service.main]
}

resource "google_compute_subnetwork" "main" {
  name                     = var.name
  network                  = google_compute_network.main.id
  region                   = var.region
  ip_cidr_range            = var.network_cidr
  private_ip_google_access = true
}

resource "google_compute_firewall" "service" {
  name    = "${var.name}-service"
  network = google_compute_network.main.id
  # The last four ranges send the load balancers' health checks.
  source_ranges = concat([var.network_cidr], var.allowed_cidrs, ["35.191.0.0/16", "130.211.0.0/22", "209.85.152.0/22", "209.85.204.0/22"])
  target_tags   = [var.name]
  allow {
    protocol = "tcp"
    ports    = ["8443"]
  }
}

# SSH only through Identity-Aware Proxy, which checks the caller's Google account.
resource "google_compute_firewall" "shell" {
  name          = "${var.name}-shell"
  network       = google_compute_network.main.id
  source_ranges = ["35.235.240.0/20"]
  target_tags   = [var.name]
  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}

# Nodes need a public address to install packages.
resource "google_compute_address" "node" {
  for_each   = local.nodes
  name       = "${var.name}-node-${each.key}"
  region     = var.region
  depends_on = [google_project_service.main]
}

resource "google_compute_address" "service" {
  count        = var.ha ? 1 : 0
  name         = "${var.name}-service"
  region       = var.region
  address_type = local.public ? "EXTERNAL" : "INTERNAL"
  subnetwork   = local.public ? null : google_compute_subnetwork.main.id
  purpose      = local.public ? null : "GCE_ENDPOINT"
  depends_on   = [google_project_service.main]
}

# Bucket

resource "random_id" "bucket" {
  byte_length = 4
}

resource "google_storage_bucket" "main" {
  name                        = "${var.name}-${random_id.bucket.hex}"
  location                    = var.region
  force_destroy               = var.destroy_data
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  # The service replaces small root objects all the time. Keeping each deleted
  # version for a week would cost far more than the data.
  soft_delete_policy {
    retention_duration_seconds = 0
  }
  depends_on = [google_project_service.main]
}

resource "google_service_account" "node" {
  account_id = var.name
  depends_on = [google_project_service.main]
}

resource "google_storage_bucket_iam_member" "node" {
  bucket = google_storage_bucket.main.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.node.email}"
}

# Nodes

module "node" {
  source = "../modules/node"
  nodes = {
    for id, node in local.nodes : id => {
      address = node.address
      names   = concat([google_compute_address.node[id].address], google_compute_address.service[*].address)
      device  = var.local_ssd ? "/dev/disk/by-id/google-local-nvme-ssd-0" : "/dev/disk/by-id/google-data"
    }
  }
  env = {
    # gs:// selects the native client. Google's S3-compatible API has no
    # conditional writes on ETags, which the append protocol needs.
    APPEND_S3_BUCKET = "gs://${google_storage_bucket.main.name}"
    APPEND_PREFIX    = var.prefix
    # Google accepts about one write per second to the same object, so an
    # object's appends must reach the bucket in larger batches.
    APPEND_DRAIN_BATCH_RECORDS = "256"
  }
  append_args       = var.append_args
  source_repository = var.source_repository
  source_ref        = var.source_ref
  image             = var.image
}

resource "google_compute_disk" "data" {
  for_each = var.local_ssd ? {} : local.nodes
  name     = "${var.name}-data-${each.key}"
  zone     = each.value.zone
  type     = "pd-ssd"
  size     = var.disk_gib
  lifecycle {
    ignore_changes = [zone] # The list of zones can change.
  }
  depends_on = [google_project_service.main]
}

resource "google_compute_instance" "node" {
  for_each     = local.nodes
  name         = "${var.name}-${each.key}"
  zone         = each.value.zone
  machine_type = var.machine_type
  tags         = [var.name]
  metadata = {
    user-data      = module.node.user_data[each.key]
    enable-oslogin = "TRUE"
  }
  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = 30
      type  = "pd-balanced"
    }
  }
  dynamic "attached_disk" {
    for_each = var.local_ssd ? [] : [1]
    content {
      source      = google_compute_disk.data[each.key].id
      device_name = "data"
    }
  }
  dynamic "scratch_disk" {
    for_each = var.local_ssd ? [1] : []
    content {
      interface = "NVME"
    }
  }
  network_interface {
    subnetwork = google_compute_subnetwork.main.id
    network_ip = each.value.address
    access_config {
      nat_ip = google_compute_address.node[each.key].address
    }
  }
  service_account {
    email  = google_service_account.node.email
    scopes = ["cloud-platform"]
  }
  shielded_instance_config {
    enable_secure_boot = true
  }
  lifecycle {
    # Use `append-node upgrade` on one node after another instead.
    ignore_changes = [zone, metadata, boot_disk[0].initialize_params[0].image]
  }
  depends_on = [google_storage_bucket_iam_member.node]
}

# One address for three voters. Any voter forwards to the current leader.

resource "google_compute_instance_group" "node" {
  for_each  = var.ha ? local.nodes : {}
  name      = "${var.name}-${each.key}"
  zone      = google_compute_instance.node[each.key].zone
  instances = [google_compute_instance.node[each.key].self_link]
}

resource "google_compute_region_health_check" "main" {
  count               = var.ha ? 1 : 0
  name                = var.name
  region              = var.region
  check_interval_sec  = 5
  timeout_sec         = 3
  healthy_threshold   = 2
  unhealthy_threshold = 2
  https_health_check {
    port         = 8443
    request_path = "/healthz"
  }
  depends_on = [google_project_service.main]
}

resource "google_compute_region_backend_service" "main" {
  count                 = var.ha ? 1 : 0
  name                  = var.name
  region                = var.region
  protocol              = "TCP"
  load_balancing_scheme = local.public ? "EXTERNAL" : "INTERNAL"
  health_checks         = [google_compute_region_health_check.main[0].id]
  dynamic "backend" {
    for_each = google_compute_instance_group.node
    content {
      group          = backend.value.id
      balancing_mode = "CONNECTION"
    }
  }
}

resource "google_compute_forwarding_rule" "main" {
  count                 = var.ha ? 1 : 0
  name                  = var.name
  region                = var.region
  load_balancing_scheme = local.public ? "EXTERNAL" : "INTERNAL"
  backend_service       = google_compute_region_backend_service.main[0].id
  ip_address            = google_compute_address.service[0].address
  ip_protocol           = "TCP"
  ports                 = ["8443"]
  network               = local.public ? null : google_compute_network.main.id
  subnetwork            = local.public ? null : google_compute_subnetwork.main.id
  allow_global_access   = local.public ? null : true
}
