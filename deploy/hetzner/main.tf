terraform {
  required_version = ">= 1.9"
  required_providers {
    hcloud = { source = "hetznercloud/hcloud", version = "~> 1.60" }
    minio  = { source = "aminueza/minio", version = "~> 3.6" }
    random = { source = "hashicorp/random", version = "~> 3.7" }
  }
}

provider "hcloud" {
  token = var.hcloud_token
}

# Hetzner has no API for buckets other than S3 itself.
provider "minio" {
  minio_server   = local.storage_host
  minio_user     = var.s3_access_key
  minio_password = var.s3_secret_key
  minio_region   = var.bucket_location
  minio_ssl      = true
}

locals {
  storage_host = "${var.bucket_location}.your-objectstorage.com"
  ids          = var.ha ? ["1", "2", "3"] : ["1"]
  public       = length(var.allowed_cidrs) > 0
  # Fixed addresses, so that voters and certificates know them in advance.
  nodes = {
    for index, id in local.ids : id => {
      location = var.locations[index % length(var.locations)]
      address  = cidrhost(var.network_cidr, 10 + index)
    }
  }
  service_address = cidrhost(var.network_cidr, 5)
}

# Network

resource "hcloud_network" "main" {
  name     = var.name
  ip_range = var.network_cidr
}

resource "hcloud_network_subnet" "main" {
  network_id   = hcloud_network.main.id
  type         = "cloud"
  network_zone = var.network_zone
  ip_range     = var.network_cidr
}

# This applies to public addresses. The private network has no firewall, so
# attach only servers to it that may reach the service.
resource "hcloud_firewall" "main" {
  name = var.name
  dynamic "rule" {
    for_each = local.public ? { 8443 = var.allowed_cidrs } : {}
    content {
      direction  = "in"
      protocol   = "tcp"
      port       = rule.key
      source_ips = rule.value
    }
  }
  dynamic "rule" {
    for_each = length(var.ssh_cidrs) > 0 ? { 22 = var.ssh_cidrs } : {}
    content {
      direction  = "in"
      protocol   = "tcp"
      port       = rule.key
      source_ips = rule.value
    }
  }
}

resource "hcloud_primary_ip" "node" {
  for_each    = local.nodes
  name        = "${var.name}-${each.key}"
  type        = "ipv4"
  location    = each.value.location
  auto_delete = false
}

# Bucket

resource "random_id" "bucket" {
  byte_length = 4
}

resource "minio_s3_bucket" "main" {
  bucket        = "${var.name}-${random_id.bucket.hex}"
  acl           = "private"
  force_destroy = var.destroy_data
}

# Nodes

module "node" {
  source = "../modules/node"
  nodes = {
    for id, node in local.nodes : id => {
      address = node.address
      names   = concat([hcloud_primary_ip.node[id].ip_address], var.ha ? [local.service_address] : [])
      device  = "" # The boot disk is local NVMe, and keeps its data when the server stops.
    }
  }
  env = {
    APPEND_S3_BUCKET      = minio_s3_bucket.main.bucket
    APPEND_S3_ENDPOINT    = "https://${local.storage_host}"
    APPEND_PREFIX         = var.prefix
    AWS_REGION            = var.bucket_location
    AWS_ACCESS_KEY_ID     = var.s3_access_key
    AWS_SECRET_ACCESS_KEY = var.s3_secret_key
  }
  append_args       = var.append_args
  source_repository = var.source_repository
  source_ref        = var.source_ref
  image             = var.image
}

# Keeps the voters on different physical hosts.
resource "hcloud_placement_group" "main" {
  name = var.name
  type = "spread"
}

resource "hcloud_server" "node" {
  for_each           = local.nodes
  name               = "${var.name}-${each.key}"
  location           = each.value.location
  server_type        = var.server_type
  image              = "ubuntu-24.04"
  ssh_keys           = var.ssh_keys
  placement_group_id = hcloud_placement_group.main.id
  firewall_ids       = [hcloud_firewall.main.id]
  user_data          = module.node.user_data[each.key]
  public_net {
    ipv4         = hcloud_primary_ip.node[each.key].id
    ipv6_enabled = false
  }
  network {
    network_id = hcloud_network.main.id
    ip         = each.value.address
  }
  lifecycle {
    # These would replace every voter, and its disk, at once.
    # Use `append-node upgrade` on one node after another instead.
    ignore_changes = [user_data, image, ssh_keys]
  }
  depends_on = [hcloud_network_subnet.main]
}

# One private address for three voters. Any voter forwards to the current
# leader. Hetzner's load balancers cannot limit who connects, so this one has
# no public address. Clients outside use the voters' own addresses.

resource "hcloud_load_balancer" "main" {
  count              = var.ha ? 1 : 0
  name               = var.name
  load_balancer_type = "lb11"
  location           = var.locations[0]
}

resource "hcloud_load_balancer_network" "main" {
  count                   = var.ha ? 1 : 0
  load_balancer_id        = hcloud_load_balancer.main[0].id
  subnet_id               = hcloud_network_subnet.main.id
  ip                      = local.service_address
  enable_public_interface = false
}

resource "hcloud_load_balancer_service" "main" {
  count            = var.ha ? 1 : 0
  load_balancer_id = hcloud_load_balancer.main[0].id
  protocol         = "tcp"
  listen_port      = 8443
  destination_port = 8443
  health_check {
    protocol = "http"
    port     = 8443
    interval = 5
    timeout  = 3
    retries  = 2
    http {
      path         = "/healthz"
      tls          = true
      status_codes = ["200"]
    }
  }
}

resource "hcloud_load_balancer_target" "node" {
  for_each         = var.ha ? local.nodes : {}
  type             = "server"
  load_balancer_id = hcloud_load_balancer.main[0].id
  server_id        = hcloud_server.node[each.key].id
  use_private_ip   = true
  depends_on       = [hcloud_load_balancer_network.main]
}
