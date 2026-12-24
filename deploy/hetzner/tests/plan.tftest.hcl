# Plans and applies against mocks. No account is needed, and nothing is created.
mock_provider "hcloud" {
  mock_resource "hcloud_primary_ip" {
    defaults = { id = "101", ip_address = "203.0.113.7" }
  }
  mock_resource "hcloud_network" {
    defaults = { id = "102" }
  }
  mock_resource "hcloud_firewall" {
    defaults = { id = "103" }
  }
  mock_resource "hcloud_placement_group" {
    defaults = { id = "104" }
  }
  mock_resource "hcloud_server" {
    defaults = { id = "105" }
  }
  mock_resource "hcloud_load_balancer" {
    defaults = { id = "106" }
  }
  mock_resource "hcloud_network_subnet" {
    defaults = { id = "102-10.87.0.0/24" }
  }
}

mock_provider "minio" {}

variables {
  hcloud_token  = "mock"
  s3_access_key = "mock"
  s3_secret_key = "mock"
}

run "single" {
  assert {
    condition     = length(hcloud_server.node) == 1 && length(hcloud_load_balancer.main) == 0 && output.url == "https://10.87.0.10:8443"
    error_message = "A single node is private and has no load balancer."
  }
  assert {
    condition     = length(hcloud_firewall.main.rule) == 0
    error_message = "No public port is open by default."
  }
}

run "ha_public" {
  variables {
    ha            = true
    locations     = ["nbg1", "fsn1", "hel1"]
    allowed_cidrs = ["198.51.100.0/24"]
  }
  assert {
    condition     = length(distinct([for n in hcloud_server.node : n.location])) == 3 && length(hcloud_load_balancer_target.node) == 3
    error_message = "Each voter needs a location of its own and a place behind the load balancer."
  }
  assert {
    condition     = output.url == "https://10.87.0.5:8443" && length(output.public_urls) == 3
    error_message = "The load balancer is private. Clients outside use the voters."
  }
  assert {
    condition     = length(nonsensitive(module.node.user_data["1"])) < 32768
    error_message = "Hetzner accepts 32 KiB of user data."
  }
}
