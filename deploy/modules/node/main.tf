# Configuration that is the same on every cloud: secrets, certificates between
# voters, and the cloud-init document that turns an Ubuntu machine into a node.
terraform {
  required_version = ">= 1.9"
  required_providers {
    random = { source = "hashicorp/random", version = "~> 3.7" }
    tls    = { source = "hashicorp/tls", version = "~> 4.1" }
  }
}

variable "nodes" {
  description = "Nodes by ID, starting at 1. One node, or three voters."
  type = map(object({
    address = string       # Private address that the other voters use.
    names   = list(string) # Further addresses and names that clients use.
    device  = string       # Pattern of the data disk's path. Empty: use the boot disk.
  }))
}

variable "env" {
  description = "Environment of append-proxy: the bucket, prefix, region and credentials."
  type        = map(string)
}

variable "append_args" {
  type = string
}

variable "source_repository" {
  type = string
}

variable "source_ref" {
  type = string
}

variable "image" {
  type = string
}

locals {
  replicated = length(var.nodes) > 1
  peers      = join(",", [for id, node in var.nodes : "${id}=https://${node.address}:8443"])
  build      = "${var.source_repository}#${var.source_ref}"
}

resource "random_password" "bearer" {
  length  = 48
  special = false
}

resource "random_password" "raft" {
  length  = 48
  special = false
}

resource "tls_private_key" "ca" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_self_signed_cert" "ca" {
  private_key_pem       = tls_private_key.ca.private_key_pem
  is_ca_certificate     = true
  validity_period_hours = 87600
  allowed_uses          = ["cert_signing", "crl_signing"]
  subject {
    common_name = "append-proxy deployment"
  }
}

resource "tls_private_key" "node" {
  for_each    = var.nodes
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_cert_request" "node" {
  for_each        = var.nodes
  private_key_pem = tls_private_key.node[each.key].private_key_pem
  ip_addresses    = [for name in concat([each.value.address], each.value.names) : name if can(cidrhost("${name}/32", 0))]
  dns_names       = concat(["append-proxy"], [for name in each.value.names : name if !can(cidrhost("${name}/32", 0))])
  subject {
    common_name = "append-proxy"
  }
}

resource "tls_locally_signed_cert" "node" {
  for_each              = var.nodes
  cert_request_pem      = tls_cert_request.node[each.key].cert_request_pem
  ca_private_key_pem    = tls_private_key.ca.private_key_pem
  ca_cert_pem           = tls_self_signed_cert.ca.cert_pem
  validity_period_hours = 87600
  allowed_uses          = ["digital_signature", "server_auth"]
}

locals {
  files = {
    for id, node in var.nodes : id => {
      "/etc/append/node.env" = join("\n", [
        for name, value in merge(
          var.env,
          {
            APPEND_BEARER_TOKEN = random_password.bearer.result
            APPEND_ARGS         = var.append_args
            NODE_ID             = id
            TLS_DIR             = "/etc/append/tls"
          },
          local.replicated ? {
            APPEND_RAFT_TOKEN = random_password.raft.result
            RAFT_PEERS        = local.peers
          } : {}
        ) : "${name}=${value}"
      ])
      "/etc/append/tls/ca.crt"   = tls_self_signed_cert.ca.cert_pem
      "/etc/append/tls/node.crt" = tls_locally_signed_cert.node[id].cert_pem
      "/etc/append/tls/node.key" = tls_private_key.node[id].private_key_pem
      "/etc/append/release"      = var.image != "" ? "image ${var.image}" : "build ${local.build}"
      "/etc/append/device"       = node.device
    }
  }
}

output "user_data" {
  description = "cloud-init document by node ID."
  sensitive   = true
  value = {
    for id, files in local.files : id => join("\n", ["#cloud-config", yamlencode({
      write_files = concat(
        [for path, content in files : {
          path        = path
          permissions = "0600"
          encoding    = "b64"
          content     = base64encode("${chomp(content)}\n")
        }],
        [
          {
            path        = "/usr/local/sbin/append-node"
            permissions = "0755"
            encoding    = "b64"
            content     = filebase64("${path.module}/append-node.sh")
          },
          {
            path        = "/etc/systemd/system/append-node.service"
            permissions = "0644"
            encoding    = "b64"
            content     = filebase64("${path.module}/append-node.service")
          },
        ]
      )
      runcmd = [["systemctl", "daemon-reload"], ["systemctl", "enable", "--now", "--no-block", "append-node"]]
    })])
  }
}

output "bearer_token" {
  sensitive = true
  value     = random_password.bearer.result
}

output "ca_certificate" {
  value = tls_self_signed_cert.ca.cert_pem
}
