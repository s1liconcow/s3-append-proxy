output "url" {
  description = "Inside the private network, or the node's public address if allowed_cidrs is set and there is one node."
  value       = "https://${var.ha ? local.service_address : local.public ? hcloud_primary_ip.node["1"].ip_address : local.nodes["1"].address}:8443"
}

output "public_urls" {
  description = "Any voter accepts all requests. Clients should try another if one is down."
  value       = local.public ? [for id, _ in local.nodes : "https://${hcloud_primary_ip.node[id].ip_address}:8443"] : []
}

output "bucket" {
  value = minio_s3_bucket.main.bucket
}

output "shell" {
  description = "Open a shell on each node. Needs ssh_keys and ssh_cidrs."
  value       = { for id, _ in local.nodes : id => "ssh root@${hcloud_primary_ip.node[id].ip_address}" }
}
