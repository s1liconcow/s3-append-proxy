# These settings are the same for every provider.
variable "name" {
  type    = string
  default = "append-proxy"
}

variable "prefix" {
  description = "Namespace in the bucket. A deployment that starts with empty disks needs a new one."
  type        = string
  default     = "v1"
}

variable "append_args" {
  description = "Further options of append-proxy, such as --local-state-bytes 268435456."
  type        = string
  default     = ""
}

variable "source_repository" {
  type    = string
  default = "https://github.com/s1liconcow/s3-append-proxy.git"
}

variable "source_ref" {
  description = "Branch, tag or commit that nodes build on their first start."
  type        = string
  default     = "main"
}

variable "image" {
  description = "Pull this image, built from deploy/image/Dockerfile, instead of building it on each node."
  type        = string
  default     = ""
}

output "bearer_token" {
  value     = module.node.bearer_token
  sensitive = true
}

output "ca_certificate" {
  description = "Clients verify the service with this certificate."
  value       = module.node.ca_certificate
}
