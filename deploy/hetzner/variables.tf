variable "hcloud_token" {
  description = "API token of the project, with write access."
  type        = string
  sensitive   = true
}

variable "s3_access_key" {
  description = "S3 credentials from the same project's Security page. Hetzner has no API to create them."
  type        = string
  sensitive   = true
}

variable "s3_secret_key" {
  type      = string
  sensitive = true
}

variable "ha" {
  description = "Three voters on different hosts behind a load balancer, instead of one node."
  type        = bool
  default     = false
}

variable "locations" {
  description = "One location, or one for each voter in the same network zone. Several survive the loss of a site, but every write then crosses between sites."
  type        = list(string)
  default     = ["nbg1"]
  validation {
    condition     = length(var.locations) > 0 && length(var.locations) <= 3
    error_message = "Name one to three locations."
  }
}

variable "network_zone" {
  type    = string
  default = "eu-central"
}

variable "bucket_location" {
  type    = string
  default = "nbg1"
}

variable "server_type" {
  description = "Types differ between locations. The image build needs 4 GB of memory or more."
  type        = string
  default     = "cpx32"
}

variable "allowed_cidrs" {
  description = "Networks outside the private network that may connect to port 8443. Empty keeps the service private."
  type        = list(string)
  default     = []
}

variable "ssh_keys" {
  description = "Names of the SSH keys to install."
  type        = list(string)
  default     = []
}

variable "ssh_cidrs" {
  description = "Networks that may connect with SSH."
  type        = list(string)
  default     = []
}

variable "network_cidr" {
  type    = string
  default = "10.87.0.0/24"
}

variable "destroy_data" {
  description = "Let `terraform destroy` delete a bucket that has objects."
  type        = bool
  default     = false
}
