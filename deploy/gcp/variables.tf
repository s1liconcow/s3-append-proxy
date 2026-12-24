variable "project" {
  type = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zones" {
  description = "Three zones of the region that offer the machine type. Defaults to the first three."
  type        = list(string)
  default     = null
}

variable "ha" {
  description = "Three voters in three zones behind a load balancer, instead of one node."
  type        = bool
  default     = false
}

variable "local_ssd" {
  description = "Stage on a 375 GB local NVMe disk instead of a persistent disk. Faster, but its data is lost when the machine stops. See the README."
  type        = bool
  default     = false
}

variable "allowed_cidrs" {
  description = "Networks outside the VPC that may connect to port 8443. Empty keeps the service private."
  type        = list(string)
  default     = []
}

variable "machine_type" {
  description = "An x86 type that takes persistent disks and, for local_ssd, separately attached local disks."
  type        = string
  default     = "n2d-standard-2"
}

variable "disk_gib" {
  type    = number
  default = 50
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
