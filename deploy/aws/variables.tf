variable "region" {
  type    = string
  default = "us-east-1"
}

variable "ha" {
  description = "Three voters in three availability zones behind a load balancer, instead of one node."
  type        = bool
  default     = false
}

variable "local_ssd" {
  description = "Stage on the instance's own NVMe disk instead of an EBS volume. Faster, but its data is lost when the instance stops. See the README."
  type        = bool
  default     = false
}

variable "allowed_cidrs" {
  description = "Networks outside the VPC that may connect to port 8443. Empty keeps the service private."
  type        = list(string)
  default     = []
}

variable "instance_type" {
  description = "Defaults to m8g.large, or m8gd.large with local_ssd."
  type        = string
  default     = null
}

variable "disk_gib" {
  type    = number
  default = 50
}

variable "network_cidr" {
  description = "A /16 for the new VPC."
  type        = string
  default     = "10.87.0.0/16"
}

variable "destroy_data" {
  description = "Let `terraform destroy` delete a bucket that has objects."
  type        = bool
  default     = false
}
