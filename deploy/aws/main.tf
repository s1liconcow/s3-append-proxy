terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}

provider "aws" {
  region = var.region
  default_tags { tags = { Deployment = var.name } }
}

data "aws_ec2_instance_type_offerings" "zones" {
  location_type = "availability-zone"
  filter {
    name   = "instance-type"
    values = [local.instance_type]
  }
}

data "aws_availability_zones" "standard" {
  state = "available"
  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"]
  }
}

data "aws_ec2_instance_type" "node" {
  instance_type = local.instance_type
}

data "aws_ssm_parameter" "ubuntu" {
  name = join("/", [
    "/aws/service/canonical/ubuntu/server/24.04/stable/current",
    contains(data.aws_ec2_instance_type.node.supported_architectures, "arm64") ? "arm64" : "amd64",
    "hvm/ebs-gp3/ami-id"
  ])
}

locals {
  instance_type = coalesce(var.instance_type, var.local_ssd ? "m8gd.large" : "m8g.large")
  zones         = sort(setintersection(data.aws_ec2_instance_type_offerings.zones.locations, data.aws_availability_zones.standard.names))
  ids           = var.ha ? ["1", "2", "3"] : ["1"]
  public        = length(var.allowed_cidrs) > 0
  # Fixed addresses, so that voters and certificates know them in advance.
  nodes = {
    for index, id in local.ids : id => {
      zone    = local.zones[index]
      subnet  = cidrsubnet(var.network_cidr, 8, index)
      address = cidrhost(cidrsubnet(var.network_cidr, 8, index), 10)
    }
  }
}

# Network

resource "aws_vpc" "main" {
  cidr_block           = var.network_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = var.name }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}

resource "aws_route_table" "main" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
}

resource "aws_subnet" "node" {
  for_each          = local.nodes
  vpc_id            = aws_vpc.main.id
  cidr_block        = each.value.subnet
  availability_zone = each.value.zone
  lifecycle {
    ignore_changes = [availability_zone] # The order of offerings can change.
  }
}

resource "aws_route_table_association" "node" {
  for_each       = local.nodes
  subnet_id      = aws_subnet.node[each.key].id
  route_table_id = aws_route_table.main.id
}

# Bucket traffic stays off the internet, and is free of transfer charges.
resource "aws_vpc_endpoint" "s3" {
  vpc_id          = aws_vpc.main.id
  service_name    = "com.amazonaws.${var.region}.s3"
  route_table_ids = [aws_route_table.main.id]
}

resource "aws_security_group" "node" {
  name_prefix = "${var.name}-"
  vpc_id      = aws_vpc.main.id
  ingress {
    description = "Voters and clients, over TLS"
    from_port   = 8443
    to_port     = 8443
    protocol    = "tcp"
    cidr_blocks = concat([var.network_cidr], var.allowed_cidrs)
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  lifecycle { create_before_destroy = true }
}

# Nodes need a public address to install packages. Nothing listens on it
# unless allowed_cidrs is set.
resource "aws_eip" "node" {
  for_each   = local.nodes
  domain     = "vpc"
  depends_on = [aws_internet_gateway.main]
}

resource "aws_eip_association" "node" {
  for_each      = local.nodes
  allocation_id = aws_eip.node[each.key].id
  instance_id   = aws_instance.node[each.key].id
}

# Bucket

resource "aws_s3_bucket" "main" {
  bucket_prefix = "${var.name}-"
  force_destroy = var.destroy_data
}

resource "aws_s3_bucket_public_access_block" "main" {
  bucket                  = aws_s3_bucket.main.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_iam_role" "node" {
  name_prefix = "${var.name}-"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "bucket" {
  role = aws_iam_role.node.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], Resource = "${aws_s3_bucket.main.arn}/*" },
      { Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.main.arn },
    ]
  })
}

# A shell through Session Manager, without SSH keys or an open port.
resource "aws_iam_role_policy_attachment" "shell" {
  role       = aws_iam_role.node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "node" {
  name_prefix = "${var.name}-"
  role        = aws_iam_role.node.name
}

# Nodes

module "node" {
  source = "../modules/node"
  nodes = {
    for id, node in local.nodes : id => {
      address = node.address
      names   = concat([aws_eip.node[id].public_ip], aws_lb.main[*].dns_name)
      device = (var.local_ssd
        ? "/dev/disk/by-id/nvme-Amazon_EC2_NVMe_Instance_Storage_*[0-9A-F]"
        : "/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_${replace(aws_ebs_volume.data[id].id, "-", "")}"
      )
    }
  }
  env = {
    APPEND_S3_BUCKET = aws_s3_bucket.main.bucket
    APPEND_PREFIX    = var.prefix
    AWS_REGION       = var.region
  }
  append_args       = var.append_args
  source_repository = var.source_repository
  source_ref        = var.source_ref
  image             = var.image
}

resource "aws_instance" "node" {
  for_each               = local.nodes
  ami                    = data.aws_ssm_parameter.ubuntu.insecure_value
  instance_type          = local.instance_type
  subnet_id              = aws_subnet.node[each.key].id
  private_ip             = each.value.address
  vpc_security_group_ids = [aws_security_group.node.id]
  iam_instance_profile   = aws_iam_instance_profile.node.name
  user_data_base64       = base64gzip(module.node.user_data[each.key])
  tags                   = { Name = "${var.name}-${each.key}" }
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  root_block_device {
    volume_type = "gp3"
    volume_size = 30
    encrypted   = true
  }
  lifecycle {
    # Either change would restart or replace all voters at once.
    # Use `append-node upgrade` on one node after another.
    ignore_changes = [ami, user_data_base64]
    precondition {
      condition     = !var.local_ssd || data.aws_ec2_instance_type.node.instance_storage_supported
      error_message = "local_ssd needs an instance type with instance storage, such as m8gd.large."
    }
  }
  depends_on = [aws_iam_role_policy.bucket, aws_route_table_association.node]
}

resource "aws_ebs_volume" "data" {
  for_each          = var.local_ssd ? {} : local.nodes
  availability_zone = aws_subnet.node[each.key].availability_zone
  type              = "gp3"
  size              = var.disk_gib
  encrypted         = true
  tags              = { Name = "${var.name}-${each.key}" }
}

resource "aws_volume_attachment" "data" {
  for_each    = aws_ebs_volume.data
  device_name = "/dev/sdf"
  volume_id   = each.value.id
  instance_id = aws_instance.node[each.key].id
}

# One address for three voters. Any voter forwards to the current leader.

resource "aws_lb" "main" {
  count                            = var.ha ? 1 : 0
  name_prefix                      = "append"
  load_balancer_type               = "network"
  internal                         = !local.public
  subnets                          = [for subnet in aws_subnet.node : subnet.id]
  security_groups                  = [aws_security_group.node.id]
  enable_cross_zone_load_balancing = true
}

resource "aws_lb_target_group" "main" {
  count                  = var.ha ? 1 : 0
  name_prefix            = "append"
  port                   = 8443
  protocol               = "TCP"
  vpc_id                 = aws_vpc.main.id
  connection_termination = true
  deregistration_delay   = 10
  health_check {
    protocol            = "HTTPS"
    path                = "/healthz"
    interval            = 5
    timeout             = 3
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb_listener" "main" {
  count             = var.ha ? 1 : 0
  load_balancer_arn = aws_lb.main[0].arn
  port              = 8443
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.main[0].arn
  }
}

resource "aws_lb_target_group_attachment" "node" {
  for_each         = var.ha ? local.nodes : {}
  target_group_arn = aws_lb_target_group.main[0].arn
  target_id        = aws_instance.node[each.key].id
}
