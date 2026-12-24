# Plans and applies against mocks. No account is needed, and nothing is created.
mock_provider "aws" {
  mock_data "aws_ec2_instance_type_offerings" {
    defaults = { locations = ["us-east-1a", "us-east-1b", "us-east-1c", "us-east-1d"] }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["us-east-1b", "us-east-1c", "us-east-1d", "us-east-1e"] }
  }
  mock_data "aws_ec2_instance_type" {
    defaults = { supported_architectures = ["arm64"], instance_storage_supported = true }
  }
  mock_resource "aws_ebs_volume" {
    defaults = { id = "vol-0123456789abcdef0" }
  }
  mock_resource "aws_eip" {
    defaults = { public_ip = "203.0.113.7" }
  }
  mock_resource "aws_iam_policy" {
    defaults = { arn = "arn:aws:iam::123456789012:policy/mock" }
  }
  mock_resource "aws_lb" {
    defaults = { arn = "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/net/mock/1", dns_name = "mock.elb.amazonaws.com" }
  }
  mock_resource "aws_lb_target_group" {
    defaults = { arn = "arn:aws:elasticloadbalancing:us-east-1:123456789012:targetgroup/mock/1" }
  }
}

run "single" {
  assert {
    condition     = length(aws_instance.node) == 1 && length(aws_ebs_volume.data) == 1 && length(aws_lb.main) == 0
    error_message = "A single node needs one disk and no load balancer."
  }
  assert {
    condition     = output.url == "https://10.87.0.10:8443" && !strcontains(nonsensitive(module.node.user_data["1"]), "0.0.0.0")
    error_message = "A single node is private by default."
  }
  assert {
    condition     = strcontains(base64decode([for f in yamldecode(module.node.user_data["1"]).write_files : f.content if f.path == "/etc/append/device"][0]), "Store_vol0123456789abcdef0")
    error_message = "The node must find its volume by ID."
  }
}

run "ha" {
  variables {
    ha            = true
    allowed_cidrs = ["198.51.100.0/24"]
  }
  assert {
    condition     = length(distinct([for s in aws_subnet.node : s.availability_zone])) == 3
    error_message = "Each voter needs a zone of its own."
  }
  assert {
    condition     = output.url == "https://mock.elb.amazonaws.com:8443" && !aws_lb.main[0].internal
    error_message = "Clients use the public load balancer."
  }
  assert {
    condition     = strcontains(base64decode([for f in yamldecode(module.node.user_data["2"]).write_files : f.content if f.path == "/etc/append/node.env"][0]), "RAFT_PEERS=1=https://10.87.0.10:8443,2=https://10.87.1.10:8443,3=https://10.87.2.10:8443\n")
    error_message = "Voters must know each other."
  }
  assert {
    condition     = length(base64gzip(module.node.user_data["1"])) < 16384 * 4 / 3
    error_message = "EC2 accepts 16 KiB of user data."
  }
}

run "ha_local_ssd" {
  variables {
    ha        = true
    local_ssd = true
  }
  assert {
    condition     = length(aws_ebs_volume.data) == 0 && aws_instance.node["3"].instance_type == "m8gd.large" && aws_lb.main[0].internal
    error_message = "Local disks replace the volumes."
  }
}
