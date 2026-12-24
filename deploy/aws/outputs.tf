output "url" {
  value = "https://${var.ha ? aws_lb.main[0].dns_name : local.public ? aws_eip.node["1"].public_ip : local.nodes["1"].address}:8443"
}

output "bucket" {
  value = aws_s3_bucket.main.bucket
}

output "shell" {
  description = "Open a shell on each node."
  value       = { for id, instance in aws_instance.node : id => "aws ssm start-session --region ${var.region} --target ${instance.id}" }
}
