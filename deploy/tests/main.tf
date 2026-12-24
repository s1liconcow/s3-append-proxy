# Three voters for cluster.py, on the addresses of its Docker network.
module "node" {
  source = "../modules/node"
  nodes  = { for id in ["1", "2", "3"] : id => { address = "10.88.0.1${id}", names = ["10.88.0.5"], device = "" } }
  env = {
    APPEND_S3_BUCKET      = "append-rustfs-tests"
    APPEND_S3_ENDPOINT    = "http://10.88.0.200:9000"
    APPEND_PREFIX         = "v1"
    AWS_REGION            = "us-east-1"
    AWS_ACCESS_KEY_ID     = "append-rustfs-test"
    AWS_SECRET_ACCESS_KEY = "append-rustfs-test-secret"
  }
  append_args       = "--allow-http"
  source_repository = "unused"
  source_ref        = "unused"
  image             = "append-proxy:test"
}

output "user_data" {
  value     = module.node.user_data
  sensitive = true
}

output "bearer_token" {
  value     = module.node.bearer_token
  sensitive = true
}
