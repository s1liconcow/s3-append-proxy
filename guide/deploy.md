---
title: Deploy
description: Deploy S3 Append Proxy to AWS, Google Cloud, Hetzner, Fly.io or Cloudflare.
---
# Deploy

The folder [`deploy/`](../deploy/README.md) has a ready configuration for each provider. Each creates the machines, disks, private bucket, access rights, secrets and certificates.

> **Not yet proven in the cloud.** The container image has been tested with three voters on one machine, and the Terraform plans against mocks. None of this has run in a real cloud account so far. Try it with data that you can lose first.

## One node or three

| | One node | Three nodes |
| --- | --- | --- |
| Confirms a write when | It is on the disk | It is on two of three disks |
| A machine fails | The service stops until it is back | The service continues |
| A disk is lost | Writes that were not in the bucket are lost | Nothing is lost, but the cluster can never return to three |

You cannot turn one node into three later. If you expect to need three, start with three.

## AWS

You need Terraform 1.9 or newer and AWS credentials.

```sh
cd deploy/aws
terraform init
terraform apply -var ha=true
```

Leave out `-var ha=true` for one node. Three nodes run in three availability zones.

## Google Cloud

```sh
gcloud auth application-default login
gcloud services enable compute.googleapis.com --project PROJECT
cd deploy/gcp
terraform init
terraform apply -var project=PROJECT -var ha=true
```

Google accepts one write per second to the same object. Spread busy logs over several keys.

## Hetzner

Create an API token and S3 credentials in the Hetzner console first.

```sh
export TF_VAR_hcloud_token=... TF_VAR_s3_access_key=... TF_VAR_s3_secret_key=...
cd deploy/hetzner
terraform init
terraform apply -var ha=true
```

## Fly.io

```sh
deploy/fly/deploy.sh ha my-append-log iad
```

Use `single` in place of `ha` for one node. The service is at `https://my-append-log.fly.dev`, and its token is in `deploy/fly/my-append-log.token`.

## Cloudflare

```sh
deploy/cloudflare/deploy.sh my-append-log
```

This deploys a [Worker](cloudflare.md) and no servers.

## Connect

With Terraform, the service is only reachable from its private network. Allow other networks with `-var 'allowed_cidrs=["203.0.113.0/24"]'`. The deployment has its own certificate authority:

```sh
terraform output -raw ca_certificate > ca.crt
URL=$(terraform output -raw url) TOKEN=$(terraform output -raw bearer_token)
curl --cacert ca.crt "$URL/v1/objects/logs/example" -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: record-1' --data-binary 'hello '
```

Every interface can use this service. For example, mount the [filesystem](filesystem.md) on a machine in the network:

```sh
export S3AFS_PROXY=$URL S3AFS_PROXY_TOKEN=$TOKEN S3AFS_VOLUME=team SSL_CERT_FILE=$PWD/ca.crt
s3afs format
s3afs serve --mount /mnt/team
```

## Look after it

- The first start compiles the program on each machine, which took 6 minutes in a test. Set `-var image=` to use an image that you built.
- Upgrade one node at a time with `append-node upgrade REF`, and wait until it serves again.
- The Terraform state contains the secrets, so store it privately.
- `terraform destroy` removes everything but a bucket that still has data.

The [deployment reference](../deploy/README.md) covers disk choices, sizes, settings and removal for each provider.
