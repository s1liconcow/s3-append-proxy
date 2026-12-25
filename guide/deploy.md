---
title: Choose a cloud
description: Put S3 Append Proxy online with AWS, Google Cloud, Hetzner, Fly.io or Cloudflare.
---
# Choose a cloud

Each setup creates everything for you: machines, disks, private storage, passwords and encryption.

## One machine or three?

- **One machine** is simple and costs the least.
- **Three machines** keep working when one breaks. Each change is on two disks before you get the reply.

Choose three from the start if other people depend on it. In the commands below, `-var ha=true` means three machines. Leave it out for one.

Run all commands in the `s3-append-proxy` folder from [Get started](getting-started.md).

## AWS

Install [Terraform](https://developer.hashicorp.com/terraform/install), a tool that sets up cloud machines, and [sign in to AWS](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-getting-started.html). Then:

```sh
cd deploy/aws
terraform init
terraform apply -var ha=true
```

Terraform lists what it will create. Type `yes` to go ahead. Then [connect](#connect).

## Google Cloud

Install [Terraform](https://developer.hashicorp.com/terraform/install) and the [Google Cloud tools](https://cloud.google.com/sdk/docs/install). Use the name of your project for `PROJECT`:

```sh
gcloud auth application-default login
gcloud services enable compute.googleapis.com --project PROJECT
cd deploy/gcp
terraform init
terraform apply -var project=PROJECT -var ha=true
```

Then [connect](#connect).

## Hetzner

Install [Terraform](https://developer.hashicorp.com/terraform/install). In the Hetzner console, create an API token and [S3 keys](https://docs.hetzner.com/storage/object-storage/getting-started/generating-s3-keys/) in the same project. Then:

```sh
export TF_VAR_hcloud_token=... TF_VAR_s3_access_key=... TF_VAR_s3_secret_key=...
cd deploy/hetzner
terraform init
terraform apply -var ha=true
```

Then [connect](#connect).

## Fly.io

Install [flyctl](https://fly.io/docs/flyctl/install/) and sign in. Choose a name and a [region](https://fly.io/docs/reference/regions/), here `iad` for Virginia:

```sh
deploy/fly/deploy.sh ha my-append-log iad
```

`ha` means three machines. Use `single` for one. Your address is `https://my-append-log.fly.dev`, and your token is in `deploy/fly/my-append-log.token`.

## Cloudflare

```sh
deploy/cloudflare/deploy.sh my-files
```

This one runs without machines. See the [Cloudflare guide](cloudflare.md).

## Connect

On AWS, Google Cloud and Hetzner, the service is private to its own network. Let your office or another network in by adding its addresses to the `terraform apply` command, for example `-var 'allowed_cidrs=["203.0.113.0/24"]'`.

In the same folder, get the address, the token and the certificate, which proves that you talk to the right server:

```sh
terraform output -raw ca_certificate > ca.crt
URL=$(terraform output -raw url) TOKEN=$(terraform output -raw bearer_token)
```

Add to your first file:

```sh
curl --cacert ca.crt "$URL/v1/objects/logs/example" -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: record-1' --data-binary 'hello '
```

Open a [shared folder](filesystem.md) on it:

```sh
export S3AFS_PROXY=$URL S3AFS_PROXY_TOKEN=$TOKEN SSL_CERT_FILE=$PWD/ca.crt
s3afs serve --volume team --create --mount /mnt/team
```

## Remove it

```sh
terraform destroy
```

This removes the machines and their disks. Your cloud storage stays as long as it has files in it.

Engineers find sizes, disk types and upgrades in the [technical reference](../deploy/README.md).
