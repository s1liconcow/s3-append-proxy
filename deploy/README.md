# Deploy

Each configuration creates everything it needs: machines, disks, a private bucket, access rights, secrets and certificates. An append is acknowledged from disk and reaches the bucket in the background.

| Provider | One node | HA | Appends are staged on |
| --- | --- | --- | --- |
| [AWS](#aws) | `terraform apply` | `-var ha=true` | EBS gp3, or instance NVMe with `-var local_ssd=true` |
| [Google Cloud](#google-cloud) | `terraform apply` | `-var ha=true` | Persistent SSD, or Local SSD with `-var local_ssd=true` |
| [Hetzner](#hetzner) | `terraform apply` | `-var ha=true` | The server's local NVMe |
| [Fly.io](#flyio) | `deploy.sh single` | `deploy.sh ha` | Fly Volume, local NVMe |
| [Cloudflare](#cloudflare) | `deploy.sh` | Always replicated | Durable Object SQLite |
| [Vercel](#vercel) | None | None | No suitable disk |

**HA** runs three voters. An append is acknowledged when two have it on disk, and the service continues when one voter is lost. Moving a single node to HA needs a new deployment, because the set of voters is fixed.

**Tested so far:** the container image with three voters, a lost voter and an erased disk, against RustFS on one machine. The Terraform plans ran against mocks of each cloud. Nothing here has been deployed to a real account yet, and `gs://` buckets have only been tested against an emulator.

## Choose a disk

What happens to a disk when its machine stops matters more than its speed, because a voter [cannot be replaced](../docs/local-tier.md#ha-with-independently-replicated-shards) once its disk is gone.

| Disk | Reboot | Machine stopped | Host fails |
| --- | --- | --- | --- |
| EBS, Google persistent disk | Kept | Kept | Kept. Another machine can attach it |
| AWS instance NVMe | Kept | **Lost** | **Lost** |
| Google Local SSD | Kept | **Lost** by default | Usually **lost** |
| Hetzner local NVMe | Kept | Kept | Can be lost |
| Fly Volume | Kept | Kept | Can be lost |

- With **one node**, losing the disk loses the acknowledged appends that had not reached the bucket.
- With **HA**, losing one disk loses nothing, but the cluster then runs on two voters for good and stops if either fails. Start a new deployment and copy the objects.

`local_ssd` is therefore off by default. Use it with HA, when the lower latency is worth rebuilding the cluster after a host failure.

Before every start a node checks that the bucket honors conditional writes and that its disk is the one it used before. A voter whose disk was erased refuses to start, because it could otherwise vote against appends that it had already confirmed.

## AWS

Needs [Terraform](https://developer.hashicorp.com/terraform/install) 1.9 or later and AWS credentials.

```bash
cd deploy/aws
terraform init
terraform apply -var ha=true
```

HA puts the voters in three availability zones behind a network load balancer. The nodes reach the bucket with an instance role, so there are no stored keys.

## Google Cloud

```bash
gcloud auth application-default login
gcloud services enable compute.googleapis.com --project PROJECT
cd deploy/gcp
terraform init
terraform apply -var project=PROJECT -var ha=true
```

- The bucket is used through Google's own API, as `gs://NAME`. Its S3-compatible API has [no ETag conditions for writes](https://docs.cloud.google.com/storage/docs/request-preconditions), so the proxy cannot use it safely.
- **One busy object drains slowly.** Google accepts [one write per second to the same object](https://docs.cloud.google.com/storage/quotas). This configuration therefore moves up to 256 appends to the bucket at once. A single log with a higher sustained rate fills its staging space, and appends to it fail with status 507 until it drains. Spread such a load over several keys.

## Hetzner

Create an API token and [S3 credentials](https://docs.hetzner.com/storage/object-storage/getting-started/generating-s3-keys/) in the same project first. Hetzner has no API for the latter.

```bash
export TF_VAR_hcloud_token=... TF_VAR_s3_access_key=... TF_VAR_s3_secret_key=...
cd deploy/hetzner
terraform init
terraform apply -var ha=true
```

- Voters run on different hosts of one location. Add `-var 'locations=["nbg1","fsn1","hel1"]'` to survive the loss of a site, at the cost of slower writes.
- Server types differ between locations and are sometimes sold out. Choose another with `-var server_type=`.
- The load balancer is only reachable from the private network, because it cannot restrict who connects.
- Keep the bucket unversioned. Hetzner lists conditional writes on versioned buckets among the [exceptions](https://docs.hetzner.com/storage/object-storage/supported-actions/) to its S3 support.

## Fly.io

For an interactive SQLite app, see the [three-node recovery demo](fly/sqlite/README.md).
It runs a writer next to each voter and can stop and restart a voter while the other two modify the database.

Needs [flyctl](https://fly.io/docs/flyctl/install/), signed in, and `openssl`. The bucket comes from Tigris.

```bash
deploy/fly/deploy.sh ha my-append-log iad
```

- The service is public at `https://APP.fly.dev` and requires the token in `deploy/fly/APP.token`.
- All voters stay in one region. The default Tigris bucket is only [strongly consistent within a region](https://www.tigrisdata.com/docs/concepts/consistency/).
- Run the same command again to update. It replaces one voter at a time. Always use the script, since a plain `fly deploy` loses its settings.

## Cloudflare

Needs Rust, Node.js and `openssl`.

```bash
deploy/cloudflare/deploy.sh my-append-log
```

This deploys the [Worker](../docs/cloudflare-r2.md), not the container. A Durable Object keeps each append in SQLite until it is in R2. Cloudflare confirms a write once [three of five other machines](https://blog.cloudflare.com/sqlite-in-durable-objects) have it, so there is no separate HA option. The Worker has the append API with lower limits, such as 1 MiB per append.

Cloudflare Containers would run the image, but their [disk is erased](https://developers.cloudflare.com/containers/faq/) whenever a container sleeps or moves.

## Vercel

There is no configuration for Vercel. Its [Drives](https://vercel.com/docs/drives) have NVMe-speed writes, but do not fit a server that acknowledges writes from disk:

- They attach only to Sandboxes, which stop after [24 hours at most](https://vercel.com/kb/guide/vercel-sandbox-duration-and-persistence).
- The documentation does not say that `fsync` makes data durable. It tells you to stop the writer to save its changes.

Applications on Vercel can use any of the other deployments over HTTPS.

## Connect

The Terraform configurations keep the service inside the new private network. Add `-var 'allowed_cidrs=["203.0.113.0/24"]'` to let other networks in. They use a certificate authority of their own:

```bash
terraform output -raw ca_certificate > ca.crt
URL=$(terraform output -raw url) TOKEN=$(terraform output -raw bearer_token)
curl --cacert ca.crt "$URL/v1/objects/logs/example" -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: record-1' --data-binary 'hello '
```

On any machine that can connect, `s3afs` mounts the [shared filesystem](../docs/filesystem.md) from the same service:

```bash
export S3AFS_PROXY=$URL S3AFS_PROXY_TOKEN=$TOKEN S3AFS_VOLUME=team SSL_CERT_FILE=$PWD/ca.crt
s3afs format
s3afs serve --mount /mnt/team
```

`terraform output shell` prints a command for a shell on each node. Read the log there with `journalctl -u append-node`.

## Operate

- **First start.** Each node compiles the image from `source_ref`, `main` by default. That took 6 minutes with 2 CPU cores and 4 GB of memory. Push an image built from [`deploy/image/Dockerfile`](image/Dockerfile) to a registry and set `-var image=` to skip it.
- **Upgrade** Terraform nodes one at a time. Run `append-node upgrade REF` as root on one, wait until it serves again, then go to the next. `terraform apply` leaves running nodes alone, because it would replace all voters at once.
- **Settings.** `-var append_args="--local-state-bytes 268435456"` passes options to `append-proxy`. They apply to new nodes only, and all voters must have the same limits.
- **Secrets** are in the Terraform state and in each machine's user data. Keep the state private.
- **Remove** a deployment with `terraform destroy`. It refuses to delete a bucket that has objects unless `destroy_data=true` was applied before. It does delete the disks, including appends that have not reached the bucket.

## Test

```bash
for cloud in aws gcp hetzner; do (cd deploy/$cloud && terraform init && terraform test); done
docker build -f deploy/image/Dockerfile -t append-proxy:test .
python3 deploy/tests/cluster.py     # Needs PyYAML and Terraform.
```
