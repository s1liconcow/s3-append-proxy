---
title: S3 gateway
description: Put S3 Append Proxy in front of S3 to cache reads and confirm uploads from an SSD.
---
# S3 gateway

The gateway speaks the S3 API itself. Software that already uses S3 connects by changing its endpoint. The gateway forwards every operation and can add a read cache and fast uploads.

This is a separate role of the same program. A process is either a gateway or an append service. Run two if you need both.

## Start

Choose credentials for your clients. They are separate from the credentials with which the gateway connects to S3, which come from the usual AWS settings.

```sh
export APPEND_S3_API_ACCESS_KEY_ID=gateway-user
export APPEND_S3_API_SECRET_ACCESS_KEY="$(openssl rand -hex 32)"

target/release/append-proxy \
  --s3-api-upstream https://s3.us-west-2.amazonaws.com --region us-west-2 \
  --ssd-dir .local/s3-gateway --s3-cache-ttl-ms 1000 --listen 127.0.0.1:8787
```

Anyone with the client credentials can do whatever the gateway's own credentials allow, so limit those to the buckets that clients need.

## Connect

Set the endpoint and use path-style addresses, with the bucket in the path and not in the host name.

```sh
env -u AWS_SESSION_TOKEN \
  AWS_ACCESS_KEY_ID="$APPEND_S3_API_ACCESS_KEY_ID" \
  AWS_SECRET_ACCESS_KEY="$APPEND_S3_API_SECRET_ACCESS_KEY" \
  aws --region us-west-2 --endpoint-url http://127.0.0.1:8787 s3api list-buckets
```

In Python with boto3:

```python
import boto3
from botocore.config import Config

s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:8787", region_name="us-west-2",
                  aws_access_key_id="gateway-user", aws_secret_access_key="...",
                  config=Config(s3={"addressing_style": "path"}))
```

## Cache reads

There are two levels. Both need `--ssd-dir` or `--memory`.

| Setting | What happens on a repeated read |
| --- | --- |
| No TTL, the default | The gateway asks S3 whether the object changed, then sends the bytes from its cache |
| `--s3-cache-ttl-ms 1000` | The gateway answers alone for up to a second, including listings and metadata |

With a TTL, writes through the same gateway take effect at once. Changes made elsewhere can take up to the TTL to show. Send `Cache-Control: no-cache` to skip the cache for one request. The header `X-Append-Cache: HIT` marks an answer that used it.

`--local-state-bytes` sets the size, 64 MiB by default. The cache starts empty after a restart.

## Confirm uploads from the SSD

```sh
target/release/append-proxy \
  --s3-api-upstream https://s3.us-west-2.amazonaws.com --region us-west-2 \
  --ssd-dir .local/s3-gateway --s3-writeback-bucket my-unversioned-bucket
```

The gateway now confirms simple uploads to that bucket once they are on its disk, with the header `X-Append-Writeback: pending`, and uploads them to S3 in order. Reads through the gateway show them right away. A restart continues the upload.

- Use a bucket without versioning that only this gateway writes to.
- Until the upload is done, the data is on one disk only, and others who read S3 directly do not see it.
- This applies to single uploads with a signed SHA-256. Multipart uploads, copies and conditional writes go straight to S3.
- While uploads are pending, listings of the bucket can return `503 SlowDown`. SDKs retry that by themselves.

## Keep the client's own signature

Leave out both gateway credentials to pass signatures on unchanged. Your S3 provider then checks each caller. Use this for signed streaming uploads, browser form uploads and SigV4a. The TTL and writeback need gateway credentials and are not available this way.

To see how each policy behaves, try the [request simulator](../pages/#simulator). The [reference](../docs/s3-api.md) lists which requests qualify for each.

For R2 without a server, there is also a [Worker version of the gateway](cloudflare.md#s3-gateway).
