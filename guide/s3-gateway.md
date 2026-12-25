---
title: Faster S3
description: Put S3 Append Proxy in front of S3 to speed up reads and uploads.
---
# Faster S3

Do your apps already store files in S3? Put the proxy between them. It keeps copies of what was read recently, so the next read is quick. Your apps need a new address and nothing else.

## 1. Choose a password for your apps

Your apps sign in to the proxy with these. The proxy signs in to S3 with your normal AWS keys.

```sh
export APPEND_S3_API_ACCESS_KEY_ID=my-apps
export APPEND_S3_API_SECRET_ACCESS_KEY="$(openssl rand -hex 32)"
```

## 2. Start it

Use the region of your bucket in both places:

```sh
target/release/append-proxy \
  --s3-api-upstream https://s3.us-west-2.amazonaws.com --region us-west-2 \
  --ssd-dir .local/s3-gateway --s3-cache-ttl-ms 1000
```

## 3. Connect your apps

With the AWS command line:

```sh
env -u AWS_SESSION_TOKEN \
  AWS_ACCESS_KEY_ID="$APPEND_S3_API_ACCESS_KEY_ID" \
  AWS_SECRET_ACCESS_KEY="$APPEND_S3_API_SECRET_ACCESS_KEY" \
  aws --region us-west-2 --endpoint-url http://127.0.0.1:8787 s3api list-buckets
```

With Python:

```python
import boto3
from botocore.config import Config

s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:8787", region_name="us-west-2",
                  aws_access_key_id="my-apps", aws_secret_access_key="...",
                  config=Config(s3={"addressing_style": "path"}))
```

Other S3 libraries have the same three settings: address, keys and “path style”.

## Choose how fresh reads are

`--s3-cache-ttl-ms 1000` lets the proxy answer from its copy for one second. After that it asks S3 again.

- A higher number gives more quick answers.
- Without this option, the proxy checks with S3 on every read and sends its copy if the file is unchanged.
- When an app changes a file through the proxy, everyone who reads through it sees the new version at once.

`--local-state-bytes 1073741824` gives the copies 1 GB of space. The normal size is 64 MB.

## Speed up uploads

The proxy can save an upload on its own disk, reply right away, and send it to S3 in the background:

```sh
target/release/append-proxy \
  --s3-api-upstream https://s3.us-west-2.amazonaws.com --region us-west-2 \
  --ssd-dir .local/s3-gateway --s3-writeback-bucket my-bucket
```

Use a bucket with versioning turned off, and let only this proxy write to it. Uploads that are waiting continue after a restart.

Try the settings in the [interactive simulator](../pages/#simulator). Engineers find every rule in the [technical reference](../docs/s3-api.md).
