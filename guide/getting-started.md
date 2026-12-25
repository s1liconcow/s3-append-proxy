---
title: Get started
description: Install S3 Append Proxy, add to your first file, and connect your cloud storage.
---
# Get started

In a few minutes you will add to a file, read it back, and connect your own cloud storage. You need a Mac or Linux computer and its terminal.

## 1. Install

Install [Git](https://git-scm.com/downloads) and [Rust](https://rustup.rs). Then paste this into your terminal. It downloads the program and builds it.

```sh
git clone https://github.com/s1liconcow/s3-append-proxy
cd s3-append-proxy
cargo build --release --locked -p append-proxy
```

## 2. Start it

```sh
target/release/append-proxy --memory
```

It is now running and waiting for requests. `--memory` is for practice: everything is gone when you stop it. Leave this window open.

## 3. Add to a file

Open a second terminal window and paste:

```sh
url=http://127.0.0.1:8787/v1/objects/logs/example
curl $url -H 'Idempotency-Key: record-1' --data-binary 'hello '
curl $url -H 'Idempotency-Key: record-2' --data-binary 'world'
curl $url
```

The last line shows the file: `hello world`.

Each time you added something, you got a receipt:

```json
{"receipt":{"request_id":"record-2","offset":6,"length":5,"total_length":11,"generation":2},"replayed":false}
```

It says that your text starts after 6 characters, is 5 long, and that the file is now 11 long.

## 4. Send it twice

Run the `world` line again, then read the file. It still says `hello world`.

`record-2` is the name of that addition. The proxy has seen it, so it gives you the same receipt and adds nothing. When a connection drops, you can always send again.

## 5. Connect your cloud storage

Press Ctrl-C in the first window to stop the program. Then fill in your own bucket, region and keys. You find them in your cloud account.

```sh
export APPEND_S3_BUCKET=my-bucket
export AWS_REGION=us-west-2
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
```

Check the connection. No message means that everything works.

```sh
target/release/append-proxy --prefix my-files --prepare
```

Start the program:

```sh
target/release/append-proxy --prefix my-files
```

Repeat step 3. Your file is now in your cloud storage. `my-files` is the folder in your bucket that belongs to the proxy. Use it only through the proxy.

### Other storage companies

Set the same values, plus the address of the company:

| Storage | What to add |
| --- | --- |
| Cloudflare R2 | `export APPEND_S3_ENDPOINT=https://ACCOUNT.r2.cloudflarestorage.com` and `export AWS_REGION=auto` |
| Google Cloud | `export APPEND_S3_BUCKET=gs://my-bucket` |
| Others that work like S3 | `export APPEND_S3_ENDPOINT=https://...` |

## What next?

- [Choose where your data is saved](storage-modes.md)
- [Share a folder](filesystem.md), [run Redis](redis.md) or [see everything you can run](index.md)
- [Put it online](deploy.md)
