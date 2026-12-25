---
title: Get started
description: Build S3 Append Proxy, append to an object, and connect it to your own bucket.
---
# Get started

This takes a few minutes and ends with an append in your own bucket.

## Build

You need Git, a C compiler and Rust from [rustup](https://rustup.rs). The repository pins its Rust version, and rustup installs it for you.

```sh
git clone https://github.com/s1liconcow/s3-append-proxy
cd s3-append-proxy
cargo build --release --locked -p append-proxy
```

## Append in memory

Start the service without a bucket. Everything is lost when it stops, so this is only for trying it out.

```sh
target/release/append-proxy --memory --listen 127.0.0.1:8787
```

In a second terminal, append twice and read the object:

```sh
url=http://127.0.0.1:8787/v1/objects/logs/example
curl $url -H 'Idempotency-Key: record-1' -H 'Append-Offset: 0' --data-binary 'hello '
curl $url -H 'Idempotency-Key: record-2' -H 'Append-Offset: 6' --data-binary 'world'
curl $url
```

The last command prints `hello world`. Each append returns a receipt that says where its bytes are:

```json
{"receipt":{"request_id":"record-2","offset":6,"length":5,"total_length":11,"generation":2},"replayed":false}
```

## Retry safely

Run the second append again. The object does not change, and the reply is the same receipt with `"replayed":true`.

That is what `Idempotency-Key` is for. When a connection breaks, you cannot know if the append happened. Send the same request again and it takes effect exactly once.

`Append-Offset` is optional. It makes the append succeed only if the object has exactly that length, so two writers cannot both write the "next" record. Leave it out if order between writers does not matter.

## Use a bucket

Stop the service. Set the bucket and your credentials, then check that the bucket supports what the proxy needs:

```sh
export APPEND_S3_BUCKET=my-bucket AWS_REGION=us-west-2
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
target/release/append-proxy --prefix append-demo --prepare
```

`--prepare` tests conditional writes, then exits without a message if they work. Now start the service with the same prefix:

```sh
target/release/append-proxy --prefix append-demo
```

The commands from before work without change. Each append is now in the bucket before you get its receipt.

For other providers, add one setting:

| Provider | Setting |
| --- | --- |
| Cloudflare R2 | `APPEND_S3_ENDPOINT=https://ACCOUNT.r2.cloudflarestorage.com` and `AWS_REGION=auto` |
| Another S3-compatible store | `APPEND_S3_ENDPOINT=https://...` |
| A local test server over HTTP | `APPEND_S3_ENDPOINT=http://127.0.0.1:9000` and the option `--allow-http` |
| Google Cloud Storage | `APPEND_S3_BUCKET=gs://my-bucket`, with Google credentials |

> **Give the proxy a prefix of its own.** It stores an object as a small index and many immutable segments, so the bucket does not contain a plain file named `logs/example`. Read objects through the proxy, and keep other programs and lifecycle rules away from the prefix.

## Next steps

- [Choose a storage mode](storage-modes.md). Direct writes to a bucket are the simplest and not the fastest.
- [Append API](append-api.md) has all requests, replies and errors.
- Connect a [filesystem](filesystem.md), [Redis](redis.md) or [Kafka](kafka.md).
