---
title: Cloudflare Workers
description: Run the append API or an S3 gateway as a Cloudflare Worker with R2, without servers.
---
# Cloudflare Workers

Two Workers run on Cloudflare with an R2 bucket and no servers. One has the append API, the other an S3 gateway.

## Append API

You need Rust, Node.js and `openssl`. The script creates the bucket and the token, and deploys the Worker:

```sh
deploy/cloudflare/deploy.sh my-append-log
```

Requests are the same as in the [append API](append-api.md):

```sh
curl "$URL/v1/objects/logs/example" -H "Authorization: Bearer $APPEND_BEARER_TOKEN" \
  -H 'Idempotency-Key: record-1' -H 'Append-Offset: 0' --data-binary 'hello '
```

Each object has a Durable Object that confirms an append once it is in its own storage. The data moves to R2 in batches about a second later. In a live test, one stream of 4 KiB appends had a median of 61 ms, against 296 ms for creating an R2 object. Some runs stalled for several seconds, and the [full results](../docs/cloudflare-r2.md#live-results) include them.

What differs from the server:

- An append can have 1 MiB, an object 4,096 appends, and 32 MiB can wait for R2.
- `POST /v1/batches/{key}` takes up to 32 records. The body is their bytes one after another, and the header `Append-Records` lists their IDs and lengths.
- In such a batch each record succeeds or fails on its own, unlike in the [shared log](shared-log.md#send-a-batch).
- There are no sessions or live tails.

```sh
curl "$URL/v1/batches/build-log" -H "Authorization: Bearer $APPEND_BEARER_TOKEN" \
  -H 'Append-Records: [{"id":"part-1","length":3,"offset":"0"},{"id":"part-2","length":2,"offset":"3"}]' \
  --data-binary 'abcde'
```

[Design and measurements](../docs/cloudflare-r2.md)

## S3 gateway

This Worker offers one R2 bucket through the S3 API. It caches reads and can confirm uploads of up to 1 MiB before they are in R2.

Set the names and the access key ID in [`cloudflare/native/config.ts`](../cloudflare/native/config.ts), create the bucket, and put `S3_SECRET_ACCESS_KEY` in the file `.env.native-deploy`. Then deploy:

```sh
cd cloudflare
npm ci
npm run build:native
npm run deploy:native -- --secrets-file .env.native-deploy
```

It supports `PUT`, `GET`, `HEAD`, `DELETE`, single ranges and listings with signed headers. For multipart uploads or presigned links, use the [server version](s3-gateway.md).

[Behavior and timings](../docs/cloudflare-native.md)
