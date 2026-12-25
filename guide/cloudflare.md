---
title: Cloudflare
description: Run S3 Append Proxy on Cloudflare with no servers to look after.
---
# Cloudflare

Run the proxy on Cloudflare's network. There are no machines to look after, and your files are kept in Cloudflare R2, its cloud storage.

You need a Cloudflare account, [Rust](https://rustup.rs), [Node.js](https://nodejs.org) and `openssl`.

## Add to files

### Set it up

In the `s3-append-proxy` folder from [Get started](getting-started.md):

```sh
deploy/cloudflare/deploy.sh my-files
```

The script asks you to sign in, creates your storage and a token, and shows you the address. The token is in `deploy/cloudflare/my-files.env`.

### Use it

Fill in your address and token:

```sh
URL=https://... TOKEN=...
curl "$URL/v1/objects/logs/example" -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: record-1' --data-binary 'hello '
curl "$URL/v1/objects/logs/example" -H "Authorization: Bearer $TOKEN"
```

It works as described in [Your own app](append-api.md). One addition can be up to 1 MB, and a file takes 4,096 of them.

In our test, a typical addition took 61 thousandths of a second. Uploading a new file took 296.

### Add several at once

Send up to 32 additions together. List the name and length of each, and put their contents one after the other:

```sh
curl "$URL/v1/batches/build-log" -H "Authorization: Bearer $TOKEN" \
  -H 'Append-Records: [{"id":"part-1","length":3},{"id":"part-2","length":2}]' \
  --data-binary 'abcde'
```

The reply has one result for each.

## Faster S3 on Cloudflare

A second setup gives you the S3 way of storing files, with quick repeated reads and uploads.

1. Choose names in [`cloudflare/native/config.ts`](../cloudflare/native/config.ts) and create an R2 bucket with the name you chose.
2. Put a password for your apps in the file `cloudflare/.env.native-deploy`, as `S3_SECRET_ACCESS_KEY=...`.
3. Set it up:

```sh
cd cloudflare
npm ci
npm run build:native
npm run deploy:native -- --secrets-file .env.native-deploy
```

Then connect your apps as in [Faster S3](s3-gateway.md#3-connect-your-apps).

Engineers find every detail in the technical reference for [adding to files](../docs/cloudflare-r2.md) and [S3](../docs/cloudflare-native.md).
