---
title: Append API
description: Requests, replies, headers and errors of the S3 Append Proxy HTTP API.
---
# Append API

The append API is plain HTTP. Every storage mode serves it, and every other interface is built on it.

| Request | What it does |
| --- | --- |
| `POST /v1/objects/{key}` | Appends the request body. Creates the object if needed |
| `GET /v1/objects/{key}` | Reads the object, or one byte range of it |
| `HEAD /v1/objects/{key}` | Returns the length and ETag |
| `DELETE /v1/objects/{key}` | Retires the object for good. Needs `--allow-retire` |
| `GET /healthz` | Returns `{"status":"ok"}` |

The [shared log](shared-log.md) adds batches, sessions and live tails.

Keys can have up to 1,024 bytes and contain slashes.

## Append

```sh
curl http://127.0.0.1:8787/v1/objects/logs/example \
  -H 'Idempotency-Key: record-1' -H 'Append-Offset: 0' --data-binary 'hello '
```

| Header | Use |
| --- | --- |
| `Idempotency-Key` | Required. Names this append within the object, with 1 to 128 visible ASCII characters |
| `Append-Offset` | Optional. The append succeeds only if the object has exactly this many bytes |
| `Authorization: Bearer ...` | Required if the service has a token |

A new append returns 201 and a receipt:

```json
{"receipt":{"request_id":"record-1","offset":0,"length":6,"total_length":6,"generation":1},"replayed":false}
```

`offset` is where the bytes start and `generation` counts the appends to this object. A repeated request returns 200, the receipt of the first one and `"replayed":true`.

The body must not be empty. It can have up to 8 MiB, which `--max-append-bytes` changes.

## Read

```sh
curl http://127.0.0.1:8787/v1/objects/logs/example
curl http://127.0.0.1:8787/v1/objects/logs/example -H 'Range: bytes=6-10'
curl -I http://127.0.0.1:8787/v1/objects/logs/example
```

- A read shows the object as it was when the read began. Appends in the meantime do not change it.
- To read only what is new, keep the last length and ask for `Range: bytes=LENGTH-`. Status 416 means there is nothing after it.
- Send the ETag back in `If-None-Match` to get 304 if nothing changed.
- If a read breaks off before `Content-Length` bytes, treat it as failed and repeat it.

## Errors

Errors are JSON, such as `{"error":"conflict","message":"Append-Offset 6 does not match current length 11"}`.

| Status | Meaning | What to do |
| --- | --- | --- |
| 400 | The request is not valid, such as a missing `Idempotency-Key` | Fix the request |
| 401 | The token is missing or wrong | Send the token |
| 404 | The object does not exist | Append to create it |
| 408 | The body took too long to arrive | Send it again |
| 409 | The object does not have the length you gave, or the key was used for other bytes or another offset | Read the length and decide again |
| 410 | The object was retired | Use another key |
| 412 | A `DELETE` named an ETag that is not current | Read the ETag again |
| 413 | The body is too large | Split it, or raise the limit |
| 416 | The range starts at or after the end | Wait for more bytes |
| 502 | The storage gave a wrong or damaged answer | Check the log of the service |
| 503 | The outcome is unknown, or the service is busy | Repeat the same request |
| 507 | The object has all the appends it can hold, or local space is full | Start a new object, or wait for the upload |

> **Status 503 does not mean that nothing was written.** Repeat the request with the same key, body and offset until you get another answer.

## Write a reliable producer

1. Give each record an ID that you store with it before you send it. A counter or a UUID both work.
2. Send it with that ID as `Idempotency-Key`.
3. After a timeout, a broken connection or a 503, wait briefly and send the same request again.
4. Move on after 200 or 201.

If only one producer may write, also send `Append-Offset` with the `total_length` of the last receipt. A second producer that was started by mistake then gets a 409 instead of mixing its records with yours.

## Require a token

```sh
APPEND_BEARER_TOKEN="$(openssl rand -hex 32)" target/release/append-proxy --memory --listen 0.0.0.0:8787
```

The service refuses to listen beyond its own machine without a token. It does not serve HTTPS itself, so put a TLS proxy or load balancer in front of it. [Security](operate.md#security)

The full contract is in [Append semantics](../docs/s3-semantics.md).
