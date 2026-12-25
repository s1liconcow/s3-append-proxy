---
title: Shared log and live tail
description: Group small writes on S3, send atomic batches, and follow an object live.
---
# Shared log and live tail

With `--shared-wal`, the service collects small writes for many keys and commits them to the bucket together. It fits event streams, build logs and other work with many writers. No local disk is involved: a write is in the bucket when it is confirmed.

## Start

Use a new prefix. The format differs from the other modes, and nothing converts between them.

```sh
target/release/append-proxy --shared-wal --bucket "$APPEND_S3_BUCKET" --prefix events-v1 --max-inflight 128
```

`--max-inflight` limits the requests served at once. The default of 16 is low for this mode.

The [append API](append-api.md) works as in every mode. The rest of this page is what the shared log adds.

## Send a batch

A batch commits all of its records or none. All of them go to one key.

```sh
url=http://127.0.0.1:8787
curl "$url/v1/batches/build/42" -H 'Content-Type: application/json' -d '{"records":[
  {"id":"event-1","offset":0,"body":"compiling\n"},
  {"id":"event-2","offset":10,"body":"linking\n"}]}'
```

- `id` is required and works like `Idempotency-Key`. `offset` is optional.
- Use `body` for text or `body_b64` for binary data in base64.
- A batch has up to 1,000 records and 1 MiB of data.

The reply is a list with a receipt for each record. After a lost reply, send the same batch again.

## Follow an object

```sh
curl -N "$url/v1/tail/build/42?offset=0"
```

This stays open and sends new bytes as [server-sent events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events):

```text
id: 18
data: Y29tcGlsaW5nCmxpbmtpbmcK
```

`data` is base64, and `id` is the position after it. Leave out `offset` to start at the end.

- To continue after a break, send the last `id` as the header `Last-Event-ID`. Browsers do this by themselves.
- An event can hold several records or part of one, so split the bytes yourself, for example at line ends.
- The object must exist.
- An event of the type `trimmed` means that you missed data that [retention](#keep-only-recent-records) has removed.

## Send without waiting for each reply

A session takes one batch per line and answers each in order. The service works on up to eight at once.

```sh
curl -N "$url/v1/sessions/build/42" -H 'Content-Type: application/x-ndjson' --data-binary @- <<'EOF'
{"records":[{"id":"event-3","offset":18,"body":"testing\n"}]}
{"records":[{"id":"event-4","offset":26,"body":"done\n"}]}
EOF
```

Check every reply line. The session itself returns status 200 even if one of its batches fails, and later batches can still succeed. Give each record an `offset` if it depends on the ones before.

## Keep only recent records

```sh
target/release/append-proxy --shared-wal --wal-retain-records 100000 \
  --bucket "$APPEND_S3_BUCKET" --prefix recent-v1
```

This keeps the last 100,000 records of each key and deletes older ones. You can only choose it for a new prefix, and every append must then send its offset. Offsets keep counting from the first record ever written.

## Tune it

| Option | Default | Change it to |
| --- | ---: | --- |
| `--wal-flush-ms` | 5 | Wait longer and make fewer uploads, or 0 to send at once |
| `--wal-shards` | 1 | Spread keys over up to 32 logs that commit in parallel. Fixed for a prefix |
| `--wal-commit-bytes` | 1 MiB | Lower it to upload less, at the price of slower large groups |

One process for each shard works best. More are safe, but they compete for each commit.

The index of all records is in memory, so watch the memory use of large prefixes. The [reference](../docs/shared-wal.md) has the protocol, all limits and compaction.
