---
title: Live event log
description: Collect events from many places, save them together, and watch them arrive live.
---
# Live event log

Collect events from many programs in one place and watch them as they arrive. Use it for activity feeds, build output, app logs or sensor readings.

Every event is in your cloud storage before the sender gets a reply.

## Start it

This uses the bucket and keys from [Get started](getting-started.md#5-connect-your-cloud-storage).

```sh
target/release/append-proxy --shared-wal --prefix events --max-inflight 128
```

Keep the folder `events` for this log only.

## Send events

Send one, or several at once. This adds two lines to the log `build/42`:

```sh
url=http://127.0.0.1:8787
curl "$url/v1/batches/build/42" -H 'Content-Type: application/json' -d '{"records":[
  {"id":"event-1","body":"compiling\n"},
  {"id":"event-2","body":"linking\n"}]}'
```

Give each event its own `id`. All events in one request are saved together. If the connection drops, send the same request again, and each event still counts once.

You can send up to 1,000 events or 1 MB at a time. For images and other binary data, use `body_b64` in place of `body`, with the data in base64.

## Watch live

```sh
curl -N "$url/v1/tail/build/42?offset=0"
```

This stays open and shows each new part as it arrives:

```text
id: 18
data: Y29tcGlsaW5nCmxpbmtpbmcK
```

`data` is your text in base64, a common way to send any kind of data as letters. `id` is your place in the log.

- **From the start:** use `offset=0`. **Only new events:** leave out `offset`.
- **After a break:** send the last `id` in the header `Last-Event-ID` to go on from there. Web browsers do this for you.

## Send a steady stream

Send many groups over one connection, one per line:

```sh
curl -N "$url/v1/sessions/build/42" -H 'Content-Type: application/x-ndjson' --data-binary @- <<'EOF'
{"records":[{"id":"event-3","body":"testing\n"}]}
{"records":[{"id":"event-4","body":"done\n"}]}
EOF
```

You get one reply per line, in the same order. Each says whether its group was saved.

## Keep only the newest

To keep the last 100,000 events of each log and delete older ones, choose that when you create a new folder:

```sh
target/release/append-proxy --shared-wal --prefix recent --wal-retain-records 100000
```

In this kind of log, each event also carries its position as `offset`, for example `{"id":"event-1","offset":0,"body":"compiling\n"}`.

## Adjust the speed

`--wal-flush-ms` sets how long the proxy collects events before it saves them. The normal value is 5 thousandths of a second. A higher number means fewer uploads. A lower one means a faster reply.

Engineers find every option in the [technical reference](../docs/shared-wal.md).
