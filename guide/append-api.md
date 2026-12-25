---
title: Your own app
description: Add to files, read them and handle replies from any programming language.
---
# Your own app

Any program that can open a web page can use the proxy. You add to a file with one web request and read it with another.

The examples use `curl`, a tool for sending web requests from the terminal. Start the proxy first, as in [Get started](getting-started.md).

## Add to a file

```sh
curl http://127.0.0.1:8787/v1/objects/logs/example \
  -H 'Idempotency-Key: record-1' --data-binary 'hello '
```

| Part | What it is |
| --- | --- |
| `logs/example` | The name of the file. The first addition creates it |
| `Idempotency-Key` | A name for this addition. Use a new one each time |
| `--data-binary` | What to add, up to 8 MB |

You get a receipt. `offset` is where your data starts in the file.

```json
{"receipt":{"request_id":"record-1","offset":0,"length":6,"total_length":6,"generation":1},"replayed":false}
```

## Read a file

The whole file:

```sh
curl http://127.0.0.1:8787/v1/objects/logs/example
```

Part of it, from position 6 to 10:

```sh
curl http://127.0.0.1:8787/v1/objects/logs/example -H 'Range: bytes=6-10'
```

Only its size:

```sh
curl -I http://127.0.0.1:8787/v1/objects/logs/example
```

To follow a growing file, remember the size and ask for `bytes=SIZE-` next time.

## Make sure it is saved

Four steps make your program safe against dropped connections:

1. Give each addition a name, and store the name with it.
2. Send it.
3. No reply, or reply 503? Wait a second and send exactly the same again.
4. Reply 200 or 201 means saved. Go on to the next one.

## Keep one writer in charge

Add the header `Append-Offset` with the size you expect the file to have. The addition only goes through if the size matches:

```sh
curl http://127.0.0.1:8787/v1/objects/logs/example \
  -H 'Idempotency-Key: record-2' -H 'Append-Offset: 6' --data-binary 'world'
```

If another program was faster, you get reply 409 and the file stays as it is.

## What the replies mean

| Reply | Meaning | What to do |
| --- | --- | --- |
| 201 | Saved | Go on |
| 200 | Saved before, or here is your data | Go on |
| 400 | Something is missing in the request | Read the message in the reply |
| 401 | The token is missing or wrong | Send the right token |
| 404 | There is no such file | Add to it to create it |
| 408 | The data arrived too slowly | Send it again |
| 409 | The file has another size, or the name was used for something else | Check the size and try again |
| 410 | The file was permanently removed | Use another file name |
| 413 | The data is too big | Send it in smaller parts |
| 416 | There is nothing new to read | Try again later |
| 502 | The cloud storage gave a wrong answer | [Check the settings](operate.md#fix-a-problem) |
| 503 | Busy, or the result is not known yet | Send the same request again |
| 507 | The file or the disk space is full | Start a new file. [Raise the limit](operate.md#settings) |

A file takes up to 4,096 additions. `--max-entries` raises that to 100,000, and the [live event log](shared-log.md) has no such limit.

## Protect it with a token

To accept requests from other computers, choose a token and send it along:

```sh
export APPEND_BEARER_TOKEN="$(openssl rand -hex 32)"
target/release/append-proxy --memory --listen 0.0.0.0:8787
```

```sh
curl http://SERVER:8787/v1/objects/logs/example -H "Authorization: Bearer $APPEND_BEARER_TOKEN"
```

Engineers find every rule in the [technical reference](../docs/s3-semantics.md).
