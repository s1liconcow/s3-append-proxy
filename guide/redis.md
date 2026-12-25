---
title: Redis
description: Run Redis with every change saved to your disk or cloud storage.
---
# Redis

Redis is a very fast database that keeps everything in memory. Shops use it for carts, websites for sign-ins, games for scores. This version is the real Redis 7.2 with one addition: every change is saved through the append service before you get the reply.

Your existing Redis apps and libraries work with it.

## 1. Build it

You need Linux with a C compiler, Make and patch. In the `s3-append-proxy` folder from [Get started](getting-started.md):

```sh
redis/build.sh
```

## 2. Start it

```sh
S3_REDIS_NAME=shop target/release/s3-redis-server --port 6379 \
  -- --ssd-dir .local/redis --allow-retire
```

`shop` is the name of your database. Everything after the lone `--` says [where the data is saved](storage-modes.md).

## 3. Use it

In a second terminal:

```sh
target/release/redis-cli SET greeting hello
target/release/redis-cli GET greeting
```

Stop the server with Ctrl-C, start it again with the same command, and `GET greeting` still says `hello`.

## Choose where data is saved

Change what comes after the lone `--`:

| Options | Your data is on |
| --- | --- |
| `--ssd-dir .local/redis --allow-retire` | This machine's disk |
| `--ssd-dir .local/redis --allow-retire --bucket my-bucket --prefix shop` | The disk, then your cloud storage |
| `--bucket my-bucket --prefix shop --allow-retire` | Your cloud storage |

`--allow-retire` lets Redis clean up data that it no longer needs.

### Connect to an append service

Already have one running, for example from a [cloud setup](deploy.md)? Give Redis its address:

```sh
export S3_REDIS_ENDPOINT=https://ADDRESS APPEND_BEARER_TOKEN=TOKEN
S3_REDIS_NAME=shop target/release/s3-redis-server --port 6379
```

## Move it to another machine

1. Stop Redis on the old machine.
2. Start it on the new one with the same name and the same append service.

Everything is there. Run one server per name. If two are started by accident, the newer one takes over and the older one stops at its next change.

## What is included

225 Redis commands give the same answers as the original, including lists, sets, streams, scripts, transactions and messaging. Your data sits on one server that you can move at any time, and the append service keeps the copies.

Redis tidies up in the background so that it always starts quickly. To do it now, run `redis-cli BGREWRITEAOF`.

Engineers find every detail in the [technical reference](../redis/README.md).
