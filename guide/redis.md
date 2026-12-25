---
title: Redis
description: Run Redis OSS 7.2.17 with its data stored through S3 Append Proxy.
---
# Redis

`s3-redis-server` is the Redis OSS 7.2.17 engine with a different place for its append-only file. Before Redis replies to a write, the change is committed through the append service. A new server on another machine can pick up the same data.

The data set lives in memory, as in any Redis, so reads are as fast as usual.

## Start

The build runs on Linux and needs a C compiler, GNU Make and patch besides Rust.

```sh
redis/build.sh
S3_REDIS_NAME=orders target/release/s3-redis-server --bind 127.0.0.1 --port 6379 \
  -- --ssd-dir .local/redis-ssd --allow-retire
```

The options before `--` are for Redis. Those after it start an append service in the same process. Use any client:

```sh
target/release/redis-cli RPUSH jobs first second
target/release/redis-cli LRANGE jobs 0 -1
```

Stop the server and start it again with the same name, and the list is still there.

## Choose where the data goes

| Options after `--` | A write is safe on |
| --- | --- |
| `--memory` | Nothing. Only for tests |
| `--ssd-dir DIR --allow-retire` | This disk |
| `--ssd-dir DIR --allow-retire --bucket NAME --prefix P` | This disk, and the bucket shortly after |
| `--bucket NAME --prefix P --allow-retire` | The bucket |

In a local test, one client saw a median of 1.2 ms for `SET` on an SSD and 6.9 ms on a local S3 server. Redis with its own file took 0.26 ms. Clients that pipeline share a commit, so throughput falls much less than latency rises.

### Use a separate append service

Start `append-proxy` on its own, then point Redis to it:

```sh
S3_REDIS_ENDPOINT=http://127.0.0.1:8787 S3_REDIS_NAME=orders \
  target/release/s3-redis-server --port 6379
```

| Setting | Use |
| --- | --- |
| `S3_REDIS_NAME` | Required. The name of the database. Two servers must not share one |
| `S3_REDIS_ENDPOINT` | The append service. HTTPS, or HTTP on the same machine |
| `APPEND_BEARER_TOKEN` | The token of the append service, if it has one |

## Restarts and failover

**Run one server for each name.** To move a database, stop the old server and start a new one with the same name. If the old one is still running, its next write fails and it exits, so the two cannot both change the data. Until then it can still answer reads with old data. Redis has no automatic failover here. Your own tooling decides when to start the replacement.

Checkpoints run in the background and keep restarts short. `BGREWRITEAOF` makes one now. With `--allow-retire`, the server then removes the history that it no longer needs. Do not combine Redis with `--shared-wal`, which cannot remove history.

## What works

In a live comparison, 225 of the 241 commands of Redis 7.2.17 gave matching replies, including Lua scripts, streams, transactions and Pub/Sub.

- Not available: replication commands, Cluster, Sentinel and native modules.
- `appendonly yes` and `appendfsync always` are fixed.
- If the storage stops accepting writes, the server stops. It never confirms a write that it could not store.

The [reference](../redis/README.md) covers recovery, cleanup in each storage mode, and the measurements.
