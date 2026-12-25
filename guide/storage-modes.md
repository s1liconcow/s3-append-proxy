---
title: Choose a storage mode
description: Compare memory, SSD, replicated SSD, direct S3 and shared log storage for S3 Append Proxy.
---
# Choose a storage mode

The mode decides where your data is when the service confirms a write. Requests, receipts and offsets work the same in every mode, so you can develop in one and run in another.

| Mode | A write is confirmed when it is | If the process crashes | If a machine is lost |
| --- | --- | --- | --- |
| [Memory](#memory) | In memory | What is not in the bucket is lost | The same |
| [One SSD](#one-ssd) | Synced to one disk | Nothing is lost | What is not in the bucket is lost |
| [Replicated SSD](#replicated-ssd) | Synced to most of the disks | Nothing is lost | Nothing is lost, and the other two keep serving |
| [Direct S3](#direct-s3) | In the bucket | Nothing is lost | Nothing is lost |
| [Shared log on S3](#shared-log-on-s3) | In the bucket | Nothing is lost | Nothing is lost |

## Which one should I use?

- **Trying it out or running tests:** memory.
- **Many independent small writes, straight to the bucket:** shared log on S3.
- **A few objects, larger writes, or the least to operate:** direct S3.
- **Low latency on one machine:** one SSD with a bucket. A lost disk can lose the last few seconds or more, depending on how far the upload has come.
- **Low latency and no lost writes:** replicated SSD with three voters.
- **On Cloudflare without servers:** the [Worker](cloudflare.md) keeps writes in a Durable Object until they are in R2.

## Memory

```sh
target/release/append-proxy --memory
```

With `--bucket`, appends are also uploaded in the background, and a restart reads them back from there. Without it, nothing outlives the process.

## One SSD

```sh
target/release/append-proxy --ssd-dir .local/append-ssd --bucket "$APPEND_S3_BUCKET" --prefix ssd-v1
```

Writes are confirmed once they are synced to disk, and then upload in order in the background. Up to 64 appends to one object share an upload. The bucket is optional.

Keep the directory. It holds what has not been uploaded and the receipts of earlier appends. Start a new directory with a fresh prefix.

`--local-state-bytes`, 64 MiB for each shard by default, limits how much can wait. If the bucket falls behind and the space is full, appends fail with status 507 until there is room.

## Replicated SSD

Three voters each keep the data on their own disk. A write is confirmed when two have it. If one machine fails, the other two continue.

This starts all three on one machine for development. Run each `append-proxy` in its own terminal, with the variables set in each:

```sh
export APPEND_S3_BUCKET=my-bucket APPEND_PREFIX=raft-v1 APPEND_RAFT_TOKEN=change-me
peers=1=http://127.0.0.1:8787,2=http://127.0.0.1:8788,3=http://127.0.0.1:8789

target/release/append-proxy --ssd-dir .local/voter-1 --node-id 1 --raft-peers "$peers" --listen 127.0.0.1:8787
target/release/append-proxy --ssd-dir .local/voter-2 --node-id 2 --raft-peers "$peers" --listen 127.0.0.1:8788
target/release/append-proxy --ssd-dir .local/voter-3 --node-id 3 --raft-peers "$peers" --listen 127.0.0.1:8789
```

Send requests to any of them. It passes them on to the right one.

- **The set of voters is fixed.** You cannot add, remove or replace one later. A voter must come back with its own disk. To change the set, start a new cluster and copy the objects.
- Between machines, voters need HTTPS. The [deployment configurations](deploy.md) set that up.
- Use the same token, peer list, shard count, bucket, prefix and limits on all voters.
- Run the same command with `--prepare` before each start. It stops a voter that has the wrong disk.

## Direct S3

```sh
target/release/append-proxy --bucket "$APPEND_S3_BUCKET" --prefix direct-v1
```

There is no state on the machine. Any number of proxies can use the same bucket and prefix, and the bucket settles which of two competing appends comes first.

An append usually takes one read and two writes to the bucket, so expect the latency of the bucket. Appends to one object take turns. Appends to different objects do not wait for each other.

## Shared log on S3

```sh
target/release/append-proxy --shared-wal --bucket "$APPEND_S3_BUCKET" --prefix events-v1 --max-inflight 128
```

Writes that arrive within 5 milliseconds share one write to the bucket, even if they are for different objects. With 32 writers of 64-byte records, that made [5.5 times the throughput with 97% fewer uploads](../docs/s2-benchmark.md) than direct S3 in a local test.

This mode also adds [batches, pipelined sessions and live tails](shared-log.md).

## Before you choose

- **A prefix belongs to one format.** Direct S3 and the shared log store data differently, and nothing converts one to the other. Use a new prefix for a new format.
- **Objects are limited to 4,096 appends** in every mode but the bucket-only shared log. Raise that with `--max-entries`, up to 100,000. The systems built on the service, such as Redis and the filesystem, move to new objects by themselves.
- Every mode with a bucket needs [conditional writes and strongly consistent reads](../docs/s3-semantics.md#backend-requirements-and-primary-sources).

More detail: [local and replicated tiers](../docs/local-tier.md), [direct S3](../docs/s3-semantics.md) and [shared log](../docs/shared-wal.md).
