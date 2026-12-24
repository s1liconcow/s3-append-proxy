# Local staging and replicated proxies

The append API accepts the same idempotency keys, offset preconditions, byte ranges, and ETags in all modes. Without a local storage flag, the proxy continues to publish directly to S3. Local modes acknowledge an append when its manifest and bytes commit to the local state machine. The background drain publishes each object's entries to S3 in commit order. GET and HEAD resolve against the committed manifest. GET reads staged bytes locally and fetches archived segments from S3 as needed.

| Mode | Flags | Acknowledgment and recovery |
| --- | --- | --- |
| Direct S3 | `--bucket` | Successful S3 manifest CAS, unchanged |
| Local memory | `--memory`, optional `--bucket` | Memory commit. A restart recovers archived records from S3 on first access and can lose records that were still staged |
| Local SSD | `--ssd-dir`, optional `--bucket` | Durable SQLite WAL commit on one node. Reopening the same directory preserves the staged payloads, archived positions, and idempotency receipts |
| Replicated SSD | `--ssd-dir`, `--bucket`, `--node-id`, `--raft-peers` | Raft majority commit on SSD. Any public proxy forwards requests to the current leader of that object's shard |

For local staging with S3, set `APPEND_S3_BUCKET`, `AWS_REGION` and the standard AWS credential chain. `APPEND_PREFIX` selects the archive namespace. Use an exclusive prefix per local deployment or cluster. Existing direct-mode prefixes remain readable by a direct proxy. A new SSD tier starts with an empty local catalog, so start it in a fresh prefix. Standalone memory loads a key's archived manifest on first access. A new key in memory mode with an archive needs that first S3 lookup to succeed before it can be initialized. Subsequent writes to initialized keys can stage during an outage. Reads of a range containing evicted bytes need the archive to be reachable.

```bash
target/release/append-proxy --memory --listen 127.0.0.1:8787
target/release/append-proxy --ssd-dir .local/append-ssd --listen 127.0.0.1:8787
```

Append backpressure is applied per shard. `--local-state-bytes` (64 MiB by default) budgets retained manifests and undrained payloads. The service returns HTTP 507 when that budget would be exceeded. Successful drainage frees the payload portion. Active objects retain manifests and original receipts. Kafka and Redis checkpoint collection retires obsolete objects through Raft and releases their quota. Other growing objects still require rotation and capacity planning. SQLite, WAL files, temporarily retained consensus log entries, and snapshots can use more space than the logical quota.

## Shared WAL archive

With a new SSD directory and bucket prefix, add `--shared-wal` to let each shard leader archive multiple objects together. The archive shares the shard count and only accepts the original committed receipts. The SSD acknowledgment point stays the same. See the [shared WAL protocol](shared-wal.md#replicated-archives) for setup, limits and cold inspection.

## S3 drain batches

A shard drains consecutive pending appends for one object as a batch. An uncontended batch uses one S3 payload PUT and one conditional root PUT. Each sealed page or directory also requires an immutable PUT. The S3 archive uses [paged manifests](s3-semantics.md#paged-manifests), while each local shard still stores complete manifests. Each append retains its own receipt, offset, checksum, and readable range. The drain takes records that are already queued and publishes a single record when only one is ready.

| Flag | Environment | Default |
| --- | --- | --- |
| `--drain-batch-bytes` | `APPEND_DRAIN_BATCH_BYTES` | 8 MiB of pending payloads per batch, with a maximum setting of 64 MiB |
| `--drain-batch-records` | `APPEND_DRAIN_BATCH_RECORDS` | 64 records per batch, with settings from 1 to 256 |

A zero byte limit or a one-record limit disables packing. An append larger than the batch byte limit drains by itself, subject to the ordinary per-append size limit. Reads use bounded S3 ranges and verify each record's checksum. When records are evicted during a pinned local read, the reader looks up their archive locations and refreshes that lookup as the archive advances.

For an existing cluster, use `--flat-manifests` on all new voters until every archive reader and writer understands v2. Follow the [rolling upgrade procedure](s3-semantics.md#upgrades). If upgrading from a release before packed segments, also deploy with `--drain-batch-bytes 0` until all voters and other readers of the archive run a version that understands packed segments. Packed data remains readable with batching disabled on the new version. Direct S3 append and native S3 gateway uploads keep their per-request write behavior.

## HA with independently replicated shards

Each object key hashes to one fixed shard. Each shard has its own Raft log, leader, election and snapshots. Its current leader handles appends and uses a Raft read-index barrier before serving a fresh read. A majority is needed per shard. Three voting replicas can continue after losing one. Two voting replicas both have to be available. Two public proxies can use a third full replica with `--raft-only`, which opens the peer routes and can still lead shards and drain their data.

Set `APPEND_RAFT_TOKEN` to the same secret on every voter. The peer endpoints accept HTTPS and loopback HTTP. For multiple hosts, terminate TLS on each peer origin and route the peer paths to the voter. `APPEND_BEARER_TOKEN` protects the public API on non-loopback listeners. Use a separate public token.

The following example runs the three voters on one host for development. Configure a bucket, prefix and peer token in the environment and run each foreground command in its own shell with the same peer list.

```bash
peers=1=http://127.0.0.1:8787,2=http://127.0.0.1:8788,3=http://127.0.0.1:8789

target/release/append-proxy --ssd-dir .local/voter-1 --node-id 1 \
  --raft-peers "$peers" --raft-shards 4 --listen 127.0.0.1:8787
target/release/append-proxy --ssd-dir .local/voter-2 --node-id 2 \
  --raft-peers "$peers" --raft-shards 4 --listen 127.0.0.1:8788
target/release/append-proxy --ssd-dir .local/voter-3 --node-id 3 \
  --raft-peers "$peers" --raft-shards 4 --listen 127.0.0.1:8789 --raft-only
```

Use one durable SSD directory per voter and keep its node ID, peer origins, shard count, archive target, prefix and storage limits consistent across restarts. Membership and shard count are fixed for the lifetime of the data directories. A voter must reopen its original durable database after an outage. Replacing a voter with an empty database under the old ID, restoring a stale copy of a voter in place, and changing membership online are outside the supported recovery procedure. In production, spread replicas across independent failure domains.

Run `append-proxy --prepare` with the same options before each start to enforce part of this. It records the directory's identity, the voters and the shard count in the bucket, and fails if a voter comes back with another directory. The [deployment configurations](../deploy/README.md) do so.

A proxy can return 503 during election, overload, quorum loss or an ambiguous append. Retry with the original idempotency key, body and expected offset. Clients should be able to reach both public proxies. Drain retries safely after a lost S3 response. The archive verifies the payload SHA-256 from the committed manifest, compares the archived receipt against the committed offset and generation, and evicts staging only after commit of the archival watermark. A pinned read can resolve the same logical record from either tier after eviction.

See the [verification report](tier-verification.md) for the fault model and retained evidence.
