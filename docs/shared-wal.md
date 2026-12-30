# Shared S3 write-ahead log

Use this layout for many small ordered writes, live readers or logs that grow past the direct manifest entry limit. It is opt-in. Choose a fresh, exclusively managed prefix. There is no implicit migration between the direct, shared WAL and Cloudflare formats.

```sh
cargo build --release --locked -p append-proxy --bin append-proxy
target/release/append-proxy --shared-wal --bucket "$APPEND_S3_BUCKET" \
  --prefix events-v1 --wal-shards 1 --wal-flush-ms 5 --max-inflight 128
```

This uses the ordinary AWS credential chain and region. For a local S3-compatible store supply `--endpoint http://127.0.0.1:9000 --allow-http`. The backend needs strongly consistent reads and listing, conditional create, and replacement conditional on the ETag. Enable bucket permissions for GET, PUT, LIST and DELETE. Prevent external mutations and expiration of active files. In a versioned bucket, account for noncurrent versions separately.

## Write and read

The existing POST, HEAD, byte-range GET, validators and exact idempotent replies work at `/v1/objects/{key}`. With the default unlimited retention, offset preconditions are optional. The server accepts blind appends from independent writers. To coordinate concurrent producers, send the expected absolute byte position.

```sh
url=http://127.0.0.1:8787
curl -fsS "$url/v1/objects/build/42" -H 'Idempotency-Key: event-1' \
  -H 'Append-Offset: 0' --data-binary 'hello'
curl -fsS "$url/v1/batches/build/42" -H 'Content-Type: application/json' \
  -d '{"records":[{"id":"event-2","offset":5,"body":" "},{"id":"event-3","offset":6,"body":"world"}]}'
curl -fsS "$url/v1/objects/build/42" -H 'Range: bytes=6-10'
```

The batch route atomically commits one key's records. A bad offset or conflicting ID rejects the entire batch. Each successful response is an array of ordinary append replies. Each record has a unique request ID, optional expected offset and exactly one UTF-8 `body` or standard padded `body_b64`. A frame allows 1-1,000 records, 1 MiB of decoded payload and 2 MiB of encoded JSON. For a lost response retry the same IDs, bytes and preconditions. Retries can return earlier generations, even after compaction.

### Pipelined appends

POST newline-delimited batches to `/v1/sessions/{key}`. The server enqueues up to eight frames ahead and streams a result line for each in submission order. Use a duplex client that consumes replies as it sends, or a finite request as below.

```sh
curl -fsSN "$url/v1/sessions/build/42" -H 'Content-Type: application/x-ndjson' \
  --data-binary @- <<'EOF'
{"records":[{"id":"event-4","offset":11,"body":"!"}]}
{"records":[{"id":"event-5","offset":12,"body_b64":"Cg=="}]}
EOF
```

Each response line contains a zero-based `sequence` and either `acks` or an `error` and HTTP-equivalent `status`. The HTTP 200 for the session only establishes the stream. Check every frame. Frames are independent. Later valid frames may commit after an earlier failure. Use explicit offsets to enforce dependencies. Closing the connection leaves in-flight outcomes unknown. A frame over the size limit or an input timeout ends the session. Public routes use the same bearer authentication as ordinary object requests. Long-lived sessions and tails have their own shared admission budget of `--max-inflight` slots.

### Live tail

```sh
curl -fsSN "$url/v1/tail/build/42?offset=0"
```

The key must already exist. Omit the offset to start at the current tail. Each server-sent event carries standard base64 data for up to 64 KiB and an ID equal to the next byte offset. Decode and concatenate in order. An event can span records or split a large one. Reconnect with `Last-Event-ID` to resume from the last processed event. It overrides the query offset. A local durable commit wakes followers, and a periodic read detects writes from other processes. A reader that falls behind retention receives a `trimmed` event with the new start position. Treat this as a data gap. A disconnected stream can be retried at its last consumed cursor.

## Commit and recovery protocol

1. A deterministic hash maps a key to a shard, using the same function as the Raft tier. An immutable layout marker binds the prefix to the shard count and retention policy.
2. One queue per shard collects concurrent batches for multiple keys. An in-memory index maps each key and exact request ID to a committed record. A temporary index resolves earlier intents within the flush. A failed batch contributes no writes.
3. A group up to `--wal-commit-bytes` travels inside the shard root, so its commit waits for one PUT. Small consecutive groups merge into one inline tail. A block that can no longer grow is also copied to its own immutable object while its commit is in flight. Later commits drop the inline payload only after that copy succeeds. If copies fall behind, the root's inline budget fills and new commits wait for them. Larger groups upload their immutable block before the root PUT. Each block includes a checksummed metadata header and each record has its own SHA-256.
4. One conditional root PUT publishes every accepted record and receipt. Only then can an acknowledgment or local notification escape. Conflicting or uncertain publications invalidate the tentative state. The next attempt reloads the root and resolves IDs before testing offsets. Replays and conflicts without a new write revalidate the root as well.
5. A fresh process reads roots and block headers, reconstructing receipt and ordered byte indexes. Payloads outside the root stay in object storage until read. An unchanged root is revalidated by ETag without downloading it again. Readers that overlap share these checks, and do not wait for a commit that is being stored. A check always begins after the read that relies on it. A range read fetches the blocks where it expects the data while the check runs, and discards them if the root has changed what it needs. Range reads select records by binary search, combine adjacent segments and verify whole affected records before slicing them.

There is no local durable state in bucket-only mode. The shared root serializes concurrent writers on a shard. More shards trade batching efficiency for parallelism. One active owner per shard minimizes retries. Co-locate followers with the writer when possible. The [head-to-head benchmark](s2-benchmark.md) measures the one-shard configuration.

## Fault verification

The `wal-verification` adapter runs two proxy processes and a cold replacement against one scheduled bucket. Each process has the production router, group commit worker and background maintenance on its own Tokio runtime with virtual time. The scheduler orders every GET, PUT, LIST and DELETE. It can fail a request, lose a reply after the write took effect, stall storage past the append deadline, or kill a process at any of those points. Abandoned writes can still take effect later.

- `append.wal.linearizable` searches for a sequential history that explains every receipt, conflict, range and validator, including atomic batches and bounded retention.
- `append.wal.durable` decodes the stored root and blocks independently after each write. Each root must extend all earlier ones. A receipt must already be stored when a client sees it.
- `append.wal.collection_safe` requires every block the current root names to exist.

```sh
cargo build --release --locked -p append-verification
python3 scripts/install-verifier.py
python3 scripts/wal-demo.py
```

The demo checks 384 schedules, replays each in a fresh process and requires the [listed scenarios](../verify.wal.json) to occur. It then removes the root precondition and expects a reproducible violation. The campaign works at the `object_store` interface. The AWS HTTP client, real providers, sessions, live tails, multiple shards and the replicated archive are outside its scope. CI also runs the [three-voter failover exercise](s2-benchmark.md#separate-raft-recovery-test) against RustFS.

### Real bucket qualification

[`qualify_wal.py`](../scripts/qualify_wal.py) races conditional writes, checks LIST after PUT and DELETE, and writes 192 records through two proxies while killing one. It then compares a cold recovery with every acknowledged receipt. It uses a fresh prefix and removes it afterwards.

```sh
python3 -m pip install aiohttp==3.14.5
python3 scripts/qualify_wal.py --endpoint https://ACCOUNT.r2.cloudflarestorage.com --bucket BUCKET
```

Cloudflare R2 passed three runs on December 24, 2026 from a cloud container with a bucket in eastern North America. Median first-try append latency was 395-506 ms with 16 concurrent writers. These short runs check behavior and are no benchmark. AWS S3 has not been tested. CI does not run this script because it needs credentials.

## Compaction, retention and online collection

| Option | Default | Effect |
| --- | ---: | --- |
| `--wal-shards` | 1 | 1-32 shards for the bucket-only service |
| `--wal-flush-ms` | 5 | Clock period for collecting queued appends, 0-1,000 ms |
| `--wal-inline-bytes` | 16,384 | Size up to which small groups merge into one inline tail, including row metadata, 0-1 MiB. Zero forces external blocks and disables inline commits |
| `--wal-commit-bytes` | 1,048,576 | Largest group committed inside the root PUT, and the budget for inline payloads awaiting copies, 0-4 MiB. At or below the tail size, only small tails commit inline |
| `--wal-compact-after` | 64 | Trigger compaction after 2-4,096 unsealed blocks |
| `--wal-maintenance-ms` | 5,000 | Time between background passes on each shard |
| `--wal-retain-records` | 0 | Last N records and receipts per object. Zero keeps all |

After a pass with no new commits, the next pass publishes a root without the payloads that have external copies.

The worker verifies old blocks and sorts live records by key and generation. It uploads the combined block, rechecks the source run and publishes the replacement with a conditional root write. Local readers keep their old block handles until the response completes. Collection skips a pass if a local read is pinned. Blocks carry the candidate revision in their path. The sweep only removes unreferenced blocks at or below the committed revision. A still-publishable future revision is protected. The next pass can clean up losing uploads and interrupted compactions. A reader on a different process can race collection and must retry an incomplete response. The original offline collector only handles the direct layout.

**Bounded retention is destructive and opt-in at creation.** It requires an expected offset on every record. Trimmed receipts expire along with payloads, and retrying their original offsets fails instead of adding duplicate bytes. Positions and generations never reset. HEAD reports the lifetime length and `Append-Start` identifies the first retained byte. A full GET after trimming returns 206 with the surviving absolute interval. Reads before that interval return 416. Physical reclamation happens asynchronously.

### Operational limits

The WAL bypasses direct mode's `--max-entries` cap. The RAM index scales with retained records, and the shard root scales with block count. The root has a 16 MiB encoded limit, block headers have a 16 MiB limit and payloads have a 64 MiB block limit. Large deployments should monitor memory, block counts and compaction progress. The standard 8 MiB single-append default still applies. Keep session concurrency within the memory available for decoded frames. The direct layout remains available for independent per-key publication, permanent retirement and older clients requiring that exact storage representation.

### Replicated archives

Add `--shared-wal` to a **new** SSD or replicated SSD deployment using [the tier instructions](local-tier.md). The archive follows `--raft-shards`. The leader collects consecutive committed prefixes from multiple keys within the configured drain limits. It verifies the digest and original receipt of each archived write and confirms the corresponding per-key watermark through Raft before evicting SSD bytes. On takeover the replacement leader can retry the same intents. Store identity distinguishes the new archive layout.

SSD clients still receive the local SQLite or Raft majority acknowledgment. The S3 archive follows asynchronously. The local tier retains its existing manifest and quota limits and object routes. Bounded retention and permanent retirement are disabled for this archive. The session, atomic batch and tail endpoints described above are on the bucket-only WAL service. Never run an independent writer against a live SSD archive. To inspect a fully drained archive with a fresh proxy after the tier has stopped, match the archive prefix and shard count.
