# Redis on s3-append

`s3-redis-server` runs the BSD-licensed Redis OSS 7.2.17 command engine with s3-append as its persistence layer. Clients connect directly over RESP2 or RESP3. Redis keeps the working dataset in RAM. Each event-loop flush sends the native append-only file (AOF) bytes to the append service and waits for a validated commit receipt before releasing replies. Concurrent and pipelined writes can share that round trip. A slow commit can also delay reads on that server.

## Run locally

The Linux build uses the repository's pinned Rust toolchain, Git, a C compiler, GNU Make, GNU patch and standard shell utilities. It fetches Redis at commit `83937c51afb53e1c69661c8e1533e0e19b896fe1`. Set `REDIS_SOURCE` to a checkout at that revision to build offline with cached Cargo dependencies.

From the repository root, build the server, matching CLI and append proxy. Start the proxy with durable local SSD staging.

```sh
redis/build.sh
cargo build --release --locked -p append-proxy
target/release/append-proxy --ssd-dir .local/redis-ssd --allow-retire --listen 127.0.0.1:8787
```

Start the Redis server in a second terminal.

```sh
export S3_REDIS_ENDPOINT=http://127.0.0.1:8787
export S3_REDIS_NAME=orders
target/release/s3-redis-server --bind 127.0.0.1 --port 6379
```

Use any Redis client in a third terminal. Restarting the Redis server with the same endpoint and name recovers the list.

```sh
target/release/redis-cli RPUSH jobs first second
target/release/redis-cli LRANGE jobs 0 -1
```

For direct S3 commits, set `APPEND_S3_BUCKET`, `AWS_REGION` and the proxy's normal AWS credentials, then start `target/release/append-proxy` in direct mode. Set `APPEND_S3_ENDPOINT` for an S3-compatible provider. An SSD proxy with a bucket acknowledges its SQLite WAL commit and drains to S3 in the background. Direct mode acknowledges the S3 manifest commit. The proxy's memory mode is ephemeral. `--allow-retire` lets Redis remove history that a checkpoint has replaced. [Storage modes](../docs/local-tier.md) · [Append guarantees](../docs/s3-semantics.md)

### One process for Redis and the append service

The server can run the append service itself. Its commits then need no connection. In local tests this made small serial writes more than twice as fast with `--memory` and about twice as fast with `--ssd-dir`. Reads did not change. With a bucket alone, the storage takes most of the time. Give the options of `append-proxy` after `--`:

```sh
S3_REDIS_NAME=orders target/release/s3-redis-server --bind 127.0.0.1 --port 6379 \
  -- --ssd-dir .local/redis-ssd --allow-retire
```

- The service still listens at its `--listen` address, 127.0.0.1:8787 by default. Other programs can use the storage there, and a replacement server can take over the database.
- Redis and the service start and stop together. Stopping Redis also takes the storage away from other programs. With `--memory` it discards the data.
- Data in `--ssd-dir` that is not yet in the bucket stays on the disk when the server stops. The next start continues the upload. A bucket problem does not delay the stop.
- With `--raft-peers`, the server is one of the voters. At startup and after the loss of a leader it waits up to 30 seconds for the voters to elect one. Then it stops. Until then Redis answers no client, because a commit is waiting.
- An existing database works in either setup. Stop the separate `append-proxy` before giving its directory to the server.
- `RUST_LOG` sets the log filter of the service. It writes to standard error.

| Redis server setting | Meaning |
| --- | --- |
| `S3_REDIS_ENDPOINT` | Append API origin. Required without a service in this process, and otherwise ignored. HTTPS and loopback HTTP are accepted. `S3_REDIS_ALLOW_HTTP=1` enables other HTTP origins. |
| `S3_REDIS_NAME` | Required logical database namespace. Use 1–128 ASCII letters, digits, dots, underscores or dashes. Each namespace includes the Redis logical databases selected with `SELECT`. |
| `APPEND_BEARER_TOKEN` | Credential for an authenticated append endpoint. Configure Redis client authentication separately using the normal Redis ACL or password configuration. |

## Compatibility

A live differential test starts an unmodified Redis OSS 7.2.17 server and a fresh append-backed server. **225 of the reference's 241 top-level commands (93.36%)** completed representative calls with matching replies or equivalent time-dependent fields. The suite also compares binary payloads, errors, RESP3 maps, optimistic transactions and Pub/Sub delivery. The server registers 236 top-level commands. Redis command metadata matches for 365 of 370 command and subcommand entries. The executed-command percentage counts each top-level command once, including a command with several tested forms.

The target is standalone Redis OSS 7.2.17. The five omitted commands are `FAILOVER`, `PSYNC`, `REPLICAOF`, `SLAVEOF` and `SYNC`. Redis Cluster, Sentinel, native extension modules and the interactive debugger are outside this server's scope. Persistence settings are fixed at `appendonly yes` and `appendfsync always`. `BGREWRITEAOF` publishes a checkpoint. Lua scripts must keep AOF propagation enabled. Local RDB exports via `SAVE` and `BGSAVE` are supported. Redis ACL/configuration files and ephemeral features such as Pub/Sub subscriptions retain their native lifetimes. [Executed commands and omissions](../verification/evidence/redis/compatibility.json)

Eight upstream Redis test suites also passed 391 cases against the running server, covering integers, bitfields, bit operations, strings, transactions, hashes, geo commands and Pub/Sub. The upstream external-server harness skipped its inapplicable cases. [Suite names and tag filters](../verification/evidence/redis/upstream.json)

## Journal and recovery

Each namespace has one active primary. Stop or remove the old process from client routing before bringing up its replacement. Startup restores the latest checkpoint, replays the verified journal after it and appends a unique writer claim at the recovered offset. An old writer's next commit fails its offset check and the process exits before sending a success reply. Until then, that process can still serve reads from its old in-memory state. The claim provides write fencing. Operators control routing and failover.

Small AOF flushes commit in one conditional append. Flushes over 256 KiB first append a small reservation that lists their chunks for later cleanup. They then stage immutable payload chunks of up to 1 MiB with up to four transfers in flight. One conditional descriptor publishes the complete flush, including a large `MULTI`/`EXEC` transaction. A retry reuses its request ID, bytes and expected offset. An inconclusive receipt after three attempts or a conflicting offset stops the process. After a client loses a connection, a write may already be committed. Retrying a non-idempotent Redis command such as `INCR` has the usual ambiguous-outcome semantics.

The journal rotates after 128 frames per append object. Each part has a deterministic successor. Recovery validates framing, chunk lengths and SHA-256 and streams the checkpoint and the original AOF after it into an unlinked temporary file for Redis's native loader. This preserves database selection, absolute expiries, stream IDs and the actual effects of scripts and random operations. Restart time and temporary disk space scale with the checkpoint and the commits after it.

## Checkpoints and cleanup

The server publishes checkpoints in the background while it serves clients. It seals the journal at a part boundary and forks. The child writes the dataset to an unlinked temporary file in Redis's RDB format. A separate thread uploads that file in chunks, reads it back to check its SHA-256 and publishes an immutable index entry last. Clients wait for the seal, the fork and one small journal append. Commits continue during everything else and stay in the journal after the checkpoint. A crash before the index entry leaves the previous recovery path in place.

A checkpoint starts in any of these cases:

- The replay has outgrown the last checkpoint by `auto-aof-rewrite-percentage` (100 by default) and exceeds `auto-aof-rewrite-min-size` (64 MiB by default). Both can be changed with `CONFIG SET`.
- The journal has 1,024 parts since the last checkpoint, or one part for each MiB of that checkpoint if that is more. This bounds the requests needed to replay many small commits.
- A client sends `BGREWRITEAOF`.

Setting `auto-aof-rewrite-percentage` to 0 leaves only the command. The first two cases also apply to a journal from an earlier version, so its first checkpoint can start right after an upgrade. After three failures in a row, automatic attempts back off from one minute to one hour. `INFO persistence` reports checkpoints in the `aof_rewrite` and `aof_last_bgrewrite_status` fields. The child needs copy-on-write memory, and the temporary file needs disk space for the dataset.

Cleanup follows each checkpoint and resumes after a restart. It needs an append service started with `--allow-retire`, and is unavailable with `--shared-wal`. Without it, checkpoints still shorten startup, and the server logs once per checkpoint that old data stays in storage. Cleanup reads the published checkpoint again before it removes anything. It then retires earlier snapshots, sealed journal parts before the checkpoint, and the chunks that those parts list, including chunks from interrupted uploads. A retired name keeps a small permanent marker that also rejects delayed uploads. A replacement server that is starting while its checkpoint is retired starts over from the newer one.

What cleanup frees depends on the storage mode:

- **SSD without a bucket.** Space returns to the shard quota. `--local-state-bytes` must hold the old history and the new snapshot together until cleanup finishes. A full shard refuses commits, which stops Redis.
- **Direct S3.** Retired objects become unreadable, and the [offline segment sweep](../docs/s3-semantics.md#offline-segment-garbage-collection) deletes their bytes.
- **SSD with a bucket.** The SSD copy is retired once it has drained. The bucket keeps the complete history.

Upgrade every server that may open a namespace before enabling `--allow-retire`. An earlier version replays from the first part and refuses to start once that part is retired. Until then it can still read a namespace with checkpoints. Chunks that an earlier version staged and never published have no journal record and remain in storage.

In a local test, 134,000 separate `INCR` commits to an in-memory append service took about 46 seconds to replay at startup without checkpoints and about 1 second with the default settings.

## Performance

These are medians of three local loopback TCP runs using `redis-benchmark`, 64-byte values and 4,096 populated keys. Each pipelined trial used 32 clients, pipeline depth 16 and 100,000 requests per operation. The serial trials used one client and 500 requests per operation. The native reference used `appendfsync always`. The RustFS measurements used a disposable local container and the direct S3 append path.

| Commit backend | Pipelined SET/s | Pipelined GET/s | Serial SET p50 | Serial SET p99 |
| --- | ---: | ---: | ---: | ---: |
| Native Redis local AOF | 322,581 | 1,639,344 | 0.263 ms | 0.639 ms |
| s3-append SSD staging | 134,771 | 1,960,784 | 1.175 ms | 3.303 ms |
| s3-append direct to local RustFS | 35,448 | 1,785,714 | 6.887 ms | 11.503 ms |

Reads after recovery need no storage round trip. Direct-write latency depends on the backing provider, its network path and batching. [Raw runs and latency percentiles](../verification/evidence/redis/benchmark.json)

## Reproduce the checks

```sh
redis/build.sh --reference
cargo build --release --locked -p append-proxy
python3 redis/tests/compatibility.py
python3 redis/tests/barriers.py
python3 redis/tests/checkpoints.py
python3 redis/tests/recovery.py
python3 redis/tests/recovery.py --rustfs
python3 redis/tests/benchmark.py --rustfs
```

The RustFS checks require Docker. The recovery tests kill Redis and the append service, as two processes and as one, reopen the database from a fresh Redis directory, and check pipelined counters, transactions, expiries and large records, with and without checkpoints. The checkpoint test kills the server before and after each storage write of a checkpoint and its cleanup. Each time it checks the recovered data and that the next checkpoint leaves no obsolete object behind. It also resumes a stalled checkpoint after another primary has taken over. The barrier test holds a remote commit open, refuses publication of a staged transaction and checks startup against a damaged frame.

The bounded verifier drives the native server and real append HTTP service through a fault-injecting transport. Actions include a dropped receipt, process death after commit, a refused append, competing primary claims and checkpoints. The campaign uses a counter and two-increment transactions. Every trace is replayed in a fresh process.

```sh
python3 scripts/install-verifier.py
.tools/bin/verify-local run verify.redis.json --out .verify/redis-run \
  --runs 12 --steps 16 --seconds 120 --timeout 8 --seed 73
```

The recorded campaign predates the checkpoint action. It completed 192 actions in 12 runs and replayed each trace exactly. A test transport that acknowledged an unpublished record produced a reproducible recovery failure. Its minimal scenario needs one action, an acknowledged increment followed by a crash. The same scenario passed on the real implementation. [Campaign](../verification/evidence/redis/campaign.json) · [Reduced failure](../verification/evidence/redis/missing-commit-minimized.json) · [Regression replay](../verification/evidence/redis/missing-commit-regression.json)

Redis source and the linked native engine are distributed under its BSD terms. New integration code follows this repository's Apache-2.0 license. [Redis license](REDIS-COPYING) · [Project license](../LICENSE)
