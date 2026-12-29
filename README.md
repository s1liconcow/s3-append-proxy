# S3 Append Proxy

**[Website and documentation](https://s1liconcow.github.io/s3-append-proxy/)** · [Get started](https://s1liconcow.github.io/s3-append-proxy/guide/getting-started.html)

S3 Append Proxy accelerates Amazon S3 and compatible object stores and adds **APPEND** for growing objects. The proxy commits new bytes and metadata without rewriting the entire object. This enables an ordered **B+ tree key-value store** and **SQL-on-S3** through the Rust and Python clients.

**Shared S3 WAL.** Group concurrent keys under one conditional commit, send atomic batches or pipelined requests, and follow committed bytes over SSE. The new storage layout includes exact receipt indexes, background compaction and online collection. [Setup and API](docs/shared-wal.md) · [Head-to-head with S2 Lite](docs/s2-benchmark.md)

**96.7% less metadata traffic on a 4,096-append log.** The Rust S3 writer keeps recent receipts in the root and seals older entries into immutable pages. In a local S3 wire test, metadata reads and writes fell from 6.24 GB to 205 MB. Requests rose by 0.53%. [Benchmark and reproduction](docs/snapshot-benchmark.md) · [Interactive walkthrough](https://s1liconcow.github.io/s3-append-proxy/pages/#protocol)

- **S3 gateway.** Existing SDKs can use the native S3 REST API with optional RAM or SSD read caching and durable PUT writeback. [Gateway setup](docs/s3-api.md)
- **Append service.** Add bytes with idempotent retries, optional expected offsets, and snapshot reads. Appends can commit directly to object storage or stage locally and drain in the background. [Append semantics](docs/s3-semantics.md) · [SSD staging and Raft replication](docs/local-tier.md)
- **Client interfaces.** The B+ tree supports indexed point lookups and ordered range scans. SQLite runs in the client and persists changed pages through APPEND. SQL can query the same tree through `shared_btree`. [Rust client](crates/s3-proxy-client/README.md)

- **SQLite databases.** Open a database that lives in the append service from any program that can load a SQLite extension. It reads only the pages it needs, takes serializable transactions from many hosts at once, with an optional coordinator for many readers and writers, and can be branched or restored to an earlier time without a copy. [Setup, guarantees, limits and performance](crates/append-sqlite/README.md)

- **NBD disk.** Open a sparse block volume from Rust or export it to a VM or filesystem with nbdkit. [Standalone disk and Rust API](crates/append-nbd/README.md)

- **Shared filesystem.** Mount one volume on many hosts with FUSE or NFS, open it from unmodified programs with `LD_PRELOAD`, or use the HTTP, C and Rust APIs. Changes through any of them are visible to all others at once. [Setup, guarantees, limits and performance](docs/filesystem.md)

- **Redis server.** The Redis OSS 7.2.17 engine serves RESP2/RESP3 and commits its append-only log through the append service. Live differential tests exercise 225 of 241 top-level commands (93.36%). Background checkpoints bound startup replay and let the server remove superseded history. [Build, compatibility, recovery and benchmarks](redis/README.md)

- **Kafka gateway.** Kafka 4.4.0 brokers and controllers commit native record batches, transaction state and recovery metadata to the Raft-backed append service. A fresh gateway restores its local read cache from the latest checkpoint and journal tail. Operators can collect superseded history. [Run the gateway, compatibility checks and benchmarks](kafka/README.md)

- **etcd gateway.** The etcd 3.7.4 gRPC and HTTP/JSON APIs use a native s3-append journal for Raft entries, hard state and incoming snapshots. The existing replicated tier commits that journal. [Run the gateway and reproduce the compatibility and recovery tests](etcd/README.md)

## Quick start

Build with the repository's pinned Rust toolchain and start an in-memory append service.

```bash
cargo build --release --locked -p append-proxy
target/release/append-proxy --memory --listen 127.0.0.1:8787
```

In another terminal, append bytes and read the object back.

```bash
curl --fail-with-body http://127.0.0.1:8787/v1/objects/logs/example \
  -H 'Idempotency-Key: record-1' -H 'Append-Offset: 0' --data-binary 'hello '
curl --fail-with-body http://127.0.0.1:8787/v1/objects/logs/example \
  -H 'Idempotency-Key: record-2' -H 'Append-Offset: 6' --data-binary 'world'
curl --fail-with-body http://127.0.0.1:8787/v1/objects/logs/example
```

For an S3-backed append service, set `APPEND_S3_BUCKET` and `AWS_REGION`, configure AWS credentials, and run `target/release/append-proxy`. Use `APPEND_PREFIX` to reserve a namespace for the proxy's roots, snapshots and segments. Set `APPEND_S3_ENDPOINT` for a compatible store, or name a Google Cloud Storage bucket as `gs://NAME`. [Backend requirements](docs/s3-semantics.md#backend-requirements-and-primary-sources)

## Shared log for concurrent writers

Use a fresh prefix. With this configuration the proxy waits for object storage before acknowledging each batch.

```bash
target/release/append-proxy --bucket "$APPEND_S3_BUCKET" --prefix events-v1 \
  --shared-wal --wal-flush-ms 5 --max-inflight 128
```

The object API remains available. See [pipelining, tailing, retention and Raft archival](docs/shared-wal.md) for the additional endpoints and durability settings.

## Growing a log on direct S3

On append 65, the proxy seals the first 64 receipts. It groups every 32 pages into a directory. A single conditional root write publishes each commit. HEAD and recent range reads skip the older pages. Retrying an old request still returns its original offset and generation.

Direct S3 defaults to 4,096 entries per object. Set `--max-entries 100000` for longer logs. The SQLite and Raft tiers still keep full local manifests. [Storage layout and limits](docs/s3-semantics.md#paged-manifests)

**Rolling upgrades** require `--flat-manifests` on new writers until every reader, writer and collector supports v2. The next new write to a log longer than 64 entries can upgrade the root. Older binaries cannot read upgraded logs. [Upgrade procedure](docs/s3-semantics.md#upgrades)

## Python examples

With the local service running, use Python 3.10+ to build the binding and run the example.

```bash
python3 -m venv .tools/python
. .tools/python/bin/activate
python -m pip install './crates/s3-proxy-python[orm]'
python scripts/client-demo.py
```

The demo commits a Python `dict` to the Rust B+ tree, writes prices with a SQLAlchemy ORM session, and joins the prices to the B+ tree entries. Both clients open the same named append-backed store. [Python demo](scripts/client-demo.py) · [Python client usage](crates/s3-proxy-client/README.md#python)

## Deployment and verification

- **[Deploy one node or an HA cluster](deploy/README.md)** to AWS, Google Cloud, Hetzner, Fly.io or Cloudflare
- [Cloudflare R2 append deployment and measurements](docs/cloudflare-r2.md) · [Native S3 gateway and TTFB benchmark](docs/cloudflare-native.md)
- [Append planner](docs/verification.md) · [S3 service](docs/service-verification.md) · [SSD replication](docs/tier-verification.md) · [Multi-client B+ tree and SQL](crates/s3-proxy-client/README.md#multi-client-verification)

Run the workspace tests with `cargo test --workspace --locked`. Run `python3 scripts/http-demo.py` after the release build to exercise append over HTTP. [Apache-2.0 license](LICENSE)

Run `python scripts/rustfs-client-test.py` after the release build and Python install. The test uses local Docker and curl with SigV4 support. It starts RustFS and two proxy processes, races B+ tree and SQLAlchemy writes, then starts a fresh proxy to verify recovery from RustFS. [Integration test](scripts/rustfs-client-test.py)
