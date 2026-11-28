# S3 Append Proxy

An asynchronous Rust proxy for the native S3 API and append-only objects. The native gateway streams the full S3 REST surface and accelerates eligible reads with RAM or SSD caching. The append service can write directly to S3 or stage appends locally for background drain. SSD append replicas can serve the same bucket through independent, key-sharded Raft groups.

The reusable verification controller, JSONL protocol, agent skill, and language-neutral examples live in [verify-local](https://github.com/s1liconcow/verify-local).

## Quick start

Requirements: Rust 1.100.0 and Python 3.10+. The toolchain file pins Rust, rustfmt, and Clippy. Linux is the exercised platform. The runtime proxy is a Rust binary; Python orchestrates the local demonstrations.

```bash
git clone https://github.com/s1liconcow/s3-append-proxy.git
cd s3-append-proxy
cargo build --release --workspace --locked
python3 scripts/install-verifier.py
python3 scripts/service-demo.py
python3 scripts/demo.py --skip-build
python3 scripts/http-demo.py
python3 scripts/tier-demo.py
```

The protocol and async toolbox dependencies and the verifier installer are pinned to the same immutable `verify-local` revision in [verification/toolchain.json](verification/toolchain.json). The installer puts the controller in ignored `.tools/`; a sibling checkout is unnecessary. The first build requires access to GitHub and the Rust package registry. Cached dependencies and tools support subsequent local runs.

## Workspace

| Component | Responsibility |
| --- | --- |
| `append-core` | Pure production append planning, idempotency intent, offsets, receipts, and manifest validation |
| `append-proxy` | Axum HTTP server, S3 adapter, immutable segments, conditional manifest writes, snapshot reads, and benchmark binary |
| `s3-proxy-client` | Pooled S3 and append clients with a shared B+ tree and optional SQL |
| `append-verification` | Production HTTP and S3 client verification with deterministic async scheduling and complete history checks |
| `append-sim` | Controlled transition adapter calling the production planner and an independent history oracle |
| `verification/` | Property contract, toolchain pin, reduced scenario, and retained evidence |

## Verification and evidence

The [direct S3 service campaign](docs/service-verification.md) drives the production HTTP router and S3 client under explicit scheduling. It injects failures at the transport boundary and checks complete POST, GET, and HEAD histories for linearizability and durable effects.

The multi-client campaign checks the shared B+ tree and SQLite against an independent reference model under overlapping writes, dropped transactions, and lost replies. [Client verification and reproduction](crates/s3-proxy-client/README.md#multi-client-verification)

The planner demonstration discovers a deliberately unsafe unconditional-write mutant, replays its failure exactly, reduces the action tape, applies the reduced scenario to the correct CAS implementation, and completes a fresh 100-run, 10,000-action campaign. The original defect reduced from 29 actions to six; the final stale writer would erase another writer's committed append.

- [Verification report](docs/verification.md) explains the properties, exact commands, model boundary, and results.
- [Machine-readable validation](docs/validation.json) records the current split-repository validation and provenance of retained benchmarks.
- [Current evidence](verification/evidence/current/) contains full failure, minimized, regression, and campaign artifacts generated from this checkout layout.
- [Original evidence](verification/evidence/original/) preserves the original combined-repository artifacts byte-for-byte, with their original identities and provenance.
- [Portable minimized scenario](verification/lost-update-scenario.json) describes the discovered schedule independently of a machine-specific execution identity.

Historical artifacts retain their recorded source, executable, and environment identities. Exact replay requires those identities. Run the demonstration to generate fresh local artifacts for this checkout. Detailed boundary and replay guidance is in [the verification report](docs/verification.md).

## Storage and high availability

Run with `--memory` for ephemeral local staging or `--ssd-dir PATH` for durable local staging. Configure an S3 bucket to drain staged records in the background. In HA mode, SSD replicas use a Raft majority per shard and public proxies forward requests to the appropriate leader. See [local staging and HA setup](docs/local-tier.md) for launch commands and recovery behavior.

The [Cloudflare R2 experiment](docs/cloudflare-r2.md) runs the append API on Workers, uses the Rust receipt planner through WebAssembly, and stages writes in per-object Durable Object SQLite before batching them to R2. For records already available together, `POST /v1/batches/{key}` returns individual idempotent receipts from a single SQLite transaction. The experiment includes live measurements against individual appends, fresh-key PUTs, and growing-object PUTs.

A separate Cloudflare Worker serves native S3 object reads, listings, and uploads over a private R2 bucket. It uses Durable Object SQLite for writeback. [Cloudflare deployment and TTFB benchmark](docs/cloudflare-native.md)

## Native S3 API

Run the native S3 listener with `--s3-api-upstream ORIGIN` and point a path-style AWS CLI, SDK, or the [Rust client](crates/s3-proxy-client/) at it. A local tier can reuse object bytes after live upstream validation. Opt-in response reuse eliminates upstream calls for eligible GET, HEAD, and OPTIONS requests. Writes acknowledge after S3 accepts them by default. Select `--s3-writeback-bucket BUCKET` with an SSD directory to acknowledge eligible PUTs after durable local staging and upload them in the background. [Gateway setup](docs/s3-api.md) · [Interactive simulator](https://s1liconcow.github.io/s3-append-proxy/)

## Append HTTP API

Start an ephemeral local instance:

```bash
target/release/append-proxy --memory --listen 127.0.0.1:8787
```

Append a record, append another, and read the resulting stream:

```bash
curl --fail-with-body -X POST http://127.0.0.1:8787/v1/objects/logs/example \
  -H 'Idempotency-Key: record-1' -H 'Append-Offset: 0' --data-binary 'hello '
curl --fail-with-body -X POST http://127.0.0.1:8787/v1/objects/logs/example \
  -H 'Idempotency-Key: record-2' -H 'Append-Offset: 6' --data-binary 'world'
curl --fail-with-body http://127.0.0.1:8787/v1/objects/logs/example
curl --fail-with-body -H 'Range: bytes=4-8' http://127.0.0.1:8787/v1/objects/logs/example
```

Repeat an append with the same ID, body, and offset intent to receive its original receipt. Changed content or changed offset intent under that ID is a conflict. Omitting `Append-Offset` requests a blind append, ordered by the winning conditional manifest writes.

For a real S3 bucket, configure the standard AWS credential chain, `APPEND_S3_BUCKET`, and `AWS_REGION`, then run without `--memory`. `APPEND_S3_ENDPOINT` supports a custom endpoint; `--allow-http` explicitly enables a local HTTP test endpoint. Use an exclusively owned prefix. `APPEND_BEARER_TOKEN` enables HTTP bearer authentication and is required when binding outside loopback. Place TLS and client connection/idle limits at the edge when exposing the service.

### Commit protocol

Each append writes a new immutable data segment, then publishes an updated manifest with an atomic conditional write. The successful manifest CAS is the commit point. The manifest stores order, offsets, hashes, and the original idempotency receipt. A conflict or ambiguous response triggers a fresh manifest read and receipt lookup. A retry resolves an existing receipt before validating a now-stale expected offset.

Readers pin one manifest and stream its immutable segments in order. Bounded prefetch and backpressure control buffering. Reads validate each fetched segment's length and SHA-256; a byte-range request fetches and validates the full overlapping segments. The underlying bucket contains segments and manifests; clients access logical concatenated objects through this proxy API.

The implementation uses Tokio, Axum, shared `Bytes`, a pooled `object_store` S3 client, bounded payloads, immediate load shedding, and bounded body ingestion. Appending transfers the new payload and the updated metadata. Metadata grows with the number of records, and a single hot object serializes at its manifest CAS.

### Limits and qualification

Defaults are 8 MiB per append, 4,096 manifest records, 4 MiB serialized manifest, 16 admitted requests, and 4 prefetched segments per reader. Full capacity returns an explicit error and retains idempotency receipts. The current release retains orphan segments and does not implement deletion, garbage collection, compaction, paged manifests, multipart upload, or the native S3 REST API on the append listener.

The proxy tests include actual AmazonS3-client requests against a local wire-contract emulator, opaque ETags, two service instances, stale CAS conflicts, committed writes with lost responses, bounded unresolved outcomes, concurrent appends, snapshot/range reads, validation, and stalled uploads. Dedicated real AWS qualification remains a separate deployment gate.

AWS offers native append for S3 Express One Zone directory buckets. This proxy's manifest/segment format is useful when targeting general-purpose buckets or compatible stores with the required conditional-write semantics. See [S3 semantics](docs/s3-semantics.md) and the [AWS native append documentation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-buckets-objects-append.html).

## Performance

Run the production service's local storage-path benchmark:

```bash
target/release/append-bench --records 2000 --objects 32 --concurrency 8 --bytes 65536
```

The benchmark reports throughput and p50/p95/p99 latency and verifies that all records committed. It measures hashing, append planning, manifest serialization and conditional updates against in-process memory storage. It reuses immutable payload buffers. HTTP transport, per-request upload allocation, network latency, AWS durability, and provider cost are outside that measurement. Use the recorded scope when interpreting [validation.json](docs/validation.json).

Recorded before the repository split on a shared Intel Xeon Platinum 8573C host with nine available logical CPUs:

| Workload | Appends/s | Logical MiB/s | p50 / p95 / p99 |
| --- | ---: | ---: | --- |
| 2,000 records over 32 objects, 8 workers, 64 KiB | 11,244 | 703 | 233 / 2,737 / 10,107 microseconds |
| 1,000 records on one object, 8 workers, 64 KiB | 725 | 45.3 | 1,322 / 2,577 / 54,385 microseconds |

These are local service-path measurements under the scope above. The hot-object result makes the manifest contention cost visible.

## Development

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

The integration tests exercise the actual S3 client against a local wire emulator, including local-tier recovery, drain retries after an S3 outage, and a three-voter proxy deployment. CI builds the release binaries, installs the pinned verifier, runs the service, planner, and local-tier campaigns and the HTTP demonstration, and retains generated evidence as a workflow artifact. See the [local-tier verification report](docs/tier-verification.md) for properties, discovered bugs and fault coverage.

The split moves application ownership out of `verify-local` while retaining the existing append implementation and property oracle. Original source provenance is [verify-local commit ceca480](https://github.com/s1liconcow/verify-local/commit/ceca4806546bb244c1885b96ff5f6eb762099222).

Apache-2.0 licensed.
