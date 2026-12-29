# S3 append semantics

This page describes the direct per-object layout. For cross-key group commit, live subscriptions and bounded retention, see the [shared S3 WAL](shared-wal.md).

## Storage and API boundary

The proxy exposes virtual append objects at `/v1/objects/{key}`. POST appends a nonempty body; GET reads a snapshot, HEAD returns its metadata, and GET supports a single byte range. The proxy supports an optional bearer token and binds to loopback by default. A non-loopback listener requires a bearer token.

The backing bucket stores one mutable root manifest, immutable metadata snapshots and immutable payload segments under the configured prefix. Direct bucket GET returns that storage representation. Clients obtain concatenated object bytes through the proxy. Maintenance-enabled deployments support permanent object retirement and an offline sweep of unreferenced segments and metadata snapshots. The native S3 REST gateway and S3 Express append have separate protocols.

Use an exclusively owned storage prefix. External overwrite, deletion, lifecycle expiration, or mutation of roots, snapshots or segments invalidates the persistence assumptions. Each proxy instance must share the same configured size limits and storage prefix for a given virtual object.

## Commit and retry protocol

The shared `append-core` planner is called by both the HTTP service and the deterministic simulator. The HTTP service performs these storage operations:

1. Read the current root and its opaque version/ETag. The root pins a specific set of immutable metadata pages.
2. Resolve an existing idempotency receipt before checking the current append offset or manifest capacity.
3. Check the optional expected offset and capacity. Plan the new segment descriptor and receipt. Seal any complete prefix pages.
4. Create the immutable payload and any new metadata objects concurrently. The payload upload starts together with the root read, since its name only depends on its contents. If a conditional create finds an existing object, verify the complete bytes before using it.
5. After all referenced objects are durable, publish the root with an atomic create/update precondition against the version just read. A conflicting writer forces a fresh read and a new plan.
6. Acknowledge the append after the manifest commit, or after a subsequent read confirms its receipt.

Appends to the same key that overlap in one process share these steps: while one root is being written, the next ones gather, and one conditional write publishes them all. Each keeps its own receipt. An append with an expected offset is only planned against a stored root that ends exactly there, so it can never be refused while an earlier attempt of it may still be published. A process plans on a root it has just written itself without reading it again. The condition of the root write decides whether that was right, and if not, the root is read again. An offset or ID conflict is only reported from a root that was current after the request arrived.

A process that uses several writers for one key can name itself in an optional `Append-Party` header. The reply to a successful append of a named party lists the others whose offsets this service process has refused since the last such reply. The SQLite extension uses this to notice other writers. It has no effect on what is stored.

The successful conditional manifest write is the append's linearization point. Payload publication and the idempotency receipt occur in the same logical manifest transition. The root records the generation and total length. Its inline tail and referenced pages preserve contiguous offsets, lengths, digests, segment paths, request IDs and original offset intent.

`Idempotency-Key` identifies one append intent within one virtual object. A successful retry returns its original receipt, including the original commit generation and total length immediately after that append. Reusing the ID with a different body, length, or `Append-Offset` returns a conflict. Two concurrent blind appends may both succeed after CAS retries. Two new requests requiring the same offset can yield one success and one offset conflict.

The current append planner accepts 1-128 visible ASCII bytes for an idempotency key and rejects zero-byte appends. Object names contain 1-1024 bytes without control characters. Internal object and segment names are hash-derived.

A timeout or a lost storage response can leave the commit outcome unknown. The service rereads durable state and resolves the receipt before attempting further work. If the retry/time budget expires, HTTP 503 instructs the caller to retry with the same key, identical body, and identical offset intent. A 503 does not establish that no append occurred. New appends normally return HTTP 201; resolved retries return HTTP 200; conflicting IDs or offsets return HTTP 409.

## Paged manifests

The direct Rust S3 writer and the local tier's S3 archive use a layout inspired by [Chroma WAL3 manifest compaction](https://github.com/chroma-core/chroma/tree/de23e66316caa9edbc571427c9d9e617a8abf458/rust/wal3#manifest-compaction). The proxy keeps byte offsets and per-request idempotency. It uses its own storage format and has no Chroma dependency.

- **Root** at `objects/<key digest>/manifest.json`. Logs through 64 entries keep the original flat JSON format. On append 65 the writer moves the first 64 descriptors into a page and keeps receipt 65 inline. Each later rollover leaves the newest 1-64 entries in the root.
- **Pages** at `snapshots/<SHA-256 of JSON>`. Each immutable page holds 64 ordered descriptors. Its pointer has an exclusive byte interval, digest and 32-bit SHA-256 prefix for each request ID.
- **Directories** in the same content-addressed namespace. When 32 pages accumulate, one immutable directory stores those page pointers. Each covers 2,048 entries. At the supported ceiling of 100,000 records the root has at most 48 directory pointers, 31 page pointers and 64 inline records. Directory reads use a per-service cache of up to 128 verified directories. Writers fetch the mutable root, or use the one that the same process has just written.

A retry first checks the inline tail. For older history, the proxy scans the page fingerprints, loading missing directories with bounded concurrency. A matching fingerprint only identifies a candidate page. The proxy checks the full request ID, length, payload digest and original offset intent. Generation comes from the absolute position in page order. A fingerprint collision costs an extra page read. An unavailable candidate cannot be treated as an absent receipt.

The v2 root checksum covers its canonical JSON with the checksum field omitted. Each child must match its SHA-256, count and contiguous byte interval. Page fingerprints are checked against the actual entries on load. Full snapshot materialization also checks all request IDs for duplicates. The offline collector reads directories fresh, even when a cached copy exists. Checksums detect corruption under the exclusive-prefix assumption. A principal able to replace the root can replace its checksum too.

### Upgrades

Upgrade readers, writers, drainers and maintenance tools before allowing v2 publication on a shared prefix. During a rolling upgrade start new writers with `--flat-manifests` or `APPEND_FLAT_MANIFESTS=true`. Remove that setting once every process can read v2. The Rust equivalent is `AppendService::with_flat_manifests(true)`.

A successful new append to a longer v1 object seals its existing full pages in the same CAS. Reads and retries leave v1 intact. Older binaries cannot open a v2 root. The compatibility flag preserves existing v2 logs in v2. A failed upgrade attempt can leave unreferenced immutable objects, which the offline collector handles.

SQLite and Raft still retain full local manifests. A memory-tier import from S3 materializes the full log and must fit its local byte and state limits. This change applies to the Rust append service. The native gateway and Cloudflare Durable Object use separate formats.

## Snapshot reads and integrity

GET pins one root, reads only directories and pages intersecting the requested bytes, then fetches the selected payloads. HEAD, matching If-None-Match requests and tail-only ranges need no historical metadata. These operations do not audit unrelated pages. Concurrent appends cannot change the snapshot being streamed. The service remembers the last roots it has seen, up to 16 MiB of them. While it reads the current root, it already fetches the segments that the remembered one names, up to 4 MiB, and answers from the current root. Segment requests run with bounded ordered prefetch, where small segments count little: up to 64 of them are fetched at once as long as they add up to no more than 4 MiB. Each selected segment is fully fetched, bounded, and verified against its stored SHA-256 and length before its bytes are emitted. Range requests slice those verified segment buffers, including ranges crossing segment boundaries.

This design trades some small-range read amplification for whole-segment verification: a range intersecting a segment still fetches that whole segment. The proxy returns a validator derived from the pinned root bytes, handles `If-None-Match`, and ignores Range for HEAD. It leaves the validator out of the answer to a request with `Prefer: return=minimal`, which saves a local tier from hashing the manifest. Multiple ranges and the wider S3 conditional/header surface are outside this release's HTTP contract. A later backend failure during an HTTP stream terminates the body; consumers must treat an incomplete body as a failed read.

## Backend requirements and primary sources

A compatible backend must provide strongly consistent manifest reads and atomic conditional creation/replacement. These requirements need validation for each S3-compatible provider.

| Requirement | AWS documentation |
| --- | --- |
| Conditional creation uses `If-None-Match: *`; replacement uses `If-Match` with the observed ETag. Conditional writes use Signature Version 4. | [Conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) |
| A failed condition can return 412; concurrent conditional conflicts can return 409. Re-read current state before choosing the next logical append transition. | [PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) and [conditional write behavior](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html#conditional-write-behavior) |
| S3 supplies strong read-after-write consistency and atomic single-key updates. Multi-object publication remains the proxy's responsibility. | [S3 consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel) |
| ETags have differing checksum semantics across upload and encryption modes. Preserve them as opaque conditional-write tokens and use a separate payload SHA-256. | [Object integrity and ETags](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html) |
| Native append applies to S3 Express One Zone directory-bucket objects, uses a matching write offset, and has a 10,000-part limit. | [Directory-bucket append](https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-buckets-objects-append.html) |

The production S3 driver uses `object_store` with ETag-match conditional writes. A bucket named `gs://NAME` uses Google Cloud Storage's native client, which conditions writes on object generations. Google documents ETag conditions for reads only, so its S3-compatible API is unsupported. Run `append-proxy --prepare` with the options of a service to check that its bucket honors conditional writes. The service has no correctness-critical local lock. It remembers the root it last wrote to a key, but only the backend's condition makes a commit valid. Separate proxy processes serialize through the backend's single-key CAS. The in-memory mode is ephemeral and intended for the local demonstration.

## Operation cost and bounds

| Operation | Uncontended direct S3 requests |
| --- | --- |
| New append | One root GET, one segment PUT and one conditional root PUT, plus rollover and lookup costs below |
| Overlapping appends to one key | One segment PUT each, and one conditional root PUT for each group |
| Existing receipt in tail | One root GET |
| Older receipt | One root GET, one GET per uncached directory and one per candidate page |
| Queued tier drain batch | Same as new append with a single packed payload, plus any new pages and directories |
| Whole-object GET | One root GET, one per uncached directory and page, and one per logical payload |
| Range GET | One root GET, intersecting uncached directories and pages, and one GET per intersecting payload |
| HEAD | One root GET |

A full page adds one PUT every 64 entries once the next record arrives. Every 32 pages add a directory PUT. For an unseen ID, directory cache misses add one GET per missing directory. A fingerprint hit adds a page GET. Warm checks still scan fingerprints in memory. Conflicts, failed responses and immutable-object verification can add requests. Writes to a single key serialize at the root CAS. [Reproduce the transfer benchmark](snapshot-benchmark.md).

Defaults are 8 MiB per append, 4 MiB per encoded metadata object, 4,096 committed appends per virtual object, four prefetched segments (more if they are small), 32 application retry attempts, a 10-second I/O timeout, a 30-second append deadline and 16 active HTTP requests. Use `--max-entries` to set a consistent entry limit up to 100,000 on every reader, writer and collector. Both limits apply. Matching retries still resolve at capacity.

Read memory scales with selected metadata, segment prefetch, maximum segment size and downstream buffers. A full read, public Rust snapshot or archive import can materialize all descriptors. POST bodies are bounded and buffered before upload. Configure concurrency and payload bounds together.

## Offline segment garbage collection

Use the same bucket, region, endpoint and exclusive append prefix as the service. The first command reports the number and bytes of unreferenced segments and metadata snapshots. The second command takes a fresh inventory and deletes the candidates.

```sh
target/release/append-proxy --bucket "$APPEND_S3_BUCKET" --prefix "$APPEND_PREFIX" --collect-segments
target/release/append-proxy --bucket "$APPEND_S3_BUCKET" --prefix "$APPEND_PREFIX" --collect-segments --apply-offline
```

Before applying the sweep, stop all readers, writers, tier drainers and other processes that use the prefix, and let outstanding storage requests finish. Keep the prefix exclusive until the command exits. A writer can pause between segment upload and manifest publication. A reader can still be consuming an older snapshot. A preview taken during traffic is advisory. Appends that are refused, or cut off before their commit, also leave the segment they had begun to upload.

The collector validates all roots under `objects/` and their complete snapshot trees before deleting anything. It marks every reachable directory, page and segment, then sweeps managed names in `segments/` and `snapshots/`. Unknown names remain untouched. A reference to any interval in a packed segment retains the whole pack. An unreadable manifest aborts the mark phase before deletion. A partial sweep can be rerun. The operation needs strongly consistent listing and memory proportional to the number of reachable object keys. With bucket versioning, S3 retains noncurrent versions according to the bucket's lifecycle policy.

### Permanent object retirement

The Kafka collector, the Redis server and [SQLite databases](../crates/append-sqlite/README.md) use the authenticated append route `DELETE /v1/objects/{key}`. Enable it with `--allow-retire`, during maintenance for Kafka or permanently for Redis and SQLite. An exact `If-Match` validator retires an existing version. `If-None-Match: *` reserves an unused key against a delayed uploader. GET, HEAD and future appends to a retired name return HTTP 410. Use retirement only after an application has durably replaced the object and its receipts. Each tier keeps a small marker for that name. [Kafka checkpoint and collection procedure](../kafka/README.md#checkpoint-and-collect-a-node-journal) · [Redis checkpoints and cleanup](../redis/README.md#checkpoints-and-cleanup)

## Verification scope

The production-router campaign runs the append service and its AmazonS3 client under a deterministic scheduler. It injects faults around storage publication and checks complete operation histories for linearizability and durable effects. The original planner simulation and real-socket client tests provide complementary evidence. Live provider qualification requires a corresponding backend integration run. See [the service verification report](service-verification.md).

## HTTP admission and stalled clients

POST body ingestion uses the configured I/O timeout (10 seconds by default). An incomplete body returns 408 before append processing starts. Admission uses immediate load shedding: saturation returns 503 with Retry-After, without an unbounded queue of semaphore waiters. GET streams retain their permit through completion or cancellation. A deployment edge should enforce downstream idle/write deadlines so a stalled reader cannot retain a bounded slot indefinitely. The append operation itself has a 30-second deadline and at most 32 attempts by default.
