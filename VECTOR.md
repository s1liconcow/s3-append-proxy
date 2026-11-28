# Multi-client vector database on S3 Append

**Version 1 · Proposed specification · 28 November 2026**

The database stores dense vectors and typed metadata for clients that can connect through any gateway. A single expected-offset catalog append makes an entire mutation batch visible across all affected shards. A read pins one collection revision and combines each shard’s indexed rows with subsequent committed mutations. An acknowledged replacement or deletion therefore takes effect even while an index is being rebuilt. Exact lookup and filtered approximate nearest-neighbor (ANN) search use the same visibility rules.

`MUST`, `SHOULD` and `MAY` denote required, recommended and optional behavior.

[Public API](#public-api) · [Read consistency](#read-consistency-and-ranking) · [Commit protocol](#commit-protocol) · [Search execution](#query-and-index-implementation) · [Performance targets](#performance-qualification) · [Research basis](#research-basis)

## Storage and execution model

The v1 profile uses the direct-to-S3 mode of `s1liconcow/s3-append-proxy`, revision `f69bacf14160488c9b603bb3ad6a190783747775`, in one region. The batcher writes the original vectors and operations to an immutable delta, then publishes its reference in the collection’s catalog stream. The successful compare-and-swap (CAS) on the proxy’s catalog manifest orders commits within that collection. Batching increases rows per commit, and independent collections can publish in parallel. [Append service contract][proxy]

| Storage interface | Responsibility and required behavior |
| --- | --- |
| Logical append API | Use `AppendClient::append`, `length` and `read_range` for catalog epochs and deltas. The proxy resolves an existing receipt before checking the expected offset. Readers pin a prefix. A range fetch verifies each overlapping payload segment in full. [Rust client][client] |
| Native S3 API | Store immutable index packs and checkpoints under a prefix disjoint from proxy internals. Use create-only writes, complete upstream acknowledgment and verified range reads. The native gateway uses a separate listener. [Gateway contract][gateway] · [Conditional writes][aws-cas] |
| RAM and local NVMe | Cache tenant-scoped routing tables, quantized codes, recent rows and verified blocks. Workers recover their state from the catalog, deltas and reachable native objects. |

The proxy defaults to 8 MiB per append, 4,096 entries per manifest and 4 MiB of serialized manifest data. Catalog rotation MUST reserve capacity under both manifest limits. A direct-mode success confirms the backend manifest commit. Local SSD and Raft staging acknowledge before archival. The database MUST require backend-confirmed catalog, delta and referenced pack writes before acknowledging a client. The protocol works on qualified general-purpose S3 storage through the proxy. AWS’s native append operation has a separate contract for S3 Express One Zone directory buckets. [Append limits][proxy] · [Staging durability][tier] · [AWS directory-bucket append][aws-append]

```mermaid
flowchart LR
    C[Client sessions] --> G[Vector API and authorization]
    G --> W[Batcher and commit validator]
    G --> Q[Snapshot and query coordinator]
    W --> D[Immutable delta via append API]
    W --> L[Collection catalog via append API]
    Q --> L
    Q --> S[Shard search workers]
    S --> D
    S --> P[Immutable packs via native S3]
    I[Index and checkpoint workers] --> D
    I --> P
    I --> L
```

## Collection and row model

A tenant owns collections. The caller supplies a lowercase, hyphenated collection UUID and the service derives the tenant UUID from authenticated credentials. The pair identifies a collection for its lifetime. A revision is a collection-local unsigned 64-bit integer. Revision 0 is the empty collection. Each successful mutation **group** increments the revision by one. Several disjoint client transactions may share that revision. Maintenance records preserve the current data revision. A row version equals the revision of the group that last upserted it.

| Field | Contract |
| --- | --- |
| Schema | Immutable `dimension` (1–4,096), `metric` (`l2_squared`, `cosine`, `neg_inner_product`), `data_shards` (power of two from 1 through 256) and up to 64 declared metadata fields. Changing these requires a new collection and a rebuild. |
| ID and request key | Case-sensitive ASCII from `[A-Za-z0-9._~-]`. IDs are 1–128 bytes and client idempotency keys are 1–96 bytes. |
| Vector | Exactly `dimension` finite IEEE 754 binary32 values. Round JSON numbers once to binary32, ties to even. Reject overflow, nonfinite values and a zero-norm cosine vector after rounding. Canonicalize either signed zero to positive zero. Retain the original rounded coordinates. |
| Metadata | A map from declared names to `string`, `integer` or `boolean`. Field names match `[A-Za-z][A-Za-z0-9_]{0,63}`. Strings are valid UTF-8, at most 1,024 bytes, compared by bytes. Integers range from `−(2^53−1)` through `2^53−1`. Missing fields are allowed. Reject null, type coercion, duplicate JSON keys and undeclared fields. |
| Mutation | `upsert` replaces the entire vector and metadata, including removal of omitted metadata fields. `delete` writes a tombstone. An unconditional delete of an absent ID succeeds and records a receipt. |
| Batch | From 1 to 256 operations on unique IDs in one collection, at most 1 MiB of canonical operation bytes. Validate every operation before publication. All effects and the receipt appear together. Atomicity is scoped to one collection. |
| Preconditions | Omit `if_version` for unconditional mutation. Set it to `"absent"` for a missing or deleted row, or a positive decimal version string for a live row at that exact version. A failed condition rejects the whole client batch. |

Use independent, non-reusable physical namespaces per collection identity. The data shard of an ID is `uint64_be(SHA256(ascii(id))[0:8]) mod data_shards`. Replication and movement between workers MUST preserve this mapping.

## Public API

All paths below begin with `/v1/collections/{collection}`. Requests use TLS and JSON. GET responses and mutation receipts carry the collection UUID and the revision used. Encode revisions and row versions as canonical unsigned decimal strings with no leading zeros except `"0"`. Numeric distances use finite JSON numbers. Implementations MUST reject unknown v1 request fields. A client MAY supply a deadline. A server timeout after a write was dispatched has the retry semantics below.

| Method and suffix | Request | Successful response |
| --- | --- | --- |
| `PUT` at the collection path | Schema object with `dimension`, `metric`, `data_shards`, `fields` | 201 on creation, 200 on an identical-schema replay. Returns the collection and its schema. An existing collection with another schema yields 409. |
| `GET` at the collection path | None | 200 with schema, latest `revision` and `min_retained_revision`. |
| `POST /mutations` | Required `Idempotency-Key` header, body `{"operations":[…]}` | 201 for a new transaction, 200 for a replay. Both carry the same logical receipt fields and values. |
| `GET /receipts/{key}` | None | 200 with the original receipt. A 404 `NOT_OBSERVED` includes the catalog revision inspected. An in-flight request can still commit. |
| `GET /vectors/{id}` | Optional `at_revision` or `min_revision` query parameter | 200 with `id`, `row_version`, `vector`, `metadata` and the read revision. A 404 `ROW_ABSENT` carries the read revision. |
| `POST /search` | `vector`, `k` (1–1,000), optional `mode` (`ann` default or `exact`), `filter` and `read` | 200 with `collection`, `revision`, `exhaustive` and `hits`. Each hit includes `id`, `row_version` and `distance`. |

The service MUST authorize the current principal for the tenant and operation before disclosing collection, receipt or snapshot existence. Use read, write and administration privileges. Only trusted internal services may call the append and native storage listeners. A collection revision can be supplied by any authorized client of that collection.

### Worked exchange

Create `/v1/collections/00000000-0000-4000-8000-000000000007` with this PUT body.

```json
{"dimension":3,"metric":"l2_squared","data_shards":4,"fields":{"lang":"string","year":"integer"}}
```

Send this body to `POST /mutations` with `Idempotency-Key: mobile-17`.

```json
{
  "operations": [
    {"op":"upsert","id":"a","if_version":"absent","vector":[1,0,0],"metadata":{"lang":"en","year":2026}},
    {"op":"upsert","id":"d","if_version":"absent","vector":[0,1,0],"metadata":{"lang":"en","year":2025}}
  ]
}
```

On a fresh collection the receipt is

```json
{"collection":"00000000-0000-4000-8000-000000000007","key":"mobile-17","revision":"1","operations":2}
```

Send this request to `POST /search`.

```json
{"vector":[1,0,0],"k":2,"mode":"exact","filter":{"eq":["lang","en"]},"read":{"at_revision":"1"}}
```

The response is

```json
{
  "collection":"00000000-0000-4000-8000-000000000007","revision":"1","exhaustive":true,
  "hits":[{"id":"a","row_version":"1","distance":0},{"id":"d","row_version":"1","distance":2}]
}
```

Now submit a second batch with a new key and this body.

```json
{"operations":[{"op":"upsert","id":"a","if_version":"1","vector":[0,0,1],"metadata":{"lang":"fr"}},{"op":"delete","id":"d","if_version":"1"}]}
```

Its receipt is at revision 2. IDs `a` and `d` map to shards 2 and 1 respectively. The same exact English-language query at 2 returns an empty hit list. At 1 it still returns both rows while that revision is retained. Replaying `mobile-17` returns the first receipt, even after the change on both shards.

### Error responses

Return an error object with a stable `error` string and a request correlation ID. Where applicable include observed revision, offending public row ID and a `Retry-After` header. Implementations MUST distinguish a rejection before dispatch from an ambiguous write result.

| HTTP | Code examples | Meaning for the client |
| --- | --- | --- |
| 400 / 413 | `INVALID_ARGUMENT`, `REQUEST_TOO_LARGE` | Correct the schema, number, dimension, filter, duplicate ID or size before retrying. |
| 401 / 403 | `UNAUTHENTICATED`, `FORBIDDEN` | Authenticate or obtain the required privilege. Use a uniform response across inaccessible collections. |
| 404 / 410 | `COLLECTION_ABSENT`, `ROW_ABSENT`, `NOT_OBSERVED`, `SNAPSHOT_EXPIRED` | Row absence is snapshot-scoped. An unobserved receipt leaves an in-flight outcome open. |
| 409 | `SCHEMA_CONFLICT`, `KEY_REUSED`, `VERSION_CONFLICT`, `REVISION_AHEAD` | Inspect the error. Repeating an already committed request with its original contents remains safe. |
| 429 | `QUOTA_EXCEEDED` | Rejected before write dispatch. Respect backoff and reuse the logical key. |
| 502 | `DATA_INTEGRITY`, `UNSUPPORTED_FORMAT` | Operator action or repair required if verified replay cannot serve the request. |
| 503 | `COMMIT_UNKNOWN`, `REVISION_UNAVAILABLE`, `STORAGE_UNAVAILABLE`, `SEARCH_BUDGET_EXCEEDED`, `CATALOG_CAPACITY` | A dispatched write with uncertain outcome uses `COMMIT_UNKNOWN`. Retry with the same logical key and contents. Search failures carry no hit list. |

## Read consistency and ranking

**Latest.** An ordinary read MUST choose a collection catalog cut observed during the call. Pin the head length on the active unsealed epoch, or observe a seal and follow it. Route all shard work with one revision and layout. A write acknowledged before a latest read starts MUST be reflected in its snapshot. A concurrent write can fall on either side of the cut. A worker that lags MUST catch up, be replaced or fail the request by the deadline.

A gateway MAY share an in-flight head read among requests that were already waiting when it began. A latest request arriving after that observation completed requires a fresh cut. Workers may continuously tail committed deltas to keep the cost of catching up within the request deadline.

**At a revision.** `at_revision=R` selects exactly R. `min_revision=R` selects a fresh cut with revision at least R and is suitable for read-your-writes across gateways. In a search these are mutually exclusive keys in `read`. For an explicit historical cut above the observed head return 409 `REVISION_AHEAD`. For an unsatisfied minimum, wait up to the deadline, then return 503 `REVISION_UNAVAILABLE`. Below the published retention floor, historical reads return 410 `SNAPSHOT_EXPIRED`. A minimum below the floor still permits a current read.

**Distance.** Lower is better for every metric. The reference evaluator converts the stored/query binary32 coordinates to binary64. Form products and sums in increasing coordinate order using binary64 round-to-nearest, ties-to-even at each operation. The reference disables fused multiply-add. For squared L2 sum `(q[i] − x[i])²`. For negative inner product return the negative of the dot product. For cosine compute both sums of squares, divide the dot by the product of their square roots, clamp to [−1, 1] and subtract from 1. Canonicalize a zero distance to positive zero. Sort by ascending reference distance and then by ascending ID bytes. An optimized kernel MUST reproduce the reference ordering and the returned reference scores in exact mode. ANN MUST apply the same final scoring and ordering to its selected hits.

**Predicates.** A filter contains exactly one operator per node. The forms are `{"eq":[field,value]}`, `{"in":[field,[values…]]}`, `{"range":[integer_field,lo,hi]}`, `{"exists":field}`, `{"all":[nodes…]}`, `{"any":[nodes…]}` and `{"not":node}`. Range endpoints are inclusive. Either endpoint may be null to mean unbounded. Require at least one finite endpoint and reject reversed bounds. Leaves other than `exists` evaluate false on a missing field. `exists` tests presence and `not` applies ordinary Boolean negation. Values must match the declared type. Require nonempty lists, at most 64 members per list, depth at most 8 and at most 128 nodes. An omitted filter matches all live rows.

**Completeness.** Exact search MUST return the first `min(k,N)` eligible rows at R, where N is the live filtered count. `exhaustive:true` certifies exact top-k, including any deterministic pruning proof. An ANN result with `exhaustive:false` MUST contain k distinct eligible rows with exact final scores. It MAY omit a nearer row. If fewer than k candidates survive, expand or switch to exact search until completeness is proven. A query that exhausts its budget without satisfying these rules returns an error. A missing shard, an unavailable delta or a truncated range MUST never silently become an empty shard.

## Durable representations

Use the checked-out proxy’s `POST /v1/objects/{key}`, HEAD and single-range GET for logical streams. Convert internal half-open ranges `[s,e)` to `Range: bytes=s-(e−1)` for a nonempty interval. For immutable pack access use the native S3 API with write-through durability. Require strong reads for committed objects and atomic create-only writes. Preserve ETags as opaque validators. Use SHA-256 independently for content integrity. [Proxy wire contract][proxy] · [AWS consistency model][aws-consistency]

| Namespace, relative to an exclusive vector deployment | Representation |
| --- | --- |
| Append key `vdb/v1/T/C/catalog/E` | E is a zero-padded 20-digit epoch number starting at zero. Each successful append contains exactly one complete control frame. |
| Append key `vdb/v1/T/C/delta/H` | A complete bounded delta at offset 0, written once. H is lowercase hexadecimal SHA-256 over the entire delta. |
| Native key `vdb-native/v1/T/C/blob/H` | Immutable pack, directory, model or checkpoint page. H is the SHA-256 of the complete object. Create with `If-None-Match: *`. On an existing or ambiguous PUT, verify length and content digest or a trusted persisted full-object checksum before reuse. |
| Optional native key `vdb-native/v1/T/C/hint` | A fast route to an already committed epoch/checkpoint. Canonical discovery starts at epoch zero. |

T and C denote the canonical tenant and collection UUID strings. Streams are private to the vector service. Use disjoint physical prefixes for proxy internals and native objects. A native object reference is `[digest32, byte_length, codec]`. A delta reference is `[digest32, byte_length]`. Full-object reads validate the exact length and hash. A range read validates returned bounds, byte count and each decoded block against a hash in an authenticated directory. Reject overflow in any length or offset calculation.

### Canonical requests and deltas

Let `D(v)` be RFC 8949 core deterministic CBOR with definite lengths, shortest integer/length encodings, deterministic map-key order, no tags and no duplicate keys. Protocol arrays use the listed field order. Digests are 32-byte byte strings. Integers in durable structures are CBOR integers. Define `H(label,v) = SHA256(ASCII(label) || 0x00 || D(v))`. [RFC 8949 §4.2.1][cbor]

- `schema_hash = H("vdb.schema.1", [dimension, metric, data_shards, fields])`. Fields is the map of declared field names to type names.
- Normalize an upsert to `[0, id, guard, vector_bytes, metadata_map]` and a delete to `[1, id, guard]`. Omitted metadata on an upsert becomes an empty map. Guard is CBOR null, text `absent` or an unsigned version. Vector bytes are canonical binary32, little-endian, in dimension order. Preserve the client’s operation order.
- `request_hash = H("vdb.request.1", [T,C,schema_hash,operations])`. Enforce the 1 MiB limit on `D(operations)`. JSON whitespace, object-key order, credentials, deadlines and transport retries have no effect on this hash.
- Delta bytes are `ASCII("VDL1") || D([T,C,schema_hash,slots])`, where a slot is `[client_key, request_hash, operations]`. Use 1–64 slots and at most 4 MiB of total bytes. Use the delta’s lowercase hex digest as its physical idempotency key and `Append-Offset: 0`. A matching receipt and validated bytes establish its identity. A different payload at that immutable key is a storage-integrity failure.

### Catalog frame

| Offset, bytes | Contents |
| --- | --- |
| 0–3 | ASCII `VEC1` |
| 4–5 | Little-endian u16 format version 1 |
| 6 | Kind code from the table below |
| 7 | Flags, zero in v1 |
| 8–11 | Little-endian u32 length L of the CBOR body |
| 12–43 | Previous frame digest, 32 binary bytes |
| 44 through 43+L | Body `D([T,C,epoch,expected_byte_offset,data_revision_after,payload])` |
| 44+L through 75+L | SHA-256 over all preceding frame bytes. This is the frame digest. |

Each frame occupies `76+L` bytes and MUST fit in 256 KiB. Payloads below are ordered arrays. A physical catalog append uses the hex frame digest as its idempotency key and the encoded expected byte offset as its `Append-Offset`. The digest includes the parent, scope and offset. Reject unrecognized control kinds, versions or flags, broken parent links, impossible revisions and trailing partial bytes. A reader MUST fail an unsupported authoritative format explicitly.

| Code and kind | Payload and validation |
| --- | --- |
| 0 `GENESIS` | `[schema_hash, dimension, metric, data_shards, fields]`. Only at epoch 0, offset 0, revision 0, zero previous digest. Creates the collection. |
| 1 `GROUP` | `[delta_ref, entries]`. Each entry is `[slot_index, client_key, request_hash, op_count]`. Slots are unique, in increasing order and agree with the verified delta. Apply only referenced slots. Keys are new and all touched IDs are disjoint across admitted requests. Revision increases by exactly one. |
| 2 `INSTALL` | `[shard, previous_base_digest_or_null, covered_revision, manifest_ref]`. Compare to the base installed at the publication parent. The new base represents exactly the shard’s live rows at its covered revision. |
| 3 `FLOOR` | `[new_floor]`. An administrator may advance the minimum available historical data revision monotonically through the current revision. Receipt retention is independent. |
| 4 `SEAL` | `[next_epoch, checkpoint_ref]`. Terminal frame of the epoch. The checkpoint describes the exact parent cut, including its digest. `next_epoch = epoch + 1`. |
| 5 `START` | `[previous_epoch, seal_digest, checkpoint_ref]`. Only at offset 0 of the named successor. Its previous-frame digest is the predecessor’s seal digest. Both frames carry the same data revision. |

### Binary conformance fixture

Use the schema, collection and first request in the [worked exchange](#worked-exchange), with tenant `00000000-0000-4000-8000-000000000001`. Put the single client request in slot zero of a fresh delta. Publish it in epoch zero immediately after genesis. The second catalog frame begins at byte 230 and ends at byte 473, exclusive.

| Value | Expected lowercase hex |
| --- | --- |
| Schema hash | `11d0a40057ad1ac5693f96531a0df6ac68fc479c1b8bc6ea31f3a8ccd6caf57f` |
| Request hash for `mobile-17` | `02bab7e7b87b527c9284c1aa592e40646e05682a0972389b633369e2c0707116` |
| SHA-256 of the 244-byte delta | `504ae81deeed1859b6b391900566f111e195fb32d709971d7df387da1d0d1545` |
| Trailer digest of the 230-byte `GENESIS` | `32447ced1ed6f48fcba25331046ff05233a3304538b3d773828a08c2cc1775ca` |
| Trailer digest of the 243-byte `GROUP` | `96e25f1156c1605968ca03888472fc8a72bbb9743672ec9b808f014e00391c10` |

## Commit protocol

The logical receipt index maps `(T,C,client_key)` to the request hash and original success receipt for the collection lifetime. It is reconstructible from `GROUP` records and immutable, range-paged checkpoint maps. Bloom filters may rule out page reads when they have no false negatives. A positive lookup MUST compare the full key. A missing receipt in an old checkpoint MUST also be checked against the committed suffix.

1. Read a strong catalog cut and look up each key. For a committed key with the same hash return the original receipt. A different hash yields 409 `KEY_REUSED`. Resolve duplicates before testing row preconditions. For a fresh key, evaluate all guards against the current exact row map. Reject a failed batch without reserving its key. Schedule requests with overlapping IDs or keys in separate groups and reevaluate them.
2. Persist the eligible slots in a delta. Assemble a frame for the validated parent. Submit its exact bytes and offset. The expected-offset append fences every decision made against that parent. The proxy’s successful direct-mode manifest CAS is the linearization point of the entire group. Acknowledge only after a verified receipt or fresh observation of that exact committed frame. Stop publication with `CATALOG_CAPACITY` before an epoch, revision or offset would overflow u64.
3. On a lost reply, timeout or ambiguous 5xx, retain the physical tuple `(object, id, offset, bytes)` and retry it unchanged. A proxy replay can return HTTP 200 and the original `offset`, `length`, `total_length` and `generation`. Check the identity, offset and length. A 503 leaves the outcome unknown. A later status read showing a receipt resolves the logical transaction.
4. On a definite offset conflict, read the winning prefix and refresh the receipt and row maps. An absent logical key can participate in a new frame at the new parent with a new physical ID. On process loss a different gateway can reconstruct the operation from the client request and use the same receipt-first CAS procedure. An old in-flight frame and the retry can never both commit the same logical key. Deterministic failures before dispatch may be returned immediately.

**Example race.** Writers A and B both read row `p7` at version 37. A conditionally replaces it in revision 41. B’s request targeting the old catalog offset loses. B reads the winning frame, checks its own receipt, then rechecks the row precondition. B receives a version conflict. If A’s response was lost, its original client key still returns revision 41. If revision 42 deletes `p7`, a query at 41 can return A’s vector and a query at 42 must suppress any copy of `p7` still present in an older ANN posting list.

### Epoch rollover

Use the same limits on every proxy and vector writer. Fix an epoch’s normal-record budget conservatively at deployment, counting opening and maintenance frames as well as groups. A starting target is at most 1,024 total records including the seal under the proxy defaults. Prove at startup, using the actual proxy manifest serializer or a conservative upper bound with worst-case IDs, paths, offsets and comma overhead, that the configured count fits the serialized manifest byte limit. Reserve one entry and its worst-case manifest bytes for `SEAL`. Physical catalog IDs are fixed-length hex. Reaching either reserve boundary forces rotation before another ordinary append. An unexpected `manifest_full` before the reserved seal is a capacity/configuration fault. Stop publication on that collection until the existing chain can be safely sealed.

Build a checkpoint for parent P, persist all referenced pages, then submit `SEAL` at P’s exact offset. If another frame wins, refresh and build or extend the checkpoint for the new parent. A writer MUST obtain and validate the last frame, including the sealed flag, before proposing ordinary data. A writer that saw P prior to sealing can only collide at P. After a verified seal, create the deterministic `START` frame at offset zero. Any gateway may complete this handoff after a crash. A conflicting successor with different bytes is corruption. A successor first becomes reachable through its predecessor’s seal.

### Discovery and reads

A cold reader starts from genesis or a previously trusted, verified cut. A cached hint may skip older epochs only with an authenticated checkpoint attestation issued by a trusted publisher *after* the seal committed, binding T, C, epoch, checkpoint and seal digest, or after independently validating the chain back to a trusted cut. Hints cannot authorize uncommitted staging. A stale valid hint simply requires following more seals. Strongly HEAD the selected epoch and read exactly to that end offset. Verify the complete frame chain. Follow a terminal seal and help initialize a missing successor. A later append to the observed active epoch leaves the captured prefix valid. Use the derived cut for every shard. Disable TTL reuse for authority reads across gateway instances. [Native gateway cache behavior][gateway]

### Checkpoints

Persist schema identity, epoch, parent digest and byte end, data revision, floor, current shard manifests and coverage revisions, all uncovered delta references, a complete receipt index root, and a revision directory sufficient to resolve every retained historical cut. Page large maps into immutable objects. Every child edge carries length, digest and codec. Verify reachability and hashes before use. A lost derived checkpoint can be reconstructed from retained catalog records and deltas. If a seal’s checkpoint needs restoration, reproduce its referenced bytes or replay from the prior verified history to serve the same cut.

## Query and index implementation

Point reads route to the ID’s stable hash shard. Similarity search MUST account for all relevant ID shards because nearby vectors can hash to different shards. Within a shard, group compacted vectors by geometric proximity. A coordinator MAY batch requests to shards on the same worker.

For each shard, resolve a compatible installed base with watermark W at or below the target revision R. The empty base has W=0. Build an overlay from every relevant group with `W < revision ≤ R`. Keep the latest operation per ID. The stream order supplies the version. A row in the base contributes only if its ID has no overlay entry. An overlay upsert contributes its new vector and metadata. A tombstone contributes no row. This rule MUST be applied to point reads, guard validation, exact search, ANN candidate validation and filter cardinality. It handles updates that move between IVF lists or change eligibility.

```text
pin one collection cut R
for each shard s, in parallel:
    choose a complete base for s at W <= R
    shadow = latest operations on s in (W, R]
    score eligible upserts in shadow using their current vectors
    obtain base candidates using exact or ANN search
    drop base IDs present in shadow and verify each visible row's predicate
    score surviving candidates from original vectors and return ordered hits
merge distinct IDs by (distance, ID)
fail if a required shard is unavailable
refill or prove exhaustion if underfilled
```

**Base representation.** A shard manifest MUST bind T, C, schema hash, shard, W, row count, codec versions and all referenced immutable objects. The portable, exact representation must recover each live `(id, original_row_version, vector, metadata)` at W. A reference codec `rows.cbor.1` stores increasing-ID blocks of `D([[id,version,vector_bytes,metadata_map],…])`. A directory with codec `dir.cbor.1` stores `D([[first_id,last_id,pack_ref,offset,length,block_sha256],…])` in ID order, with inclusive ID bounds, no overlapping ID ranges and byte intervals inside their packs. Paged directories use authenticated references of the same form at each level. An exact reader can also replay canonical deltas from revision zero. Derived ANN/bitmap codecs declare capabilities and versions. An unknown acceleration codec triggers a supported exact path or an explicit failure.

**ANN representation.** Store per-list offsets, sizes and code/vector row mappings. Record training fingerprint, metric, dimension and padded dimension, coarse centroids, residual/normalization convention, rotation or seed, bits per component and codec version. Associate every posting with the base ID, row version and raw-vector locator. A local graph over centroids may accelerate routing. A graph on NVMe may serve a hot shard. Each plan MUST include the visible overlay. Probabilistic code bounds and approximate graph routing are eligible only for the ANN path.

**Filtering and budgets.** Use per-block summaries only when pruning is sound for the predicate. For example, an integer min/max can exclude a disjoint range, while an independent histogram alone cannot exclude a block. Apply bitmap masks on metadata of the same base generation, then overlay all changes. Plan exact scans for selective filters and small collections. For ANN, increase probes and per-shard oversampling when the filter removes too many candidates. Recheck predicates on visible rows after reranking. Cap queued work, in-flight native ranges, decoded bytes and memory per tenant and request. A retryable capacity error includes a backoff hint.

**Caches.** Separate mutable catalog observation from immutable byte caching. Key immutable entries by tenant, collection, digest, interval, codec and any decoding-key generation. Verify bounds and content before admission. Shared computation must also be keyed by schema, snapshot and predicate where applicable. Invalidate or isolate a worker’s mutable overlay when it changes pinned revision. A read served from cache remains subject to current authorization.

### Index selection and remote reads

A large shard SHOULD use an inverted file (IVF) index to select postings, scan compressed codes with vectorized kernels and fetch original vectors to rerank the survivors. Use IVF with product quantization (IVF-PQ) as the comparison baseline. Evaluate one-bit and multibit RaBitQ for squared L2 and for cosine with normalized index inputs. The reference plan for raw inner product uses exact search until a metric-specific approximate plan meets its qualification target. All reported scores use the original vectors.

When choosing between a scan and ANN, estimate eligible rows, distinct raw blocks, contiguous ranges, cache hits and transfer bytes. A filter selecting 2,000 nearby rows can be cheaper to evaluate exactly than one selecting 200 scattered rows. Each worker’s exact top-k suffices for an exact global merge. ANN SHOULD oversample per shard and expand the search when shadowed versions or filters consume the shortlist.

**Remote I/O.** As initial tuning values, try 64–256 KiB independently verifiable blocks in 64–256 MiB immutable packs. Within a pack sort requested intervals, merge overlaps and consider bridging gaps. A 32 KiB gap costs about 0.125 ms to transfer at 250 MiB/s. If serial requests have a 6 ms overhead, combining two such reads can help. If both would run concurrently or the byte budget is tight, separate reads can win. Fit request overhead, bandwidth and effective concurrency on the target deployment. Choose a plan per query under global request, byte and in-flight limits. One HTTP range covers one contiguous span. [S3 GetObject][aws-get] · [WaRP][warp]

**Cache and build policy.** Keep routing tables, version directories and hot code blocks ahead of raw-vector blocks in the cache. Cache authenticated immutable bytes by digest. Collapse concurrent misses, verify before inserting and cap speculative prefetch per tenant. Sample training vectors across shards, time windows and list densities within the collection. Record seed, transform, metric, padding, codebook hash and kernel version. Compare recall on held-out queries before publishing a new generation. Monitor list imbalance, residual norms and recall on recent writes to find drift.

Size the overlay from a scan budget. At 768 dimensions, 50,000 uncompacted float32 rows consume 153.6 MB for vectors alone. Measure how many eligible bytes a query worker can score within its latency allowance. Trigger a build below that threshold with headroom for updates arriving during the build. If ingest outpaces compaction, reduce admission before unbounded replay or exact-tail scans consume the query workers.

## Maintenance, recovery and lifecycle

**Build and install.** A builder pins R and reconstructs the full exact contents of its shard at R. It writes immutable replacement data and directory pages, verifies row counts, original versions, unique IDs and checksums, and constructs a manifest. At publication validate that the predecessor base still matches and `previous_W ≤ R ≤ current_revision`. Append `INSTALL` against the current catalog offset. Ordinary commits after R remain in the tail. If a competing builder replaced the predecessor, abandon or rebuild the proposal. An earlier snapshot continues using an older valid layout or replay. Dropping a tombstone from a replacement is safe only after accounting for every older source it could otherwise unmask.

**Retention.** The initial floor is 0. A new `FLOOR` affects reads that begin after its publication. An admitted read keeps its pinned view until completion or cancellation. Keep enough state to serve all retained revisions and preserve all committed receipts across floor changes. In v1, canonical append catalog and delta objects are retained for the collection lifetime. Compaction and retention can reduce query work well before they reduce storage consumption.

**Reclamation.** v1 requires no online reclamation. For offline collection of unreachable **native** blobs, fence all publishing processes, rotate past outstanding writable catalog offsets, resolve pending publications, stop new readers/backup pins and drain existing ones. Mark from genesis, retained layouts, active/recoverable checkpoints, receipt roots and backup roots, including all transitively referenced pages needed by recovery. Delete only blobs proven unreachable while the fence holds. Reopen writers after validation. Unfinished uploads and copies under the append proxy’s exclusive backend prefix follow the proxy’s own retention contract. An object timestamp alone gives no proof that a suspended writer or reader has finished with it.

**Fault handling.**

| Observation | Required action |
| --- | --- |
| Crash after delta commit, before `GROUP` | The delta is invisible. The same logical request can restage or reuse it and compete for publication. |
| `GROUP` committed, receipt reply lost | Recover the original logical receipt, including after rotation, replacement or deletion of its rows. Never generate a second data revision for that key. |
| Builder dies before or after installation | Before installation its artifacts are invisible. After a verified install the base and required tail reproduce the pre-install logical row set. |
| Reader sees a short stream, CRC/hash mismatch or wrong range | Discard the bytes. Retry an independent verified source or replay canonical history. Return `DATA_INTEGRITY` for confirmed corruption that cannot be bypassed and quarantine the damaged artifact. |
| Canonical storage unavailable or head freshness unknown | Fail a latest read if it cannot establish a fresh cut. A historical read can succeed from a complete verified pinned view if it can establish authorization and retention. Resolve ambiguous writes by their existing keys. |
| Log entry/manifest cap, memory pressure or service throttling | Respect backoff, coalesce bounded groups and rotate early. Expose per-collection pressure. Enforce a maximum overlay byte/age budget by throttling ingest or accelerating compaction. |
| Previous schema/codec after software update | Read supported older encodings or replay canonical v1 data. Deploy all readers for a new mandatory format before any writer emits it. |

**Backup and restore.** Pin a catalog byte cut. Export its ordered frames, all reachable deltas, native metadata/pack dependencies and a manifest of lengths and digests under an independent durable backup root. Preserve the exact physical cut and the logical revision, which can span several maintenance frames. Verify every referenced object. Restore into an isolated backend prefix with the same logical T/C identities. Recreate logical byte streams in order, validate the hash chain, rebuild row and receipt indexes and compare a full row-state digest and receipt-state digest with the source at that cut. Fence the old writable deployment before promoting a restored copy with the same collection identity. Report the restored revision, backup time and measured restore time. A regional loss is covered through the most recent independently verified backup.

### Tenant isolation and resource limits

Resolve the authenticated tenant before constructing storage keys or consulting a cache. The service MUST protect bucket contents, backups and local data at rest, use TLS between services and restrict proxy bearer tokens and native storage credentials to trusted roles. Workers MUST recheck current authorization on historical reads.

Bound interactive queries, replay and background builds with separate queues. Apply per-tenant memory, bandwidth and remote-concurrency limits before dispatch. Weighted fair scheduling and token buckets are reference mechanisms. Throttle ingest when an overlay exceeds its recovery or scan budget. Track the oldest uncovered revision to distinguish replay lag from object-store latency.

## Observability and capacity planning

Instrument public request latency including queueing, normalized request size, logical and physical retries, committed rows per group, CAS attempts per success, staging-to-publication time and reader catch-up time. Record actual HEAD/GET/PUT counts, remote critical-path rounds, requested/useful/fetched bytes, local cache hit ratios, tail rows scanned, stale candidates removed, rerank count, merge/plan CPU and per-tenant throttling. Record base coverage and oldest uncovered revision per shard, retained and unreachable bytes, compaction write amplification and backup verification age. Keep raw vectors and credentials out of routine logs.

For 100M 768-dimensional float32 vectors, originals occupy **307.2 GB** before metadata or replication. Four bits per component consume **38.4 GB** plus per-vector factors, padding and codebook storage. As an illustration, 65,536 float32 centroids of that dimension occupy **192 MiB**. Multiply by the number of independent centroid tables actually deployed. Include retained deltas, compacted copies, old generations, receipt pages and backup copies in the storage forecast.

For a steady single collection, estimate publication throughput as `mean requests/group × mean rows/request ÷ seconds/successful group`. For example, 20 requests of 32 rows every 40 ms would publish 16,000 rows/s. A 32-row request at 768 dimensions already carries 96 KiB of float data. Measure end-to-end commit intervals under contention, the 4 MiB delta cap and actual request sizes before choosing a batching window. Start with a 2 ms maximum wait for group formation, then flush early on size, deadline or queue pressure.

One new delta append plus one new catalog append normally implies two backend manifest GETs, two segment PUTs and two conditional manifest PUTs in direct mode. Validation reads, retries, checkpoints, cold replay and background builds add traffic. The proxy rewrites per-object manifest metadata on append, so long catalog epochs trade fewer handoffs for larger conditional writes. A base query’s bill depends on backend requests after cache hits and coalescing. Record actual provider counters separately from logical API call counts. [Proxy operation costs][proxy]

Estimate cost per million **successful** queries from attributable compute time, GET/HEAD and PUT operations, retrieval and transfer bytes, and amortized storage/build cost. Include failed/retried work in the numerator. Record provider, region, storage class, date and the prices used. Separately report ingest cost per million committed vectors, physical write amplification and bytes retained per live row.

## Correctness qualification

Use a sequential map keyed by tenant, collection, ID and revision as an independent oracle. Record full operation invocation/completion intervals, user keys, returned revisions and physical fault points. A valid history respects real-time order, batch atomicity and receipt uniqueness. Allow an unknown write to become committed after its caller times out. Compare every exact response against the oracle at its returned revision. For ANN, check row visibility, predicate, ordering, score and uniqueness before evaluating recall.

| Case | Exercise | Passing observation |
| --- | --- | --- |
| Concurrent clients | Two gateways use the same parent. Mix blind public replacements, version-guarded writes and distinct-key requests. | No lost accepted batch. A shared guarded row version has at most one successful replacement. Disjoint valid requests eventually serialize under fair scheduling and healthy storage. |
| Duplicate delivery | Same key/same intent and same key/changed intent arrive concurrently, then replay through a fresh gateway after a seal. | Exactly one logical effect per committed key. Replays return the original receipt. Conflicting content yields `KEY_REUSED`. |
| Multi-shard atomicity | One batch changes two shards. Pause one worker before and another after commit while a read spans both. | All-old or all-new at one returned revision. A missing shard causes failure. |
| Lost answers and rollover | Inject timeout before/after each segment PUT and catalog CAS. Race two sealers, kill the winner before `START`, then restart with an empty cache. | One reachable successor, one effect, contiguous revisions and offsets. Original receipts survive. |
| Deletes, filters and rebuild | Update an ID into another centroid and out of a filter, delete and reinsert it while a builder covering an earlier revision installs. | Old postings never leak into a newer response. Historical exact results and row versions agree across rebuilds. |
| Storage faults | Force a missing/corrupt base block, short range, stale hint, failed native PUT or unavailable canonical delta. | Verified equivalent replay or a defined error. No uncommitted or partial result. |
| Numerical cases | Equal distances, duplicate vectors with different IDs, signed zero, tiny finite values, zero cosine norm, dimension errors and unsatisfiable filters. | Stable ID tie-breaking, exact score agreement, correct empty result or input rejection. |
| Isolation and admission | Identical row IDs and keys in two tenants. Saturate one tenant, revoke access, attempt replay and cached historical reads. | No cross-tenant row or receipt. Authorization applies on hits. Bounded memory/queues and recorded rejections. |
| Retention and restore | Pin a historical reader, advance the floor, run a backup, stop/restore on fresh compute and retry an old public key. | The admitted reader completes, an expired new historical read gets 410 and the restored cut matches both state digests. |

Run schedules with tiny epoch limits that still reserve a seal, then repeat with production limits. Record seeds, storage fault scripts, a failing trace and its reduced replay. Include a deliberate missing-offset-check mutant and a missing-overlay-suppression mutant to demonstrate that the oracle catches both. Qualify against two real proxy processes and the intended object-store provider. The proxy’s own published campaign covers its storage layer. [Proxy verification scope][verification]

## Performance qualification

Apply the proposed release targets below to each qualifying run. Compare configurations at matched recall, dataset, durability, offered load and cache state.

**Reference deployment.** Use one AWS region, general-purpose S3 Standard, two independent write-through append/API front ends (8 vCPU, 16 GiB each), three query workers (16 vCPU, 64 GiB and NVMe each), and a separate 16-vCPU index worker and load generator. Record instance types, RAM, network limits, region/AZ placement, provider endpoint, build, kernel, SIMD path and compression settings. Set 16 logical data shards. Cap corpus/index caches at 2 GiB RAM and 6 GiB NVMe per query worker for the reference run, accounting separately for the OS page cache and all other process memory. Enforce or measure OS-cache residency so that a claimed cold run is reproducible.

**Fixtures and oracle.**

- **768-dimensional reference.** Generate 10,000,000 rows with 4,096 centers. Use NumPy 2.2.6 `Generator(PCG64(seed)).standard_normal(..., dtype=float32)` in C order. Draw `centers[4096,768]` at seed 17, independent row noise at seed 18 and held-out query noise at seed 19. Row i is `centers[i mod 4096] + float32(0.25) × noise[i]`. Query j uses center `(17 × j) mod 4096` and the same noise scale. Number rows from zero, use zero-padded 10-digit decimal IDs, compute in float32 and publish hashes of generated shards and queries. Use `l2_squared` and k=10 for the primary latency target.
- **Filter distributions.** Give each row an independent `bucket` from the first eight SHA-256 ID bytes modulo 10,000 and a correlated `region = center_index mod 64`. Use integer ranges over bucket for pass fractions of 100%, 10%, 1%, 0.1% and 0.01%. Test matching and opposing cluster regions as separate slices. Include an empty slice and fewer-than-k slices.
- **Public comparison.** Use the Big ANN competition’s YFCC 10M filtered fixture with its published vectors and queries. Project selected tag membership into declared Boolean fields and record the tag IDs, conversion and coverage. Recompute exact ground truth for the projected predicates. Include a 100M-row prefix of DEEP1B with its 96-dimensional descriptors and squared L2 ranking for scale characterization. Recompute the neighbors for that prefix. Record dataset revision, checksums and any subsampling. [Competition datasets and tracks][bigann] · [DEEP1B paper][deep]
- **Ground truth.** Store held-out query IDs and exact top-k at a pinned revision for at least 10,000 query/predicate pairs, separately from tuning queries. Compute with exhaustive original-vector search and the specified distance/tie rules. During churn, log the mutation tape and recompute sampled ground truth at each query’s returned revision. Report mean `|returned ∩ exact| / min(k,N)` for nonempty queries, separately per filter and write-age bucket. Report empty-query correctness separately.

| Profile | Offered workload | Proposed acceptance target |
| --- | --- | --- |
| Warm search | 10M reference, 32 independent readers, 100 open-loop searches/s, 100%, 10% and 1% pass fractions | In each of these bands recall@10 ≥0.95, p95 ≤75 ms, p99 ≤200 ms and ≥99.9% successful requests. |
| Selective exact | Same reference, 0.1% and 0.01% pass fractions, 25 searches/s | Exact agreement for every successful query, p95 ≤250 ms and ≥99.9% success. Include correlated and scattered cases in the report. |
| Cold search | Empty worker, gateway and OS data caches, disjoint first-touch queries, 10 searches/s | Recall@10 ≥0.95, p95 ≤900 ms, p99 ≤2 s and ≥99.9% success. Report bootstrap time and first-query latency separately. |
| Write only | One collection, 16 concurrent writer clients, 128 upserts/batch, 768 dimensions, 30 minutes | ≥5,000 committed rows/s, p95 acknowledgment ≤250 ms and zero acknowledged effects lost after complete compute restart. Report the limiting resource. |
| Mixed load | 100 searches/s plus 2,000 mutated rows/s. Mutation mix 70% inserts, 20% replacements, 10% deletes. | Recall@10 ≥0.95 at sampled cuts, search p99 ≤300 ms, write p95 ≤250 ms, ≥99.9% success and zero stale/deleted returned versions. |
| Noisy neighbor | Two collections in two tenants with equal reserved shares. Saturate one while the other offers half its reserved rate. | Other tenant’s p99 ≤1.5× its solo p99 at the same offered rate, ≥99.9% success, and quotas/queues stay within configured bounds. |

Run three independent repetitions per profile. Use an open-loop arrival schedule for queries, account for coordinated omission, and measure from scheduled arrival through the complete response. Maintain enough connections to sustain the offered rate. Log errors, timeouts and retries, both client-observed and provider-side. Measure at least 10,000 queries per percentile band, publish per-run p50/p95/p99 and recall with confidence intervals, and apply targets to each run. Warm with a disclosed disjoint query set until hit rate stabilizes. For cold service, reset across repeated first-touch trials, separate cache fill from steady state and disclose provider-side cache state as uncontrolled.

Sweep write clients 1/4/16/64 on one collection and many collections. Record throughput versus contention, p99, group size, physical attempts, backend bytes and time to rebuild an overlay after worker loss. Compare exact flat, IVF-PQ, IVF-RaBitQ bit widths, individual vs merged range reads, and a local-SSD graph where available. Compare at fixed recall and include per-query GET/HEAD count, remote rounds, fetched/useful byte ratio, cost per million successful queries, retained bytes/live row, build time and recovery time. A release report MUST distinguish measured results from targets and identify which fixture and cache profile each number describes.

## Research basis

The following peer-reviewed papers and preprints informed the design as of 28 November 2026. Each row identifies the workload or comparison that would justify adopting the technique.

| Primary work | Mechanism used in this design | Comparison that could change the choice |
| --- | --- | --- |
| Gou et al., RemoteANN, October 2026 preprint | Organize IVF lists for remote locality, scan compact codes near compute, fetch selected raw ranges, cache on NVMe. [Paper][remoteann] | At matched recall compare against IVF-PQ and a local-SSD DiskANN graph. Count remote rounds, bytes and GETs on misses. |
| Wan et al., WaRP, October 2026 preprint | Plan interval merges with a request limit and a concurrency estimate. Workload-aware reordering can make neighboring reads coalescible. [Paper][warp] | Compare a fixed-gap policy with a budgeted planner, charging planning CPU, surplus bytes and queue time. |
| Gao et al., Extended RaBitQ, SIGMOD 2025 | Sweep bits per dimension to trade code footprint for candidate quality. Keep the exact source vector for reranking. [Paper][rabitq] · [Authors’ implementation][rabitq-code] | Compare PQ and 1/2/4-bit codes at equal memory, then at equal recall. Test cosine using normalized index inputs and measure each metric separately. |
| Jain et al., August 2026 preprint, and Patel et al., ACORN, SIGMOD 2024 | Prune data blocks with metadata before vector work. Evaluate predicate-aware traversal as a hot-index option when matching rows are scattered. [Lakehouse study][filters] · [ACORN][acorn] | Sweep independent, correlated and anti-correlated predicates. Include an exact bitmap-plus-raw scan for every selectivity band. |
| Zou et al., RNSG, PVLDB 2026 | A range-aware graph indexes one numerical attribute across different query intervals. Consider it for a hot shard dominated by range filters on the same field. [Paper][rnsg] | Compare with bitmap intersection plus IVF and with exact range scans. Charge build bytes, RAM and update cost to that field’s actual query volume. |
| Xu et al., SPFresh, SOSP 2023 | Rebalance overloaded posting lists locally. Here the builder publishes immutable replacement packs at a checked coverage revision. [Paper][spfresh] | Compare incremental rebuilds with full rebuilds under churn. Measure bytes written per logical byte and recall for recently changed rows. |
| Yadav et al., November 2026 preprint | Their object-backed serving system combines existing files with recently arrived data. Measure commit visibility and time to an optimized index independently. [Paper][recent] | Freeze the index workers during writes. Verify exact visibility at each acknowledged revision and record the search cost of the growing overlay. |

[proxy]: https://github.com/s1liconcow/s3-append-proxy/blob/f69bacf14160488c9b603bb3ad6a190783747775/docs/s3-semantics.md
[tier]: https://github.com/s1liconcow/s3-append-proxy/blob/f69bacf14160488c9b603bb3ad6a190783747775/docs/local-tier.md
[gateway]: https://github.com/s1liconcow/s3-append-proxy/blob/f69bacf14160488c9b603bb3ad6a190783747775/docs/s3-api.md
[client]: https://github.com/s1liconcow/s3-append-proxy/blob/f69bacf14160488c9b603bb3ad6a190783747775/crates/s3-proxy-client/README.md
[aws-append]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-buckets-objects-append.html
[aws-cas]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
[aws-get]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
[remoteann]: https://arxiv.org/abs/2610.25172
[warp]: https://arxiv.org/abs/2610.29689
[rabitq]: https://arxiv.org/abs/2409.09913
[rabitq-code]: https://github.com/VectorDB-NTU/Extended-RaBitQ
[filters]: https://arxiv.org/abs/2608.05441
[acorn]: https://arxiv.org/abs/2403.04871
[rnsg]: https://doi.org/10.14778/3828612.3828636
[spfresh]: https://www.microsoft.com/en-us/research/publication/spfresh-incremental-in-place-update-for-billion-scale-vector-search/
[recent]: https://arxiv.org/abs/2611.11031
[verification]: https://github.com/s1liconcow/s3-append-proxy/blob/f69bacf14160488c9b603bb3ad6a190783747775/docs/service-verification.md
[aws-consistency]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel
[cbor]: https://www.rfc-editor.org/rfc/rfc8949.html#section-4.2.1
[bigann]: https://github.com/harsha-simhadri/big-ann-benchmarks/blob/main/neurips23/README.md
[deep]: https://openaccess.thecvf.com/content_cvpr_2016/papers/Babenko_Efficient_Indexing_of_CVPR_2016_paper.pdf
