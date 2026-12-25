// Content for the explainer page. Figures come from the repository's docs and verification evidence.

export const capabilities = [
  { id: "append", tag: "Core", title: "Append service", doc: "../guide/append-api.html",
    summary: "Virtual append objects at /v1/objects/{key}. POST adds a nonempty body, GET streams a pinned snapshot (optionally one byte range) and HEAD returns metadata. Each append writes only its new bytes plus commit metadata.",
    points: ["Idempotency-Key makes retries safe: a replay returns the original receipt with HTTP 200", "Optional Append-Offset precondition: one winner per offset, the rest get 409", "The conditional manifest PUT (If-Match on the ETag) is the linearization point", "Every segment is length- and SHA-256-verified before its bytes are emitted"],
    metric: "3 requests", metricLabel: "on the usual warm path. Sealing a page adds a PUT every 64 appends. Older retries can fetch a directory and a receipt page.",
    cmd: "target/release/append-proxy --memory --listen 127.0.0.1:8787\n\ncurl http://127.0.0.1:8787/v1/objects/logs/example \\\n  -H 'Idempotency-Key: record-1' -H 'Append-Offset: 0' \\\n  --data-binary 'hello '" },
  { id: "wal", tag: "Streaming", title: "Shared S3 WAL", doc: "../guide/shared-log.html",
    summary: "One shard groups writes from independent keys. A conditional S3 write commits the records and their receipts. Each key keeps its own byte offsets and retry history.",
    points: ["Small batches fit inside a 16 KiB tail. Larger batches spill to immutable blocks.", "Send atomic batches or pipeline up to eight frames. Follow committed bytes over server-sent events.", "Compaction groups adjacent records for range reads. Optional retention reclaims old payloads and receipts.", "Raft leaders can archive multiple keys together. SSD clients still receive the majority acknowledgment."],
    metric: "1 PUT", metricLabel: "for a group that fits in the inline tail. A spill needs an additional block PUT.",
    cmd: "target/release/append-proxy --shared-wal \\\n  --bucket \"$APPEND_S3_BUCKET\" --prefix events-v1" },
  { id: "tier", tag: "Durability", title: "Local tier and Raft", doc: "../guide/storage-modes.html",
    summary: "Acknowledge on local state and drain to S3 in commit order: in memory, durably on one SSD (SQLite WAL), or on Raft-replicated SSD shards. The API and its guarantees do not change.",
    points: ["Drain packs consecutive appends for one object into one S3 PUT and one manifest CAS", "Each key hashes to a fixed shard with its own Raft log, leader and snapshots", "Leaders use a Raft ReadIndex barrier before serving a fresh read", "--raft-only adds a full voter that can lead shards and drain without a public role"],
    metric: "64 records", metricLabel: "or 8 MiB drained per S3 PUT by default (configurable up to 256 records / 64 MiB).",
    cmd: "target/release/append-proxy --ssd-dir .local/voter-1 \\\n  --node-id 1 --raft-peers \"$peers\" --raft-shards 4 \\\n  --listen 127.0.0.1:8787" },
  { id: "gateway", tag: "S3 API", title: "Native S3 gateway", doc: "../guide/s3-gateway.html",
    summary: "Point the AWS CLI or any SDK at the proxy. It forwards the entire S3 REST surface to the upstream and adds RAM or SSD read caching, durable PUT writeback and opt-in authenticated response reuse.",
    points: ["Validates header and presigned SigV4 with gateway credentials, then re-signs for the upstream", "Signature-preserving mode forwards SigV4a, streaming chunks and form uploads untouched", "Writeback fsyncs a signed PutObject to SSD and returns X-Append-Writeback: pending", "Any forwarded mutation fences and invalidates reusable responses"],
    metric: "113 ms", metricLabel: "PUT writeback p50 vs 261 ms write-through on the Cloudflare native gateway (4 KiB).",
    cmd: "target/release/append-proxy \\\n  --s3-api-upstream https://s3.us-west-2.amazonaws.com \\\n  --region us-west-2 --ssd-dir .local/s3-gateway \\\n  --s3-writeback-bucket my-unversioned-bucket" },
  { id: "client", tag: "Clients", title: "B+ tree and SQL", doc: "../guide/key-value-and-sql.html",
    summary: "The Rust client (and its Python bindings) builds an ordered key-value B+ tree and client-side SQLite on APPEND. Both open the same named store, and SQL can join tree entries through the shared_btree virtual table.",
    points: ["Snapshot transactions with point lookups and ordered range scans", "A commit appends one record holding key edits plus changed SQLite pages", "Optimistic concurrency: the loser gets Error::Conflict; retry_commit resolves a lost reply", "Python: dict-like BTree transactions and a sqlite+append:// SQLAlchemy dialect"],
    metric: "1 MiB", metricLabel: "per commit, with up to a 64 MiB in-memory SQLite image. Open handles fetch only the appended suffix.",
    cmd: "let mut tree = client.btree(\"catalog\")?;\nlet mut tx = tree.begin().await?;\ntx.insert(b\"A-100\", b\"Travel mug\");\ntx.commit().await?;" },
  { id: "nbd", tag: "Block", title: "NBD block disk", doc: "../guide/block-disk.html",
    summary: "A sparse, fixed-size block volume over the append API. Use append_nbd::Volume from Rust, or export it with the nbdkit plugin to a VM or a Linux filesystem.",
    points: ["Writer groups up to 128 requests or 4 MiB into one ordered journal per disk", "Groups up to 64 KiB commit data and metadata in a single conditional append", "Opening a disk claims the next journal position, fencing any displaced writer", "Reads pin live extents, fill holes with zeros and fetch blobs concurrently"],
    metric: "200 µs", metricLabel: "default batch collection window, with a 64 MiB FIFO payload cache. Journal pages roll after 64 commits.",
    cmd: "nbdkit -f -t 16 -U \"$PWD/.local/nbd/disk.sock\" \\\n  target/release/libappend_nbdkit.so \\\n  endpoint=http://127.0.0.1:8787 allow-http=true \\\n  volume=disk-1 create-size=1G" },
  { id: "redis", tag: "Workload", title: "Redis server", doc: "../guide/redis.html",
    summary: "s3-redis-server runs the BSD-licensed Redis OSS 7.2.17 engine over RESP2/RESP3. Each event-loop flush commits the native AOF bytes to the append service before replies are released.",
    points: ["Concurrent and pipelined writes share one commit round trip", "Flushes over 256 KiB stage 1 MiB chunks (4 in flight) under one conditional descriptor", "Startup replays verified history and appends a writer claim that fences the old primary", "Fixed at appendonly yes and appendfsync always; Cluster and Sentinel are out of scope"],
    metric: "93.4%", metricLabel: "225 of 241 top-level commands matched an unmodified Redis in live differential tests, plus 391 upstream test cases.",
    cmd: "export S3_REDIS_ENDPOINT=http://127.0.0.1:8787\nexport S3_REDIS_NAME=orders\ntarget/release/s3-redis-server --bind 127.0.0.1 --port 6379" },
  { id: "kafka", tag: "Workload", title: "Kafka gateway", doc: "../guide/kafka.html",
    summary: "The Kafka 4.4.0 request engine commits native record batches and recovery metadata through a fenced s3-append journal. Kafka serves indexed fetches from a disposable local cache.",
    points: ["77 broker and 42 controller API ranges matched upstream", "Transactions, group offsets, compaction, replica moves and binary records survived a cold reopen", "One of three append voters could stop while writes continued", "A three-broker RF 3 cluster accepted writes after its partition leader stopped"],
    metric: "114", metricLabel: "version-specific request cases compared on the wire in addition to API negotiation.",
    cmd: "kafka/serve broker-1 --create \\\n  --endpoint http://127.0.0.1:8787 --allow-http" },
  { id: "cloudflare", tag: "Edge", title: "Cloudflare Workers + R2", doc: "../guide/cloudflare.html",
    summary: "append-core compiles to WebAssembly. A SQLite-backed Durable Object owns each key and acknowledges appends; a 750 ms alarm packs records into R2. A second Worker serves a native S3 gateway for one R2 bucket.",
    points: ["POST /v1/batches/{key} submits up to 32 ready records in one request", "Up to 64 records / 8 MiB per packed R2 object; watermark advances after R2 confirms", "Native gateway: SigV4 PUT, GET, HEAD, DELETE, ranges, ListBuckets, ListObjectsV2", "Cached GETs return first byte in about 35 ms vs about 95 ms from R2"],
    metric: "61 ms", metricLabel: "append p50 vs 296 ms for a one-shot R2 PUT (4 KiB, one stream, measured from DFW).",
    cmd: "sh cloudflare/build-core.sh\ncd cloudflare && npm ci && npm run build\nnpm run deploy -- --secrets-file .env.deploy" },
  { id: "fs", tag: "Workload", title: "Shared filesystem", doc: "../guide/filesystem.html",
    summary: "s3afs stores one volume through the append service. Any number of hosts use it through FUSE, NFSv3, LD_PRELOAD, HTTP, C or Rust, and a change made through one is visible through all others when the call returns.",
    points: ["One conditional journal append publishes data and names together", "O_APPEND writes from different hosts never overlap", "flock and fcntl locks work between hosts over FUSE and LD_PRELOAD", "Read grants let a busy host read without asking the storage each time"],
    metric: "7,002/s", metricLabel: "appends of 100 bytes to one file from 8 processes through the preload library, with the append service in memory on the same machine.",
    cmd: "s3afs serve --volume team --create --mount /tmp/team \\\n  -- --ssd-dir /var/lib/s3afs --bucket my-bucket" },
  { id: "etcd", tag: "Workload", title: "etcd gateway", doc: "../guide/etcd.html",
    summary: "append-etcd links etcd 3.7.4 and keeps its Raft entries, hard state and incoming snapshots in the append service. A member can be rebuilt on another machine from its journal.",
    points: ["Each Raft Ready is stored before its messages or replies leave the member", "Every start rebuilds the local database from the journal", "A displaced writer fails its next append or quorum check", "TLS, auth, quotas and membership use etcd's own options"],
    metric: "52 of 52", metricLabel: "methods of the etcd services exercised beside a stock 3.7.4 server.",
    cmd: "target/release/append-etcd \\\n  --endpoint http://127.0.0.1:8787 --allow-http \\\n  --journal member-a --create" }
];

export const protocolScenarios = [
  { id: "new", label: "New append", outcome: "201 Created. Payload and receipt became visible together in one manifest transition.", steps: [
    { title: "Read the manifest", on: ["Proxy", "Manifest"], body: "GET the object's current manifest and keep its opaque ETag. The new state is computed from this snapshot.", wire: "GET manifest  ->  200 OK, ETag \"e7\", generation 1, length 6" },
    { title: "Resolve the receipt first", on: ["Proxy"], body: "Look the Idempotency-Key up in the manifest's durable receipts before checking the offset or capacity. No receipt: this is a new intent.", wire: "receipt(record-2)  ->  not found" },
    { title: "Check offset and plan", on: ["Proxy"], body: "If Append-Offset is present it must equal the current length. The shared append-core planner computes a receipt. The proxy adds its descriptor to the root.", wire: "Append-Offset 6 == length 6  ->  plan generation 2" },
    { title: "Write the immutable segment", on: ["Proxy", "Segments"], body: "PUT the payload under a hash-derived path. If the segment already exists from an earlier attempt, verify its full length and SHA-256 instead.", wire: "PUT seg/9f2c41...  (5 bytes, sha256 486ea4...)  ->  200" },
    { title: "Publish with compare-and-swap", on: ["Proxy", "Manifest"], body: "PUT the new manifest with If-Match on the ETag just read. This successful conditional write is the append's linearization point.", wire: "PUT manifest  If-Match: \"e7\"  ->  200 OK, ETag \"e8\"" },
    { title: "Acknowledge", on: ["Client"], body: "Return the receipt: offset, length, generation and total length immediately after this append.", wire: "HTTP/1.1 201 Created\n{\"offset\":6,\"length\":5,\"generation\":2,\"total_length\":11}" }
  ] },
  { id: "rollover", label: "Append 65", outcome: "201 Created. HEAD and new tail reads use the root. Retrying record 1 loads its page and checks the full intent.", steps: [
    { title: "Start with 64 receipts", on: ["Proxy", "Manifest"], body: "The writer reads the current root and validates the next append. The existing log fits exactly one page.", wire: "GET manifest  ->  generation 64, 64 inline entries" },
    { title: "Seal the prefix", on: ["Proxy", "Segments"], body: "The proxy uploads an immutable page of descriptors for records 1 through 64 alongside the new payload. The earlier payloads stay where they are.", wire: "PUT snapshots/<digest>  +  PUT segment 65" },
    { title: "Publish one root", on: ["Manifest"], body: "After both writes succeed, a conditional PUT publishes the page pointer, request ID fingerprints and receipt 65. A stale writer reads the winning root and plans again.", wire: "PUT manifest  If-Match: previous ETag  ->  generation 65" },
    { title: "Look up old receipts", on: ["Proxy", "Manifest"], body: "A fingerprint match selects a candidate page. The full ID, checksum, length and original offset intent decide whether this is a replay.", wire: "GET manifest  +  GET snapshots/<digest>  ->  receipt 1" }
  ] },
  { id: "retry", label: "Lost reply, then retry", outcome: "200 OK with the first receipt. Nothing is written twice.", steps: [
    { title: "The reply is lost", on: ["Client", "Proxy"], body: "The manifest CAS succeeded, but a timeout or reset connection hides the outcome from the caller.", wire: "POST /v1/objects/logs/example  ->  connection reset" },
    { title: "Retry with identical intent", on: ["Client", "Proxy"], body: "Same Idempotency-Key, same body bytes, same Append-Offset. The offset is now stale, but that is fine.", wire: "POST  Idempotency-Key: record-2  Append-Offset: 6  body: world" },
    { title: "Receipt wins over offset check", on: ["Proxy", "Manifest"], body: "The proxy reads the manifest and finds the matching receipt before it ever compares offsets.", wire: "GET manifest  ->  receipt(record-2) @6, generation 2" },
    { title: "Original receipt returned", on: ["Client"], body: "The receipt is still inline, so one root GET recovers its generation and total length.", wire: "HTTP/1.1 200 OK\n{\"offset\":6,\"length\":5,\"generation\":2,\"total_length\":11}" }
  ] },
  { id: "conflict", label: "Two writers, one offset", outcome: "A gets 201, B gets 409. Without Append-Offset, B would re-plan at offset 11 and also succeed.", steps: [
    { title: "Both read generation 1", on: ["Proxy", "Manifest"], body: "Writers A and B both see length 6 and ETag e7, and both require Append-Offset 6.", wire: "A: GET -> \"e7\"     B: GET -> \"e7\"" },
    { title: "Both upload segments", on: ["Segments"], body: "Each writes its own immutable segment. That is harmless: nothing is visible until a manifest points at it.", wire: "A: PUT seg/aa...    B: PUT seg/bb..." },
    { title: "A's CAS wins", on: ["Manifest"], body: "A's If-Match \"e7\" succeeds first. A is acknowledged with 201.", wire: "A: PUT manifest If-Match \"e7\"  ->  200, ETag \"e8\"" },
    { title: "B's CAS fails", on: ["Manifest", "Proxy"], body: "B's precondition fails (S3 returns 412, or 409 for a concurrent conflict). The proxy re-reads current state instead of overwriting.", wire: "B: PUT manifest If-Match \"e7\"  ->  412 Precondition Failed" },
    { title: "B gets an offset conflict", on: ["Client"], body: "No receipt for B exists and its required offset 6 is now stale. B's uploaded segment stays as a retained orphan.", wire: "HTTP/1.1 409 Conflict  (expected offset 6, length is 11)" }
  ] },
  { id: "ambiguous", label: "Unknown storage outcome", outcome: "Either 200 or 201 on retry, and exactly one durable copy. A 503 never proves nothing was appended.", steps: [
    { title: "Storage response is lost", on: ["Proxy", "Manifest"], body: "The conditional manifest PUT times out. It may or may not have been applied.", wire: "PUT manifest If-Match \"e7\"  ->  timeout after 10 s" },
    { title: "Re-read durable state", on: ["Proxy", "Manifest"], body: "The service re-reads the manifest and resolves the receipt before doing anything else, within 32 attempts and a 30 s append deadline.", wire: "GET manifest  ->  receipt present? / ETag changed?" },
    { title: "Budget exhausted: 503", on: ["Client"], body: "If the outcome still cannot be resolved, 503 tells the caller to retry with the same key, identical body and identical offset intent.", wire: "HTTP/1.1 503 Service Unavailable  (retry same intent)" },
    { title: "The retry resolves it", on: ["Client", "Proxy"], body: "The retry finds the receipt and returns 200, or commits fresh and returns 201.", wire: "POST same key/body/offset  ->  200 or 201" }
  ] }
];

export const storageModes = [
  { id: "direct", label: "Direct S3", flags: "--bucket / APPEND_S3_BUCKET", ack: "The S3 manifest CAS succeeds", recovery: "Nothing local to lose. Every acknowledged append is already in the bucket.", use: "Simplest and strongest. Latency equals S3 round trips.", chain: ["Client", "Proxy", "S3 manifest CAS"], hot: 2 },
  { id: "wal", label: "Shared S3 WAL", flags: "--bucket NAME --shared-wal", ack: "S3 conditionally installs the shard root", recovery: "A fresh process reads roots and block headers, rebuilds the receipt index and fetches payloads on demand.", use: "Many small concurrent writes. Retention is opt-in and requires expected byte offsets.", chain: ["Writers", "Shard queue", "S3 root CAS"], hot: 2 },
  { id: "memory", label: "Local memory", flags: "--memory  [--bucket]", ack: "Commit to in-process memory", recovery: "Archived records reload from S3 on first access. Records still staged can be lost.", use: "Demos, development and caches where losing a staged tail is acceptable.", chain: ["Client", "Proxy", "RAM", "drain to S3"], hot: 2 },
  { id: "ssd", label: "Local SSD", flags: "--ssd-dir PATH  [--bucket]", ack: "Durable SQLite WAL commit on one node", recovery: "Reopening the same directory keeps staged payloads, archived positions and receipts.", use: "Fast acknowledgments on one host. The Redis benchmark ran here at 1.2 ms serial SET p50.", chain: ["Client", "Proxy", "SSD (SQLite WAL)", "drain to S3"], hot: 2 },
  { id: "raft", label: "Replicated SSD", flags: "--ssd-dir --bucket --node-id --raft-peers", ack: "Raft majority commit on SSD", recovery: "Each shard survives losing a minority of voters. Any public proxy forwards to the shard's leader.", use: "Highly available staging. Three voters tolerate one failure; membership and shard count are fixed for the data's lifetime.", chain: ["Client", "Any proxy", "Shard leader", "SSD majority", "drain to S3"], hot: 3 }
];

export const gatewayPolicies = [
  { id: "through", label: "Write-through (default)", steps: ["Client signs the PUT with the gateway's SigV4 credentials", "Gateway verifies the signature, re-signs for the upstream and streams to S3 over pooled connections", "A length-known plain PUT can be captured alongside the upload to warm the object cache", "S3's acknowledgment, errors, conditional results and version IDs pass through unchanged"], headers: "HTTP/1.1 200 OK\nETag: \"<etag from S3>\"\nx-amz-version-id: <from S3>", note: "Conditional writes, copy, multipart uploads and checksum trailers always use this path, even with writeback enabled." },
  { id: "writeback", label: "Durable writeback", steps: ["Unconditional, length-known, single-request PutObject with a signed SHA-256", "Gateway validates length and digest, then fsyncs the record and journal directory to SSD", "Returns 200 immediately; GET and HEAD through this gateway see the staged object", "Journal drains to S3 in order, survives restarts and retries until S3 confirms (at-least-once)"], headers: "HTTP/1.1 200 OK\nX-Append-Writeback: pending\nETag: \"<local sha256>\"\nCache-Control: no-store", note: "Listing, conditional requests and mutations that depend on a pending key get 503 SlowDown with Retry-After: 1 until they can be answered consistently." },
  { id: "reuse", label: "Response reuse (TTL)", steps: ["Opt in with --s3-cache-ttl-ms; needs a local tier and gateway credentials", "Every caller's signature is still verified; entries are partitioned by upstream credentials, method, path, query and relevant headers", "GET, HEAD and OPTIONS (including ListObjectsV2, tags, ACLs, ranges and 304s) can be served entirely by the gateway", "Any forwarded PUT, POST or DELETE fences new fills and invalidates reusable responses"], headers: "HTTP/1.1 200 OK\nX-Append-Cache: HIT\nAge: 0", note: "Send Cache-Control: no-cache to force a live check. Writes through other gateways or directly to S3 can take up to the TTL to appear." }
];

// [label, 4 KiB p50, 4 KiB p95, 64 KiB p50, 64 KiB p95, served by gateway]
export const ttfbRows = [
  ["GET from R2", 97, 167, 90, 180, false], ["GET cache hit", 35, 52, 43, 45, true],
  ["HEAD from R2", 94, 104, 90, 121, false], ["HEAD cache hit", 35, 42, 35, 56, true],
  ["ListObjectsV2 from R2", 94, 120, 87, 106, false], ["ListObjectsV2 cache hit", 36, 50, 36, 60, true],
  ["PUT write-through", 261, 397, 268, 315, false], ["PUT writeback", 113, 131, 117, 127, true]
];

// [workload, append [p50, p95], one-shot PUT [p50, p95], rewrite PUT [p50, p95]] in ms
export const cloudflareCases = [
  ["4 KiB, 1 stream", [61, 69], [296, 400], [325, 457]],
  ["4 KiB, 8 streams", [77, 124], [325, 3902], [327, 437]],
  ["64 KiB, 1 stream", [69, 3824], [331, 424], [478, 721]],
  ["64 KiB, 8 streams", [87, 135], [362, 4250], [458, 638]]
];

// [kind, title, layer, description]
export const findings = [
  ["Seeded", "Lost update", "Planner simulator", "A mutant replaced the conditional manifest publication with an unconditional write. The oracle flagged append.committed_prefix after 29 actions and action deletion reduced the trace. Production keeps the If-Match CAS, and the same scenario passes."],
  ["Real bug", "Corrupt staged payload published to S3", "SSD tier drain", "While the drain path was being developed, it compared the archived receipt with the committed receipt. A same-length local corruption produced the same receipt but a different payload hash. The 73-action trace was minimized to three actions: append, select for drain, publish the changed bytes. Fixed by validating the committed SHA-256 before upload."],
  ["Seeded", "Read without a valid quorum", "Raft tier", "A variant skipped the Raft ReadIndex barrier and served local state from an isolated former leader. Reduced from 58 actions to 2. The production path uses ReadIndex."],
  ["Seeded", "Eviction before archival confirmation", "SSD tier archive", "A variant committed the archival watermark before a matching S3 publication, discarding the only copy. Reduced from 45 actions to 3. Production proposes the watermark only after S3 confirms."],
  ["Seeded", "Stale writer without offset check", "B+ tree / SQL clients", "Stripping the expected-offset header let a stale B+ tree writer publish after a SQL writer in a two-action schedule. The regression passes once the offset check is restored. 13 properties and 16 required scenarios passed on the real build."],
  ["Seeded", "Acknowledged but unpublished record", "Redis journal", "A test transport that acknowledged an unpublished record caused a reproducible recovery failure. Minimal scenario: one acknowledged increment, then a crash. The real implementation passes the same scenario."],
  ["Seeded", "Displaced writer without fencing", "Legacy NBD disk", "Removing the expected offset from a displaced writer's publication produced a durable fencing violation in nine actions. The normal conditional write passes and replays the same trace."]
];
