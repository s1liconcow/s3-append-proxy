# Direct S3 append service verification

The `append-verification` adapter executes two instances of the production Axum append router. It sends POST, GET with and without a range, and HEAD through the same handlers, including bearer authentication, body collection, admission, receipt resolution, retries, and response streaming. Both instances use the production `AppendService` and the `object_store` AmazonS3 client with ETag preconditions and one SDK retry.

The verify-local scheduler polls those request futures by stable ID, drives Tokio deadlines and backoff with paused time, and drops a future to cancel it. The S3 client's HTTP connector exposes transfers after request construction and signing. The fixture captures signed methods, paths, preconditions, and actual bodies. It snapshots the object and opaque ETag at GET application and returns a streamed body.

| Wire action | Effect |
| --- | --- |
| Fail before send | Interrupt the request before the fixture accepts bytes |
| Fail during upload | Discard staged bytes before the atomic operation |
| Apply | Check the current ETag precondition and publish one whole object atomically |
| Lose or hold the reply | Preserve publication and let retry logic or the virtual deadline resolve the outcome |
| Cancel an in-flight PUT | Let an accepted manifest request finish remotely or abort it while the client has stopped waiting |

The workload varies objects, payloads, ranges, router selection, and the ordering of concurrent operations. Its scenario families include competing writers with identical keys but different body or offset intents, overlapping readers, reads pinned across publication, manifest capacity exhaustion, retries at capacity, and cancellation during streaming. Targeted schedules force before-, during-, and after-publish fault windows. A mixed scenario also allows optional faults. Exact retries exercise both committed and uncommitted outcomes, including calls that return HTTP 503 and calls cancelled while the remote commit is pending.

## Oracle and evidence

- `append.service.linearizable` searches for a sequential history that respects invocation and completion order. The model owns byte strings, offsets, idempotency keys, original receipts, range calculations, capacity, and per-generation validators. It checks statuses, receipts, read metadata, full bodies, and any exposed prefix of an interrupted read. A read's interval ends when its headers become visible, while an unresolved append's interval can extend through a late remote publication. Unfaulted audit reads observe every touched key after outstanding storage work settles.
- `append.service.durable` decodes the actual bytes written at the S3 connector. Every manifest publication must extend its previous prefix by one entry with the correct intent and a previously written immutable segment. The checker uses independent format and receipt types. Published effects account for truly committed but unacknowledged appends.
- `require_terminal: true` requires each clean run to check a complete history. A step cap, dead end, virtual time limit, or a 50,000-state search budget without a verdict prevents a clean result. Each completed run is replayed in a fresh process. A retained full trace shows invocations, response headers and body bytes, cancellations, timed storage actions, storage publications, and any valid serialization.

## Snapshot coverage

The scheduled service contract caps each object at three appends and exercises the common commit path with v1 roots. Separate tests cover the v2 layout.

- [S3 wire tests](../crates/append-proxy/tests/s3_wire.rs) force snapshot upload failure, concurrent writers sealing one prefix, a lost root response and cold retry. They count historical reads to check that tail requests skip sealed pages.
- [Service tests](../crates/append-proxy/tests/snapshots.rs) migrate a legacy log, replay every original receipt at capacity, read across page boundaries, damage a page and a lookup filter, and exercise retirement and the offline sweep.
- [Packed archive tests](../crates/append-proxy/src/tier/archive.rs) cross a directory boundary, retry with changed batch boundaries, check cold receipts and remove a directory after caching it. Offline collection must still catch the missing object.
- [RustFS integration](../scripts/rustfs-client-test.py) alternates 129 writes between two processes and verifies the bytes and an old receipt through a freshly started proxy.

## Run locally

```bash
cargo build --release --locked -p append-verification
python3 scripts/install-verifier.py
python3 scripts/service-demo.py
```

The demo runs 64 clean schedules with up to 320 actions each and checks all required witnesses. It also removes the manifest precondition at the outgoing wire boundary and requires the same oracle to expose and exactly replay the resulting linearizability violation. CI retains the campaign summary, sample full history, and failure under `.verify/service-*/`.

```bash
.tools/bin/verify-local report .verify/service-EXAMPLE/correct/campaign.json
.tools/bin/verify-local report .verify/service-EXAMPLE/mutant/failure-0001.json --events --from 0 --limit 8
```

The fixture assumes strong consistency, atomic single-key conditional writes, and exclusive ownership of the backing prefix. It supplies credentials and controls scheduling above DNS, TCP, and TLS. It checks the presence of SigV4 signing and uses provider-independent reply fixtures. Provider authorization, actual network timing, S3 durability, native threads, the native S3 gateway, and the memory, SSD, and Raft append tiers require their own integration runs. The [real-socket S3 wire tests](../crates/append-proxy/tests/s3_wire.rs) and [local-tier campaign](tier-verification.md) cover complementary parts of the system.
