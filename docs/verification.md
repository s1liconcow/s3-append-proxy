# Append planner verification report

See [Direct S3 append service verification](service-verification.md) for the production-router campaign and independent linearizability oracle. This report covers the original planner simulator and its retained evidence.

## Scope and provenance

This repository owns the append proxy implementation, the controlled simulator, the property contract, and the application evidence. The controller and shared JSONL protocol are provided by the separate [verify-local toolbox](https://github.com/s1liconcow/verify-local). Their immutable revision is declared in [toolchain.json](../verification/toolchain.json), the simulator dependency, and Cargo.lock.

The application files were moved from [verify-local commit ceca4806546bb244c1885b96ff5f6eb762099222](https://github.com/s1liconcow/verify-local/commit/ceca4806546bb244c1885b96ff5f6eb762099222). Production Rust code, tests, and the independent oracle retain their original contents. Workspace wiring, verifier installation, manifests, scripts, documentation, and CI were adjusted for an independent checkout.

The two evidence sets serve different purposes:

| Evidence | Meaning |
| --- | --- |
| [original/](../verification/evidence/original/) | Original combined-repository artifacts preserved byte-for-byte, including source and executable identities, benchmark provenance, and the reduced failure's parent-trace hash |
| [current/](../verification/evidence/current/) | Fresh bounded executions generated after the move, using the new workspace, dependency lock, manifests, adapter executable, and pinned verifier |
| [validation.json](validation.json) | Current application test/campaign results and clearly attributed original benchmark observations |

The original combined validation and summary also include generic Python/JavaScript runs and the old 38-test total. Those are historical results. The split application workspace has 22 tests; the separate toolbox owns its 16 tests and language examples.

## Executable properties

`append-sim` calls the same `append-core::plan_append` function as the HTTP proxy. Its independent oracle remembers committed input bodies and acknowledged receipts, and checks the modeled store against that history.

| Property | Required behavior |
| --- | --- |
| `append.manifest_valid` | Entries have valid contiguous offsets, unique request IDs, existing immutable payloads, matching lengths, and valid checksums |
| `append.committed_prefix` | Every committed operation remains present exactly once, in commit order |
| `append.acknowledged_durable` | Every acknowledged receipt continues to name its original durable byte interval |
| `append.snapshot_consistent` | A read returns the content fixed by its initially loaded manifest |

The property implementation and written contract are pinned in `contract_files`. Cross-version regression requires the same contract and preserves each original property evaluation opportunity, including the failing checkpoint.

The campaign requires eleven scenario witnesses: an append commit, an acknowledgment, concurrent writers, a CAS conflict, a crash after upload, a lost commit response, recovery of a committed retry, an idempotency conflict, an offset conflict, a snapshot overlapping an append, and a range read.

## Counterexample and regression

The `lost-update` simulator mutant changes the publication step to an unconditional manifest write. The production proxy retains conditional publication.

The discovered execution fails `append.committed_prefix` after 29 actions. Valid action deletion reduces it to:

1. Writer B reads the initial manifest.
2. Writer A reads the same manifest.
3. B uploads its immutable segment.
4. A uploads its immutable segment.
5. B commits and loses its success response.
6. A publishes its stale manifest.

The mutant discards B's committed data. The correct implementation rejects A's stale CAS, preserves B, and allows A to reread and retry. The reduced scenario passes under the unchanged oracle and is replayed again on the candidate implementation. A separate fresh campaign explores the correct implementation.

## Reproduce from a fresh clone

```bash
cargo build --release --workspace --locked
python3 scripts/install-verifier.py
python3 scripts/demo.py --skip-build
python3 scripts/http-demo.py
```

`demo.py` creates a new ignored `.verify/demo-*` directory and asserts each expected result. It records a compact stage summary, the full original failure, the reduced failure, the candidate regression, a fresh campaign, and a sample clean trace.

For individual operations after installation:

```bash
.tools/bin/verify-local doctor verify.append.json
.tools/bin/verify-local run verify.append-mutant.json \
  --out .verify/mutant-001 --runs 100 --steps 100 --seconds 30 --seed 1
.tools/bin/verify-local replay verify.append-mutant.json \
  .verify/mutant-001/failure-0001.json
.tools/bin/verify-local shrink verify.append-mutant.json \
  .verify/mutant-001/failure-0001.json --out .verify/minimized.json \
  --attempts 250 --seconds 30
.tools/bin/verify-local regression verify.append.json \
  .verify/minimized.json --out .verify/regression.json
.tools/bin/verify-local run verify.append.json \
  --out .verify/correct-001 --runs 100 --steps 100 --seconds 60 --seed 1
```

`FOUND` deliberately exits 1 for the mutant/replay/shrink stages. A clean bounded result exits 0, an inconclusive result exits 2, and a harness error exits 3. The demo script handles and checks those codes. `report` reads retained artifacts without executing the adapter:

```bash
.tools/bin/verify-local report verification/evidence/current/correct/campaign.json
.tools/bin/verify-local report verification/evidence/current/minimized.json \
  --events --from 0 --limit 8
```

## Identity and retained artifacts

Exact replay compares every recorded response and requires the original declared source/configuration, executable, controller, and environment identity. Moving a manifest or rebuilding a binary can change that identity even when the logic is unchanged. Historical artifact identities and provenance were preserved instead of rewritten to fit the new checkout.

Each evidence directory includes a SHA-256 inventory. The minimized trace records the hash of the original failing trace. Inventory files describe the stored bytes; they do not replace the controller's execution identity checks. For portable reproduction, use the retained action scenario and generate fresh evidence with the current manifests.

## Tests and qualification

The Rust tests exercise production planning and the HTTP service, including competing expected offsets, idempotent retry intent, original receipt recovery, capacity limits, corruption detection, pinned snapshots, ranges, two independent service instances, stalled upload deadlines, and overload admission.

The S3 wire tests send actual AmazonS3-client HTTP requests to a local emulator. They exercise opaque ETags, atomic preconditions, forced stale CAS, a committed manifest with a lost success response, and bounded resolution of an uncertain outcome. The emulator checks signing-header presence; cryptographic SigV4 validation and real AWS qualification remain separate work.

The simulator controls operation intents, storage-operation scheduling, atomic modeled manifest CAS, immutable modeled segments, crashes, restarts, and lost responses. Strong consistency, single-key atomic conditional writes, durable immutable payloads, and exclusive ownership of the backing prefix are model assumptions. These are finite sampled safety checks; native scheduling, weak memory, real network faults, storage durability, and eventual progress under fairness are outside this model.

## Performance provenance

The retained measurements exercised the production service against `object_store::memory::InMemory`, with reused immutable payload buffers. They include hashing, append planning, manifest serialization, and CAS. HTTP upload allocation, network latency, and AWS service performance are outside their scope. The observed multi-object and single-hot-object results are retained from the original run, rather than relabeled as a new benchmark after the move.

See [S3 semantics](s3-semantics.md) for the storage contract, costs, limits, and primary AWS documentation.
