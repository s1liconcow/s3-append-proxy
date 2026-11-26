# Local tier and Raft verification

Build the locked workspace and run both the pinned controller and the real-dependency tests.

```bash
cargo build --release --workspace --locked
python3 scripts/install-verifier.py
python3 scripts/tier-demo.py
cargo test --workspace --locked
```

The controller drives the production Raft replica, SQLite storage, append planning, archival publication, and byte-stream assembly. Two three-voter SSD shards and one standalone memory group run in the adapter. The controller chooses client intents, message delivery and reordering, elections, leader isolation, durable replica stop and reopen, memory recovery, archive reply loss, and staged payload corruption. Each completed run is replayed in a new process. The independent oracle derives receipt positions, byte content, and allowed retries from client inputs. The [pinned contract](../verification/tier-contract.json) covers committed history, read-index safety, archive prefixes, pinned reads, and append intent.

The campaign exercises concurrent writes and reads, SSD restart, majority failover, lagging replica snapshot installation, a read across local eviction, S3 reply loss and recovery, and reopening a memory tier from archived state. The wire tests exercise real HTTP proxy processes, SSD directories, and the AWS S3 client against a controlled local emulator. They cover a live majority, refusal to acknowledge writes from a minority, voter restart, forwarding an encoded object key, S3 outages, backpressure, lost S3 replies, and byte ranges spanning the local/archived boundary.

The retained campaign completed 120 runs, 14,400 actions and 120 exact replays. It covered all five properties and 13 scenario witnesses with no failure within those bounds. The workspace suite passed 25 tests. [Campaign evidence](../verification/evidence/tier/correct-campaign.json)

## Counterexamples

| Finding | What the verifier observed | Status |
| --- | --- | --- |
| Corrupt staged payload published to S3 | The developing drain path compared the archived receipt with the committed receipt. A same-length local corruption produced the same receipt and a different stored payload hash. The original 73-action trace replayed exactly. The reducer minimized it to an append, selection for drain, and publication of the changed bytes. | Fixed by validating the committed SHA-256 before upload. The three-action regression passes and replays against the fixed build. |
| Read without valid quorum | The seeded stale-read variant skipped Raft ReadIndex and served the local state from an isolated former leader. | Reduced from 58 actions to two. The production path uses Raft ReadIndex. |
| Eviction before archival confirmation | The seeded early-eviction variant committed the archival watermark before a matching S3 publication. The local payload was discarded without a cold copy. | Reduced from 45 actions to three. The production path proposes the watermark after confirmed S3 publication. |

Original traces retain binary, platform, source, and manifest identities. The retained evidence includes the original corruption trace, exact replay, reduced traces, and the candidate regression. [Evidence and checksums](../verification/evidence/tier/) Use the reduced trace with the regression command to test a changed build. Fresh campaign and failure artifacts go under `.verify/`.

The campaign is bounded and models delivery and storage outcomes explicitly. Native tests exercise ordinary OS scheduling and HTTP I/O. Qualification for a specific S3 provider, real power loss on the chosen filesystem, and operational recovery from lost quorum storage remain separate deployment work.
