---
title: How we tested it
description: Deterministic simulation, Jepsen, xfstests, upstream suites and crash tests, with where each ran and what it found.
---
# How we tested it

A storage system makes one promise: once a write is acknowledged, it is durable, in order, and visible to every later read. We test that promise with the methods used on serious databases and file systems, from Antithesis-style simulation to Jepsen.

Most of this runs in CI on every change to the code.

| Strategy | What we ran it on | Result |
| --- | --- | --- |
| [Deterministic simulation](#deterministic-simulation) | Direct S3 path, shared WAL, SSD and Raft tiers | 568 seeded schedules, no acknowledged write lost or reordered |
| [Jepsen](#jepsen) | SQLite with many hosts | About 76,400 transactions in 11 runs, strictly serializable |
| [Conformance suites](#conformance-suites) | Shared file system | 143 xfstests and 8,798 pjdfstest checks pass |
| [Upstream and differential tests](#upstream-and-differential-tests) | Redis, Kafka, etcd | 391 Redis cases and 137 Kafka tests pass |
| [Crash recovery](#crash-recovery) | Shared WAL, Raft, Redis, Kafka, etcd | 310,035 acknowledged records verified after SIGKILL |
| [Fault injection on real processes](#fault-injection-on-real-processes) | Everything that runs on top | Every acknowledged change recovered |
| [Mutation testing](#testing-the-tests) | The checkers themselves | Every seeded bug caught |

## Deterministic simulation

This is the approach that FoundationDB pioneered, TigerBeetle uses, and [Antithesis](https://antithesis.com/docs/resources/deterministic_simulation_testing/) offers as a platform. The production code runs against a simulated world. One seeded scheduler decides the order of every event, virtual time replaces the clock, and the simulator injects faults at the worst moments. A failure replays exactly from its trace.

Ours is [verify-local](https://github.com/s1liconcow/verify-local), an open-source controller. It repeats each run in a fresh process, checks that the result is identical, and shrinks a failing trace to the few steps that matter, as QuickCheck and Hypothesis do.

| Target | Faults it injects | What the checker requires |
| --- | --- | --- |
| [Direct S3](../docs/service-verification.md): 64 schedules, 10,656 actions | Failed and partial uploads, lost and delayed replies, cancelled requests, compare-and-swap races | Linearizable history, and every committed byte still in the bucket |
| [Shared WAL](../docs/shared-wal.md#fault-verification): 384 schedules | Process death at any storage request, lost replies, stalls past the deadline, abandoned writes that land later | Linearizable history, durability, and garbage collection that never removes live data |
| [SSD and Raft tiers](../docs/tier-verification.md): 120 schedules, 14,400 actions | Message reordering, leader isolation, elections, restarts, lost upload replies, corrupt local payloads | Committed history, linearizable reads (ReadIndex), ordered archive, exact retries |
| [B+ tree and SQL clients](../crates/s3-proxy-client/README.md): 96 schedules, 1,546 actions | Dropped and stale writes, lost replies, overlapping commits from four clients | Snapshot reads, one winner per race, exact retries, cold reopen |

The linearizability checker works like Knossos or Porcupine: it searches for one sequential order that explains every response and respects real time. The object store in these runs is a model with strong consistency and atomic conditional writes, which is what S3 documents.

## Jepsen

[Jepsen](https://jepsen.io) tests SQLite with many concurrent readers and writers. Five nodes run as network namespaces on one Linux machine, with [RustFS](https://rustfs.com) as the S3 bucket.

- **Workload.** List-append transactions over eight keys, checked by [Elle](https://arxiv.org/abs/2003.10554) for strict serializability, the strongest standard isolation level.
- **Faults.** Killed and paused processes, network partitions (single nodes, majorities and majority rings), nodes cut off from storage, and, in two of the setups, clocks up to 20 seconds wrong that run at different speeds.
- **Setups.** In-process coordination, a standalone coordinator, no coordination, a mix of them, and all processes on one host. CI runs all five on every change to the code, plus one with a storage fault or partition every second.
- **Result.** After the last fix, 11 runs committed about 76,400 transactions. Ten had a storage fault or partition every second, and one had every fault plus clock skew. The [speed-up for remote buckets](https://github.com/s1liconcow/s3-append-proxy/pull/25) that followed got 16 more runs with storage and network faults at once. Every history was strictly serializable.
- **Control.** One more setup allows stale reads on purpose, and Elle has to report the violation.

Jepsen found two real bugs. In the first, a read-only transaction could see changes of a commit that was refused later. In the second, a read through the coordinator could miss a commit that another process had already seen. With a storage fault every second, 1 of 4 runs of the old code showed it. Both are fixed. [Details](../crates/append-sqlite/README.md#verification)

## Conformance suites

The shared file system runs the suites that Linux file systems are held to, on a FUSE mount in its default strict mode.

- **[xfstests](https://github.com/kdave/xfstests)**, the regression suite behind XFS, ext4 and Btrfs. All 143 tests that we ran from the `quick` group pass. The others in that group skip themselves, because they need a block device or optional features such as reflinks.
- **[pjdfstest](https://github.com/pjd/pjdfstest)**, the POSIX semantics suite. All 8,798 checks in 238 files pass.

The [file system reference](../docs/filesystem.md#posix) lists the six xfstests that we leave out, with the reason for each. A separate test makes every change through one access method (FUSE, NFS, `LD_PRELOAD`, HTTP and the C library) and reads it back through all the others on a second gateway. It runs on Linux and macOS.

## Upstream and differential tests

Differential testing sends the same requests to the original server and to ours, and compares the replies.

| System | Compared with | Differential result | The project's own tests |
| --- | --- | --- | --- |
| [Redis](../redis/README.md#compatibility) | Redis 7.2.17 | 225 of 241 commands match | 391 cases from eight suites pass |
| [Kafka](../kafka/README.md#compatibility-and-performance) | Apache Kafka 4.4.0 | 77 of 77 broker APIs and 285 versions match | 137 protocol tests pass |
| [etcd](../etcd/README.md#compatibility-and-verification) | etcd 3.7.4 | 52 of 52 RPC methods match | |

## Crash recovery

These tests run the release binaries and end them with SIGKILL, so nothing gets a chance to flush or clean up. Then a fresh process recovers, and we compare every acknowledged write.

- **Shared WAL on RustFS.** After each of 39 benchmark trials we killed the proxy and then RustFS, restarted both on ext4 and checked 310,035 records and their positions. [Details](../docs/s2-benchmark.md)
- **Shared WAL on Cloudflare R2.** Two proxies wrote 192 records while one was killed. Three runs on December 24, 2026, and one more on December 29 after the speed-up. A cold recovery matched every acknowledged receipt each time. [Details](../docs/shared-wal.md#real-bucket-qualification)
- **Raft failover.** We killed the leader of three voters while uploads to the bucket were blocked. The survivors elected a new leader and kept accepting writes. A new proxy then recovered all 24 records from the bucket alone. [Details](../docs/s2-benchmark.md#separate-raft-recovery-test)
- **Deployment image.** Three voters run from the container image that our cloud setups install. With one stopped, the others continue and it catches up later. A voter whose disk was erased refuses to start.
- **Redis.** We kill Redis and the append service together and replay the journal from SSD and from RustFS. Another test kills Redis before and after every single storage write of a checkpoint.
- **Kafka.** With three voters and RustFS, we kill one voter and producing continues. With two gone, `acks=all` is refused. A fresh broker then restores records, transactions and consumer offsets.
- **etcd.** With three members, three voters and RustFS, we kill members and voters. A fresh member recovers keys, revisions, compaction and permissions from the bucket.
- **Cloudflare Worker on R2.** All 918 appended records drained to R2, and the finished objects matched byte for byte. Receipts and data survived a redeploy. [Details](../docs/cloudflare-r2.md#durability-checks)

## Fault injection on real processes

Here the operating system schedules real processes, and verify-local chooses the operations and faults from a seed. A proxy in between fails requests before they take effect, or loses the reply after they did. An independent model tracks what must be there.

| System | Faults | Runs in CI |
| --- | --- | --- |
| Shared file system | Failed commit, lost reply, killed gateway, gateway paused past its lease | 12 |
| SQLite | The same, plus writers and coordinators killed on either side of a commit, during maintenance and branching | 16 |
| Redis | Failed commit, lost reply, restarts, a displaced primary | 12 |
| Kafka | Failed commit, lost reply, two competing writers, cold open after each step | 12 |
| etcd | Held, lost and refused receipts, member death, a competing writer | 8 |
| NBD disk | Failed commit, lost reply, killed exporter, a stale writer after takeover | 24 |

These campaigns keep the append service in memory, so that they test the layer on top.

## Testing the tests

A checker that never fails proves nothing. So we plant known bugs, as in mutation testing, and require the same checkers to find them:

- Publishing without compare-and-swap, which loses a concurrent append.
- Reading from an isolated former leader without ReadIndex. Found, and shrunk from 58 steps to 2.
- Evicting the SSD copy before the bucket confirmed the upload. Found, and shrunk from 45 steps to 3.
- A store that ignores the expected offset, for the file system, SQLite and the B+ tree and SQL clients.

## Bugs this found

| Bug | Found by | Status |
| --- | --- | --- |
| A payload corrupted on the SSD could be uploaded to the bucket | Deterministic simulation, shrunk from 73 steps to 3 | Fixed: SHA-256 is checked before upload |
| Acknowledged appends could be lost on an SSD shard after a 30-second S3 outage and then `kill -9` | Crash testing during a separate review | Fixed, with a regression test |
| A read-only SQLite transaction could see changes that were refused later | Jepsen | Fixed |
| A SQLite read through the coordinator could briefly miss a commit that another process had already seen, if the coordinator lost its storage connection right after storing that commit | Jepsen | Fixed: if a commit goes unanswered for too long, the coordinator checks the journal before it answers a read |
| A shared file system gateway can briefly miss changes just after the journal moves to a new epoch | Randomized test in CI on macOS | Open: a fix is [in review](https://github.com/s1liconcow/s3-append-proxy/pull/26) |
| A SQLite commit could be lost when the coordinator changed in the middle of a transaction | Unit test, before release | Fixed |
| The Kafka broker stopped if electing a new Raft leader took more than about 2 seconds | Voter kill test in CI | Fixed: it waits up to 30 seconds |
| 1 of 477 acknowledged Kafka transactions stayed invisible to `read_committed` consumers after a single broker was killed | Crash testing | Open: the logs point to Kafka's own transaction coordinator, not confirmed yet |

## Where it ran

- **Simulated object store:** the deterministic simulations.
- **RustFS,** a real S3-compatible server, on one machine: Jepsen, crash recovery and integration tests.
- **Cloudflare R2:** the shared WAL runs, the append Worker and the [S3 gateway Worker](../docs/cloudflare-native.md).
- **Memory or a local SSD:** conformance, differential and fault injection runs.

## Run it yourself

After [Get started](getting-started.md), this runs the 384 shared WAL schedules and the planted bug:

```sh
cargo build --release --locked -p append-verification
python3 scripts/install-verifier.py
python3 scripts/wal-demo.py
```

The [CI workflow]({{ site.repo_url }}/blob/main/.github/workflows/ci.yml) has the commands for everything else, and its [latest runs]({{ site.repo_url }}/actions/workflows/ci.yml) are public. The [interactive walkthrough](../pages/index.html#verification) shows some of the shrunk traces.
