---
title: How we tested it
description: Every test that checks your data stays safe, where it ran and what it found.
---
# How we tested it

A storage system has one job: when it says "saved", your data is there. We test that with the tools that database and file system developers trust, and by breaking things on purpose. We force-stop programs in the middle of saving, cut the connection, lose replies and corrupt data. Then we read everything back and compare it with what was saved.

Most of these tests are in the repository and run again on every change to the code.

## Tests you may know

| Test | What it checked | Result |
| --- | --- | --- |
| [Jepsen](https://jepsen.io) | SQLite on five simulated hosts, with crashes, cut networks and wrong clocks | About 33,700 transactions, all in one correct order |
| [xfstests](https://github.com/kdave/xfstests) | The shared folder, with the tests that Linux file system developers use | All 143 tests that we ran passed |
| [pjdfstest](https://github.com/pjd/pjdfstest) | The shared folder, against the POSIX rules for files | All 8,798 checks passed |
| [Redis's own tests](https://github.com/redis/redis/tree/7.2/tests) | Eight of its test suites, against our Redis | All 391 cases passed |
| [Apache Kafka's own tests](https://github.com/apache/kafka) | Its message format tests, against our Kafka | All 137 tests passed |

## Our crash and failure tests

| What we did | Where | Result |
| --- | --- | --- |
| Force-stopped the program and its storage after each of 39 speed runs | RustFS | All 310,035 records were there, in the right place |
| Ran 384 different orders of crashes, lost replies and stalled storage against grouped saving | Simulated storage | No saved record was lost or changed |
| Ran 14,400 steps of crashes, cut-off machines and restarts on groups of three machines | Simulated machines and storage | No saved record was lost or changed |
| Stopped the lead machine of three while cloud storage was stuck | RustFS | The other two took over, and all 24 records were in the bucket afterwards |
| Force-stopped one of two programs while both were saving, three times | Cloudflare R2 | A fresh program found every saved record |

## Where the tests ran

The tests use four kinds of storage:

- **Simulated storage.** A test program plays the part of the cloud. It decides when each request arrives, fails or loses its reply, so it can try the rare moments that are hard to hit by chance.
- **The test machine itself.** Its memory or its own disk, for tests of the programs that run on top.
- **RustFS.** A real storage server that speaks the same language as Amazon S3, running on the test machine.
- **Cloudflare R2.** Real cloud storage, over the internet.

## How we look for mistakes

**We try many orders of events.** Our tool, [verify-local](https://github.com/s1liconcow/verify-local), picks what happens next: a save, a crash, a lost reply. A separate checker keeps its own list of what was saved and compares. Each run is then repeated in a fresh process to confirm the result.

**We test the tests.** We put a known mistake into a copy of the storage or the program, such as skipping the check that protects against overwriting. The tests have to catch it.

**We compare with the original.** For Redis, Kafka and etcd, we send the same requests to the original server and to ours, and compare the answers.

**We use tests written by others.** They know nothing about how our code works, so they catch what we would not think of.

## Where your data is saved

### In the cloud

- 64 runs with 10,656 steps on simulated storage: competing writers, failed uploads, lost replies and cancelled requests. Every answer fitted one correct order, and every saved record stayed. [Details](../docs/service-verification.md)
- On RustFS, two copies of the program took turns writing 129 records. A third, started fresh, read them all back.

### In the cloud, grouped

- 384 runs on simulated storage with two programs and a cold replacement. Programs were stopped at any point of a save. [Details](../docs/shared-wal.md#fault-verification)
- 39 speed runs on RustFS. After each one we force-stopped the program and then the storage, restarted both and checked all 310,035 records. [Details](../docs/s2-benchmark.md)
- Three runs on Cloudflare R2, on December 24, 2026. Two programs wrote 192 records per run and one was force-stopped on the way. A fresh program then found every saved record. [Details](../docs/shared-wal.md#real-bucket-qualification)

### On three machines

- 120 runs with 14,400 steps on simulated machines and storage: new leaders, a leader cut off from the rest, restarts, late messages and corrupted data. [Details](../docs/tier-verification.md)
- With RustFS, we force-stopped the leader while uploads were stuck. The other two elected a new leader and carried on. Then we stopped everything and read all 24 records from the bucket alone. [Details](../docs/s2-benchmark.md#separate-raft-recovery-test)
- We ran the same three-machine package that our cloud setups install, as three containers with RustFS. With one stopped, the other two continued and it caught up later. A machine whose disk was erased refused to join, so it could not spread missing data.

### On Cloudflare

- The live service on Cloudflare R2 stored 918 records. We compared the finished files byte for byte. Receipts and data were still there after we installed a new version. [Details](../docs/cloudflare-r2.md#durability-checks)
- In Cloudflare's local test environment, we force-stopped the service with a saved record still waiting for upload. After the restart it was uploaded intact.
- The Cloudflare S3 gateway ran 192 timed requests on R2, and every file it stored was compared byte for byte. [Details](../docs/cloudflare-native.md)

## What you run on top

### Shared folder

- [pjdfstest](https://github.com/pjd/pjdfstest), a public suite for file system rules: all 8,798 checks pass on Linux.
- [xfstests](https://github.com/kdave/xfstests), the suite that Linux file system developers use: all 143 tests that we run from its quick group pass. The [reference](../docs/filesystem.md#posix) lists the six we leave out and why.
- Every way of opening the folder is checked against every other on a second gateway, and one gateway is force-stopped. This runs on Linux and macOS, and on Linux with RustFS too.
- 12 runs with failed saves, lost replies, a force-stopped gateway and one that was frozen for too long.

### SQLite

- Jepsen ran five hosts on one Linux machine with RustFS as the bucket. It stopped and froze programs, cut the network between hosts and set clocks wrong by up to 20 seconds. In ten runs, about 33,700 transactions all fitted one correct order. That is the strictest rule there is for databases, called strict serializability.
- As a check of the test itself, we allowed old data on purpose. Jepsen reported it both times.
- 16 more runs stop programs and coordinators in the middle of a save, and mix in copies and cleanup. [Details](../crates/append-sqlite/README.md#verification)

### Small database

- 96 runs with 1,546 steps on simulated storage. Four programs, two using keys and two using SQL, changed the same database at once. [Details](../crates/s3-proxy-client/README.md)
- The same programs also race each other on RustFS.

### Redis

- 225 of the 241 Redis commands gave the same answers as Redis 7.2.17, and 391 of Redis's own test cases passed. [Details](../redis/README.md#compatibility)
- We force-stop Redis and the storage service together and read everything back, on a local disk and on RustFS.
- While Redis writes a checkpoint, we stop it before and after every single write to storage. No saved change was lost.

### Kafka

- All 77 request types match Kafka 4.4.0, and 137 of Kafka's own tests pass. [Details](../kafka/README.md#compatibility-and-performance)
- With three storage machines and RustFS, we stop one and Kafka carries on. With two gone, it stops saying "saved". A fresh Kafka then restores records, transactions and reading positions from storage.
- 24 runs with 288 steps of failed saves, lost replies and crashes, on storage in memory.
- **Still open:** in one of our crash tests of a single Kafka server, 1 of 477 confirmed transactions stayed hidden from programs that read only finished transactions. The logs point to Kafka's own code. The cause is not confirmed yet.

### etcd

- All 52 request types give matching answers next to etcd 3.7.4. [Details](../etcd/README.md#compatibility-and-verification)
- With three members, three storage machines and RustFS, we stop a member and a storage machine. A fresh member then restores data, history and permissions from the bucket.

### Virtual disk

- 24 runs with failed saves, lost replies, a disk program that dies, and an old one that tries to keep writing after another took over. On storage in memory. [Details](../crates/append-nbd/README.md#verify-the-standalone-disk)

## Real problems the tests found

These were in our own code. Each was fixed, and a test now guards against it.

| Problem | Found by |
| --- | --- |
| A record damaged on the local disk could be uploaded to the cloud | Simulated crashes. Now every record's fingerprint is checked before upload |
| Saved records could be lost on a local disk after a long cloud outage followed by a crash | A separate review that tried to break the shared folder |
| A SQLite read could show a change that was refused later | Jepsen |
| A SQLite change could be lost when the coordinator was replaced | Our own tests, before release |
| Kafka could stop itself when three storage machines needed long to choose a new lead machine | The automatic Kafka test that stops a storage machine |

## Run them yourself

After [Get started](getting-started.md), install the test tool and start with grouped saving. It tries all 384 runs:

```sh
cargo build --release --locked -p append-verification
python3 scripts/install-verifier.py
python3 scripts/wal-demo.py
```

The [list of automatic tests]({{ site.repo_url }}/blob/main/.github/workflows/ci.yml) has the commands for everything else, and [this page]({{ site.repo_url }}/actions/workflows/ci.yml) shows the latest results.
