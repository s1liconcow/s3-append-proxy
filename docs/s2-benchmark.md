# S3 Append Proxy vs S2 Lite

On the 32-stream, 64-byte workload, [shared WAL](shared-wal.md) delivered **2.04×** the median throughput of the direct S3 writer and reduced measured PUTs from 6,432 to 205 per 3,200 records (**96.8% fewer**). S2 Lite led that workload in all three rounds. The proxy led all three serial trials. A single writer and a busy set of independent writers favor different commit paths.

## Matched object-storage acknowledgments

These are **local RustFS** results from December 22, 2026. Each engine ran by itself against the same disk-backed RustFS 1.0.7 process and an isolated prefix. The client, a transparent request counter, the active server and RustFS ran on one shared Linux x86-64 host with nine logical CPUs. Actual AWS S3 latency, availability-zone failures, power loss and provider durability were outside the experiment.

| Server | Commit required before the client receives a successful reply |
| --- | --- |
| S3 Append Proxy with `--shared-wal` | The conditional shard root PUT succeeds with the records inline or after their immutable block succeeds |
| [S2 Lite 0.60.0](https://github.com/s2-streamstore/s2/releases/tag/s2-cli-v0.60.0) | SlateDB reaches the batch's durable sequence with the WAL and main store in the same bucket |
| Direct S3 Append Proxy | The payload and conditional per-key manifest are durable in the bucket |

The run used **306,180 timed records**. For each server the harness first withheld a commit PUT for 200 ms and checked that the client was still waiting, then released the request. After **each of 39 trials**, the harness killed the application process with SIGKILL, started a fresh one with the same bucket prefix and checked all acknowledged payloads and their ordering. This covered **310,035 verified records** including warmups and durability checks. RustFS stayed up. The benchmark excludes memory, SSD and Raft staging, local WALs, Cloudflare Durable Objects and managed S2.

## Throughput

All columns are records per second. Each throughput is the median of three trials, with test order reversed on alternating rounds. The change compares the two medians. Wins count paired rounds in which the shared WAL was faster than S2 Lite. The two WALs use 5 ms flush settings except for the last row, which uses S2 Lite's default S3 interval. The direct path has no flush setting and its single-body API has no matching multi-record operation.

| Workload | Direct | Shared WAL | S2 Lite | WAL vs S2 | WAL wins |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 stream, 64 B | 33 | 67 | 54 | +24.8% | 3/3 |
| 32 streams, 64 B | 317 | 646 | 965 | -33.0% | 0/3 |
| 32 streams, 4 KiB | 233 | 512 | 564 | -9.1% | 1/3 |
| 16 streams, 32 × 256 B | n/a | 11,637 | 16,190 | -28.1% | 0/3 |
| 32 streams, 64 B, 50 ms | n/a | 472 | 511 | -7.6% | 0/3 |

## Latency and storage traffic

The p50, p95 and p99 columns are medians of per-trial nearest-rank request latencies in milliseconds. A batch latency covers all 32 records. The range shows how far throughput moved between the slowest and fastest trial. The host showed substantial variability. Small differences and tail percentiles from these short runs warrant caution.

| Workload | Server | Range in records/s | p50 | p95 | p99 | PUTs per trial | Request B/record |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 stream, 64 B | Direct | 27 - 67 | 15.7 | 38.8 | 101.6 | 201 | 10,694 |
| 1 stream, 64 B | Shared WAL | 34 - 80 | 13.6 | 25.5 | 28.9 | 100 | 8,051 |
| 1 stream, 64 B | S2 Lite | 32 - 56 | 13.8 | 26.1 | 52.0 | 100 | 460 |
| 32 streams, 64 B | Direct | 294 - 357 | 67.7 | 206.1 | 515.0 | 6,432 | 10,694 |
| 32 streams, 64 B | Shared WAL | 336 - 1,491 | 33.3 | 93.8 | 318.1 | 205 | 722 |
| 32 streams, 64 B | S2 Lite | 609 - 1,804 | 30.5 | 56.2 | 81.3 | 197 | 301 |
| 32 streams, 4 KiB | Direct | 178 - 342 | 100.1 | 358.9 | 779.5 | 5,152 | 14,824 |
| 32 streams, 4 KiB | Shared WAL | 504 - 730 | 43.4 | 100.1 | 517.1 | 266 | 4,874 |
| 32 streams, 4 KiB | S2 Lite | 468 - 1,064 | 46.1 | 108.1 | 257.4 | 159 | 4,336 |
| 16 streams, 32 × 256 B | Shared WAL | 10,561 - 14,266 | 29.5 | 84.6 | 481.0 | 238 | 379 |
| 16 streams, 32 × 256 B | S2 Lite | 11,715 - 17,328 | 28.3 | 58.4 | 88.4 | 156 | 338 |
| 32 streams, 64 B, 50 ms | Shared WAL | 420 - 505 | 50.5 | 84.7 | 643.0 | 51 | 428 |
| 32 streams, 64 B, 50 ms | S2 Lite | 444 - 518 | 52.1 | 88.0 | 425.3 | 44 | 296 |

The meter counts S3 requests and body bytes during timed writes, including retries and any coincident maintenance. Setup, recovery, probes and readback are excluded. These counts omit headers, long-term compaction, eventual collection and bucket versioning costs. The inline tail saves a storage round trip at the cost of rewriting a bounded suffix. In the single-writer case the proxy sent about 8 KiB of request bodies per 64-byte record, versus 460 bytes for S2 Lite. Larger groups typically need a block PUT followed by the conditional root PUT.

## Reproduce

Install the [S2 CLI 0.60.0](https://github.com/s2-streamstore/s2/releases/tag/s2-cli-v0.60.0), RustFS 1.0.7, curl and Python 3.12. The measured Linux GNU S2 ZIP has SHA-256 `a22fc7ee17cbecaeb40a73b6bfd84962e824b203097c252e4cfba49e021a79bc`. The Rust toolchain is pinned in this repository.

```sh
cargo build --release --locked -p append-proxy --bin append-proxy
python3 -m venv .tools/compare
.tools/compare/bin/python -m pip install aiohttp==3.14.5
.tools/compare/bin/python scripts/compare_s2.py --s2 s2 --rustfs rustfs \
  --direct --rounds 3 --output results.json
```

Omit `--rustfs` to start the pinned Docker image instead. Use `--smoke --rounds 1` for a quick correctness run. The harness generates data in a disposable local bucket. It starts a new process per test and never needs cloud credentials.

Each stream has one closed-loop writer. The harness prepares the same deterministic ASCII payloads before timing, warms one request per stream, and sends conditional REST requests over reused connections. S2 uses `match_seq_num`. S3 Append uses byte offsets and idempotency keys. Both WAL servers receive JSON batches, including single-record batches. Direct mode uses its native raw byte POST. The client times through receipt of the entire response. The throughput timer also includes validation between requests. There are 100 measured requests per stream for 64-byte writes, 80 for 4 KiB and batched writes, and 40 for the 50 ms comparison. Startup is excluded, as are any post-run idle periods. The benchmark compares REST ingestion, leaving full-duplex session throughput and long-running steady-state maintenance for separate measurements.

[Full trial results](../verification/evidence/shared-wal/rustfs.json) · [Benchmark source](../scripts/compare_s2.py) · [Implementation tests](../crates/append-proxy/tests/shared_wal.rs)


## Separate Raft recovery test

The [three-voter exercise](../scripts/wal_failover.py) blocked archive publication, wrote 12 keys through an SSD quorum, identified the leader from persisted votes and killed it. The two survivors elected a new leader and appended another record to each key before releasing the blocked PUTs. Both pending queues drained to zero. The test checked replay on the surviving tier, stopped all voters and verified all 24 records from a new bucket-only proxy. [Recorded outcome](../verification/evidence/shared-wal/failover.json)

```sh
.tools/compare/bin/python scripts/wal_failover.py --rustfs rustfs
```
