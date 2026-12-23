# S3 Append Proxy vs S2 Lite

On the 32-stream, 64-byte workload, [shared WAL](shared-wal.md) delivered **5.46×** the median throughput of the direct writer and cut measured PUTs from 6,432 to 196 per 3,200 records (**97.0% fewer**). With a 5 ms flush interval the proxy led S2 Lite by 6.0% on that workload and 8.7% with a single writer. S2 Lite led all three rounds for 4 KiB records and for batches of 32 records.

## Matched object-storage acknowledgments

These are **local RustFS** results from December 22, 2026. Each engine ran by itself against RustFS 1.0.7 on the same ext4 disk volume with an isolated bucket prefix. The client, a transparent request counter, the active server and RustFS ran on one shared Linux x86-64 host with nine logical CPUs. Actual AWS S3 latency, availability-zone failures, power loss and provider durability were outside the experiment.

| Server | Commit required before the client receives a successful reply |
| --- | --- |
| S3 Append Proxy with `--shared-wal` | The conditional shard root PUT succeeds with the records inline or after their immutable block succeeds |
| [S2 Lite 0.60.0](https://github.com/s2-streamstore/s2/releases/tag/s2-cli-v0.60.0) | SlateDB reaches the batch's durable sequence with the WAL and main store in the same bucket |
| Direct S3 Append Proxy | The payload and conditional per-key manifest are durable in the bucket |

The run used **306,180 timed records**. For each server the harness first withheld a commit PUT for 200 ms and checked that the client was still waiting, then released the request. After **each of 39 trials**, the harness sent SIGKILL to the application and then to RustFS. It restarted RustFS against the same ext4 directory, launched a fresh application and checked every acknowledged payload and its position. This covered **310,035 verified records** including warmups and durability checks. The host kernel and its page cache survived. This tests process crashes at both layers. It cannot establish power-loss durability. The benchmark excludes memory, SSD and Raft staging, local WALs, Cloudflare Durable Objects and managed S2.

These results supersede an earlier run that left RustFS running and did not record the backing filesystem. During the second proxy batch trial the storage forwarder logged one refused connection to a RustFS port during the crash exercise. Every timed append received a valid reply and all 41,472 records in that trial matched on recovery.

## Throughput

The three server columns show median records per second over three trials. The harness reversed the test order on alternating rounds. Percentage changes use unrounded medians. Wins count paired rounds in which the shared WAL was faster than S2 Lite. The two WALs use 5 ms flush settings except for the last row, which uses S2 Lite's default S3 interval. The direct path has no flush setting and its single-body API has no matching multi-record operation.

| Workload | Direct | Shared WAL | S2 Lite | WAL vs S2 | WAL wins |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 stream, 64 B | 21 | 25 | 23 | +8.7% | 2/3 |
| 32 streams, 64 B | 115 | 626 | 591 | +6.0% | 3/3 |
| 32 streams, 4 KiB | 124 | 254 | 496 | -48.8% | 0/3 |
| 16 streams, 32 × 256 B | n/a | 5,071 | 8,989 | -43.6% | 0/3 |
| 32 streams, 64 B, 50 ms | n/a | 335 | 452 | -25.7% | 1/3 |

## Latency and storage traffic

The p50, p95 and p99 columns are medians of per-trial nearest-rank request latencies in milliseconds. A batch latency covers all 32 records. The range shows how far throughput moved between the slowest and fastest trial. The shared host showed substantial variability across rounds. Small differences and tail percentiles from these short runs warrant caution.

| Workload | Server | Range in records/s | p50 | p95 | p99 | PUTs per trial | Request B/record |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 stream, 64 B | Direct | 18 - 27 | 26.1 | 72.3 | 685.9 | 201 | 10,694 |
| 1 stream, 64 B | Shared WAL | 22 - 35 | 26.0 | 47.3 | 110.1 | 100 | 8,051 |
| 1 stream, 64 B | S2 Lite | 22 - 31 | 21.5 | 51.9 | 520.5 | 100 | 460 |
| 32 streams, 64 B | Direct | 102 - 127 | 203.2 | 791.9 | 1061.6 | 6,432 | 10,694 |
| 32 streams, 64 B | Shared WAL | 546 - 695 | 37.0 | 84.8 | 495.6 | 196 | 700 |
| 32 streams, 64 B | S2 Lite | 523 - 669 | 36.1 | 105.9 | 451.7 | 199 | 301 |
| 32 streams, 4 KiB | Direct | 113 - 137 | 217.4 | 660.9 | 989.6 | 5,152 | 14,824 |
| 32 streams, 4 KiB | Shared WAL | 224 - 451 | 85.4 | 448.7 | 882.1 | 280 | 6,781 |
| 32 streams, 4 KiB | S2 Lite | 478 - 720 | 41.6 | 103.4 | 560.4 | 159 | 4,336 |
| 16 streams, 32 × 256 B | Shared WAL | 4,884 - 6,200 | 67.5 | 219.8 | 469.5 | 262 | 540 |
| 16 streams, 32 × 256 B | S2 Lite | 5,125 - 17,528 | 44.6 | 81.3 | 477.5 | 157 | 338 |
| 32 streams, 64 B, 50 ms | Shared WAL | 273 - 479 | 62.6 | 136.0 | 529.4 | 60 | 488 |
| 32 streams, 64 B, 50 ms | S2 Lite | 367 - 453 | 52.3 | 96.2 | 733.6 | 43 | 296 |

The meter counts S3 requests and body bytes during timed writes, including retries and any coincident maintenance. Setup, recovery, probes and readback are excluded. These counts omit headers, long-term compaction, eventual collection and bucket versioning costs. The inline tail saves a storage round trip at the cost of rewriting a bounded suffix. In the single-writer case the proxy sent 8,051 bytes of request bodies per 64-byte record, versus 460 bytes for S2 Lite. Larger groups typically need a block PUT followed by the conditional root PUT.

On 32 streams at 64 bytes, the proxy and S2 Lite issued almost the same number of PUTs. At 4 KiB, the proxy made 280 PUTs to S2 Lite's 159 and sent 56% more request bytes per record. The larger writes are the clearest target for further optimization. The experiment measured total storage traffic and did not isolate the contribution of compaction.

## Reproduce

Install the [S2 CLI 0.60.0](https://github.com/s2-streamstore/s2/releases/tag/s2-cli-v0.60.0), RustFS 1.0.7, curl, findmnt and Python 3.12 on Linux. Run from a disk-backed checkout. The native harness puts the disposable bucket in `.tools/`, checks its filesystem and records the hashes of all three executables. The measured Linux GNU S2 ZIP has SHA-256 `a22fc7ee17cbecaeb40a73b6bfd84962e824b203097c252e4cfba49e021a79bc`. The Rust toolchain is pinned in this repository.

```sh
cargo build --release --locked -p append-proxy --bin append-proxy
python3 -m venv .tools/compare
.tools/compare/bin/python -m pip install aiohttp==3.14.5
.tools/compare/bin/python scripts/compare_s2.py --s2 s2 --rustfs rustfs \
  --direct --rounds 3 --output results.json
.tools/compare/bin/python scripts/summarize_s2.py results.json
```

For a quick correctness run, use `--smoke --rounds 1`. Omitting `--rustfs` starts the pinned Docker image and leaves that container running through each application restart. The [table generator](../scripts/summarize_s2.py) requires a complete run with the native RustFS binary and storage restarts. The harness generates data in a disposable local bucket. It starts a new process per test and never needs cloud credentials.

Each stream has one closed-loop writer. The harness prepares the same deterministic ASCII payloads before timing, warms one request per stream, and sends conditional REST requests over reused connections. S2 uses `match_seq_num`. S3 Append uses byte offsets and idempotency keys. Both WAL servers receive JSON batches, including single-record batches. Direct mode uses its native raw byte POST. The client times through receipt of the entire response. The throughput timer also includes validation between requests. There are 100 measured requests per stream for 64-byte writes, 80 for 4 KiB and batched writes, and 40 for the 50 ms comparison. Startup is excluded, as are any post-run idle periods. The benchmark compares REST ingestion, leaving full-duplex session throughput and long-running steady-state maintenance for separate measurements.

[Full trial results](../verification/evidence/shared-wal/rustfs.json) · [Benchmark source](../scripts/compare_s2.py) · [Implementation tests](../crates/append-proxy/tests/shared_wal.rs)

## Separate Raft recovery test

The [three-voter exercise](../scripts/wal_failover.py) blocked archive publication, wrote 12 keys through an SSD quorum, identified the leader from persisted votes and killed it. The two survivors elected a new leader and appended another record to each key before releasing the blocked PUTs. Both pending queues drained to zero. The test checked replay on the surviving tier, stopped all voters, killed and restarted RustFS on ext4 and verified all 24 records from a new bucket-only proxy. [Recorded outcome](../verification/evidence/shared-wal/failover.json)

```sh
.tools/compare/bin/python scripts/wal_failover.py --rustfs rustfs
```
