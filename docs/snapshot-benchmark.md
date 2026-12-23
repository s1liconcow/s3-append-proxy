# Metadata traffic on a growing S3 object

For 4,096 sequential 64-byte appends to one object, [paged manifests](s3-semantics.md#paged-manifests) reduced cumulative metadata traffic by **96.7%**. The proxy transferred 205,063,990 bytes of metadata compared with 6,238,509,935 for the flat layout. Both writers stored the same 262,144 payload bytes.

| Appends | Flat metadata | Paged metadata | Reduction | Flat requests | Paged requests |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 1.44 MiB | 1.44 MiB | 0.0% | 192 | 192 |
| 512 | 92.56 MiB | 14.78 MiB | 84.0% | 1,536 | 1,543 |
| 2,048 | 1,484.41 MiB | 97.37 MiB | 93.4% | 6,144 | 6,175 |
| 4,096 | 5,949.51 MiB | 195.56 MiB | 96.7% | 12,288 | 12,353 |

The 65 extra requests (+0.53%) were 63 page PUTs, one directory PUT and one directory GET. The writer reused the verified directory for subsequent lookups. The final 64 entries remained inline. Short logs through 64 entries had identical transfer volumes.

## What was measured

The release-mode [wire test](../crates/append-proxy/tests/s3_wire.rs) runs the production AmazonS3 client against a local HTTP fixture. Both runs use the same binary and a fresh store. The control enables `with_flat_manifests(true)`. Each request uses a unique sequential ID and omits the offset precondition. The fixture counts the actual JSON bodies transferred in both directions, including immutable metadata and every rewritten root. Request counts include payload PUTs. Headers, payload bytes, the cold read and the final replay check are excluded from the metadata totals.

After each run a separate service instance reads every byte, then retries the first request at capacity and checks the original receipt. The test also asserts at least a tenfold reduction in metadata bytes at 4,096 appends. [Raw counters](../verification/evidence/snapshots/transfer.json)

This workload isolates metadata transfer. It does not estimate AWS or R2 latency, durability or billing. A cold writer may need an extra GET per directory. Historical ranges read the pages they touch. Full reads still fetch every payload. ID fingerprint scans grow with the log even though the root no longer contains every record.

## In-memory comparison

In three runs per layout the median was **3,256 appends/s** with pages and **184 appends/s** with the flat writer. Each run started with an empty in-process store and used a single writer, 4,096 requests and 64-byte payloads. This measures local service overhead, including validation, serialization and hashing. The shared Linux x86-64 host was also running verification jobs. Individual results ranged from 2,111 to 4,631 appends/s with pages and 155 to 219 with flat manifests. Use the byte counters above for a more reproducible comparison.

A separate run appended 100,000 records to one object and checked the final descriptor count. The benchmark raises the configured entry limit to the requested record count. [Raw local runs](../verification/evidence/snapshots/local.json)

## Reproduce

```sh
cargo test --release --locked -p append-proxy --test s3_wire compare_manifest_transfer -- --ignored --nocapture
```

For the in-process comparison, use the pinned Rust toolchain and run the two 4,096-record commands three times each. Alternate which layout runs first. The last command checks capacity.

```sh
cargo build --release --locked --workspace
target/release/append-bench --objects 1 --concurrency 1 --records 4096 --bytes 64 --flat-manifests
target/release/append-bench --objects 1 --concurrency 1 --records 4096 --bytes 64
target/release/append-bench --objects 1 --concurrency 1 --records 100000 --bytes 64
```
