# Cloudflare R2 append experiment

The Worker exposes `POST /v1/objects/{key}`, GET, and HEAD with the proxy's idempotency keys, offset preconditions, receipts, ETags, and single byte ranges. `append-core` resolves write intents in WebAssembly. A SQLite-backed Durable Object owns each key. Workers' virtual filesystem is memory-backed, and Durable Object SQLite provides transactional storage across process lifetimes. [Workers filesystem](https://developers.cloudflare.com/workers/runtime-apis/nodejs/fs/) · [Durable Object storage](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)

1. The Durable Object commits the receipt, payload, and archive wakeup to SQLite before acknowledging the append. It accepts up to 1 MiB per record, stages up to 32 MiB of pending bytes per logical object, and retains up to 4,096 receipts.
2. A 750 ms batching alarm writes up to 64 records and 8 MiB of payload to one R2 object. The object starts with a big-endian 32-bit JSON header length, followed by the UTF-8 header and concatenated payloads. The header contains the logical key, record offsets, digests, and idempotency intent. The draft fixes the batch boundaries before the PUT. On retry the Durable Object checks the length and digest of an already existing batch.
3. After the R2 write is confirmed, a SQLite transaction advances the archive watermark and evicts staged payloads. Range reads use indexed R2 ranges and verify each overlapping record's SHA-256. A GET pins its generation at the start and can retrieve bytes from both tiers.

The Durable Object index is required to serve a logical object. Restoring an index from R2 batch headers would require recovery tooling.

## Reproduce

Use the repository's pinned Rust toolchain, the `wasm32-unknown-unknown` target, `wasm-bindgen-cli` 0.2.130, and the Node version in [package.json](../cloudflare/package.json).

```sh
rustup target add wasm32-unknown-unknown
cargo install --locked wasm-bindgen-cli --version 0.2.130
sh cloudflare/build-core.sh
cd cloudflare
npm ci
npm run build
```

For a new deployment, set the Worker and bucket names in [cloudflare.config.ts](../cloudflare/cloudflare.config.ts). Set `APPEND_BEARER_TOKEN` to a random secret of at least 32 characters in a private `.env.deploy` file. Authenticate the CLI, create the named private bucket, and deploy.

```sh
npx cf auth login
npx cf r2 buckets create --name s3-append-proxy-r2-experiment --location-hint wnam
npm run deploy -- --secrets-file .env.deploy
```

For local development, set the local bearer secret in `cloudflare/.dev.vars` and start the emulator with `npm run dev` from `cloudflare/`. The live experiment uses WNAM R2 storage and a WNAM placement hint for newly created Durable Objects. It has a public health check and requires the bearer secret for writes, reads, and benchmark routes.

Run the benchmark from the repository root with the same token in the client environment.

```sh
node cloudflare/benchmark.mjs \
  --url https://s3-append-proxy-r2-experiment.dchalloner.workers.dev \
  --rounds 3 --writes 16 --streams 8 --output r2-benchmark.json
```

Add `--smoke-only` to verify replay, concurrent offset conflicts, blind append ordering, ranges, and archived bytes without the load run.

## Measurement method

The harness compares the paths through the same Worker endpoint and R2 bucket. Each trial warms one write per stream and then times 16 writes per stream. Eight streams use eight independent keys with one writer each. Trials rotate the order of the paths. The client reuses connections and measures each response through body consumption. Any successful retry is included in latency. Readback and archive polling occur outside timed writes.

| Path | Work per timed write | Acknowledgment point |
| --- | --- | --- |
| Append | Send the new record with its expected offset | Durable Object SQLite commit |
| One-shot PUT | Write the same-sized record to a fresh R2 key | R2 PUT confirmation |
| Rewrite PUT | Send the full growing object to the same R2 key | R2 PUT confirmation |

Rewrite uses the entire prefix already available to the client, which gives it the append-equivalent final bytes with one producer per key. Each stage verifies the finished object byte for byte. For one-shot PUTs the first and last measured writes per stream are checked independently.

## Live results

On November 26, 2026 the client reached Cloudflare through DFW. The bucket was in Western North America. Three trials per workload recorded 2,592 timed writes overall. The table shows p50 and p95 client latency in milliseconds, including requests that stalled for multiple seconds.

| Record | Streams | Append p50 / p95 | One-shot PUT p50 / p95 | Rewrite PUT p50 / p95 |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 61 / 69 | 296 / 400 | 325 / 457 |
| 4 KiB | 8 | 77 / 124 | 325 / 3,902 | 327 / 437 |
| 64 KiB | 1 | 69 / 3,824 | 331 / 424 | 478 / 721 |
| 64 KiB | 8 | 87 / 135 | 362 / 4,250 | 458 / 638 |

| Record | Streams | Append ops/s | One-shot PUT ops/s | Rewrite PUT ops/s |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 15.95 | 3.20 | 2.94 |
| 4 KiB | 8 | 26.93 | 5.09 | 18.43 |
| 64 KiB | 1 | 0.81 | 2.11 | 2.01 |
| 64 KiB | 8 | 14.62 | 5.25 | 14.65 |

Median append acknowledgment was 4.2–4.8 times faster than a one-shot PUT. The two 64 KiB configurations illustrate why throughput needs its own measurement. One slow serial append trial dominated aggregate throughput, and at eight streams append and full rewrite achieved nearly the same aggregate rate. No measured writes required a retry.

All 918 appends including warmups drained into 142 packed R2 objects, averaging 6.5 records per PUT. Across cases, the client first observed complete archival 0.46–4.35 seconds after the last acknowledged write. That observation includes polling and request latency. At 16 timed records per stream, full rewrites uploaded 9.5 times the append payload bytes.

A separate serial PUT check used Cloudflare's direct R2 REST API with a different client path. The fresh-key p50 / p95 for 16 timed writes each were 545 / 839 ms at 4 KiB and 511 / 858 ms at 64 KiB. Both sizes passed byte-for-byte readback. The same-ingress comparison used the Workers R2 binding. [R2 REST upload API](https://developers.cloudflare.com/api/resources/r2/subresources/buckets/subresources/objects/methods/upload/)

A follow-up instrumented the time between the Worker invoking the storage binding and getting the result. With one stream and 12 timed writes per path, median Durable Object RPC time was 46 ms at 4 KiB and 105 ms at 64 KiB. Median one-shot R2 PUT time was 278 ms and 274 ms respectively. These timers start after the request body is received. The follow-up did not reproduce the multi-second stalls.

The main matrix ran on Worker version `25da0e49-6d42-4012-b477-2bb151e184f4`. The instrumented version `595cef8c-a92d-4ca6-bca9-01600a268bf1` is live. The [raw samples](../verification/evidence/cloudflare-r2/2026-11-26.json.gz) include both runs, the direct REST check, and the recovery results.

### Durability checks

The live smoke checks observed bytes staged after acknowledgment, then confirmed that the alarm archived them and that the resulting object and ranges were byte exact. Exact retries returned the first receipt, conflicting intents returned 409, and concurrent writes at the same expected offset produced one winner. A fresh Worker deployment preserved the earlier receipts and archived bytes.

In the local Workers runtime, an acknowledged record was still pending when the process was killed. After restart the same request returned its original receipt, and the recovered record reached the local R2 backend with its bytes intact.

The original Rust workspace tests and Clippy checks passed. Its deterministic S3 service campaign completed and replayed 64 clean schedules across 10,656 actions. The seeded missing-CAS defect still produced an exact replay of the expected violation.
