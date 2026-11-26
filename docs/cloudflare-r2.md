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

The main matrix ran on Worker version `25da0e49-6d42-4012-b477-2bb151e184f4`. The instrumented version for that follow-up was `595cef8c-a92d-4ca6-bca9-01600a268bf1`. The [raw samples](../verification/evidence/cloudflare-r2/2026-11-26.json.gz) include both runs, the direct REST check, and the recovery results.

### Durability checks

The live smoke checks observed bytes staged after acknowledgment, then confirmed that the alarm archived them and that the resulting object and ranges were byte exact. Exact retries returned the first receipt, conflicting intents returned 409, and concurrent writes at the same expected offset produced one winner. A fresh Worker deployment preserved the earlier receipts and archived bytes.

In the local Workers runtime, an acknowledged record was still pending when the process was killed. After restart the same request returned its original receipt, and the recovered record reached the local R2 backend with its bytes intact.

The original Rust workspace tests and Clippy checks passed. Its deterministic S3 service campaign completed and replayed 64 clean schedules across 10,656 actions. The seeded missing-CAS defect still produced an exact replay of the expected violation.

## Batched append throughput

`POST /v1/batches/{key}` lets a producer submit up to 32 ready records in one request. The body holds their concatenated bytes, up to 1 MiB total. The `Append-Records` header holds a JSON array of IDs, positive byte lengths and optional expected offsets expressed as decimal strings. The header limit is 8,192 characters. The original single-record route, SQLite schema, 750 ms archive window, R2 pack format, checksums and capacity limits apply.

```sh
curl -fsS "$URL/v1/batches/build-log" \
  -H "Authorization: Bearer $APPEND_BEARER_TOKEN" \
  -H 'Append-Records: [{"id":"part-1","length":3,"offset":"0"},{"id":"part-2","length":2,"offset":"3"}]' \
  --data-binary 'abcde'
```

The Worker validates the frame and hashes each record. The Durable Object processes records in their supplied order using the single-record append implementation. A single SQLite transaction commits all accepted records and their receipts. A framing or body-length error rejects the whole request before writing. Once a well-formed frame is processed, HTTP 200 carries an ordered `results` array. Each record has its own `status`. New writes return 201, exact replays return 200, conflicts return 409 and a full staging area returns 507. A conflict leaves subsequent records eligible for their own validation. An unexpected transaction failure rolls back every write in that transaction. After a lost reply the producer can resend the original frame and recover the same receipts for committed records using either API.

The first acknowledgment for a frame arrives when the entire transaction commits. Send records that are already available together. A producer that needs a receipt before it can generate the next record can continue using `POST /v1/objects/{key}`.

### Public HTTPS measurements

Each leg kept up to 32 logical records in flight on one object. The table compares individual requests on the left with groups of 16 on the right. Each group contains records that were ready at the same time. Latency includes the time to receive the complete group reply. R2 PUTs count physical pack write attempts across the paired legs and exclude warmups.

| Workload | Pairs | Acknowledged records/s | Throughput gain | ACK p50 ms | ACK p95 ms | R2 PUTs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB × 384 | 2 | 62.3 → 354.7 | +469.2% | 58.6 → 69.4 | 2,966.2 → 128.3 | 15 → 12 |
| 64 KiB × 384 | 4 | 60.1 → 109.9 | +82.9% | 81.5 → 269.3 | 2,829.6 → 469.5 | 34 → 24 |
| 64 KiB × 1,536 | 2 | 29.0 → 68.3 | +135.2% | 115.4 → 442.2 | 6,555.5 → 895.4 | 99 → 48 |

All four 64 KiB burst pairs exceeded a 30% gain in acknowledged records per second, with individual improvements ranging from 38.8% to 151.6%. For the 96 MiB workload, throughput through the final R2 watermark went from 28.5 to 55.2 archived records/s. The client observed 1,070 HTTP 429 responses with individual writes and 0 with grouped writes. The client made 4,581 individual HTTP write attempts across the two reference legs and 232 HTTP write attempts across the two batched legs. Staging returned 507 for 439 and 640 logical record attempts respectively. All retries are included in the clocks. Every pair checked the complete archived object range byte for byte after timing.

### Smaller batches

The same external client tested groups of two and four at 384 logical writes and concurrency 32. Each setting includes its own individual-request control. The median includes transfer of the full request body and the shared SQLite commit.

| Workload | Pairs | Acknowledged records/s | Throughput gain | ACK p50 ms | ACK p95 ms | R2 PUTs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB, group of 2 | 2 | 57.9 → 90.9 | +56.9% | 101.2 → 101.9 | 3,138.3 → 3,061.6 | 18 → 16 |
| 4 KiB, group of 4 | 2 | 58.0 → 102.1 | +76.1% | 112.6 → 117.7 | 3,108.3 → 3,419.8 | 19 → 13 |
| 64 KiB, group of 2 | 2 | 16.0 → 84.7 | +429.6% | 3,003.7 → 160.7 | 4,199.3 → 3,100.6 | 21 → 16 |
| 64 KiB, group of 4 | 2 | 50.9 → 74.1 | +45.5% | 120.9 → 208.6 | 3,438.5 → 3,294.5 | 19 → 13 |

Pairs were the closest match to individual median latency for 4 KiB records while clearing the throughput target. The 64 KiB group-of-two result includes an unusually slow individual-request leg. Its two baseline runs took 42.1 and 6.0 seconds, while their paired batch runs took 5.1 and 4.9 seconds. The trial-level samples retain this variability.

### Cloudflare-side controls

A DFW Worker ran the ordinary HTTP handler against the live Durable Object and R2 bindings. The burst controls used groups of 16. The serial controls used the single-record route on both versions.

| Workload | Pairs | Acknowledged records/s | Throughput gain | ACK p50 ms | ACK p95 ms | R2 PUTs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB × 384, concurrency 32 | 4 | 605.0 → 620.6 | +2.6% | 40.0 → 45.0 | 125.0 → 101.0 | 24 → 24 |
| 64 KiB × 384, concurrency 32 | 4 | 380.7 → 418.8 | +10.0% | 64.0 → 65.0 | 150.0 → 159.0 | 24 → 24 |
| 4 KiB × 32, serial | 2 | 21.5 → 21.5 | +0.4% | 50.0 → 50.0 | 65.0 → 55.0 | 5 → 4 |
| 64 KiB × 32, serial | 2 | 15.7 → 15.2 | -3.2% | 72.0 → 70.0 | 111.0 → 103.0 | 6 → 6 |

### Direct PUT controls

The external client retested each route with eight timed writes per writer in two rotated trials. The append route acknowledges a durable SQLite commit. The fresh-key and growing-object routes acknowledge R2 PUT completion.

| Record | Independent writers | Append p50 / p95 ms | Fresh-key R2 PUT p50 / p95 ms | Growing-object R2 PUT p50 / p95 ms |
| --- | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 92 / 100 | 294 / 426 | 304 / 431 |
| 4 KiB | 8 | 66 / 122 | 275 / 340 | 296 / 349 |
| 64 KiB | 1 | 77 / 291 | 300 / 374 | 402 / 461 |
| 64 KiB | 8 | 95 / 163 | 289 / 338 | 392 / 550 |

### Archive scheduler experiments

Two server-only variants tested skipping the 750 ms wait between full R2 packs. The first more than doubled sustained acknowledgment throughput in the Cloudflare-side 96 MiB test, using 96 R2 PUTs in both arms. Across two public HTTPS pairs at 64 KiB it reduced throughput by 16.7% and increased R2 PUTs from 108 to 140. The public client encountered HTTP rate limiting. That deployment was rolled back. A second variant retained skipped coalescing windows for partial packs and also missed the public-client guardrails. The shipped batch API uses the original archive scheduler and SQLite schema.

### Reproduce

Build the WebAssembly module as described above. Create a temporary module directory from the repository root.

```sh
pair_dir=$(mktemp -d)
cp cloudflare/{worker,append-log,http,batch}.mjs "$pair_dir/"
cp -R cloudflare/generated "$pair_dir/"
cp cloudflare/benchmarks/{pair-worker,drain}.mjs "$pair_dir/"
git show 23419ad6cb50f840e436e9cbafc4e01b2f26a3c9:cloudflare/append-log.mjs > "$pair_dir/reference-log.mjs"
```

Deploy this directory using `pair-worker.mjs` as the entrypoint, a disposable Worker name and its own SQLite `AppendLog` namespace bound to `LOGS`. Bind a private R2 bucket as `ARCHIVE`, set `ENABLE_BENCHMARKS=true` and configure a private `APPEND_BEARER_TOKEN`. Use compatibility date `2026-11-18`. The benchmark Worker reserves its own object prefix and accepts only benchmark keys. Set `PAIR_URL` and `APPEND_BEARER_TOKEN` for the test deployment.

```sh
node cloudflare/benchmarks/paired.mjs --url "$PAIR_URL" --client \
  --size 65536 --count 384 --concurrency 32 --batch-size 16 --pairs 4
node cloudflare/benchmarks/paired.mjs --url "$PAIR_URL" --client \
  --size 65536 --count 1536 --concurrency 32 --batch-size 16 --pairs 2
npm --prefix cloudflare run test:batch
```

Omit `--client` for the Cloudflare-side driver. Each pair uses the same physical Durable Object and alternates the order across pairs. One warmup record drains before each leg. Timed appends verify receipt uniqueness, lengths and contiguous offsets. The client retries unresolved IDs with the same payload and intent. Throughput divides total logical records by total elapsed time. The archive measurement ends when the client observes the final R2 watermark. Archived readback and validation run outside both clocks.

The fault-injection test forced a SQLite failure on the second record of a frame and verified rollback of the first. A separate local process was killed after acknowledging two pending records. Both original receipts and their exact archived bytes survived restart. Production also replayed a receipt and read an R2 range produced by the previous deployment.

Production Worker version `ad22b1a8-2708-440c-8e7d-f0b5e01856b7` serves the batch API. [Raw samples, fault checks, direct PUT controls and rejected candidates](../verification/evidence/cloudflare-r2/2026-11-26-performance.json.gz).
