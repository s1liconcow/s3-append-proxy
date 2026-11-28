# Native S3 object gateway on Cloudflare

The Cloudflare Worker serves an authenticated, path-style S3 object API for one R2 bucket. It supports header-based SigV4, ordinary PUT, GET, HEAD, DELETE, single ranges, ListBuckets, and ListObjectsV2. The Rust service provides the generic S3 passthrough and SSD writeback mode. Provider-specific operations, multipart uploads, and presigned requests use that service. [Native Rust gateway](s3-api.md)

The Worker routes the bucket to a SQLite-backed Durable Object. It caches bounded GET and HEAD responses and checks pending writes before looking in the cache. A signed, length-known PUT of up to 1 MiB with a SHA-256 digest can return `200 OK` with `X-Append-Writeback: pending` after the Durable Object commits the journal and its alarm. Plain GETs and HEADs can read the newest staged object. The alarm drains to R2 in journal order and retires each record after R2 acknowledges it. The queue uses at-least-once delivery. The gateway returns retryable `503 SlowDown` for dependent operations while pending records would make an upstream answer stale.

Use signed `X-Append-Writeback: through` to wait for R2 confirmation on an individual PUT. Larger supported PUTs stream directly to R2. `Cache-Control: no-cache` forces an R2 read when the operation is eligible to reach R2. Cached replies carry `X-Append-Cache: HIT`.

## Build and deployment

The append Worker remains the default Cloudflare configuration. Use the native profile to build the object gateway.

```sh
cd cloudflare
npm ci
npm run test:native
npm run build:native
npm run deploy:native -- --secrets-file .env.native-deploy
```

Create the private `s3-append-proxy-native` R2 bucket in WNAM before deployment. The worker and bucket names and gateway access key ID are set in [the native configuration](../cloudflare/native/config.ts). Place `S3_SECRET_ACCESS_KEY` in an ignored secrets file. The public `/healthz` route reports the service name. Object and listing requests require a valid signature.

## Time to first byte

The benchmark alternates cache hits with cache-bypassed reads and alternates write-through with writeback to fresh keys. Both write paths use the same gateway and R2 bucket. It verifies complete GET bytes, a range, HEAD length, list membership, acknowledgment mode, and the bytes of every object after R2 confirms it. Digest work for signing and archive checks runs outside the timed requests.

The header metric runs from request dispatch until the response headers arrive. GETs and listings also record time until the first nonempty body chunk. PUTs and HEADs use the header metric because their responses have no body. The per-size groups use nearest-rank percentiles.

### Live Cloudflare results

On November 28, 2026, a one-off Cloudflare Queue event exercised Worker version `2a522263-5ee3-4446-aab4-68cf824f6379` against the WNAM R2 bucket. There were 12 timed samples in each path and fixture-size group, for 192 samples total. The clock starts at dispatch inside Cloudflare and includes the gateway, Durable Object, and R2 work. Warmups happen before timing. Any cache miss during hot sampling is recorded separately. The final run recorded zero such misses. [Deployed Worker](https://s3-append-proxy-native.dchalloner.workers.dev/healthz) · [Raw samples](../verification/evidence/cloudflare-r2/2026-11-28-native-ttfb.json.gz)

| Native operation | 4 KiB fixture p50 / p95 (ms) | 64 KiB fixture p50 / p95 (ms) |
| --- | ---: | ---: |
| GET from R2 | 97 / 167 | 90 / 180 |
| GET cache hit | 35 / 52 | 43 / 45 |
| HEAD from R2 | 94 / 104 | 90 / 121 |
| HEAD cache hit | 35 / 42 | 35 / 56 |
| ListObjectsV2 from R2 | 94 / 120 | 87 / 106 |
| ListObjectsV2 cache hit | 36 / 50 | 36 / 60 |
| PUT write-through | 261 / 397 | 268 / 315 |
| PUT writeback | 113 / 131 | 117 / 127 |

GET and list rows use the first body chunk. HEAD and PUT rows use response headers. The first R2-confirmed read after a writeback acknowledgment arrived at a median of 610 ms for 4 KiB and 608 ms for 64 KiB, including polling. All uploaded test objects passed byte-for-byte verification.

### Public HTTPS reproduction

The public HTTPS harness uses the same workload. Export the gateway secret from a private file before running it.

```sh
node --env-file=cloudflare/.env.native-deploy cloudflare/benchmarks/native-ttfb.mjs \
  https://s3-append-proxy-native.dchalloner.workers.dev > s3-ttfb.json
```
