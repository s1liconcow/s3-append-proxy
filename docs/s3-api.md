# Native S3 API

Select the native S3 listener with `--s3-api-upstream ORIGIN`. The gateway forwards the S3 REST method, raw object path, query parameters, headers, and request and response bodies to the configured upstream. It has no list of operations to enable. The upstream supplies bucket and object behavior, including listing, multipart uploads, versioning, conditional requests, tags, ACLs and provider extensions. Use a separate listener process for the append API when both interfaces are needed.

## Using an AWS CLI or SDK endpoint URL

Set `APPEND_S3_API_ACCESS_KEY_ID` and `APPEND_S3_API_SECRET_ACCESS_KEY` to the credentials clients will use to sign requests to the gateway. Use separate credentials for the gateway's connection to S3. The gateway uses the append proxy's existing AWS credential provider for that connection. Configure AWS credential environment variables, web identity, or the container or instance role as appropriate. Upstream permissions come from that principal, so give the gateway only the bucket and operation access its clients should have.

```bash
target/release/append-proxy \
  --s3-api-upstream https://s3.us-west-2.amazonaws.com --region us-west-2 \
  --ssd-dir .local/s3-gateway --listen 127.0.0.1:8787
```

Use the gateway credentials in the client and configure path-style addressing for the endpoint URL. For example, the following uses a shell with the gateway's client credentials already exported. Use a path-style S3 profile for a DNS-based gateway endpoint.

```bash
env -u AWS_SESSION_TOKEN \
  AWS_ACCESS_KEY_ID="$APPEND_S3_API_ACCESS_KEY_ID" \
  AWS_SECRET_ACCESS_KEY="$APPEND_S3_API_SECRET_ACCESS_KEY" \
  aws --region us-west-2 --endpoint-url http://127.0.0.1:8787 s3api list-buckets
```

This mode validates header and presigned-query SigV4 authentication for the gateway and signs a new request for the upstream authority. It passes signed payload hashes and unsigned checksum trailers through for upstream validation. Use signature-preserving mode for SigV4a, signed AWS streaming chunks, browser form-policy uploads, and provider-specific authorization or virtual-host signing. Terminate client TLS at the ingress for network deployments. The upstream origin must use HTTPS unless `--allow-http` is selected for a local S3 emulator.

## Preserving upstream signatures

Omit both gateway credentials to forward upstream credentials, signed Host, request target and streaming data as received. Send requests using a signing authority the upstream accepts. A compatible path-style S3 server can accept signatures for the gateway host. For an upstream that requires its own Host, route the signed URL to the gateway while preserving the signed authority. The gateway connects only to its configured upstream origin. The upstream handles authorization, region redirects, virtual-host rules and the API operations it offers.

## Local storage and acknowledgment

Use `--memory` for RAM or `--ssd-dir PATH` for temporary files under that directory. In-flight spool payloads and cached bytes share the `--local-state-bytes` budget, which defaults to 64 MiB. The cache holds at most 1,024 entries and evicts least-recently-used entries under pressure. A response that exceeds capacity, or can't be captured completely, streams through normally. The cache is per-process and starts empty after restart.

The gateway streams every write to S3 over pooled connections. It can capture a length-known plain object PUT alongside the upload and warm the object cache after a successful upstream response. Upstream acknowledgments, errors, conditional results, version IDs, and multipart result bodies pass through. The append API provides its own local or replicated acknowledgment protocol for append records.

### Live validation

With a local storage tier, ordinary and version-specific object GETs can capture bytes while streaming. For each request the gateway obtains current upstream authorization, status, headers, and validators. A matching strong ETag and representation let the gateway serve the full payload or a validated byte range locally. Every live validation makes an upstream request. Signature-preserving mode always uses live validation.

### Authenticated response reuse

Add `--s3-cache-ttl-ms 1000` (or set `APPEND_S3_CACHE_TTL_MS=1000`) to opt in. A positive TTL requires a local storage tier and gateway SigV4 credentials. The gateway verifies each caller's signature and partitions responses by the active upstream credentials, method, raw path, query, and request headers that affect the result. SDK invocation IDs and the signing envelope can vary between requests.

Eligible GET, HEAD, and OPTIONS operations can return status, headers, and body entirely from the gateway. This includes ListObjectsV2 pages, bucket and object metadata, tags, ACL reads, version-specific responses, and exact range and conditional requests. Successful 200, 206, and 204 responses and 304 responses can be reused. Errors, redirects, customer-provided encryption keys, streaming trailers, and responses marked private or uncacheable go to S3. Use `Cache-Control: no-cache` on a request to force a live upstream check.

Any forwarded PUT, POST, DELETE, or other potentially mutating method invalidates reusable responses across the gateway. Reuse and new response fills are fenced while the mutation is in flight, including its response body. Reads that began before the mutation cannot repopulate the response cache when they finish. This also covers copy, multipart completion, and multi-object deletion, which can report their result in the response body.

The TTL starts when the gateway starts processing the eligible read and is capped by upstream freshness directives. Direct S3 edits, credential policy changes, side effects of an ambiguous write, and writes through other gateway instances may take up to the configured TTL to become visible. An upstream failure cannot extend a stored response's lifetime. Set the TTL to zero for live authorization and consistency on every call.

`X-Append-Cache: MISS` indicates a response the gateway attempted to capture. `X-Append-Cache: HIT` indicates either a live validated payload hit or full response reuse. Full response reuse also sets `Age`. The [interactive simulator](https://s1liconcow.github.io/s3-append-proxy/) shows how the two paths handle repeats, concurrent writes, TTL expiry, and capacity limits.

## Rust client

The [`s3-proxy-client` crate](../crates/s3-proxy-client/) provides pooled, asynchronous SigV4 transport with HTTP/1.1 and HTTP/2 over TLS, byte and streaming bodies, and a raw request API for the full REST surface. Keep using your AWS SDK when you want typed operation models or provider-specific signing.
