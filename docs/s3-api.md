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

Use `--memory` for local RAM or `--ssd-dir PATH` for temporary files under that directory. The S3 API's spool and cache share the `--local-state-bytes` budget, which defaults to 64 MiB. Eligible uploads stage locally and drain to S3 during the request. A standard S3 write returns success only after the upstream accepts it. This preserves upstream errors, permissions, conditional writes, and version IDs. Use the append API for pre-S3 acknowledgment backed by its local or replicated state machine.

Ordinary object downloads fill the local cache while streaming. A staged plain PUT may also warm the cache after S3 accepts it. A cache hit still obtains the current upstream authorization, status, metadata and object validators. The gateway can then serve the bytes, including a validated byte range, from local storage without waiting for the upstream body. Requests that exceed available staging space and requests for operations outside the cache path stream through. The gateway can add an `X-Append-Cache` header to indicate a hit or fill.

Native S3 mode uses upstream consistency and supports multiple gateway instances with independent caches behind a load balancer. The cache uses temporary storage and starts empty after a restart. An upstream outage prevents fresh S3 acknowledgments and cache revalidation.
