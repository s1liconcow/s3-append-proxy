# S3 proxy client

An async Tokio client for the native S3 gateway. A cloned `Client` shares its HTTP connection pool. The client uses HTTP/1.1 or HTTP/2 over TLS and returns response bodies as streams. Use `execute` for operations such as listing, versioning, tagging, and multipart upload.

```bash
cargo add --git https://github.com/s1liconcow/s3-append-proxy.git s3-proxy-client
cargo add bytes http http-body-util
```

Use your gateway's frontend SigV4 credentials and the region used to sign for it. In signature-preserving mode, the upstream must accept the endpoint's signed authority.

```rust
use http::{HeaderMap, Method};
use http_body_util::{BodyExt, Empty};
use s3_proxy_client::{Client, Credentials};

# #[allow(dead_code)]
async fn list() -> Result<(), Box<dyn std::error::Error>> {
    let credentials = Credentials::new(
        std::env::var("APPEND_S3_API_ACCESS_KEY_ID")?,
        std::env::var("APPEND_S3_API_SECRET_ACCESS_KEY")?,
    );
    let client = Client::builder("https://s3-gateway.example.com".parse()?, "us-west-2", credentials)
        .build()?;

    let reply = client.execute(
        Method::GET,
        "/my-bucket?list-type=2&prefix=logs%2F".parse()?,
        HeaderMap::new(),
        Empty::new(),
    ).await?;
    let status = reply.status();
    let xml = reply.into_body().collect().await?.to_bytes();
    if !status.is_success() {
        return Err(format!("S3 returned {status}: {}", String::from_utf8_lossy(&xml)).into());
    }
    println!("{}", String::from_utf8_lossy(&xml));
    Ok(())
}
```

`get`, `head`, `get_range`, and `put_bytes` build path-style object requests. `put_bytes` signs a SHA-256 digest and sends the supplied shared buffer. For large bodies, pass an HTTP body to `execute` and consume successful downloads as frames. The raw API signs the encoded target and supplied operation headers. It uses `UNSIGNED-PAYLOAD` for streaming uploads without a supplied hash. The caller handles S3 response codes, XML, retries, and response body deadlines. Plain HTTP requires explicit `.allow_http(true)`.

When [gateway writeback](../../docs/s3-api.md#durable-writeback) is enabled, a successful PUT with `X-Append-Writeback: pending` is durable on the gateway SSD. The upload is still queued for S3. GET and HEAD can return that pending object with its local ETag until the upload completes.
