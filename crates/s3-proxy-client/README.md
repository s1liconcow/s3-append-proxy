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

## Shared B+ tree and SQL

Point `AppendClient` at the append service's origin. This endpoint serves `/v1/objects/` and uses a bearer token where configured. The append client also exposes `append`, `length`, and `read_range` directly.

Open a named B+ tree with `AppendClient::btree` in the default build. Its leaves hold byte keys and values. Branches route point lookups and ordered scans, and each transaction uses a stable snapshot.

```rust
let mut tree = client.btree("catalog")?;
let mut tx = tree.begin().await?;
tx.insert(b"A-100", b"Travel mug");
tx.commit().await?;
```

Enable the `database` feature to use SQLite with the same named store. SQL reads the B+ tree through the read-only `shared_btree` virtual table, which uses the tree for key lookups and range predicates. Edit the tree with `tx.btree()` and use SQL to read or write relational tables.

```bash
cargo add --git https://github.com/s1liconcow/s3-append-proxy.git s3-proxy-client --features database
```

```rust
use s3_proxy_client::{append::AppendClient, database::params};

async fn update_catalog() -> Result<(), Box<dyn std::error::Error>> {
    let client = AppendClient::builder("https://append.example.com".parse()?)
        .bearer_token(std::env::var("APPEND_BEARER_TOKEN")?)
        .build()?;
    let mut catalog = client.database("catalog")?;
    let tx = catalog.begin().await?;
    tx.execute(
        "CREATE TABLE IF NOT EXISTS products (sku BLOB PRIMARY KEY, price_cents INTEGER)",
        [],
    )?;
    tx.execute(
        "INSERT INTO products VALUES (?1, ?2) ON CONFLICT(sku) DO UPDATE SET price_cents = excluded.price_cents",
        params![b"A-100".as_slice(), 1299],
    )?;
    tx.btree().insert(b"A-100", b"Travel mug")?;
    tx.commit().await?;

    let mut reader = client.database("catalog")?;
    let tx = reader.begin().await?;
    let entries = tx.btree().scan(Some(b"A"), Some(b"B"), 10)?;
    let prices = tx.query(
        "SELECT b.key, b.value, p.price_cents FROM shared_btree b JOIN products p ON p.sku = b.key",
        [],
    )?;
    println!("{entries:?} {prices:?}");
    Ok(())
}
```

Handles at the same origin with the same name see committed changes on the next `begin`. Tree scans use byte order, an inclusive start, and an exclusive end. SQL reads byte keys and values as SQLite BLOBs and accepts one parameterized statement per call. Dropping a transaction discards its local writes.

A successful write appends one record containing the transaction's key edits and any changed SQLite pages. If another writer commits first, `commit` returns `Error::Conflict`. Start a fresh transaction and reapply the operation. If a commit times out, loses its reply, or is cancelled, keep the handle and call `retry_commit` to resolve the original idempotency key, offset, and bytes.

Each commit can encode up to 1 MiB, and the in-memory SQLite image can hold up to 64 MiB. New handles replay the object's history. Open handles fetch only the appended suffix. The `database` feature also reads earlier SQLite-only logs to recover their original keys. The append service's payload and record limits apply to both APIs. Reserve the `s3-proxy-client/db/v1/` object prefix for their records. [Append service semantics](../../docs/s3-semantics.md)
