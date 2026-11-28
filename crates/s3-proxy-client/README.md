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

## Python

Install the bindings from the repository root with `python -m pip install './crates/s3-proxy-python[orm]'`. The `orm` extra installs SQLAlchemy. Use `AppendClient(endpoint, bearer_token=...)` to connect to the append listener. Pass `allow_http=True` for a local HTTP endpoint.

```python
from s3_append_proxy import AppendClient, BTree
from sqlalchemy import create_engine

client = AppendClient("http://127.0.0.1:8787", allow_http=True)
tree = BTree(client, "catalog")
with tree.transaction() as entries:
    entries.update({b"A-100": b"Travel mug"})

engine = create_engine("sqlite+append://", connect_args={"client": client, "name": "catalog"})
with engine.connect() as conn:
    labels = conn.exec_driver_sql("SELECT key, value FROM shared_btree").all()
```

The tree mapping accepts byte keys and values. It commits on normal context exit and rolls back on an exception. Use SQLAlchemy's `Session` for ORM queries and transactions. The example dialect supports ordinary SQLite queries and mapped tables with positional parameters. The Rust client's restrictions on PRAGMAs, savepoints, and attached databases also apply to the dialect. [SQLAlchemy ORM example](../../scripts/client-demo.py)

On `ConflictError`, start a fresh transaction and reapply the changes. On `CommitUnknownError`, keep the same `BTree` or DB-API connection and call `retry_commit()` to resolve the original append. SQLAlchemy exposes the driver connection through `connection.connection.driver_connection` and wraps driver errors with the original error in `.orig`.

## Multi-client verification

The verify-local campaign opens two standalone B+ tree clients and two SQL clients on one named log. Each starts from the same 64-key snapshot, removes a key, overwrites a shared key, and inserts a unique key. Each SQL writer also increments a relational counter. Independent readers compare point lookups, ordered scans, and the SQL join between that counter and the shared key against a reference map and an integer accumulator. The verifier checks the append manifest generation after every outcome to detect duplicate or missing commits.

The scheduler controls commit order, dropped transactions, failures before publication, lost replies after publication, and retries after another client has committed. Each full schedule also holds one HTTP POST while a competing POST completes, then checks the final state with newly opened handles. The campaign uses the production clients and HTTP router over loopback with in-memory object storage.

Run from the repository root. Each campaign requires a fresh output directory.

```bash
python3 scripts/install-verifier.py
cargo build --release --locked -p append-proxy --example verify-clients
mkdir -p .verify
out=$(mktemp -d .verify/clients-XXXXXX)
.tools/bin/verify-local run verify.clients.json --out "$out/baseline" --runs 96 --steps 32 --seconds 180 --seed 1
```

To check that the campaign catches stale writes, the fault-injection manifest strips the expected-offset header before forwarding a POST. Seed zero isolates two overlapping requests. The first command returns `FOUND` (exit 1). The second runs the same schedule against the ordinary client and router.

```bash
.tools/bin/verify-local run verify.clients-mutant.json --out "$out/fault" --runs 1 --steps 32 --seconds 30 --seed 0
.tools/bin/verify-local regression verify.clients.json "$out/fault/failure-0001.json" --out "$out/regression.json"
```

The retained campaign completed 96 schedules and replayed all 1,546 actions exactly. Across the campaign, all 13 properties passed and all 16 required scenarios occurred. Removing the offset header let a stale B+ tree writer publish after a SQL writer in a two-action schedule. The separate overlapping-POST regression reproduced the injected failure and passed with the offset check active. [Recorded evidence](../../verification/evidence/clients/)
