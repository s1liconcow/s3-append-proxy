---
title: Key-value and SQL
description: Use an ordered key-value tree and SQLite on S3 from Rust or Python, without a database server.
---
# Key-value and SQL

The Rust and Python clients keep a small database in one append log. It has an ordered key-value tree and SQLite tables, and both can change in one transaction. The database runs inside your program. There is no server besides the append service.

It suits catalogs, configuration, job state and other data of up to 64 MiB that several programs share.

## Python

You need Python 3.10 or newer and Rust, and an append service on port 8787.

```sh
python3 -m venv .tools/python
. .tools/python/bin/activate
python -m pip install './crates/s3-proxy-python[orm]'
```

Keys and values in the tree are bytes. A transaction commits at the end of the `with` block, and an exception discards it.

```python
from s3_append_proxy import AppendClient, BTree

client = AppendClient("http://127.0.0.1:8787", allow_http=True)
tree = BTree(client, "catalog")

with tree.transaction() as entries:
    entries[b"A-100"] = b"Travel mug"
    entries[b"A-200"] = b"Notebook"

with tree.transaction() as entries:
    print(entries.scan(b"A-100", b"A-300", limit=10))
```

For SQL, use SQLAlchemy. The table `shared_btree` shows the tree to SQL.

```python
from sqlalchemy import create_engine

engine = create_engine("sqlite+append://", connect_args={"client": client, "name": "catalog"})
with engine.begin() as db:
    db.exec_driver_sql("CREATE TABLE IF NOT EXISTS prices (sku BLOB PRIMARY KEY, cents INTEGER)")
    db.exec_driver_sql("INSERT OR REPLACE INTO prices VALUES (?, ?)", (b"A-100", 1299))
    print(db.exec_driver_sql(
        "SELECT value, cents FROM shared_btree JOIN prices ON sku = key").all())
```

[`client-demo.py`](../scripts/client-demo.py) does the same with mapped classes.

## Rust

```sh
cargo add --git https://github.com/s1liconcow/s3-append-proxy.git s3-proxy-client --features database
```

```rust
use s3_proxy_client::{append::AppendClient, database::params};

let client = AppendClient::builder("http://127.0.0.1:8787".parse()?).allow_http(true).build()?;
let mut catalog = client.database("catalog")?;

let tx = catalog.begin().await?;
tx.execute("CREATE TABLE IF NOT EXISTS prices (sku BLOB PRIMARY KEY, cents INTEGER)", [])?;
tx.execute("INSERT OR REPLACE INTO prices VALUES (?1, ?2)", params![b"A-100".as_slice(), 1299])?;
tx.btree().insert(b"A-100", b"Travel mug")?;
tx.commit().await?;
```

Without the `database` feature, `client.btree("catalog")` gives you the tree alone.

## Handle conflicts

A transaction works on a stable snapshot. If someone else commits first, your commit fails and changes nothing. Start again and repeat the work with the new data.

| Error | What happened | What to do |
| --- | --- | --- |
| `ConflictError`, or `Error::Conflict` in Rust | Another writer was first | Run the whole transaction again |
| `CommitUnknownError`, or a commit in Rust that timed out | The reply was lost | Call `retry_commit()` on the same object to learn the outcome |

SQLAlchemy wraps these errors. The original is in `.orig`.

## Limits

- A commit can hold 1 MiB of changes, and the SQL tables 64 MiB.
- Opening a store reads its whole history. After that, only what is new is read.
- Each commit is one append, so the default limit of 4,096 appends for each object applies. Raise it with `--max-entries` on the append service.
- `PRAGMA`, savepoints and attached databases are restricted.

The [client reference](../crates/s3-proxy-client/README.md) also covers the native S3 client.
