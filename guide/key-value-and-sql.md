---
title: Small database
description: Give your Python or Rust program its own database, with no database server.
---
# Small database

Give your program a database without running a database server. The data lives in one file in the append service, and several programs can share it. Use it for product lists, settings, job lists and similar data.

You can store things in two ways and use both together:

- **By name**, like a dictionary: `A-100` is `Travel mug`.
- **In tables**, with SQL, the common language of databases.

Start the append service first, as in [Get started](getting-started.md).

## Python

### Install

You need Python 3.10 or newer. In the `s3-append-proxy` folder:

```sh
python3 -m venv .tools/python
. .tools/python/bin/activate
python -m pip install './crates/s3-proxy-python[orm]'
```

### Store by name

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

`catalog` is the name of your database. Everything in a `with` block is saved together when the block ends. If your program fails inside the block, nothing changes.

### Use SQL

```python
from sqlalchemy import create_engine

engine = create_engine("sqlite+append://", connect_args={"client": client, "name": "catalog"})
with engine.begin() as db:
    db.exec_driver_sql("CREATE TABLE IF NOT EXISTS prices (sku BLOB PRIMARY KEY, cents INTEGER)")
    db.exec_driver_sql("INSERT OR REPLACE INTO prices VALUES (?, ?)", (b"A-100", 1299))
    print(db.exec_driver_sql(
        "SELECT value, cents FROM shared_btree JOIN prices ON sku = key").all())
```

`shared_btree` is what you stored by name, so SQL can combine it with your tables. This prints the travel mug with its price.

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

## When two programs save at once

The first one wins. The other gets an error, and its changes are not saved, so nothing is overwritten.

| Error | What to do |
| --- | --- |
| `ConflictError` | Do the same work again. It starts from the newest data |
| `CommitUnknownError` | The connection dropped. Call `retry_commit()` to find out if it was saved |

## How much fits

One save can hold 1 MB of changes. SQL tables can hold 64 MB in total. A database takes 4,096 saves. Start the append service with `--max-entries 100000` for more.

Engineers find every detail in the [technical reference](../crates/s3-proxy-client/README.md).
