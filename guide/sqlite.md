---
title: SQLite
description: Open one SQLite database from many computers, copy it in a moment and go back in time.
---
# SQLite

Keep a SQLite database in the append service. Open it from any computer, with the SQL you already know. There is no database server to run, and only the parts you read are loaded.

## 1. Build it

In the `s3-append-proxy` folder from [Get started](getting-started.md):

```sh
cargo build --release --locked -p append-proxy -p append-sqlite
```

Start the append service. `--allow-retire` lets it clean up data that you have replaced:

```sh
target/release/append-proxy --memory --allow-retire --listen 127.0.0.1:8787
```

This one keeps everything in memory for a first try. To keep your data, [choose where it is saved](storage-modes.md).

## 2. Create a database

With the `sqlite3` program:

```sh
sqlite3 :memory: '.load target/release/libappend_sqlite' \
  '.open file:app.db?vfs=s3append' \
  'CREATE TABLE notes(body)' \
  "INSERT INTO notes VALUES ('hello')" \
  'SELECT * FROM notes'
```

Or from Python, where you load the extension once at the start of your program:

```python
import sqlite3

loader = sqlite3.connect(":memory:")
loader.enable_load_extension(True)
loader.load_extension("target/release/libappend_sqlite")

db = sqlite3.connect("file:app.db?vfs=s3append", uri=True)
with db:
    db.execute("INSERT INTO notes VALUES ('from Python')")
print(db.execute("SELECT * FROM notes").fetchall())
```

On a Mac, use the `sqlite` or `python` from Homebrew.

## 3. Make a copy to experiment on

A copy takes a moment and shares its data with the original. Changes to one never reach the other:

```sh
target/release/append-sqlite branch app.db experiment
```

## Go back in time

Deleted the wrong rows? Make a copy of the database as it was ten minutes ago:

```sh
target/release/append-sqlite branch app.db before-that --ago 10m
```

You can go back one day. Set `S3_APPEND_SQLITE_KEEP=7d` in your programs to go back a week.

## Use it from many computers

Point every computer at the same append service:

```sh
export APPEND_ENDPOINT=https://ADDRESS
export APPEND_BEARER_TOKEN=TOKEN
```

Everyone sees each saved change right away. If two programs change the database at the same moment, the first one wins and the other gets a "database is locked" error with nothing saved. Run that change again and it goes through.

## Settings

| Setting | What it does |
| --- | --- |
| `S3_APPEND_SQLITE_KEEP` | How far you can go back, such as `24h` or `7d` |
| `S3_APPEND_SQLITE_CACHE` | Memory for recently read data, in MB. The normal size is 16 |

Engineers find every detail in the [technical reference](../crates/append-sqlite/README.md).
