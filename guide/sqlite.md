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
target/release/append-proxy --memory --allow-retire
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

Everyone sees each saved change right away. Programs that change different parts of the database at the same moment do not disturb each other. If they change the same part, the first one wins and the other can get a "database is locked" error with nothing saved. Run that change again and it goes through.

## Many programs at once

Programs on one computer team up by themselves. When several of them write, one saves the changes of all in one go. If it closes, another takes over.

Your computers can do the same with each other. Tell each one its own address, and use a private network:

```sh
export S3_APPEND_SQLITE_HOST=10.0.0.5
export APPEND_ALLOW_HTTP=1
```

For hundreds of programs, start a separate coordinator next to the append service:

```sh
target/release/append-sqlite serve app.db --listen 0.0.0.0:8790 --url http://ADDRESS:8790
```

It needs `APPEND_ENDPOINT` and `APPEND_BEARER_TOKEN` too. `ADDRESS` is where your other computers reach this one. They send the token there without encryption, so use a private network and set `APPEND_ALLOW_HTTP=1` on them, or put it behind HTTPS.

Your programs find the coordinator by themselves. It made 64 writers over 100 times faster in our test. If it stops, everyone carries on without it after a few seconds, and nothing that was saved is lost.

## Settings

| Setting | What it does |
| --- | --- |
| `S3_APPEND_SQLITE_COORDINATION` | Who saves the changes of many programs together. `in-process` picks one of your programs and is the normal choice, `standalone` leaves it to the separate coordinator, and `none` lets every program save its own |
| `S3_APPEND_SQLITE_HOST` | The address of this computer, so that others can team up with it |
| `S3_APPEND_SQLITE_KEEP` | How far you can go back, such as `24h` or `7d` |
| `S3_APPEND_SQLITE_CACHE` | Memory for recently read data of each database, in MB. The normal size is 64 |
| `S3_APPEND_SQLITE_STALENESS` | Read faster by allowing data that is a little old, such as `500ms` |

Engineers find every detail in the [technical reference](../crates/append-sqlite/README.md).
