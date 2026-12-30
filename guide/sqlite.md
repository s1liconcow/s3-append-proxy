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

Any number of programs can read while others write.

## Many programs writing at once

Many programs can change one database at the same moment. A coordinator collects their changes and saves them together. There are three ways to run it, and you can switch at any time:

- **`in-process`** is on already, and the right choice for most. One of your programs coordinates. If it closes, another takes over.
- **`standalone`** is for hundreds of programs on several computers. You start a separate coordinator.
- **`none`** is for programs that rarely write at the same time. Each one saves its own changes.

Saved data is equally safe in all three. A coordinator makes it faster.

Choose the mode for a whole program:

```sh
export S3_APPEND_SQLITE_COORDINATION=standalone
```

Or for one database, when you open it:

```python
name = "file:app.db?vfs=s3append&coordination=none"
db = sqlite3.connect(name, uri=True)
```

### Programs on one computer

There is nothing to set up. They find each other.

### Programs on several computers

Tell each computer its own address, and use a private network:

```sh
export S3_APPEND_SQLITE_HOST=10.0.0.5
export APPEND_ALLOW_HTTP=1
```

### A separate coordinator

Start it on a computer that all the others can reach. Create the database first:

```sh
export APPEND_ENDPOINT=https://ADDRESS
export APPEND_BEARER_TOKEN=TOKEN
target/release/append-sqlite serve app.db \
  --listen 0.0.0.0:8790 --url http://10.0.0.5:8790
```

`--url` is the address where the others reach it. To look after several databases, put their names one after the other. Set `APPEND_ALLOW_HTTP=1` on them and use a private network, or put the coordinator behind HTTPS and give its `https://` address.

Your programs find it by themselves. In our test with 64 writers, it saved over 100 times as many changes per second as before. If it stops, everyone carries on without it after a few seconds, and nothing that was saved is lost.

## Write changes that always go through

Two programs that change different parts of the database do not disturb each other. If they change the same part, the first one wins. The other gets a "database is locked" error with nothing saved, and runs its change again.

This does it for you. Start with `BEGIN IMMEDIATE`, and try again when the database is locked:

```python
def change(db, work):
    while True:
        try:
            db.execute("BEGIN IMMEDIATE")
            result = work(db)
            db.execute("COMMIT")
            return result
        except sqlite3.OperationalError as error:
            if db.in_transaction:
                db.execute("ROLLBACK")
            if "locked" not in str(error):
                raise

def add_note(db):
    db.execute("INSERT INTO notes VALUES ('one of many')")

name = "file:app.db?vfs=s3append"
db = sqlite3.connect(name, uri=True, timeout=10, isolation_level=None)
change(db, add_note)
```

For the most speed, put several changes into one `change`, and keep unrelated data in separate databases.

## Read faster

Each read asks for the latest data. If a moment old is fine, such as for a dashboard, let your program answer from memory:

```sh
export S3_APPEND_SQLITE_STALENESS=500ms
```

A program always sees its own changes. To make sure that another program sees a change you just saved, pass it the change's timestamp:

```sql
-- After you save. Gives a number:
PRAGMA s3append_hlc;
-- In the other program, before it reads:
PRAGMA s3append_after = 117870357428109312;
```

## How fast it is on Cloudflare R2

We measured an 8 MB database with an R2 bucket and one computer in the cloud:

| What | Time or speed |
| --- | --- |
| Open it and read the first row | 0.6 seconds |
| Read all of it | 1.7 seconds |
| Read one random row | 0.13 seconds |
| Save changes from 16 writers at once, in 4 programs | 20 per second |

A coordinator was on. [All results](../crates/append-sqlite/README.md#on-cloudflare-r2-december-29-2026)

## Keep it tidy

Long-running programs clean up old data by themselves. If yours start, write and stop, run this once a day:

```sh
target/release/append-sqlite maintain app.db --keep 24h
```

To see the size of a database and when it last changed:

```sh
target/release/append-sqlite info app.db
```

## Update from an older version

If you used this before December 29, 2026, update every program that opens the database at the same time. Older versions cannot open a database once a new one has written to it.

## Settings

| Setting | What it does |
| --- | --- |
| `S3_APPEND_SQLITE_COORDINATION` | `in-process`, `standalone` or `none`. See [Many programs writing at once](#many-programs-writing-at-once) |
| `S3_APPEND_SQLITE_HOST` | The address of this computer, so that others can team up with it |
| `APPEND_ALLOW_HTTP` | `1` allows connections without encryption, for private networks |
| `S3_APPEND_SQLITE_KEEP` | How far you can go back, such as `24h` or `7d` |
| `S3_APPEND_SQLITE_CACHE` | Memory for recently read data of each database, in MB. The normal size is 64 |
| `S3_APPEND_SQLITE_STALENESS` | Read faster by allowing data that is a little old, such as `500ms` |

Engineers find every detail in the [technical reference](../crates/append-sqlite/README.md).
