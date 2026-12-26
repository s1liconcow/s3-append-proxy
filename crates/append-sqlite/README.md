# SQLite on S3 append

Open a SQLite database that lives in the append service, from any program that can load a SQLite extension. Only the pages that a query needs are read. Every commit is one conditional append, so it is stored completely or not at all, and is as durable as the append service makes it. A database can be opened on many hosts at once, branched without copying it, and restored to an earlier time.

## Use it

Build the extension and start an append service that is allowed to remove old data.

```sh
cargo build --release --locked -p append-proxy -p append-sqlite
target/release/append-proxy --allow-retire --bucket "$BUCKET" \
  --ssd-dir .local/ssd --local-state-bytes 536870912
```

In the `sqlite3` shell, load the extension and open a name with `vfs=s3append`. A name that does not exist yet becomes a new database.

```sh
sqlite3 :memory: '.load target/release/libappend_sqlite' '.open file:app.db?vfs=s3append' \
  'CREATE TABLE IF NOT EXISTS notes(body)' "INSERT INTO notes VALUES ('hello')" 'SELECT * FROM notes'
```

In Python, load it once per process through any connection.

```python
import sqlite3

loader = sqlite3.connect(":memory:")
loader.enable_load_extension(True)
loader.load_extension("target/release/libappend_sqlite")

db = sqlite3.connect("file:app.db?vfs=s3append", uri=True)
with db:
    db.execute("INSERT INTO notes VALUES ('from Python')")
```

Some builds of SQLite cannot load extensions, including the one that comes with macOS. Use Homebrew's `sqlite` or `python` there.

In Rust, register the VFS with the SQLite in your program instead.

```rust,no_run
use append_sqlite::{register, AppendClient, Options};
use rusqlite::{Connection, OpenFlags};

fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Runtime::new()?;
    let client = AppendClient::builder("https://append.example.com".parse()?).build()?;
    register(c"s3append", runtime.handle().clone(), client, Options::default())?;
    let db = Connection::open_with_flags_and_vfs("app.db", OpenFlags::default(), "s3append")?;
    db.execute("INSERT INTO notes VALUES ('from Rust')", [])?;
    Ok(())
}
```

A name has 1 to 128 ASCII letters, digits, dots, underscores and hyphens. These variables configure the extension:

| Variable | Meaning | Default |
| --- | --- | --- |
| `APPEND_ENDPOINT` | Origin of the append service | `http://127.0.0.1:8787` |
| `APPEND_BEARER_TOKEN` | Token for a service that asks for one | |
| `APPEND_ALLOW_HTTP` | `1` permits unencrypted requests to another host | |
| `S3_APPEND_SQLITE_CACHE` | MiB of memory for each connection, besides SQLite's own cache | `16` |
| `S3_APPEND_SQLITE_KEEP` | How long replaced data stays, such as `90s`, `24h` or `7d`, or `forever` | `24h` |

## Branch and restore

```sh
target/release/append-sqlite branch app.db experiment            # The present contents
target/release/append-sqlite branch app.db before-that --ago 10m # Those of ten minutes ago
target/release/append-sqlite info app.db                         # Position, size and stored bytes
target/release/append-sqlite delete experiment
```

A branch is a database of its own. Making one copies only the map of pages, 12 bytes for each 4 KiB page, and no data. Branching does not interrupt writers. To restore a database, branch it from before the mistake and use the branch. `VACUUM INTO 'file:copy.db?vfs=unix'` makes an ordinary SQLite file of it. Deleting a database leaves its branches intact. The name of a deleted database cannot be used again.

## Transactions

Transactions are serializable, also between hosts. A transaction reads the state that it began with. No locks are taken, so readers and writers never wait for each other. If two transactions overlap and both write, the first commit wins. The other fails with `SQLITE_BUSY_SNAPSHOT` (an extended code of `SQLITE_BUSY`), also when they changed different rows, and has no effect. Run that transaction again from its beginning. SQLite's busy timeout does not do this for you.

If a commit fails with `SQLITE_IOERR`, the append service did not answer for several seconds, and it may or may not have stored the commit. Read the database to find out. A commit whose reply was merely lost is found by its idempotency key and succeeds.

`synchronous=OFF` does not weaken this. The rollback journal and temporary files stay in memory, and so do the changes of a transaction until it commits. `journal_mode=WAL` has no effect. `locking_mode=EXCLUSIVE` and `journal_mode=OFF` are refused.

## Maintenance

After 1,024 commits, or after writing twice the size of the database and at least 64 MiB, a connection does three things in the background:

1. It stores a checkpoint, so that the next one to open the database need not read all commits.
2. It moves pages that lie scattered in many commits together.
3. It removes data that was replaced before `S3_APPEND_SQLITE_KEEP` and that no branch uses.

Programs that end soon after they commit may never get to it. Run it for them from time to time:

```sh
target/release/append-sqlite maintain app.db other.db --keep 24h
```

`--keep` is also the longest that a transaction may stay open while others write. After that, its reads can fail. It relies on the clocks of the hosts to agree. Use `--keep 0s` only while nobody has the database open.

What removal frees depends on the append service:

- Without `--allow-retire`, and with a `--shared-wal`, nothing is removed. The databases work, but they grow with every commit.
- With only a bucket, stop the service from time to time and run the [offline sweep](../../docs/s3-semantics.md#offline-segment-garbage-collection). It frees the space of what was removed.
- With an SSD tier, space on the SSD is freed. A bucket behind it keeps the complete history.

## Limits

- Commits to one database are one after the other. Put independent data into separate databases to write in parallel.
- A transaction that changes attached databases commits to each separately, so a crash or conflict can leave it in only some.
- Each connection keeps the map of all pages in memory, and reads it when it opens the database. For each GiB of data, it reads about 3 MiB.
- Scattered changes of one transaction are limited by the size of their list of pages, which has to fit in 7 MiB. That allows several hundred thousand separate places.
- Do not fork a process after loading the extension. Load it in the child instead.

## Measured on December 25, 2026

One 4-CPU virtual machine ran the benchmark, the append service and RustFS as the bucket. Single short runs with rows of 1 KB, so treat small differences as noise. The last column delays every response of the bucket by 30 ms, as a slow or distant bucket would. No real bucket was measured.

| | SSD tier, 512 MiB | Bucket only, 128 MiB | Bucket with 30 ms delay |
| --- | ---: | ---: | ---: |
| Load | 7.6 s | 1.6 s | |
| Open and read the first row | 28 ms | 26 ms | 4.0 s |
| Random row, mostly not cached (median) | 2.1 ms | 5.5 ms | 162 ms |
| Commits of one row | 292/s | 87/s | 6/s |
| Cached rows in one transaction | 394,000/s | 413,000/s | 299,000/s |
| Branch, open the branch and write to it | 60 ms | 309 ms | 9.1 s |

Every transaction first asks the append service for new commits, so put several statements in one transaction where you can. Use the SSD tier, or its replicated form, for databases that commit often. Repeat this with `cargo run --release -p append-sqlite --example sqlite-bench ENDPOINT NAME MIB`.

## Verification

`cargo test -p append-sqlite` compares random operations with a model, checks serializability with concurrent writers, and runs maintenance, branches and writers against each other. The verify-local campaign drives the release extension from several processes. It fails commits before and after they take effect, kills writers in the middle of a commit, overlaps transactions, and mixes in rollbacks, maintenance and branches:

```sh
python3 scripts/install-verifier.py
.tools/bin/verify-local run verify.sqlite.json --out .verify/sqlite \
  --runs 12 --steps 12 --seconds 150 --timeout 20 --seed 17
```

`verify.sqlite-mutant.json` runs it against a store that ignores append offsets, and must fail.
