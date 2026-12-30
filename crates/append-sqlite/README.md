# SQLite on S3 append

Open a SQLite database that lives in the append service, from any program that can load a SQLite extension. Only the pages that a query needs are read. Every commit is one conditional append, so it is stored completely or not at all, and is as durable as the append service makes it. Many hosts can read and write a database at once. It can be branched without copying it, and restored to an earlier time.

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
| `S3_APPEND_SQLITE_CACHE` | MiB of memory for each database in a process, besides SQLite's own caches | `64` |
| `S3_APPEND_SQLITE_STALENESS` | How old the state may be that a transaction begins with, such as `500ms`. See [Old reads](#old-reads-and-timestamps) | `0s` |
| `S3_APPEND_SQLITE_COORDINATION` | Who puts the transactions of several processes in order: `none`, `in-process` or `standalone`. See [Many readers and writers](#many-readers-and-writers) | `in-process` |
| `S3_APPEND_SQLITE_HOST` | IP address of this host at which other hosts reach it, for `in-process` coordination between hosts | |
| `S3_APPEND_SQLITE_KEEP` | How long replaced data stays, such as `90s`, `24h` or `7d`, or `forever` | `24h` |

## Branch and restore

```sh
target/release/append-sqlite branch app.db experiment            # The present contents
target/release/append-sqlite branch app.db before-that --ago 10m # Those of ten minutes ago
target/release/append-sqlite info app.db                         # Position, size and stored bytes
target/release/append-sqlite delete experiment
```

A branch is a database of its own. Making one copies only the map of pages, 12 bytes for each 4 KiB page, and no data. Branching does not interrupt writers. To restore a database, branch it from before the mistake and use the branch. `VACUUM INTO 'file:copy.db?vfs=unix'` makes an ordinary SQLite file of it. Deleting a database leaves its branches intact. The name of a deleted database cannot be used again.

## Many readers and writers

Connections within one process share commits and memory. For several processes, a coordinator does the same. `S3_APPEND_SQLITE_COORDINATION`, or `coordination` in the URI of one database (`file:app.db?vfs=s3append&coordination=none`), says who that is:

| Mode | Who coordinates |
| --- | --- |
| `in-process` | One of the programs that use the database, when several write to it. This is the default and needs no setup |
| `standalone` | `append-sqlite serve`, or a program in `in-process` mode. This program never does it itself |
| `none` | Nobody. Every transaction asks the append service, and processes commit one after the other |

The guarantees are the same in every mode. A coordinator only makes many processes faster. It keeps nothing that would be missed, because the journal in the append service alone decides what is committed.

- It puts transactions in order and stores those that arrive meanwhile with one append, so writers do not wait for each other's round trips to storage.
- It knows the latest state from memory, so a transaction can begin without asking the storage.
- It stores its address in the database with a lease. The others find it there.

### In-process

A process becomes the coordinator when it commits within 10 seconds of another one. It listens at a free port of the loopback address, so this works among the processes of one host (or container), and they need nothing else. It stops when its last connection closes, or when no other process has asked it for anything for 30 seconds. The next process can then take over at once. If it crashes, readers go on at once, and writers after up to 3 seconds.

To coordinate between hosts, set `S3_APPEND_SQLITE_HOST` on each of them to its own address, such as `10.0.0.5`, and `APPEND_ALLOW_HTTP=1`. They then talk to each other over HTTP, at any port, so use a network that you trust. They do not send the token of the append service.

Without that setting, a process on another host that commits makes the coordinator stop, usually within a fraction of a second, and at most after 3 seconds. There is no new one until a minute has passed without such commits. All commit directly meanwhile.

### Standalone

Run a coordinator of its own for databases that very many connections on several hosts use. It is one process anywhere that all of them can reach:

```sh
target/release/append-sqlite serve app.db other.db   # For this host
APPEND_BEARER_TOKEN="$TOKEN" target/release/append-sqlite --endpoint https://append.example.com \
  serve app.db --listen 0.0.0.0:8790 --url http://10.0.0.5:8790 --lease 5s
```

Without `--url`, only programs on the same host can reach it, and no other host should use the databases meanwhile. Programs in both other modes find it by themselves, and one of them that coordinates makes way for it. They send it the token that they have for the append service, over HTTP only if they may use that for the append service too (`APPEND_ALLOW_HTTP`). It has no TLS of its own, so put a TLS proxy in front of it on networks that you do not trust.

- If it stops with SIGINT or SIGTERM, everybody goes on without it at once. If it dies, readers go on at once. Writers wait until its lease is over, for which `--lease` is the limit. They look up in the journal whether their last commit was stored, and otherwise store it themselves, once.
- A second coordinator for the same database waits, and takes over if the first does not answer.
- A host that cannot reach a standalone coordinator that is alive can read. Its commits fail with `SQLITE_IOERR`. So do those of a program in the mode `none`.
- A process that cannot ask the coordinator reads the journal itself. If the last commit there is new, it waits before it uses it, because the coordinator may not know of that commit yet. The wait is 250 ms, or two and a half times as long as commits take on slower storage, up to 2.5 seconds. Set `S3_APPEND_SQLITE_HOST` to let processes on other hosts ask the coordinator instead.
- While a commit takes unusually long (over 200 ms, and over twice as long as the ones before), a coordinator looks at the end of the journal before it answers a reader, with one look for all who wait. So all processes see commits in the same order, whomever they ask.

## Transactions

Transactions are serializable, also between hosts. A transaction reads the state that it began with, and readers never wait for writers. Two transactions that overlap can both commit if neither has read or changed a page that the other changed. Otherwise the first commit wins. The other fails with `SQLITE_BUSY_SNAPSHOT` (an extended code of `SQLITE_BUSY`) and has no effect. Run that transaction again from its beginning. SQLite's busy timeout does not do this for you.

These are in each other's way, because they change the same page:

- Inserts at the end of the same table or index.
- Two transactions that each make the database larger, or use or free pages.
- Rows that are stored next to each other.
- Any change of the schema, with everything else.

A connection also counts pages that it still has in memory from earlier transactions, if nobody has changed the database since.

For 2 seconds after such a conflict, writers take turns, as they do in an ordinary SQLite file: a transaction waits at its first change until the one before has reached its commit. Then it starts again from there, which needs a busy timeout (`sqlite3_busy_timeout`, 5 seconds by default in Python and rusqlite, none in the `sqlite3` shell). So statements outside of a transaction, and those after `BEGIN IMMEDIATE`, wait instead of failing. After a plain `BEGIN` that has read something already, the first change can fail with `SQLITE_BUSY`. Roll back and run it again at once, and it has the turn. With several processes, this works between them only with a coordinator.

The next in turn starts from changes that are being stored but are not confirmed yet. Its own commit is confirmed only after them. If they are never stored, because the coordinator died, it is refused with `SQLITE_BUSY_SNAPSHOT`. A transaction that has not begun to write waits until what it reads is stored. One that began with `BEGIN IMMEDIATE` and changes nothing waits for this in `COMMIT`. So what it has read counts only if `COMMIT` succeeds, and not after `ROLLBACK`.

`PRAGMA page_count` and `PRAGMA freelist_count` do not count as reading a page. Do not base a change on them.

If a commit fails with `SQLITE_IOERR`, the append service did not answer for several seconds, and it may or may not have stored the commit. Read the database to find out. A commit whose reply was merely lost is found by its idempotency key and succeeds.

`synchronous=OFF` does not weaken this. The rollback journal and temporary files stay in memory, and so do the changes of a transaction until it commits. `journal_mode=WAL` has no effect. `locking_mode=EXCLUSIVE` and `journal_mode=OFF` are refused.

## Old reads and timestamps

By default each transaction begins with the latest state, and asks for it. With `S3_APPEND_SQLITE_STALENESS=500ms`, it may begin with one that was the latest up to half a second ago, which this process has in memory. A connection still sees its own commits, and a commit is still refused if what it is based on has changed.

Every commit has a hybrid logical timestamp. It is close to the time of day, and later than that of every commit that its writer had seen, in any database, even if the clocks of the hosts disagree. Use it to pass on what one connection has seen to another one with old reads:

```sql
PRAGMA s3append_hlc;                         -- On the writer, after its commit
PRAGMA s3append_after = 117870357428109312;  -- On a reader, before its next transaction
```

The next transactions of the reader see that commit. `--ago` finds states by these timestamps. A lease is measured with each host's own timer instead. A coordinator that left more than a minute ago by the clocks counts as gone, so keep the clocks of hosts within a minute of each other.

## Maintenance

After 1,024 commits, or after writing twice the size of the database and at least 64 MiB, the process that commits does three things in the background. With a coordinator, that is the coordinator, with its own `S3_APPEND_SQLITE_KEEP`.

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

- One append at a time stores the commits of a database. Put independent data into separate databases to write in parallel, and to avoid conflicts.
- A coordinator takes transactions of up to 256 MiB. A standalone one serves only the databases that it was started with.
- Versions before December 29, 2026 cannot open a database after this one has written to it. Upgrade all programs together.
- A transaction that changes attached databases commits to each separately, so a crash or conflict can leave it in only some.
- Each process keeps the map of all pages in memory, and reads it when it first opens the database. For each GiB of data, it reads about 3 MiB.
- Scattered changes of one transaction are limited by the size of their list of pages, which has to fit in 7 MiB. That allows several hundred thousand separate places.
- Do not fork a process after loading the extension. Load it in the child instead.

## Measured on December 25, 2026

One 4-CPU virtual machine ran the benchmark, the append service and RustFS as the bucket. Single short runs with rows of 1 KB, so treat small differences as noise. The last column delays every response of the bucket by 30 ms, as a slow or distant bucket would. [Cloudflare R2 is below](#on-cloudflare-r2-december-29-2026), measured with a later version.

| | SSD tier, 512 MiB | Bucket only, 128 MiB | Bucket with 30 ms delay |
| --- | ---: | ---: | ---: |
| Load | 7.6 s | 1.6 s | |
| Open and read the first row | 28 ms | 26 ms | 4.0 s |
| Random row, mostly not cached (median) | 2.1 ms | 5.5 ms | 162 ms |
| Commits of one row | 292/s | 87/s | 6/s |
| Cached rows in one transaction | 394,000/s | 413,000/s | 299,000/s |
| Branch, open the branch and write to it | 60 ms | 309 ms | 9.1 s |

Every transaction first asks the append service for new commits, so put several statements in one transaction where you can. Use the SSD tier, or its replicated form, for databases that commit often. Repeat this with `cargo run --release -p append-sqlite --example sqlite-bench ENDPOINT NAME MIB`.

### Many connections, December 29, 2026

The same kind of machine and bucket (RustFS). Each writer changes a row in a page of its own, or all insert into the same table. Readers read single rows. Threads were spread over independent instances of the VFS, which share nothing, like processes. "Before" is the version that refused every overlapping commit. Single runs of 3 to 6 seconds.

| | Before | Now, no coordinator | Coordinator |
| --- | ---: | ---: | ---: |
| **Bucket, 16 writers, 16 readers, 4 instances** | | | |
| Own rows, commits | 31/s | 192/s | 1,073/s |
| Same table, commits | 32/s | 110/s | 552/s |
| Reads, during own rows | 384/s | 3,590/s | 46,708/s |
| **Bucket, 64 writers, 200 readers, 8 instances** | | | |
| Own rows, commits | 20/s | 337/s | 3,172/s |
| Same table, commits | 20/s | 86/s | 421/s |
| Reads, during own rows | 668/s | 24,560/s | 71,144/s |
| **Bucket with 30 ms delay, 16 writers, 16 readers, 4 instances** | | | |
| Own rows, commits | 10/s | 18/s | 80/s |
| Same table, commits | 10/s | 10/s | 78/s |
| Reads, during own rows | 74/s | 205/s | 57,767/s |
| **SSD tier, 16 writers, 16 readers, 4 instances** | | | |
| Own rows, commits | 192/s | 1,514/s | 3,520/s |
| Same table, commits | 191/s | 541/s | 515/s |
| Reads, during own rows | 598/s | 5,932/s | 19,561/s |

With changes to own rows, nothing was refused any more. With inserts into the same table, the coordinator refused at most one statement of each writer, at the beginning. A single connection was as fast as before.

These are the same modes in single runs of 6 seconds one after the other, with the bucket, 16 writers, 16 readers and 4 instances:

| | `none` | `standalone`, with `serve` | `in-process` |
| --- | ---: | ---: | ---: |
| Own rows, commits | 191/s | 1,046/s | 1,089/s |
| Same table, commits | 115/s | 553/s | 532/s |
| Reads, during own rows | 3,692/s | 46,254/s | 150,708/s |

A quarter of the readers in `in-process` mode are in the process that coordinates, and read from its memory.

Repeat this with `cargo run --release -p append-sqlite --example sqlite-scale ENDPOINT NAME PROCESSES WRITERS READERS SECONDS`, with `S3_APPEND_SQLITE_COORDINATION` for the mode.

### On Cloudflare R2, December 29, 2026

The append service and the programs ran on one 4-CPU virtual machine in the cloud, with an R2 bucket in western North America. A read of a small object took 80 ms there and a write 260 ms (medians). "Before" is the version without the changes made for such buckets. Both ran at the same time against the same bucket. The numbers are averages of two or three short runs, which differed by up to a third.

| 8 MiB of rows of 1 KB, one connection | Before | Now |
| --- | ---: | ---: |
| Load | 4.9 s | 3.4 s |
| Open and read the first row | 1.9 s | 0.6 s |
| Read all rows, not cached | 24.4 s | 1.7 s |
| Random row, mostly not cached (median) | 120 ms | 130 ms |
| Commits of one row | 1.1/s | 1.3/s |
| Branch, open the branch and write to it | 7.0 s | 3.2 s |

The difference for random rows is within the noise. Random reads fetch what they did before.

| Many connections | Before | Now |
| --- | ---: | ---: |
| 16 writers in one process, own rows | 12/s | 18/s |
| The same, same table | 5/s | 7/s |
| 16 writers and 16 readers in 4 processes, own rows | 4/s | 20/s |
| The slowest 1% of these commits | 16 s | 3.2 s |
| The same, same table | 10/s | 20/s |
| 8 writers and 16 readers in 4 processes without a coordinator, own rows | 2/s | 3.5/s |
| The same, same table | 2/s | 2/s |

Without a coordinator, more commits get through, but the median one takes longer (2.5 s instead of 1.4 s), since processes now take turns more evenly. Loads and commits with several statements gain more than many small commits, because a bucket stores only a few objects one after another per second. Put a coordinator, larger transactions or the SSD tier in front of R2 if you commit often.

To make this possible, a scan fetches the next chunks at the same time, more of them if the storage is slow. A new commit waits for others that are about to come, for at most half the time that a commit takes. On fast storage both have no effect.

## Verification

`cargo test -p append-sqlite` compares random operations with a model, looks for an order that explains everything that concurrent transactions have read, also while coordinators die and stop, and runs maintenance, branches and writers against each other. The verify-local campaign drives the release extension from several processes. It fails commits before and after they take effect, kills writers in the middle of a commit, overlaps transactions, kills coordinators in the middle of a commit, and mixes in rollbacks, maintenance and branches:

```sh
python3 scripts/install-verifier.py
.tools/bin/verify-local run verify.sqlite.json --out .verify/sqlite \
  --runs 16 --steps 12 --seconds 280 --timeout 30 --seed 17
```

`verify.sqlite-mutant.json` runs it against a store that ignores append offsets, and must fail.

A [Jepsen](https://jepsen.io) test runs processes on five hosts, which are network namespaces of one Linux machine. It kills and pauses them, partitions the hosts from each other and from the append service, and gives them clocks that are wrong by up to 20 seconds and run at different speeds. Its checker, Elle, then looks for an order of all transactions that explains what each has read, and that fits the times at which they ran (strict serializability). It needs root, Docker and [Leiningen](https://leiningen.org).

```sh
cargo build --release --locked -p append-proxy -p append-sqlite --bins --examples
sudo -E env "PATH=$PATH" crates/append-sqlite/jepsen/run.py --mode in-process --time-limit 60 --skew \
  -- --mode standalone -- --mode none -- --mode mixed --skew -- --one-host
```

It found that a transaction which only read could return changes of another that was refused later, after a conflict followed by the loss of a commit. This was fixed before the release. It also found that a transaction could miss a commit that another had already read, when the coordinator lost its connection to the append service just after it had stored that commit. Versions before the end of December 2026 can do this. As a check of the test itself, `--staleness 5s --invalid` allows old reads and requires that Jepsen reports them.
