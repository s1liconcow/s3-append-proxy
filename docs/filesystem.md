# Shared filesystem

`s3afs` stores one filesystem, called a volume, through the append service. Programs on any number of hosts use the same volume through an API, an NFS mount, a FUSE mount, or a preload library that needs no mount. A change made through one of them is visible to all others as soon as the call returns.

## Start

Build, start an append service, create a volume and serve it. A gateway can offer any combination of interfaces.

```bash
cargo build --release --locked -p append-proxy -p append-fs -p append-fs-client -p append-fs-preload
target/release/append-proxy --memory &    # Set APPEND_S3_BUCKET instead of --memory to keep the data.

export S3AFS_VOLUME=team S3AFS_PROXY=http://127.0.0.1:8787
target/release/s3afs format
mkdir -p /tmp/team
target/release/s3afs serve --mount /tmp/team --socket /tmp/s3afs.sock \
  --http 127.0.0.1:9000 --nfs 127.0.0.1:2049
```

Run `s3afs serve` on every host that uses the volume, each with an append service whose storage is shared. The gateways need no configuration to find each other. Set `S3AFS_PROXY_TOKEN` if the append service requires a token.

| Access | Use |
| --- | --- |
| FUSE | Use the directory given to `--mount`. Add `--allow-other` for other users. |
| NFSv3 | `mount -t nfs -o vers=3,tcp,nolock,port=2049,mountport=2049,mountproto=tcp 127.0.0.1:/ /mnt/team` |
| `LD_PRELOAD` | `S3AFS_ROOT=/team S3AFS_SOCKET=/tmp/s3afs.sock LD_PRELOAD=$PWD/target/release/libs3afs_preload.so ls /team` |
| C and Rust | Link `libs3afs.so` and include [`s3afs.h`](../crates/append-fs-client/include/s3afs.h), or use `s3afs::Client`. Both connect to the Unix socket. |
| HTTP | See below. |

`s3afs info` prints usage. `s3afs check --data` verifies all metadata and reads back every byte against its checksum.

## HTTP

```bash
F=http://127.0.0.1:9000/fs/v1/files
curl -X POST "$F/logs?op=mkdir"
curl -T report.csv "$F/logs/report.csv"                   # Replaces the file atomically.
curl -X POST "$F/logs/app.log?op=append" -H 'Idempotency-Key: line-1' --data-binary $'started\n'
curl -r 0-99 "$F/logs/report.csv"
curl "$F/logs/"                                           # Lists the directory as JSON.
curl -X POST "$F/logs/report.csv?op=rename&to=/report.csv"
curl -X DELETE "$F/report.csv"
```

`PUT ?offset=N` writes into an existing file. `POST` also accepts `op=symlink&to=`, `op=link&to=`, `op=setattr&size=&mode=` and `op=stat`. An append returns the offset it was given. Repeating it with the same key and bytes within an hour returns the same offset and adds nothing. Requests act as `--http-uid` and `--http-gid`, which default to root. Set `S3AFS_HTTP_TOKEN` to require a bearer token.

## What callers can rely on

- **Order.** All changes to a volume have one order. Creates, renames, writes of up to 8 MiB and appends each take effect once and completely. FUSE and NFS clients split larger calls, and the kernel can split calls at 1 MiB.
- **Freshness.** By default every read and lookup first confirms that the gateway has the latest change. `--max-staleness-ms N` skips that for up to N milliseconds after the last confirmation, and lets the kernel cache pages and attributes.
- **Durability.** By default a write returns once it is stored, with the durability of the append service behind it. With `--writeback`, writes return from memory and are stored on `fsync`, on close, or within about a second. Writes an NFS client marks as unstable work that way until its commit.
- **Appends.** `O_APPEND` writes from different hosts never overlap. NFSv3 has no append operation, so over NFS only one host at a time should append to a file.
- **Locks.** `flock` and `fcntl` locks work between hosts over FUSE and `LD_PRELOAD`. NFS clients must mount with `nolock`, which keeps locks local to the client.
- **Failures.** A gateway that crashes loses its locks after `--lease-seconds`, 60 by default. If a gateway loses contact for longer than that, its open files return `ESTALE`. Damaged or missing data returns an error and never zeros.

## Access control

Gateways and the append service trust each other. Anyone who can reach the append service can change the volume, so keep it private.

FUSE and the Unix socket check permissions with the caller's own user ID. The socket is private to the user running the gateway unless `--socket-mode` opens it. NFSv3 lets each client state any user ID, so a gateway refuses to listen beyond its host without `--nfs-trust-network`. User 0 over NFS acts as an anonymous user unless `--nfs-no-root-squash` is given.

## `LD_PRELOAD` limits

The library handles paths below `S3AFS_ROOT` in dynamically linked glibc programs, including their child processes. Shells, coreutils, tar, sed, compilers, Python and SQLite with a rollback journal have been run on it.

- Static programs, Go programs that make their own system calls, and setuid programs bypass it. They see no such path, or get an error on an inherited file.
- The kernel cannot execute a file from the volume.
- A private `mmap` reads a copy of the file into memory. A shared one fails with `ENODEV`. Use FUSE for shared read mappings.
- `freopen` onto the volume, `fallocate`, special files and extended attributes are not supported.
- An unreachable gateway is an error. The library never falls back to a local path.

## Limits

- Every gateway keeps the names, attributes and extents of the whole volume in memory. `s3afs format --max-inodes` defaults to 10 million.
- **Space is not returned to the bucket.** Deleting a file frees its space within the volume's quota, but the replaced data, old journals and old checkpoints stay in object storage.
- Files that are only appended to in small pieces are compacted in the background.
- There are no snapshots, extended attributes, quotas per user, or deadlock detection between record locks.

## Performance

The table comes from [`benchmark.py`](../crates/append-fs/tests/benchmark.py) on one 4-CPU virtual machine that ran the workload, two gateways and the storage. Writers used one gateway and readers the other. “Strict” is the default. “Relaxed” is `--max-staleness-ms 50 --writeback`. These are single short runs, so treat them as a rough guide.

| Work | FUSE strict | FUSE relaxed | Preload strict | Preload relaxed |
| --- | ---: | ---: | ---: | ---: |
| Sequential write, 1 stream | 110 MiB/s | 380 MiB/s | 137 MiB/s | 451 MiB/s |
| Sequential read, cold cache | 451 MiB/s | 617 MiB/s | 355 MiB/s | 808 MiB/s |
| Sequential read, warm cache | 702 MiB/s | 4,006 MiB/s | 453 MiB/s | 1,558 MiB/s |
| Random 4 KiB read, 8 processes | 12,705/s | 250,720/s | 2,821/s | 56,089/s |
| Create and write a 4 KiB file, 8 processes | 146/s | 351/s | 911/s | 1,031/s |
| `stat`, 8 processes | 487/s | 37,426/s | 2,482/s | 37,500/s |
| Append 100 bytes to one file, 8 processes | 615/s | 685/s | 1,925/s | 3,018/s |

That run used the append service's memory. With every write going to a RustFS S3 server on the same machine, strict FUSE wrote 26 MiB/s and read 219 MiB/s cold, and created 51 files/s. Strict preload wrote 33 MiB/s, read 186 MiB/s and created 207 files/s.

In strict mode the time of a small operation is mostly round trips to the append service. FUSE makes one for each path component, and Linux creates the files of one directory one at a time. Relaxed mode, or the preload library, avoids most of that. NFS and HTTP are not in the table, and nothing has been measured over a network or on AWS S3.

## How it works

Each gateway replays one append-only journal per volume into memory. To commit, it evaluates the waiting operations against its replica and appends the resulting changes at the exact offset it has replayed up to. If another gateway appended first, the append is refused, and the gateway replays the new entries and evaluates again. Operations that wait together share a commit.

File data of more than 16 KiB goes to immutable objects of up to 4 MiB, uploaded in parallel before the commit that refers to them. Smaller writes travel inside the journal entry. The journal moves to a new object after 512 commits or 64 MiB. A checkpoint of the catalog starts the new one, and shares unchanged pages with its predecessor.

[`FS.md`](../FS.md) is the specification this follows. The implementation differs from it in these ways:

- The catalog is held in memory whole and not paged on demand.
- Journal entries hold the resulting rows of a batch and not a record of each operation.
- Data units carry CRC-32C checksums. The append service verifies SHA-256 for whole requests.
- Receipts for idempotent appends last one hour.
- Object keys use the volume's name. There is no collection of unused objects.
- NFSv3 and HTTP file access are additions.
- The performance gates and the replicated-tier failure tests of the specification have not been run.

## Tests

```bash
cargo test --locked -p append-fs -p append-fs-client
sudo python3 crates/append-fs/tests/frontends.py            # Add --rustfs for an S3 server in Docker.
python3 crates/append-fs/tests/benchmark.py
python3 scripts/install-verifier.py
.tools/bin/verify-local run verify.filesystem.json --out .verify/filesystem \
  --runs 12 --steps 10 --seconds 240 --timeout 30 --seed 17
```

The Rust tests compare several gateways with a reference model while requests fail or lose their replies. `frontends.py` makes every change through each access method and checks it through all the others on a second gateway. It also runs concurrent appends, unmodified programs, locks and a gateway crash, and ends with a full volume check. The verify-local campaign replays seeded sequences of changes with a failed commit, a lost reply, a killed gateway and a gateway paused past its lease. `verify.filesystem-mutant.json` runs it against a store that ignores append offsets, and must fail.
