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

### One process for the gateway and the append service

A gateway can run the append service itself. Its requests then need no connection, which made small writes 2 to 2.6 times as fast with `--memory` and about 1.4 times as fast with `--ssd-dir`. With a bucket alone, the storage takes most of the time. Give the options of `append-proxy` after `--`:

```bash
target/release/s3afs serve --volume team --create --mount /tmp/team \
  -- --ssd-dir /var/lib/s3afs --bucket my-bucket
```

- `--create` creates the volume with the default limits if it does not exist. Its root directory belongs to the user running the gateway.
- The service still listens at its `--listen` address, 127.0.0.1:8787 by default. `s3afs info`, `s3afs check` and other gateways can use it there.
- Gateways that write at the same time take turns, so one that uses the service over HTTP keeps getting its writes through. In memory it got about 80% of the rate it had beside a separate service, and with `--ssd-dir` the same rate. If it needs more than 50 milliseconds to repeat a refused write, it can wait much longer.
- Voters given with `--raft-peers` must start within 30 seconds of each other, or a gateway gives up and exits because it cannot open the volume.
- **Both stop together.** When the gateway exits, crashes or is unmounted, everything else that uses its service loses it too. With `--memory`, everything that is not yet in the bucket is lost. Run `append-proxy` separately if the service must outlive the gateway.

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
- **Freshness.** By default every read and lookup shows each change that was complete when it began, whichever gateway made it. `--max-staleness-ms N` relaxes that to changes up to N milliseconds old, and lets the kernel cache pages and attributes for as long.
- **Durability.** By default a write returns once it is stored, with the durability of the append service behind it. With `--writeback`, writes return from memory and are stored on `fsync`, on close, or within about a second. Writes an NFS client marks as unstable work that way until its commit.
- **Mappings.** FUSE supports `mmap`, from Linux 6.6 on also shared and writable. A page keeps the contents it had when the mapping first used it, so a mapping does not follow later changes from elsewhere. Changes made through a mapping are stored on `msync`, on close, or when the kernel writes them back.
- **Appends.** `O_APPEND` writes from different hosts never overlap. NFSv3 has no append operation, so over NFS only one host at a time should append to a file. A file opened with `O_APPEND` bypasses the kernel's page cache, because the cache would split some appends in two.
- **Locks.** `flock` and `fcntl` locks work between hosts over FUSE and `LD_PRELOAD`. NFS clients must mount with `nolock`, which keeps locks local to the client.
- **Full storage.** If the local tier of the append service is full until its bucket has taken older data, writes wait for up to 2 minutes and then return `ENOSPC`. Writes beyond the volume's capacity return `EDQUOT`, or `EFBIG` if the file alone would exceed it.
- **Failures.** A gateway that crashes or hangs while it holds a [read grant](#read-grants) delays the next change by up to 0.4 seconds. It loses its locks after `--lease-seconds`, 60 by default. If a gateway loses contact for longer than that, its open files return `ESTALE`. Damaged or missing data returns an error and never zeros.

## POSIX

A FUSE mount on Linux passes [pjdfstest](https://github.com/pjd/pjdfstest), and the generic tests of [xfstests](https://github.com/kdave/xfstests) that apply to it, except for the differences below. Both run in CI in the default strict mode, as described under [Tests](#tests). xfstests leaves out most of its tests by itself, because they need a block device or an optional feature that volumes lack.

- **Files.** Regular files, directories, symbolic and hard links, fifos, sockets and device files work. An unlinked file and a removed directory stay usable while they are open.
- **Set-ID bits.** Changing a file's contents or owner clears them, as on a local filesystem.
- **`fallocate`** extends a file, zeroes a range or punches a hole. It cannot reserve space beyond the end of a file, or insert or remove a range.
- **File handles** from `name_to_handle_at` stay valid until the file is deleted, also after a restart of the gateway.
- **Mount options.** `-o dev` lets programs open devices through the volume, and `-o suid` honors set-ID bits of programs. Both are off by default. `-o ro` and `-o noexec` restrict a mount.

Known differences, with the tests that show them:

- Reading does not update access times, as with the mount option `noatime` (generic/003 and generic/192).
- **Do not write to the same page through `write` and a shared, writable mapping at the same moment.** In strict mode `write` bypasses the page cache, so a program that faults the page in during the call can later store the old contents over it. With `--max-staleness-ms` above 0, both use the page cache and this cannot happen on one host (generic/344 and generic/346).
- `/proc/locks` does not list locks, because the kernel shows none that a FUSE server keeps (generic/504).
- Each small append is stored on its own, so millions of them take hours (generic/069).
- `stat` counts holes as allocated blocks, so `du` shows the size of a sparse file and not what it stores.
- There are no extended attributes, ACLs, reflinks, `O_TMPFILE` files or atomic exchanges of two names.

**Upgrade all gateways of a volume before creating a fifo, socket or device file.** Older versions cannot read a volume that contains one.

## Access control

Gateways and the append service trust each other. Anyone who can reach the append service can change the volume, so keep it private.

FUSE and the Unix socket check permissions with the caller's own user ID. The socket is private to the user running the gateway unless `--socket-mode` opens it. NFSv3 lets each client state any user ID, so a gateway refuses to listen beyond its host without `--nfs-trust-network`. User 0 over NFS acts as an anonymous user unless `--nfs-no-root-squash` is given.

## `LD_PRELOAD` limits

The library handles paths below `S3AFS_ROOT` in dynamically linked glibc programs on Linux, and on [macOS](#macos), including their child processes. Shells, coreutils, tar, sed, compilers, Python and SQLite with a rollback journal have been run on it.

- Static programs, Go programs that make their own system calls, and setuid programs bypass it. They see no such path, or get an error on an inherited file.
- The kernel cannot execute a file from the volume.
- A private `mmap` reads a copy of the file into memory. A shared one fails with `ENODEV`. Use FUSE for shared mappings.
- `freopen` onto the volume, `fallocate`, creating or opening special files, and extended attributes are not supported.
- An unreachable gateway is an error. The library never falls back to a local path.

## macOS

Every access method works on macOS 26 and later. Build with the same command. That takes Xcode's command line tools and Rust from [rustup](https://rustup.rs), since Homebrew's may be older than the version this repository pins. Nothing else is needed, and nothing asks for `sudo`.

- **Mount.** `--mount` uses the NFS client of macOS over a private Unix socket, so macFUSE is not needed. Start the gateway as the user who works with the files.
- **Permission.** macOS asks once for each app, such as Terminal, if it may access files on a network volume. The first access to a mount waits, without an error, until someone answers. For a Mac that nobody sits at, allow the app beforehand under System Settings > Privacy & Security > Files & Folders, or use an access method without a mount.
- **NFSv3.** Mount it with these options. Run `mkdir` for the directory first:

  ```bash
  options=vers=3,tcp,noac,locallocks,nonegnamecache,nordirplus,rsize=1048576,wsize=262144
  mount -t nfs -o $options,port=2049,mountport=2049 127.0.0.1:/ /tmp/team-nfs
  ```

  Without `nordirplus`, setting the first extended attribute of a file fails with `EPERM` once its directory has been listed. Keep `wsize` at 262144 or less. With larger writes, the NFS client of macOS pauses for up to 30 seconds in files of about 100 MiB or more.

- **Preload library.** macOS has `DYLD_INSERT_LIBRARIES` in place of `LD_PRELOAD`:

  ```bash
  S3AFS_ROOT=/team S3AFS_SOCKET=/tmp/s3afs.sock \
    DYLD_INSERT_LIBRARIES=$PWD/target/release/libs3afs_preload.dylib /opt/homebrew/bin/python3 app.py
  ```

  macOS removes that variable when it starts one of its own programs, such as everything in `/bin` and `/usr/bin`, or a signed app with the hardened runtime. Those then see no volume, and neither do the programs they start. Use Homebrew's `bash`, `coreutils`, `gnu-tar` and the like. Start scripts with their interpreter's name, as in `/opt/homebrew/bin/bash build.sh`, because `#!/bin/sh` and `#!/usr/bin/env` lines go through system programs.
- **C.** Link `libs3afs.dylib`.

What differs from Linux:

- **Appends over a mount.** The NFS client chooses the offset of an append itself. Only one host at a time should append to a file over a mount. The preload library, HTTP and the C API append without collisions from any number of hosts.
- **Relaxed freshness.** The mount caches attributes for whole seconds, so `--max-staleness-ms` below 1000 lets the gateway answer from memory but does not let macOS cache.
- **Sleep.** A Mac that sleeps for longer than `--lease-seconds` can lose its locks, and files it had open can return `ESTALE`. Raise that limit on laptops.
- **Extended attributes.** Volumes have none, so macOS puts those of a file `name` on a mount in a second file, `._name`. Finder tags, download marks and resource forks work this way, and other hosts see the `._*` files. macOS also puts a tag of its own, `com.apple.provenance`, on nearly every file that some apps create. A gateway on macOS does not store a `._*` file that holds only this tag, because such files break git repositories and slow everything down. Start it with `--apple-double keep` to store them too, and give a gateway on Linux `--apple-double filter` if Macs mount it over NFS.
  When several processes give the same file its first extended attribute at the same moment, some of them can get `EPERM`.
- **Fifos and sockets.** A fifo can be created on a mount and has the right type everywhere, but macOS refuses to open one there. Sockets on a mount have not been tried.
- **HTTP errors.** The `errno` in an error reply is the Linux number on every system.
- **Locks.** On a mount, prefer `fcntl` locks, as SQLite takes them, to `flock`. When processes keep opening and closing the same file, the NFS client of macOS can take one process for another and let both hold an exclusive `flock`. The preload library does not have this problem.
- **Mixed hosts.** Volumes are stored in the same way on macOS and Linux, but no test has shared one between the two yet.

## Limits

- Every gateway keeps the names, attributes and extents of the whole volume in memory. `s3afs format --max-inodes` defaults to 10 million.
- **Space is not returned to the bucket.** Deleting a file frees its space within the volume's quota, but the replaced data, old journals and old checkpoints stay in object storage.
- Files that are only appended to in small pieces are compacted in the background.
- There are no snapshots, extended attributes, quotas per user, or deadlock detection between record locks.

## Performance

The table comes from [`benchmark.py`](../crates/append-fs/tests/benchmark.py) on one 4-CPU virtual machine that ran the workload, two gateways and the storage. Writers used one gateway and readers the other. “Strict” is the default. “Relaxed” is `--max-staleness-ms 50 --writeback`. These are single short runs, so treat them as a rough guide.

| Work | FUSE strict | FUSE relaxed | Preload strict | Preload relaxed |
| --- | ---: | ---: | ---: | ---: |
| Sequential write, 1 stream | 169 MiB/s | 543 MiB/s | 202 MiB/s | 550 MiB/s |
| Sequential read, cold cache | 544 MiB/s | 701 MiB/s | 650 MiB/s | 811 MiB/s |
| Sequential read, warm cache | 966 MiB/s | 3,994 MiB/s | 1,194 MiB/s | 1,557 MiB/s |
| Random 4 KiB read, 8 processes | 24,294/s | 193,484/s | 20,710/s | 50,062/s |
| Create and write a 4 KiB file, 8 processes | 1,526/s | 1,524/s | 2,918/s | 4,196/s |
| `stat`, 8 processes | 4,448/s | 74,835/s | 14,251/s | 35,604/s |
| Append 100 bytes to one file, 8 processes | 3,580/s | 2,937/s | 7,002/s | 6,991/s |

That run used the append service's memory. With every write going to a RustFS S3 server on the same machine, strict FUSE wrote 28 MiB/s and created 53 files/s, and strict preload wrote 40 MiB/s and created 250 files/s. The server's write time dominates there.

[`linux.py`](../crates/append-fs/tests/linux.py) unpacks the Linux 6.8 source, 89,125 entries, on a strict FUSE mount and compiles a `tinyconfig` kernel with 4 jobs:

| Work | Append service in memory | The same in the gateway | Local disk |
| --- | ---: | ---: | ---: |
| Unpack all of the source | 155 s | 65 s | 2.5 s |
| Compile | 101 s | 97 s | 45 s |

Unpacking makes about 7 commits per file, since every change is stored before its system call returns. Unpacking only `mm` and `kernel`, about 800 files, takes about 1.7 s in memory and 4 s on an SSD tier, where each commit is synced to a local disk, and 0.7 s and 2.6 s with the [append service in the gateway](#one-process-for-the-gateway-and-the-append-service). Compiling makes about 10 million FUSE requests, mostly to check directories on the paths of included files.

NFS and HTTP are not in the tables, and nothing has been measured over a network or on AWS S3.

## How it works

Each gateway replays one append-only journal per volume into memory. To commit, it evaluates the waiting operations against its replica and appends the resulting changes at the exact offset it has replayed up to. If another gateway appended first, the append is refused, and the gateway replays the new entries and evaluates again. Operations that wait together share a commit. The thread that received an operation also commits it unless another commit is in progress, since a handover to another thread costs more than a small commit.

File data of more than 16 KiB goes to immutable objects of up to 4 MiB, uploaded in parallel before the commit that refers to them. Smaller writes travel inside the journal entry. The journal moves to a new object after 512 commits or 64 MiB. A checkpoint of the catalog starts the new one, and shares unchanged pages with its predecessor.

A FUSE mount has up to eight threads. One of them serves while each request waits for the answer to the last, as with a single program, and all of them serve once requests overlap or one takes long. The kernel would otherwise pass the requests of one program from CPU to CPU.

### Read grants

To prove that its replica is current, a gateway probes the end of the journal. That costs a round trip for each read. A gateway that reads often while no other gateway writes takes a read grant instead, which is a row in the catalog. Others must revoke the grant before they change anything, so its holder can read without probes. The holder still confirms its replica at least every 25 milliseconds (`--grant-ms`), and stops using the grant if it cannot.

A FUSE mount also lends attributes to the kernel under a grant. The kernel can then walk a path without asking for the permissions of each directory again. The gateway recalls the attributes before it commits a change to them, and before it gives up the grant. The kernel never keeps names or file contents. This needs Linux 5.10.

- The first change by another gateway after a busy period waits for the holder to give up its grant. That took about 3 milliseconds with the append service in memory, and takes up to about 40 with a slow journal. No gateway then takes a grant until the others have changed nothing for 5 seconds.
- A holder that does not answer is waited for until everything it could still use has expired, about 0.33 seconds.
- Those times are measured on each host. Clocks need not agree, but must advance at about the same rate, and the kernel must run a thread within 150 milliseconds of its reply. A virtual machine that is paused with its clock stopped can show old data for a moment after it resumes.
- **Upgrade all gateways of a volume together.** Versions without read grants ignore them, so a newer gateway beside them could show old data. `--grant-ms 0` turns grants off.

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
sudo python3 crates/append-fs/tests/attributes.py           # Kernels that keep attributes.
sudo python3 crates/append-fs/tests/frontends.py --embedded # One process, on this disk.
# Public suites. They need Linux with GNU coreutils, and xfstests also needs Docker.
sudo apt-get install acl attr automake bc fio fuse3 gawk libacl1-dev libaio-dev libtool \
  libtool-bin psmisc uuid-dev xfslibs-dev xfsprogs
sudo python3 crates/append-fs/tests/posix.py pjdfstest
sudo python3 crates/append-fs/tests/posix.py xfstests       # Or name tests, such as generic/001.
python3 crates/append-fs/tests/benchmark.py
# On macOS, without sudo:
brew install bash coreutils diffutils findutils gnu-sed gnu-tar
python3 crates/append-fs/tests/frontends.py
python3 scripts/install-verifier.py
.tools/bin/verify-local run verify.filesystem.json --out .verify/filesystem \
  --runs 12 --steps 10 --seconds 240 --timeout 30 --seed 17
```

The Rust tests compare several gateways with a reference model while requests fail or lose their replies. `frontends.py` makes every change through each access method and checks it through all the others on a second gateway. It also runs concurrent appends, unmodified programs, locks and a gateway crash, and ends with a full volume check. With `--embedded`, the second gateway runs the append service, and is killed and restarted before that check. `attributes.py` grows files through two gateways while processes on both mounts check that no size ever goes back. It also changes files over NFS and HTTP behind a mount's back. The verify-local campaign replays seeded sequences of changes with a failed commit, a lost reply, a killed gateway and a gateway paused past its lease. `verify.filesystem-mutant.json` runs it against a store that ignores append offsets, and must fail.

`posix.py` fetches pjdfstest and xfstests at fixed commits, adds the users and the mount helper that xfstests needs, and runs them on strict FUSE mounts. For xfstests it runs the group `quick`, without the tests in [`xfstests-differences.txt`](../crates/append-fs/tests/xfstests-differences.txt), and `--group auto` adds the slower ones.
