---
title: Shared filesystem
description: Mount one S3-backed volume on many hosts with FUSE, NFS, LD_PRELOAD or HTTP.
---
# Shared filesystem

`s3afs` keeps a filesystem, called a volume, in the append service. Many hosts can use it at once. When a write or rename returns on one host, all others see it.

## Start

```sh
cargo build --release --locked -p append-proxy -p append-fs -p append-fs-client -p append-fs-preload
export PATH="$PWD/target/release:$PATH"

append-proxy --memory &
export S3AFS_VOLUME=team S3AFS_PROXY=http://127.0.0.1:8787
s3afs format
mkdir -p /tmp/team
s3afs serve --mount /tmp/team --socket /tmp/s3afs.sock --http 127.0.0.1:9000 --nfs 127.0.0.1:2049
```

Then use `/tmp/team` like any directory. To keep the data, give `append-proxy` a bucket or an SSD in place of `--memory`. [Storage modes](storage-modes.md)

For another host, run `s3afs serve` there with the same volume name, and an append service that shares the same storage. The hosts need no other setup to find each other.

`s3afs format` makes the new root directory belong to root. Add `--uid` and `--gid` for another owner.

### In one process

A single program is simpler and faster when one host does most of the work. Put the options of `append-proxy` after `--`:

```sh
s3afs serve --volume team --create --mount /tmp/team \
  -- --ssd-dir /var/lib/s3afs --bucket my-bucket
```

The append service then stops when the filesystem does.

## Choose how programs reach it

| Access | Use it for | How |
| --- | --- | --- |
| FUSE | Everything, if you can mount | `--mount DIRECTORY`. Add `--allow-other` for other users |
| NFSv3 | Hosts where you cannot install anything | `mount -t nfs -o vers=3,tcp,nolock,port=2049,mountport=2049,mountproto=tcp 127.0.0.1:/ /mnt/team` |
| `LD_PRELOAD` | Containers without the right to mount | See below |
| HTTP | Scripts, browsers and other languages | See below |
| C and Rust | Your own programs | [`s3afs.h`](../crates/append-fs-client/include/s3afs.h) or the crate `s3afs` |

### Without a mount

```sh
S3AFS_ROOT=/team S3AFS_SOCKET=/tmp/s3afs.sock \
  LD_PRELOAD=$PWD/target/release/libs3afs_preload.so ls /team
```

The program sees the volume at `/team`. This works for most dynamically linked programs, including shells, compilers and Python. Static programs and most Go programs do not see it.

### Over HTTP

```sh
files=http://127.0.0.1:9000/fs/v1/files
curl -X POST "$files/logs?op=mkdir"
curl -T report.csv "$files/logs/report.csv"
curl -X POST "$files/logs/app.log?op=append" -H 'Idempotency-Key: line-1' --data-binary $'started\n'
curl "$files/logs/"
curl -X DELETE "$files/logs/report.csv"
```

HTTP requests act as root unless you set `--http-uid` and `--http-gid`. Set `S3AFS_HTTP_TOKEN` to require a token.

## Trade strictness for speed

By default, every read shows the newest data and every write is stored before it returns. Two options relax that:

| Option | Effect |
| --- | --- |
| `--max-staleness-ms 50` | Reads may miss changes from other hosts for up to 50 ms. The kernel can then cache |
| `--writeback` | Writes return from memory. They are stored on `fsync`, on close, or within about a second |

In a [local test](../docs/filesystem.md#performance) with both, sequential writes went from 169 to 543 MiB/s and small random reads from 24,000 to 193,000 per second.

## On a Mac

Everything works on macOS 26 and later, without macFUSE or `sudo`. macOS asks once for each app if it may use a network volume, and the first access waits for your answer. The preload library uses `DYLD_INSERT_LIBRARIES`. Appends to one file through a mount are only safe from one host at a time. [All differences](../docs/filesystem.md#macos)

## Check a volume

```sh
s3afs info
s3afs check --data
```

`info` prints the size and number of files. `check --data` reads every byte back and compares its checksum.

## Limits

- Names and attributes of the whole volume are in the memory of each host.
- Deleting a file frees space in the volume, but the old data stays in the bucket for now.
- There are no snapshots or extended attributes.
- Over NFS, append to a file from one host at a time. Locks are local to each NFS client.
- Anyone who can reach the append service can change the volume, so keep it private. NFS clients choose their own user ID.

The [reference](../docs/filesystem.md) has the exact guarantees, performance and the design.
