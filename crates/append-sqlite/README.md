# Branchable page volumes (prototype)

One storage layer for two databases on the append service. SQLite uses it through a VFS, and stock Postgres through a disk. This is a prototype to decide on a design. Do not keep data in it.

A volume is a journal of commits. Writes stay in memory until a flush, which publishes all of them with one conditional append. So each flush is atomic, and a crash leaves the state of the last one. A new owner displaces the old one, even while it is writing, and the old one cannot commit again. A branch is a new journal that names a position in its parent's, and copies no data. Any earlier commit can be branched, which also gives point-in-time restore.

## Try it

```sh
cargo build --release -p append-proxy -p append-pages
target/release/append-proxy --ssd-dir .local/ssd --bucket "$BUCKET" --local-state-bytes 536870912 &
target/release/append-pages create db --size 4096      # MiB
mkdir -p disk data && target/release/append-pages mount db disk &
mkfs.ext4 -E nodiscard disk/disk
mount -o loop disk/disk data                           # As root. Then run initdb in data.
target/release/append-pages branch db experiment       # Also while Postgres is running.
```

After a host is lost, mount the same volume elsewhere, start Postgres and it recovers as after a power failure. A branch starts the same way. SQLite needs no mount. See `sqlite::register` and [the benchmark](examples/sqlite-bench.rs).

## Measured on December 25, 2026

One 4-CPU virtual machine ran everything, with RustFS as the bucket. Single short runs of `pgbench -N` at scale 10, so treat differences below about 20% as noise. Postgres is 16, and 17.5 in Neon.

| Postgres storage | Commits/s, 1 client | 16 clients | Load 1M rows |
| --- | ---: | ---: | ---: |
| Local disk, no copy elsewhere | 2,782 | 15,507 | 1.0 s |
| **Volume, one SSD node** | 753 | 4,353 | 4.6 s |
| Volume, three Raft voters | 399 | 2,317 | 5.2 s |
| Neon, one safekeeper | 467 | 2,728 | 5.0 s |
| `append-nbd`, one SSD node | 331 | 2,578 | 4.5 s |
| `s3afs`, one SSD node | 283 | 3,229 | 41 s |

- Neon is its last public image, from August 2025, without its local file cache, so its read speed is not comparable. The Raft row was measured with 4 MiB data objects, before they became 256 KiB.
- With only a bucket whose every response is delayed by 200 ms, an append took 205 ms. Postgres then made 4 commits/s with one client and 62 with 32 (scale 2).
- Takeover: 11 times, a second host took a volume from a Postgres with 8 busy clients. The old one was still running, had been killed, or had been killed together with the append service. All 72,752 confirmed transactions were there, and `pg_amcheck` found no damage in the volumes or in a branch made under load each time. Takeover took 0.6 to 2 seconds. Most of it is Postgres recovery.
- SQLite with 512 MiB: open and first row 17 ms, a cold random row 1.8 ms, 387 one-row commits/s, and 327,000 warm reads/s in one transaction. With a bucket only and 30 ms per response: 2.8 s, 167 ms and 9/s.

## Missing

- Deleted and replaced data is never freed.
- The map of all blocks is in memory, about 3 MiB in a checkpoint and more in memory for each GiB of data.
- Scattered small commits are not compacted, so a cold scan after many random updates makes many requests.
- One Postgres per volume. Read replicas would need branches or ordinary replication.
- Postgres needs a loop device and root here. `ublk` or the kernel's NBD client would replace both FUSE and the loop device.
- Nothing was run over a network, on a real bucket or under the fault campaign of the other crates.
