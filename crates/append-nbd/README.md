# s3-append NBD disk

`append-nbd` provides a sparse, fixed-size block volume over the s3-append HTTP API. Rust applications can use it directly with Tokio. On Linux, the companion `append-nbdkit` plugin exports the same volume over NBD for use by a VM or a filesystem.

## Export a disk on Linux

Install `nbdkit` and start an append endpoint. From the workspace root, build the plugin and create a 1 GiB disk on a private Unix socket.

```sh
cargo build --release --locked -p append-nbdkit
install -d -m 700 .local/nbd
nbdkit -f -t 16 -U "$PWD/.local/nbd/disk.sock" \
  "$PWD/target/release/libappend_nbdkit.so" \
  endpoint=http://127.0.0.1:8787 allow-http=true volume=disk-1 create-size=1G
```

Omit `create-size` to reopen the disk. Creation requires a fresh name and a size divisible by 4 KiB. Set `APPEND_BEARER_TOKEN` for an authenticated endpoint. HTTPS is the default transport policy. A VM can connect to the socket with `nbd+unix:///?socket=/absolute/path/to/disk.sock`.

The plugin defaults to `namespace=nbd`. A namespace and volume name each accept 1–128 ASCII letters, digits, dots, underscores or hyphens, excluding the names `.` and `..`. Append objects live under `<namespace>/volumes/v1/<volume>/`. The same name can identify independent disks in different namespaces. To open a disk created by the Kafka launcher, stop the filesystem using it and pass `namespace=kafka` and its original volume name.

## Open a disk in Rust

Use `append_nbd::Volume` in a Tokio runtime. The Rust API takes an explicit namespace. Pass `Some(size)` for exclusive creation and `None` for recovery. The example opens the disk from the command above once its exporter has stopped.

```rust,no_run
use append_nbd::{AppendClient, Volume};
use std::time::Duration;

async fn open_disk() -> anyhow::Result<Volume> {
    let client = AppendClient::builder("http://127.0.0.1:8787".parse()?)
        .allow_http(true)
        .build()?;
    Volume::open(client, "nbd", "disk-1", None, 64 << 20, Duration::from_micros(200)).await
}
```

`size`, `read_at`, `write_at`, `zero` and `flush` use byte offsets and lengths where applicable. Only the Linux exporter depends on nbdkit.

## Writes, reads and recovery

Concurrent changes share one ordered journal per disk. The writer groups up to 128 requests or 4 MiB. A group with up to 64 KiB of data commits its metadata and bytes in one conditional append. Larger groups first upload immutable data, then publish their extents. A write completes when the append service acknowledges that publication. Flush waits for admitted writes. FUA uses the same write-through path.

Opening a disk claims the next journal position. A displaced writer fails its next conflicting publication. On a conflict or an unresolved append, the exporter fails subsequent I/O. Stop the old filesystem user before moving a disk between hosts. Until it attempts a conflicting write, the old exporter can serve its previous view.

Reads pin live extents, fill holes with zeros and load independent blobs concurrently. The plugin defaults to a 64 MiB FIFO payload cache (`cache=64M`) and 200 microseconds of batch collection time (`batch-us=200`). Set `batch-us=0` to drain requests already queued.

Journal pages roll after 64 commits. Configure the append service for 4 MiB data appends, journal frames up to 80 KiB and at least 64 receipts per journal object. Cold open scans journal history and fetches external payloads on demand. RAM use tracks live extent fragmentation. Discard frees logical space. Historical objects and uploads from interrupted writes remain in the backend.

## Verify the standalone disk

The real-NBD tests need `nbdkit` and the Python libnbd bindings. The fault campaign drives the production plugin against a local append service and replays each completed trace.

```sh
cargo build --release --locked -p append-nbdkit -p append-proxy
/usr/bin/python3 crates/append-nbd/tests/volume_io.py
python3 scripts/install-verifier.py
PATH=/usr/bin:$PATH .tools/bin/verify-local run verify.nbd.json \
  --out .verify/nbd-local --runs 32 --steps 12 --seconds 90 --timeout 8 --seed 17
```
