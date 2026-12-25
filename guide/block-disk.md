---
title: Block disk
description: Export a disk stored through S3 Append Proxy to a virtual machine or filesystem over NBD.
---
# Block disk

A volume is a disk of fixed size that takes space only for what is written. A plugin for [nbdkit](https://gitlab.com/nbdkit/nbdkit) offers it over NBD, which virtual machines and Linux can attach. Rust programs can open it directly.

To share files between hosts, use the [shared filesystem](filesystem.md). A disk has one user at a time.

## Create a disk

You need Linux, `nbdkit` and a running append service.

```sh
sudo apt-get install nbdkit
cargo build --release --locked -p append-nbdkit
install -d -m 700 .local/nbd

nbdkit -f -t 16 -U "$PWD/.local/nbd/disk.sock" \
  "$PWD/target/release/libappend_nbdkit.so" \
  endpoint=http://127.0.0.1:8787 allow-http=true volume=disk-1 create-size=1G
```

Leave out `create-size` to open the disk again. The size must be a multiple of 4 KiB.

## Attach it

For a virtual machine, use the socket as the address of a disk:

```sh
qemu-system-x86_64 -m 2G \
  -drive "file=nbd+unix:///?socket=$PWD/.local/nbd/disk.sock,format=raw,if=virtio"
```

To use it on a Linux host, attach it with `nbd-client`, then format and mount it like any disk:

```sh
sudo modprobe nbd
sudo nbd-client -unix "$PWD/.local/nbd/disk.sock" /dev/nbd0
sudo mkfs.ext4 /dev/nbd0
sudo mount /dev/nbd0 /mnt
```

## Options

| Option | Default | Use |
| --- | --- | --- |
| `volume` | Required | The name of the disk |
| `namespace` | `nbd` | Keeps groups of disks apart |
| `create-size` | None | Creates a new disk of this size |
| `cache` | `64M` | Memory for data that was read |
| `batch-us` | `200` | How long to collect writes before a commit, in microseconds |

Set `APPEND_BEARER_TOKEN` if the append service needs a token. Leave out `allow-http` when you use HTTPS.

## Move a disk to another host

Unmount it, stop nbdkit, and start it on the other host. If the first one is still running, the second takes over, and the next write of the first fails. The first can still show old data until then, so always stop it.

## Limits

- Data that was overwritten or discarded stays in the append service.
- Opening a disk reads the history of its changes, so an old and busy disk opens slowly.
- The append service must accept appends of 4 MiB, which the default allows.

The [reference](../crates/append-nbd/README.md) has the Rust API and the recovery rules.
