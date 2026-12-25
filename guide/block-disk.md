---
title: Virtual disk
description: Give a virtual machine or Linux computer a disk stored through S3 Append Proxy.
---
# Virtual disk

Create a disk of any size and attach it to a virtual machine or a Linux computer. It behaves like a normal disk, and its contents are kept in the append service.

A disk belongs to one machine at a time. To share files between machines, use the [shared folder](filesystem.md).

## 1. Build it

You need Linux. In the `s3-append-proxy` folder from [Get started](getting-started.md):

```sh
sudo apt-get install nbdkit
cargo build --release --locked -p append-nbdkit
```

## 2. Create a disk

Start the append service as in [Get started](getting-started.md). Then create a 1 GB disk called `disk-1`:

```sh
install -d -m 700 .local/nbd
nbdkit -f -t 16 -U "$PWD/.local/nbd/disk.sock" \
  "$PWD/target/release/libappend_nbdkit.so" \
  endpoint=http://127.0.0.1:8787 allow-http=true volume=disk-1 create-size=1G
```

Leave this running while you use the disk. To open the same disk later, use the same command without `create-size=1G`.

## 3. Attach it

To a virtual machine with QEMU:

```sh
qemu-system-x86_64 -m 2G \
  -drive "file=nbd+unix:///?socket=$PWD/.local/nbd/disk.sock,format=raw,if=virtio"
```

To this Linux computer. `mkfs` prepares a new, empty disk, so run it only once:

```sh
sudo apt-get install nbd-client
sudo modprobe nbd
sudo nbd-client -unix "$PWD/.local/nbd/disk.sock" /dev/nbd0
sudo mkfs.ext4 /dev/nbd0
sudo mount /dev/nbd0 /mnt
```

Your disk is now at `/mnt`.

## Move it to another machine

1. Unmount the disk and stop `nbdkit` on the old machine.
2. Start `nbdkit` on the new machine with the same disk name, without `create-size`.

## Settings

| Setting | What it does |
| --- | --- |
| `cache=256M` | Keeps more recently read data in memory. The normal size is 64 MB |
| `endpoint=https://ADDRESS` | Uses another append service. Remove `allow-http=true`, and set its token in `APPEND_BEARER_TOKEN` |

Engineers find every detail in the [technical reference](../crates/append-nbd/README.md).
