---
title: Shared folder
description: Open the same folder on many computers, stored in your cloud storage.
---
# Shared folder

Open one folder on as many computers as you like. Save a file on one, and it is there on all the others right away. Your programs use it like any other folder.

It works on Linux and on Macs with macOS 26 or newer.

## 1. Build it

In the `s3-append-proxy` folder from [Get started](getting-started.md):

```sh
cargo build --release --locked -p append-proxy -p append-fs -p append-fs-client -p append-fs-preload
export PATH="$PWD/target/release:$PATH"
```

## 2. Open a folder

```sh
mkdir -p /tmp/team
s3afs serve --volume team --create --mount /tmp/team \
  -- --ssd-dir .local/team --bucket my-bucket --prefix team
```

`team` is the name of your shared folder, and `/tmp/team` is where it appears on this computer. Everything after the lone `--` says [where the data is saved](storage-modes.md).

Now use it:

```sh
echo 'ready' > /tmp/team/status
cat /tmp/team/status
```

On a Mac, the system asks once if your app may use network folders. Choose Allow.

## 3. Open it on another computer

All computers need to reach the same append service. The [cloud setups](deploy.md) give you one, with an address and a token. On each computer:

```sh
export S3AFS_PROXY=https://ADDRESS S3AFS_PROXY_TOKEN=TOKEN
s3afs serve --volume team --create --mount /tmp/team
```

They find each other by themselves.

## Other ways to open it

| Way | When to use it |
| --- | --- |
| A normal folder, with `--mount` | Almost always |
| A network drive (NFS), with `--nfs 127.0.0.1:2049` | For devices where you cannot install the program |
| Web requests, with `--http 127.0.0.1:9000` | For scripts and web apps |
| Inside one program, with `--socket /tmp/s3afs.sock` | For containers that cannot open folders |
| From C or Rust code | For your own software |

You can turn on several at once. They all show the same files.

### With web requests

```sh
files=http://127.0.0.1:9000/fs/v1/files
curl -X POST "$files/logs?op=mkdir"
curl -T report.csv "$files/logs/report.csv"
curl "$files/logs/report.csv"
curl "$files/logs/"
curl -X DELETE "$files/logs/report.csv"
```

These make a folder, upload a file, read it, list the folder and delete the file. Set `S3AFS_HTTP_TOKEN` to ask for a password.

### As a network drive on Linux

```sh
mount -t nfs -o vers=3,tcp,nolock,port=2049,mountport=2049,mountproto=tcp 127.0.0.1:/ /mnt/team
```

### Inside one program

```sh
S3AFS_ROOT=/team S3AFS_SOCKET=/tmp/s3afs.sock \
  LD_PRELOAD=$PWD/target/release/libs3afs_preload.so ls /team
```

## Make it faster

Two settings speed things up:

```sh
s3afs serve --volume team --mount /tmp/team --max-staleness-ms 50 --writeback
```

- `--max-staleness-ms 50` lets a computer show what it saw up to a twentieth of a second ago.
- `--writeback` saves in the background, within about a second. A program that asks for a file to be saved right away still gets that.

In our test, writing large files became three times as fast and small reads eight times as fast.

## Check your files

```sh
s3afs info --volume team
s3afs check --volume team --data
```

The first shows how much is stored. The second reads every file and confirms that it is intact.

Engineers find every guarantee and option in the [technical reference](../docs/filesystem.md).
