---
title: Choose where data is saved
description: Pick between memory, one machine, three machines and cloud storage.
---
# Choose where data is saved

When you save something, the proxy replies “saved”. You decide what that means: on a disk, on several disks, or in your cloud storage. The closer the place, the faster the reply.

## Which one is for me?

| You want | Choose |
| --- | --- |
| To try things out | [Memory](#memory) |
| Fast replies from one machine | [One machine](#one-machine) |
| To keep going when a machine breaks | [Three machines](#three-machines) |
| The simplest setup with real data | [Cloud storage](#cloud-storage) |
| To save lots of small changes | [Cloud storage, grouped](#cloud-storage-grouped) |

Your programs work the same way with each. Pick one before you store real data, because each keeps its own storage.

The commands below use the bucket and keys from [Get started](getting-started.md#5-connect-your-cloud-storage). `--prefix` names the folder in the bucket. Use a new name for each setup.

## Memory

```sh
target/release/append-proxy --memory
```

For practice and tests. Data is gone when you stop the program.

## One machine

```sh
target/release/append-proxy --ssd-dir .local/data --prefix one-machine
```

Each change is saved on this machine's disk, and then copied to the cloud in the background. Data stays through restarts and power cuts. Keep the folder `.local/data`: it holds the newest changes until they are in the cloud.

## Three machines

Each change is saved on at least two of three disks before you get the reply. If one machine breaks, the other two carry on with everything.

To try it on one computer, open three terminals. Paste this into each:

```sh
export APPEND_PREFIX=three-machines APPEND_RAFT_TOKEN=choose-a-password
peers=1=http://127.0.0.1:8787,2=http://127.0.0.1:8788,3=http://127.0.0.1:8789
```

Then start one in each:

```sh
target/release/append-proxy --ssd-dir .local/voter-1 --node-id 1 --raft-peers "$peers" --listen 127.0.0.1:8787
```

```sh
target/release/append-proxy --ssd-dir .local/voter-2 --node-id 2 --raft-peers "$peers" --listen 127.0.0.1:8788
```

```sh
target/release/append-proxy --ssd-dir .local/voter-3 --node-id 3 --raft-peers "$peers" --listen 127.0.0.1:8789
```

Send your requests to any of the three. For real machines, the [cloud setups](deploy.md) do all of this for you.

Each machine always keeps its own number and its own disk. Decide on three machines at the start, because the group stays the same for its whole life.

## Cloud storage

```sh
target/release/append-proxy --prefix cloud
```

Each change is in your cloud storage before you get the reply. There is nothing to look after on the machine. Start more copies of the program whenever you want. They all work with the same data.

## Cloud storage, grouped

```sh
target/release/append-proxy --shared-wal --prefix grouped --max-inflight 128
```

The proxy collects changes for 5 thousandths of a second and saves them together. In our test, that saved 5.5 times as many changes per second with 97% fewer uploads.

It also lets you [watch new data arrive live](shared-log.md).

Engineers find the details in the [technical reference](../docs/local-tier.md).
