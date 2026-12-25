---
title: etcd
description: Run etcd 3.7.4 with its Raft log stored through S3 Append Proxy.
---
# etcd

`append-etcd` is etcd 3.7.4 with its log and snapshots in the append service. Use the etcd clients you have. A member can come back on another machine with nothing but its name.

## Start

You need Go 1.26.11, curl, sha256sum, tar and GNU patch, and a running append service.

```sh
etcd/build
target/release/append-proxy --ssd-dir .local/etcd-ssd &
target/release/append-etcd --endpoint http://127.0.0.1:8787 --allow-http \
  --journal member-a --create
```

`etcd/fetch` downloads the matching client tools and prints their directory:

```sh
export PATH="$(etcd/fetch):$PATH"
etcdctl put /example/message hello
etcdctl get /example/message
```

Clients connect to `127.0.0.1:2379`. Stop the server with Ctrl-C. Start it again with the same journal name and without `--create` to recover the member.

For production, use an append service with [three voters](storage-modes.md#replicated-ssd). Point the gateway at a load balancer in front of them so that it keeps working when one fails.

## Configure

Put etcd's own options after `--`, or name a `--config-file` there. TLS, users, quotas and advertised addresses work as usual.

```sh
target/release/append-etcd --endpoint https://append.example.com --journal node1 -- \
  --name node1 --listen-client-urls https://node1:2379 --advertise-client-urls https://node1:2379 \
  --cert-file server.crt --key-file server.key
```

- Set `APPEND_BEARER_TOKEN` if the append service needs a token.
- `--cache-dir` chooses where the working files go. They are rebuilt at each start.
- The gateway sets the data and WAL directories itself.

## One member or several

One member is enough to keep the data safe, because the storage is replicated below it. Requests fail while it restarts.

Run three members if etcd must stay available. Each has its own journal name and the same `--initial-cluster` list. The [reference](../etcd/README.md#membership-and-configuration) has a complete example with certificates.

Never run two processes with the same journal. If it happens, the older one fails its next write and stops.

## Limits

- **History is not removed yet.** etcd's compaction works for clients, but the old log stays in the append service. It uses space and makes restarts slower over time.
- Give the append service enough local space, with `--local-state-bytes`, for that history.

All 52 methods of the etcd services were compared with a stock server. [Tests and recovery model](../etcd/README.md)
