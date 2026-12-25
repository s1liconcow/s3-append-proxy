---
title: etcd
description: Run etcd with its data stored through S3 Append Proxy.
---
# etcd

etcd is a small, very reliable store for settings. Kubernetes and many other systems use it to remember what should be running. This is the real etcd 3.7 with its data kept in the append service. Your existing etcd tools work with it.

## 1. Build it

You need Linux with [Go](https://go.dev/dl/) 1.26.11, curl and patch. In the `s3-append-proxy` folder from [Get started](getting-started.md):

```sh
etcd/build
export PATH="$(etcd/fetch):$PATH"
```

## 2. Start it

Start the append service, then etcd in a second terminal:

```sh
target/release/append-proxy --ssd-dir .local/etcd
```

```sh
target/release/append-etcd --endpoint http://127.0.0.1:8787 --allow-http \
  --journal member-a --create
```

`member-a` is the name of this server. `--create` is for the first start. Leave it out from then on.

## 3. Use it

In a third terminal:

```sh
export PATH="$(etcd/fetch):$PATH"
etcdctl put /example/message hello
etcdctl get /example/message
```

## Move it to another machine

Stop etcd on the old machine. Start it on the new one with the same `--journal` name and the same append service, without `--create`. It rebuilds itself. Run one server per name.

## Change the settings

etcd's own settings go after a lone `--`. This lets other computers connect over an encrypted connection:

```sh
export APPEND_BEARER_TOKEN=TOKEN
target/release/append-etcd --endpoint https://ADDRESS --journal member-a -- \
  --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls https://my-server:2379 \
  --cert-file server.crt --key-file server.key
```

To keep etcd available while a machine restarts, [run three servers](../etcd/README.md#membership-and-configuration), each with its own name.

etcd keeps its full history. Give it room with `--local-state-bytes 1073741824` on the append service, which is 1 GB.

Engineers find every detail in the [technical reference](../etcd/README.md).
