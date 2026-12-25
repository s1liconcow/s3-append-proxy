---
title: Operate
description: Security, limits, settings, cleanup, upgrades and troubleshooting for S3 Append Proxy.
---
# Operate

## Security

- The service listens on `127.0.0.1` by default. For any other address it requires a token in `APPEND_BEARER_TOKEN`.
- The token gives access to every object. There are no separate users or permissions.
- The service speaks HTTP. Put a load balancer or proxy with TLS in front of it on any network that you do not fully trust.
- `APPEND_RAFT_TOKEN` protects the traffic between voters. Use a different value from the public token.
- Give the service only the bucket permissions it needs: read, write, list and delete within its prefix.

## Limits

| Limit | Default | Option |
| --- | ---: | --- |
| Size of one append | 8 MiB | `--max-append-bytes` |
| Appends to one object | 4,096 | `--max-entries`, up to 100,000. Not used by the bucket-only shared log |
| Requests at once | 16 | `--max-inflight` |
| Local space for each shard | 64 MiB | `--local-state-bytes` |
| Time for one append | 30 s | Fixed |
| Length of a key | 1,024 bytes | Fixed |

Use the same limits on every process that shares a prefix or a cluster. Raise `--local-state-bytes` for busy SSD deployments. The default is small.

## Settings

Common settings have an environment variable. `append-proxy --help` lists all options.

| Option | Variable |
| --- | --- |
| `--bucket` | `APPEND_S3_BUCKET` |
| `--endpoint` | `APPEND_S3_ENDPOINT` |
| `--region` | `AWS_REGION` |
| `--prefix` | `APPEND_PREFIX` |
| `--bearer-token` | `APPEND_BEARER_TOKEN` |
| `--raft-token` | `APPEND_RAFT_TOKEN` |
| `--shared-wal` | `APPEND_SHARED_WAL` |

Credentials for the bucket come from the standard AWS variables, web identity, or the role of the machine or container.

## Free space in the bucket

- **Direct S3** can leave unused segments, for example after two writers raced or an object was retired. The first command counts them, and the second deletes them:

  ```sh
  target/release/append-proxy --prefix "$APPEND_PREFIX" --collect-segments
  target/release/append-proxy --prefix "$APPEND_PREFIX" --collect-segments --apply-offline
  ```

  **Stop everything that uses the prefix before the second command.** It can otherwise delete data that is being written.

- **The shared log** cleans up by itself. Old records only go away with [retention](shared-log.md#keep-only-recent-records).
- **Redis** removes its old history if the service runs with `--allow-retire`. **Kafka** needs [two commands](kafka.md#shorten-restarts-and-free-space).
- **The filesystem, etcd and disks** do not return space to the bucket yet.

If the bucket has versioning, deleted data stays until a lifecycle rule removes old versions. Never let a lifecycle rule expire current objects in the prefix.

## Upgrade

Upgrade every process that shares a prefix, a cluster or a volume before you use a new feature. Go one at a time, and wait until each serves again.

When the prefix was written by a version without [paged manifests](../docs/s3-semantics.md#upgrades), start new processes with `--flat-manifests` until all are upgraded.

## Troubleshooting

| You see | Likely cause |
| --- | --- |
| `a bearer token is required when binding beyond loopback` | Set `APPEND_BEARER_TOKEN`, or listen on `127.0.0.1` |
| Many 503 replies under load | More requests than `--max-inflight`. Raise it, and retry with a short wait |
| 503 from a cluster | A leader is being elected, or fewer than two of three voters run |
| 507 and `manifest_full` | The object has all the appends it can hold, or `--local-state-bytes` is used up because the bucket cannot keep up |
| 409 on every append | The offset is old. Read the length with `HEAD` and continue from there |
| 502 | The bucket gave an unexpected answer. Check the log, the credentials and that nothing else writes to the prefix |
| A voter refuses to start after `--prepare` | It does not have the disk it had before. Give it back its disk. Do not start it with an empty one |
| Reads are slow for large objects of tiny appends | Each append is stored and read on its own. Send larger appends, or use the shared log, which combines them |

Use `/healthz` for load balancer checks. It shows that the process answers, not that the bucket is reachable. `RUST_LOG=debug` makes the log more detailed.
