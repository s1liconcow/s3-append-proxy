---
title: Keep it running
description: Security, settings, cleanup, updates and fixes for S3 Append Proxy.
---
# Keep it running

## Keep it private

- **Set a token.** Put a long password in `APPEND_BEARER_TOKEN`. The proxy asks for it before it accepts requests from other computers.
- **Share the token only with your own programs.** It opens every file.
- **Use encryption.** Place a load balancer or web server with HTTPS in front. The [cloud setups](deploy.md) include it.

To create a token:

```sh
openssl rand -hex 32
```

## Settings

Add these to the command that starts the proxy:

| Setting | What it does | Normal value |
| --- | --- | ---: |
| `--max-append-bytes` | Largest single addition | 8 MB |
| `--max-entries` | Additions per file | 4,096 |
| `--max-inflight` | Requests at the same time | 16 |
| `--local-state-bytes` | Disk or memory space for each part of the data | 64 MB |

Sizes are in bytes: 1 GB is `1073741824`. For a busy service, start with `--max-inflight 128 --local-state-bytes 1073741824`. When several machines work together, give them all the same settings.

`target/release/append-proxy --help` lists every setting.

## Free up space

**Redis** and the **live event log** clean up by themselves. **Kafka** has [two commands](kafka.md#tidy-up) for it.

**Cloud storage mode** has a cleanup command too. First, see how much it can remove:

```sh
target/release/append-proxy --prefix my-files --collect-segments
```

Then **stop every program that uses this folder** and remove it:

```sh
target/release/append-proxy --prefix my-files --collect-segments --apply-offline
```

If your bucket has a rule that deletes old files automatically, exclude the proxy's folder.

## Update

Get the new version and build it:

```sh
git pull
cargo build --release --locked -p append-proxy
```

Then restart the proxy. With three machines, restart one, wait until it answers, and go on to the next. The [cloud setups](../deploy/README.md#operate) have a command for this.

## Check that it is running

```sh
curl http://127.0.0.1:8787/healthz
```

The answer is `{"status":"ok"}`.

## Fix a problem

| You see | What to do |
| --- | --- |
| `a bearer token is required when binding beyond loopback` | Set `APPEND_BEARER_TOKEN`, then start again |
| Many replies with 503 | Raise `--max-inflight`. With three machines, check that at least two are running |
| Reply 507 | Raise `--local-state-bytes`, or `--max-entries` if the file is full. Check that the cloud storage is reachable |
| Reply 409 every time | The file grew. Ask for its size and go on from there |
| Reply 502 | Check the bucket name, region and keys |
| A machine does not start after `--prepare` | Give it back its own disk |
| `address already in use` | The proxy is already running, or another program uses the port. Add `--listen 127.0.0.1:8790` |

To see more of what the proxy is doing, put `RUST_LOG=debug` in front of the start command.

Still stuck? [Ask on GitHub](https://github.com/s1liconcow/s3-append-proxy/issues).
