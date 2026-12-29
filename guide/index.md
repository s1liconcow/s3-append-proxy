---
title: Guides
description: Step-by-step guides for everything you can run with S3 Append Proxy.
---
# Guides

S3 Append Proxy is a small program that sits between your software and your cloud storage. It lets you add to files that are already there. Shared folders, databases and message streams all run on top of it.

**New here?** Read [how it works](how-it-works.md) in two minutes, then [get started](getting-started.md).

**Is my data safe?** See [how we tested it](tested.md).

## Choose what to run

| You want to | Guide |
| --- | --- |
| Open the same folder on several computers | [Shared folder](filesystem.md) |
| Store carts, sessions, counters or queues | [Redis](redis.md) |
| Pass events between systems | [Kafka](kafka.md) |
| Give a program its own database | [Small database](key-value-and-sql.md) |
| Open one SQLite database from many computers | [SQLite](sqlite.md) |
| Collect events and watch them live | [Live event log](shared-log.md) |
| Speed up apps that already use S3 | [Faster S3](s3-gateway.md) |
| Give a virtual machine a disk | [Virtual disk](block-disk.md) |
| Store settings for Kubernetes and similar systems | [etcd](etcd.md) |
| Add to files from your own code | [Your own app](append-api.md) |

## Put it online

1. [Choose where your data is saved](storage-modes.md).
2. [Choose a cloud](deploy.md) and run the setup commands.
3. [Keep it running](operate.md): passwords, settings, updates and fixes.

The **Technical reference** in the menu is for engineers who want every detail.
