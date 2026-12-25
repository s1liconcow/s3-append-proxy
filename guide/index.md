---
title: Documentation
description: Guides for every interface, storage mode and deployment of S3 Append Proxy.
---
# Documentation

S3 Append Proxy is a service that adds an append operation to S3 and compatible object stores. Programs use it directly over HTTP, or through one of the systems built on it: a filesystem, Redis, Kafka, etcd, an SQL store or a disk.

A setup has two parts, and you choose each on its own:

1. **[A storage mode](storage-modes.md)** decides where data is when a write is confirmed: in memory, on an SSD, on several SSDs, or in the bucket.
2. **An interface** decides how your software connects. All interfaces work with the same append service.

New here? [Get started](getting-started.md) takes you from a clone to an append in your own bucket.

## Which interface do I need?

| You want to | Guide |
| --- | --- |
| Add bytes to an object from any language | [Append API](append-api.md) |
| Write many small events, and follow them live | [Shared log and live tail](shared-log.md) |
| Speed up software that already uses S3 | [S3 gateway](s3-gateway.md) |
| Share files between hosts | [Shared filesystem](filesystem.md) |
| Run Redis without managing its disk | [Redis](redis.md) |
| Run Kafka with disposable brokers | [Kafka](kafka.md) |
| Run etcd with its log on object storage | [etcd](etcd.md) |
| Keep a small transactional store without a database server | [Key-value and SQL](key-value-and-sql.md) |
| Attach a disk to a virtual machine | [Block disk](block-disk.md) |

## Running it for real

[Deploy](deploy.md) covers AWS, Google Cloud, Hetzner, Fly.io and Cloudflare. [Operate](operate.md) covers security, limits, errors, cleanup and upgrades.

The **Reference** section in the menu has the full detail behind each guide, such as commit protocols, every option and the test results. To see how an append commits step by step, try the [interactive explainer](../pages/).
