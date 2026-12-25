---
title: Kafka
description: Run Kafka 4.4.0 brokers whose logs are stored through S3 Append Proxy.
---
# Kafka

The gateway runs Kafka 4.4.0 brokers and controllers and stores what they write in the append service. Clients connect as to any Kafka. The files on the broker are only a cache, which a new broker rebuilds.

## Start

You need JDK 17 or newer, Python 3.11 or newer, Rust, curl, patch and GNU tar.

```sh
cargo build --release --locked -p append-proxy
kafka/build
kafka/serve broker-1 --create --cache-dir .local/kafka-cache \
  -- --ssd-dir .local/kafka-ssd --allow-retire
```

This is one node that is both broker and controller. The part after `--` starts an append service in the same process. Leave out `--create` from the second start on.

Send and read two records:

```sh
export KAFKA_HOME="$(kafka/fetch)"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 \
  --create --topic events --partitions 4 --replication-factor 1
printf 'one\ntwo\n' | "$KAFKA_HOME/bin/kafka-console-producer.sh" \
  --bootstrap-server 127.0.0.1:9092 --topic events
"$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server 127.0.0.1:9092 \
  --topic events --from-beginning --max-messages 2
```

## Use replicated storage

Start [three voters](storage-modes.md#replicated-ssd), then give the gateway the address of two of them. It switches if one fails.

```sh
kafka/serve broker-1 --create --cache-dir .local/kafka-cache \
  --endpoint http://127.0.0.1:8787 --endpoint http://127.0.0.1:8788 --allow-http
```

Two kinds of replication are now at work. The voters protect the stored data. Kafka's own replication factor decides if another broker can take over right away. With a replication factor of 1, a topic is offline while its broker restarts, but loses nothing.

## Configure

Pass a normal Kafka properties file with `--config`, for listeners, TLS, SASL, quotas and retention. The default file, [`single-node.properties`](../kafka/single-node.properties), is for development on one machine.

- Give each node its own journal name, such as `broker-1`, and its own `node.id`.
- For several nodes, use the same `--cluster-id` and `--initial-controllers` on the first controllers, and `--no-initial-controllers` on nodes that join later.
- Do not set `log.dirs` or `metadata.log.dir`. The gateway does.
- The cache must have room for all replicas on the node.

`kafka/serve --help` lists every option.

## Shorten restarts and free space

A restart replays the node's journal. Write a checkpoint from time to time, with Kafka stopped and the append service running:

```sh
kafka/serve broker-1 --checkpoint --endpoint http://127.0.0.1:8787 --allow-http
kafka/serve broker-1 --collect --endpoint http://127.0.0.1:8787 --allow-http
```

The first command stores a checkpoint. The second removes the history before it and needs `--allow-retire` on the append service. If the append service runs inside the gateway, replace the endpoint with `--` and its options. Use the same `--config` and `--data-dirs` as usual.

## What to expect

All 77 broker APIs offer the same versions as a stock broker. Tests with the Java client and librdkafka cover transactions, consumer groups, compaction and TLS with SASL.

On one four-CPU machine that also ran the storage, one producer reached 15,500 records of 1 KiB per second with all replies confirmed by the voters. At 2,000 per second, the median was 8 ms. Later changes made it faster, which these numbers do not include.

The [reference](../kafka/README.md) has the recovery model, cluster setup and all measurements.
