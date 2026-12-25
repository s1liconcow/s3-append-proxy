---
title: Kafka
description: Run Kafka message streams that are stored through S3 Append Proxy.
---
# Kafka

Kafka carries messages between systems. One program sends “order 1001 was paid”, and the warehouse, the mailer and the statistics each pick it up in their own time. Messages stay in order and can be read again.

This is the real Kafka 4.4 with its messages kept in the append service. Your existing Kafka apps and libraries work with it.

## 1. Build it

You need Linux with Java 17 or newer, Python 3.11 or newer, curl and patch. In the `s3-append-proxy` folder from [Get started](getting-started.md):

```sh
cargo build --release --locked -p append-proxy
kafka/build
```

## 2. Start it

```sh
kafka/serve broker-1 --create --cache-dir .local/kafka-cache \
  -- --ssd-dir .local/kafka --allow-retire
```

`broker-1` is the name of this server. `--create` is for the first start. Leave it out from then on. Everything after the lone `--` says [where the data is saved](storage-modes.md).

## 3. Send and read messages

In a second terminal, create a stream called `events`:

```sh
export KAFKA_HOME="$(kafka/fetch)"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --create --topic events
```

Send two messages:

```sh
printf 'one\ntwo\n' | "$KAFKA_HOME/bin/kafka-console-producer.sh" \
  --bootstrap-server 127.0.0.1:9092 --topic events
```

Read them:

```sh
"$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server 127.0.0.1:9092 \
  --topic events --from-beginning --max-messages 2
```

## Connect to an append service

Give Kafka the address of a running service, for example from a [cloud setup](deploy.md):

```sh
export APPEND_BEARER_TOKEN=TOKEN
kafka/serve broker-1 --create --cache-dir .local/kafka-cache --endpoint https://ADDRESS
```

The files on the Kafka machine are only working copies. On a new machine, start the same name without `--create`, and Kafka rebuilds them.

## Change the settings

Kafka's own settings go in a file, with `--config my-kafka.properties`. Start with a copy of [`single-node.properties`](../kafka/single-node.properties). There you set the address that other computers use, passwords, encryption and how long messages are kept.

To run several Kafka servers together, follow the [cluster instructions](../kafka/README.md#cluster-configuration).

## Tidy up

Now and then, tidy up so that Kafka starts quickly and uses less space. Stop Kafka, then run these two commands with the same options after `--` as before:

```sh
kafka/serve broker-1 --checkpoint --cache-dir .local/kafka-cache -- --ssd-dir .local/kafka --allow-retire
kafka/serve broker-1 --collect -- --ssd-dir .local/kafka --allow-retire
```

The first saves a compact copy. The second removes what the copy replaces. Then start Kafka again.

Engineers find every detail in the [technical reference](../kafka/README.md).
