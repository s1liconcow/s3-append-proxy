# Kafka gateway on s3-append and Raft

The gateway serves the Apache Kafka **4.4.0** broker and controller protocols. It embeds the release's request handlers, KRaft controller, replica manager, group coordinators and transaction coordinator. Its storage integration submits Kafka record batches, log lifecycle operations and recovery metadata directly to s3-append. Clients connect over ordinary Kafka TCP listeners. The gateway runs as an unprivileged process.

## Run a gateway

Use a JDK 17 or newer, Python 3.11+, the workspace Rust toolchain, curl, patch and GNU tar. Build from the repository root. The build checks the SHA-512 hashes of the Kafka binary and source releases, compiles the storage hooks with Java and a pinned Scala 2.13.18 compiler, and builds the Rust journal worker.

```sh
cargo build --release --locked -p append-proxy
kafka/build
```

For a replicated deployment, start the append service with **three SSD-backed Raft voters**, an S3 bucket, a shared archive prefix and the peer authentication token. Use the same public API bearer token on all public voters. The instructions include commands for a local three-voter cluster. [Raft voter configuration](../docs/local-tier.md#ha-with-independently-replicated-shards)

With those voters listening on loopback, the following command creates one combined Kafka broker/controller. Provide the public append token through `APPEND_BEARER_TOKEN` when the append API requires authentication.

```sh
kafka/serve broker-1 --create --cache-dir .local/kafka-cache \
  --endpoint http://127.0.0.1:8787 --endpoint http://127.0.0.1:8788 --allow-http
```

The first conditional journal append creates the node. To reopen it, repeat the command without `--create`. Supply HTTPS origins for network deployments. With several endpoints, the gateway waits up to 30 seconds for the voters to elect a leader after they lose theirs. Then it stops. A single append endpoint also works. Its configured storage mode determines the durability of receipts. For example, an unreplicated development instance can run with `target/release/append-proxy --ssd-dir .local/dev-ssd --listen 127.0.0.1:8787`.

Use a standard client against the default loopback listener.

```sh
export KAFKA_HOME="$(kafka/fetch)"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 \
  --create --topic events --partitions 4 --replication-factor 1
printf 'one\ntwo\n' | "$KAFKA_HOME/bin/kafka-console-producer.sh" \
  --bootstrap-server 127.0.0.1:9092 --topic events
"$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server 127.0.0.1:9092 \
  --topic events --from-beginning --max-messages 2
```

### Storage inside the gateway

The gateway can run the append service itself. Its commits then need no connection. In local tests this raised producer throughput by 0 to 60%, depending on the workload. Give the options of `append-proxy` after `--`, in place of `--endpoint`:

```sh
kafka/serve broker-1 --create --cache-dir .local/kafka-cache \
  -- --ssd-dir .local/kafka-ssd --allow-retire
```

- The service listens at its `--listen` address, 127.0.0.1:8787 by default. Other programs can use the storage there, and a replacement gateway can take over the journal.
- Kafka and the service start and stop together. Stopping the gateway also takes the storage away from other programs. With `--memory` it discards the data.
- Data in `--ssd-dir` that is not yet in the bucket stays on the disk when the gateway stops. The next start continues the upload.
- With `--raft-peers`, the gateway is one of the voters. At startup and after the loss of a leader it waits up to 30 seconds for the voters to elect one. Then it stops.
- `--checkpoint` and `--collect` take the same options after `--` while the gateway is stopped.
- An existing journal works in either setup. Stop the separate `append-proxy` before giving its directory to the gateway.

## Cluster configuration

Pass `--config server.properties` for Kafka listener addresses, advertised listeners, TLS, SASL, authorizers, quotas, replication, retention and coordinator settings. Give each Kafka node a distinct journal name and node ID. For a dynamic multi-node KRaft cluster, format each founding controller with the same `--cluster-id` and `--initial-controllers` list. Use `--no-initial-controllers` when formatting a new node joining a cluster. Static voter configurations use `--static-quorum` at format time. `kafka/serve --help` lists the options.

The gateway owns `log.dirs` and `metadata.log.dir`. Each launch materializes the node in a fresh private directory below `--cache-dir`. `--data-dirs N` creates N Kafka replica directories. Keep N and the node ID consistent when reopening. Kafka directory IDs persist in the journal, and `DescribeLogDirs` returns the paths for the running instance. Size the cache filesystem for all current replicas, indexes and replay scratch space. A normal shutdown removes the projection. A hard kill can leave an unused `kafka-gateway-*` directory, which can be removed after confirming that its process has stopped.

Kafka replication factor and `min.insync.replicas` control broker failover. The append voter majority controls storage durability. Each replica commits to its own node journal. The supplied single-node Kafka configuration is for development. The three-broker test shows dynamic KRaft initialization, RF 3, `min.insync.replicas=2`, leader failure and replica rejoin. [Cluster integration test](tests/broker_integration.py)

## Write, fetch and recovery paths

- **Produce.** Kafka assigns offsets and validates batches, compression, producer epochs and sequences. At `FileRecords.append`, the gateway submits the serialized Kafka batches and logical segment positions. The append is published before Kafka advances the segment's visible size. The same path covers follower replicas, KRaft metadata, offsets, transaction markers and internal topics.
- **Group commit.** Independent storage callers share a bounded queue and can commit together. The partitions of one produce request are appended at the same time, up to 65 at once, so that they share commits. Each append still returns only after its own commit. When a full group is waiting, the gateway sends it to the worker early. The worker receives and hashes it while the previous group commits, and publishes it afterwards. The Rust worker pools HTTP connections, keeps a successful voter endpoint and uses the expected journal offset for every publication. Inline groups take one conditional append. Larger groups make one conditional reservation, stage immutable chunks concurrently, then publish the group with a second conditional append. Large snapshots and oversized record batches can stage in pieces and become visible together.
- **Fetch.** Kafka serves indexed segment reads from the local projection and can use its native file-to-socket transfer on plaintext connections. Fetching, cleaning and replication all consume the same Kafka batch bytes.
- **Recovery.** A node restores the latest checksummed checkpoint and replays later journal pages before opening its listeners. A journal without a checkpoint replays from its first page. The history includes segment creation, appends, truncations, compaction swaps, directory moves, producer snapshots, topic IDs, checkpoints, KRaft votes and snapshots. Kafka regenerates the offset and time indexes. The gateway validates the recovered format, then conditionally claims the next journal position. A displaced writer's next new publication fails. Retries of an ambiguous network reply reuse the original intent and bytes.
- **Acknowledgements.** With replicated s3-append, a successful storage publication has a Raft majority SSD commit. S3 archival runs asynchronously. Kafka applies the client's requested `acks` and ISR policy on top. `acks=0` retains its one-way Kafka semantics. An unresolved storage publication stops the gateway so its local state cannot advance independently.

Each node uses `kafka/gateway/v1/<name>/`. Journal pages rotate after 128 frames. Kafka retention and compaction remove records from the live log. A gateway checkpoint captures the files that survive those operations. Cold recovery reads the latest checkpoint and replays subsequent groups. The cache directory is disposable. The voters' SSD directories and cluster configuration are durable infrastructure. [Append storage and recovery model](../docs/local-tier.md)

Existing Kafka NBD volumes have a different format. The previous launcher remains available as `kafka/serve-nbd` for reopening them. A new gateway starts with its own journal namespace.

## Checkpoint and collect a node journal

Upgrade the Kafka gateways, replay tools and append voters that share the journal before writing with this version. The reader accepts existing v1 journals. New large groups record a chunk reservation before uploading their bytes. A checkpoint records file contents, modification times, empty directories and the Kafka metadata needed to reopen the node.

Stop the Kafka node and its replay readers. Leave the append service running. Use the node's usual name, configuration and number of data directories. Allow temporary cache space for the recovered files and a checkpoint copy. Run the following commands against the node's authoritative append endpoint.

```sh
kafka/serve broker-1 --checkpoint --config kafka/single-node.properties --data-dirs 1 \
  --endpoint http://127.0.0.1:8787 --allow-http
kafka/serve broker-1 --collect --endpoint http://127.0.0.1:8787 --allow-http
```

The first command reads back the staged checkpoint, checks its SHA-256 and seals the observed tail with a conditional append. It publishes the recovery index last. A writer advancing the tail invalidates a stale checkpoint. A crash before publication leaves the previous recovery path usable.

The second command requires `--allow-retire` on the append service, including forwarding voters. It verifies the current checkpoint before retiring covered pages, obsolete snapshots and registered chunks. A permanent marker fences delayed uploads to a retired name. Rerun the command after interruption. SSD retirement returns payload space to the shard quota and to SQLite for reuse. SQLite files can retain their high-water size.

For an S3-backed tier, run `--collect` against the voters first, then against a direct S3-mode append proxy configured for the same archive. Each store verifies its own checkpoint. Outstanding archive writes can require a retry while the drain catches up. The archive keeps immutable payloads until the prefix-wide offline segment sweep. After the sweep, restart the voters and reopen Kafka with its usual command. [Archive sweep commands](../docs/s3-semantics.md#offline-segment-garbage-collection)

Checkpoint indexes and retirement markers persist. Published legacy blob references can be collected. A staged Kafka chunk from a pre-upgrade crash may have no journal record identifying its virtual object. Such chunks remain in storage.

## Compatibility and performance

The broker matched all **77** API keys and **285** advertised key/version pairs of a stock 4.4.0 broker. The controller matched all **42** keys and **118** pairs of the reference controller. The differential tests also compared **91 broker** and **23 controller** version-specific request cases. The produce/fetch corpus writes and reads real records at every version supported by the 4.4.0 schemas. The upstream protocol serialization, message and API-key suites passed all 137 tests against the gateway classpath. Additional live cases compare encoded response bodies for administrative and coordinator requests. Apache's broker advertises Produce v0–2 for client negotiation and supports producing from v3.

End-to-end Java and librdkafka clients tested commit and abort, read-committed isolation, idempotent writes, binary records, headers, classic and consumer group protocols and committed offsets. A share group accepted one record and released another. After cold recovery it received the released record and a new record, preserving the earlier acknowledgement. Other tests exercised physical compaction, segment roll, large batches, DeleteRecords, replica-directory moves, topic deletion/recreation, authenticated TLS, SASL and read-only Kafka ACLs. A cold restore used a fresh gateway directory after a SIGKILL and restart of the append voters. A separate direct RustFS reader replayed the same journal bytes as the Raft service. The measured coverage establishes release negotiation and these behaviors. Exhaustive behavioral equivalence across all request inputs, timings, configurations and future Kafka releases remains unverified.

The figures below predate appending the partitions of a request together, which raised throughput of the default producer 1.4 to 1.7 times in local tests and 2.4 to 3.3 times with 64 partitions.

On one Linux host with a four-CPU quota, a single Kafka broker and three append voters shared the host with RustFS. The Java producer used four partitions, Kafka RF 1, idempotence, `acks=all`, 1 KiB uncompressed records, 128 KiB producer batches and 5 ms linger. The first 10% of each producer run was warmup. Latency includes producer queueing. Both topic end-offset totals matched after cold recovery.

| Offered load | Total records | Steady records/s | MiB/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Unlimited | 100,000 | 15,549 | 15.18 | 1,713 ms | 2,000 ms | 2,062 ms |
| 2,000 records/s | 50,000 | 1,998 | 1.95 | 8 ms | 15 ms | 30 ms |

A fresh consumer group read 100,000 records at **117.5 MiB/s** including its 415 ms group join. The fetch interval measured 234.8 MiB/s from the live local projection. These measurements cover the loopback deployment. [Recorded workload and results](../verification/evidence/kafka-gateway/qualification.json)

## Reproduce the checks

The integration test uses Docker for its disposable pinned RustFS instance, a JDK, Python and kcat. It starts an independent stock reference, three actual append voters and the gateway. It kills append voters and gateways only within that disposable cluster.

```sh
kafka/tests/gateway_units
python3 kafka/tests/checkpoints.py
python3 kafka/tests/broker_integration.py --benchmark 100000 --replication
python3 kafka/tests/security.py
python3 scripts/install-verifier.py
.tools/bin/verify-local run verify.kafka.json --out .verify/kafka-local \
  --runs 24 --steps 12 --seconds 120 --timeout 8 --seed 37
```

The bounded fault campaign drives the production journal worker and append HTTP service through lost receipts, refusal before publication, a kill after commit, cold reopen, writer takeover and inline/out-of-line groups. A seeded uncommitted receipt produced a one-action counterexample. The normal worker passed that retained scenario and all 24 traces with 288 actions and exact fresh-process replay. [Qualification results and fault evidence](../verification/evidence/kafka-gateway/qualification.json)
