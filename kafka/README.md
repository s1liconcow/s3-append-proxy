# Apache Kafka on s3-append

Run unmodified Apache Kafka 4.4.0 with both its partition logs and KRaft metadata on s3-append. Producers, consumers, replicas and administrators connect to Kafka's normal TCP listeners. The storage exporter presents a sparse block device through NBD. A Linux filesystem on that device holds active segments, indexes, compacted topics, consumer offsets, transaction state and the controller log.

## Start a broker

Use Linux with the kernel NBD module, Java 17 or newer, Python 3.10 or newer for the launcher, the workspace Rust toolchain, system CA certificates, curl, sha512sum and tar. Install `nbdkit`, `nbd-client`, `e2fsprogs` and `util-linux`. The launcher runs Kafka and the exporter as the invoking user. It uses sudo for block-device and mount operations when required.

From the repository root, build the exporter and download the checksum-pinned Apache Kafka distribution.

```sh
cargo build --release --locked -p kafka-volume -p append-proxy
export KAFKA_HOME="$(kafka/fetch)"
sudo modprobe nbd
```

Start the append service in its own terminal. This example keeps a bounded local SSD staging area for a development cluster.

```sh
target/release/append-proxy --listen 127.0.0.1:8787 \
  --ssd-dir .local/kafka-stage --local-state-bytes 536870912
```

For direct object-store commits, configure the proxy's usual bucket and credentials and run it without a local tier. For background archiving, give the SSD tier a bucket. The local-only example stops admitting writes when its staging budget fills. [Append storage modes](../docs/local-tier.md)

Select an unused NBD device. The following command creates a new 4 GiB logical volume named `broker-1`, formats ext4, initializes a standalone KRaft cluster and listens on `127.0.0.1:9092`. The name is scoped to the append service's storage prefix. Creation requires a fresh name.

```sh
kafka/serve broker-1 --device /dev/nbd0 --create-size 4G \
  --endpoint http://127.0.0.1:8787 --allow-http
```

Use a standard Kafka client in another terminal.

```sh
export KAFKA_HOME="$(kafka/fetch)"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 \
  --create --topic events --partitions 3 --replication-factor 1
printf 'one\ntwo\n' | "$KAFKA_HOME/bin/kafka-console-producer.sh" \
  --bootstrap-server 127.0.0.1:9092 --topic events
"$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server 127.0.0.1:9092 \
  --topic events --from-beginning --max-messages 2
```

Ctrl-C or SIGTERM stops Kafka, unmounts the filesystem and disconnects NBD. To resume the same cluster, use the existing volume.

```sh
kafka/serve broker-1 --device /dev/nbd0 \
  --endpoint http://127.0.0.1:8787 --allow-http
```

## Cluster configuration

Pass `--config /path/to/server.properties` to use Kafka's listener, TLS, SASL, authorization, quota, replication and retention configuration. The launcher sets `log.dirs` and `metadata.log.dir` to directories on its mount. Use a distinct volume and node ID for each broker or controller. To initialize a multi-node cluster, pass its shared `--cluster-id` and Kafka's `--initial-controllers` or `--no-initial-controllers` as appropriate. The supplied single-node configuration binds loopback and uses replication factor one for internal topics.

Set `APPEND_BEARER_TOKEN` for an authenticated append endpoint. Use HTTPS for remote storage connections. The NBD Unix socket and mount point live in a private runtime directory. Broker client credentials are configured in Kafka.

For an existing VM or a separately managed mount, run the nbdkit plugin directly. The example opens an existing volume on a private Unix socket. QEMU can attach it as `nbd+unix:///?socket=/absolute/path/to/node.sock`. On the system mounting that disk, use `kafka/broker format MOUNT` once for a new filesystem and `kafka/broker start MOUNT` on each startup.

```sh
install -d -m 700 .local/kafka
nbdkit -f -t 16 -U "$PWD/.local/kafka/node.sock" \
  "$PWD/target/release/libkafka_volume.so" volume=broker-1 \
  endpoint=http://127.0.0.1:8787 allow-http=true
```

## Write, read and recovery behavior

The exporter combines concurrent block changes into groups of up to 128 requests or 4 MiB. Groups with up to 64 KiB of data commit their extent metadata and raw bytes in one conditional append. Larger groups first upload immutable data, then publish its extent map. A write completes when the chosen append service acknowledges the journal commit. Flush waits for admitted writes, and FUA writes use the same write-through path. Kafka's producer acknowledgments retain Kafka's own replication and filesystem flush semantics.

A writer takes ownership by appending a fence at the next journal offset. Each retry uses the same request ID, offset and bytes. On an unresolved write or a conflicting publication, the exporter fails subsequent I/O. A fresh exporter replays committed records and claims a new position. Stop the old filesystem user before moving a volume between hosts. A process holding cached reads can observe its previous view until it attempts a conflicting write.

Reads pin live extents, fill holes with zeroes and fetch independent blobs concurrently. A bounded FIFO cache holds recent payloads. `--cache` defaults to `64M`. `--batch-us` defaults to 200 microseconds of collection time for a partially filled group. A value of zero drains work already queued. Each volume has one ordered journal. Separate Kafka nodes have independent journals.

Journal objects roll every 64 commits. Size proxy limits for 4 MiB data appends, journal frames up to 80 KiB and at least 64 receipts per journal object. Volume geometry is fixed at creation. The live extent index consumes RAM proportional to fragmentation. Cold open scans journal history, including inline payloads, and loads larger data blobs on demand. Kafka deletion, compaction and filesystem discard free logical space. Historical physical objects and uploads from interrupted writes remain in the append backend. Long-running storage cost and cold-open time depend on total write history.

## Compatibility and performance evidence

Both listeners advertised the same ranges as a stock Apache Kafka 4.4.0 reference with the same roles and features. The broker matched 77 of 77 API keys (285 API-key/version pairs). The KRaft controller matched 42 of 42 keys (118 pairs). Several keys appear on both listeners. These counts measure negotiation. The live tests exercised representative request behavior as follows.

| Workload | Observed result |
| --- | --- |
| Topic administration | Compacted-topic creation, duplicate-create error, partition expansion, configuration lookup and log end offsets |
| Producers and consumers | Idempotent Zstandard-compressed transactions, commit and abort, headers, offsets, read-committed isolation and both classic and consumer group protocols |
| Independent client | librdkafka produced and refetched a binary value, and independently checked the Java producer’s committed record and aborted transaction |
| Recovery | A new exporter and append proxy reopened the volume from a real RustFS bucket. Client records, transaction visibility, topic metadata and group offsets survived |
| Replication | Three brokers on separate append volumes. A partition with replication factor three and minimum ISR two continued accepting writes after the leader was killed. The restarted broker rejoined the ISR and both records were readable |
| Storage faults | Real NBD requests exercised page rollover, overlapping extents, discard, cold reads, concurrent FUA writes, failures before publication, lost replies and stale-writer fencing |

The end-to-end producer run used a software-emulated Linux guest with two virtual CPUs, a single broker, four partitions, replication factor one, the default Kafka flush policy, 1 KiB uncompressed records, idempotence, `acks=all`, 128 KiB batches and 5 ms linger. The Java producer ran on the host. The append proxy committed directly to a local RustFS 1.0.7 bucket. The first 10% of each run was warmup. End offset totals matched the record counts.

| Offered load | Total records | Steady-state records/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Unlimited | 100,000 | 11,172 | 2,262 ms | 2,934 ms | 3,160 ms |
| 2,000 records/s | 40,000 | 1,998 | 7 ms | 22 ms | 44 ms |

The latency measurements include producer queueing. Direct AWS S3 latency, native hardware capacity and exhaustive behavior across every request version require separate qualification. [Recorded results and API ranges](../verification/evidence/kafka/qualification.json)

Reproduce a workload against a running cluster. The tool creates a fresh topic and leaves it available for subsequent reads. `--flush-messages` sets a stricter Kafka flush interval for a separate experiment.

```sh
python3 kafka/benchmark.py 127.0.0.1:9092 --records 100000
python3 kafka/benchmark.py 127.0.0.1:9092 --records 40000 --rate 2000
```

## Verification

Install `python3-libnbd` for the storage tests. The verify-local campaign runs the release exporter, libnbd and the real append HTTP service over an in-memory tier. Its independent byte array and journal observations check writes, retries, fencing and reopen. The 32 completed traces exercised 288 actions and all 32 replayed exactly. Removing the expected offset from a displaced writer's publication produced a durable fencing violation. The same nine-action scenario passed and replayed with the normal conditional write. [Campaign](../verification/evidence/kafka/campaign.json) · [Retained counterexample](../verification/evidence/kafka/fence-minimized.json) · [Regression](../verification/evidence/kafka/fence-regression.json)

```sh
/usr/bin/python3 kafka/tests/volume_io.py
python3 scripts/install-verifier.py
PATH=/usr/bin:$PATH .tools/bin/verify-local run verify.kafka-volume.json \
  --out .verify/kafka-local --runs 32 --steps 12 --seconds 90 --timeout 8 --seed 17
```

The broker integration test uses Docker for a disposable RustFS bucket, a JDK with javac, kcat and an unused Linux NBD device. It starts a reference broker and the public launcher, then compares both listeners and runs Java and librdkafka clients before and after a cold reopen.

```sh
python3 kafka/tests/broker_integration.py --device /dev/nbd0
```
