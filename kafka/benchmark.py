#!/usr/bin/env python3
"""Run Kafka's producer benchmark and verify every partition's end offset."""
import argparse
import csv
import os
from pathlib import Path
import subprocess
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bootstrap")
    parser.add_argument("--kafka-home", type=Path, default=os.environ.get("KAFKA_HOME"))
    parser.add_argument("--topic", default="append-bench-" + uuid.uuid4().hex[:12])
    parser.add_argument("--records", type=int, default=100_000)
    parser.add_argument("--bytes", type=int, default=1024)
    parser.add_argument("--rate", type=int, default=-1, help="Target records/s, -1 for unlimited")
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--replicas", type=int, default=1)
    parser.add_argument("--consume", action="store_true", help="Also measure a complete Kafka consumer read")
    parser.add_argument("--batch-bytes", type=int, default=131072)
    parser.add_argument("--flush-messages", type=int, help="Override the topic's Kafka flush interval")
    parser.add_argument("--command-config", type=Path, help="Client security properties")
    args = parser.parse_args()
    if not args.kafka_home or min(args.records, args.bytes, args.partitions, args.replicas, args.batch_bytes) < 1:
        parser.error("provide KAFKA_HOME and positive workload sizes")
    if args.rate != -1 and args.rate < 1:
        parser.error("--rate must be positive or -1")
    tools = args.kafka_home / "bin"
    options = ["--bootstrap-server", args.bootstrap]
    if args.command_config:
        options += ["--command-config", args.command_config]
    topic = ["--topic", args.topic]
    flush = []
    if args.flush_messages is not None:
        if args.flush_messages < 1:
            parser.error("--flush-messages must be positive")
        flush = ["--config", f"flush.messages={args.flush_messages}"]
    subprocess.run([tools / "kafka-topics.sh", *options, "--create", *topic, "--partitions",
                    str(args.partitions), "--replication-factor", str(args.replicas), *flush], check=True)
    subprocess.run([tools / "kafka-producer-perf-test.sh", *options, *topic, "--num-records",
                    str(args.records), "--warmup-records", str(args.records // 10),
                    "--record-size", str(args.bytes), "--throughput", str(args.rate), "--command-property",
                    "acks=all", "enable.idempotence=true", "linger.ms=5", f"batch.size={args.batch_bytes}",
                    "compression.type=none"], check=True)
    lines = subprocess.check_output([tools / "kafka-get-offsets.sh", *options, *topic],
                                    text=True).splitlines()
    offsets = {}
    for line in lines:
        name, partition, offset = line.rsplit(":", 2)
        if name != args.topic or int(partition) in offsets:
            raise RuntimeError(f"unexpected partition result {line}")
        offsets[int(partition)] = int(offset)
    if set(offsets) != set(range(args.partitions)) or sum(offsets.values()) != args.records:
        raise RuntimeError(f"unexpected end offsets {offsets}")
    print(f"Verified {args.records} records across {len(offsets)} partitions in {args.topic}", flush=True)
    if args.consume:
        output = subprocess.check_output([tools / "kafka-consumer-perf-test.sh", *options, *topic,
                         "--group", "bench-" + uuid.uuid4().hex, "--num-records", str(args.records)], text=True)
        print(output, end="")
        rows = list(csv.DictReader(output.splitlines(), skipinitialspace=True))
        if len(rows) != 1 or int(rows[0]["data.consumed.in.nMsg"]) != args.records:
            raise RuntimeError("consumer did not read the full measured workload")


if __name__ == "__main__":
    main()
