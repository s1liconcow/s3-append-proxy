#!/usr/bin/env python3
"""Reopen a pre-extraction Kafka disk with both public nbdkit plugins."""
from contextlib import ExitStack
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "crates/append-nbd/tests"))
from verify_volume import RELEASE, Rig, http, rejected


def run():
    with ExitStack() as stack:
        rig = Rig(stack)
        isolated = rig.disk
        isolated.pwrite(b"standalone", 512)

        # Captured from kafka-volume at 84f1de5. Its last record references
        # a separate data object containing a repeating 0..255 byte pattern.
        large = bytes(range(256)) * 512
        journal = Path(__file__).with_name("fixtures") / "volume-v1.journal"
        objects = {
            "format": bytes.fromhex("5333414b564f4c310000000001000000"),
            "data/04fd788fdbcaf20e237b6131236ed369/0000000000000002": large,
            "journal/0000000000000000": journal.read_bytes(),
        }
        for key, body in objects.items():
            path = "/v1/objects/kafka/volumes/v1/verified/" + key
            status, _, _ = http(rig.upstream, "POST", path, body,
                                {"Idempotency-Key": "fixture", "Append-Offset": "0"})
            assert status in (200, 201), (key, status)

        kafka_plugin = RELEASE / "libkafka_volume.so"
        _, kafka = rig.open(plugin=kafka_plugin)
        assert kafka.pread(17, 512) == b"Kafka v1 fixture\n"
        assert kafka.pread(len(large), 4096) == large
        kafka.pwrite(b"from Kafka", 1024)

        _, shared = rig.open(namespace="kafka")
        assert shared.pread(10, 1024) == b"from Kafka"
        assert rejected(lambda: kafka.pwrite(b"stale", 1024))
        shared.pwrite(b"from NBD", 2048)

        _, reopened = rig.open(plugin=kafka_plugin)
        assert reopened.pread(8, 2048) == b"from NBD"
        assert rejected(lambda: shared.pwrite(b"stale", 2048))
        assert isolated.pread(10, 512) == b"standalone"
        isolated.pwrite(b"independent", 4096)
        assert reopened.pread(len(large), 4096) == large
        assert reopened.pread(17, 512) == b"Kafka v1 fixture\n"
    print("PASS Kafka v1 replay, cross-plugin writer fencing and namespace isolation")


if __name__ == "__main__":
    run()
