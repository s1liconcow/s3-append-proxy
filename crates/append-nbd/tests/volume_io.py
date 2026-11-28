#!/usr/bin/env python3
"""Real-NBD boundaries, concurrent I/O, page rollover and ambiguous commits."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier

import nbd
from verify_volume import Rig, rejected


def check(actual, expected, reason):
    if actual != expected:
        raise AssertionError(reason)


def run():
    with ExitStack() as stack:
        rig = Rig(stack)
        disk = rig.disk
        expected = bytearray(disk.get_size())
        check([disk.can_flush(), disk.can_fua(), disk.can_trim(), disk.can_zero(),
               disk.can_multi_conn()], [True] * 5, "NBD capabilities")

        # Cross two packed data blobs and finish with one inline frame. Include
        # LF, NUL and high bytes so recovery must honor the binary frame length.
        data = bytes(range(256)) * (32768 + 2)
        disk.pwrite(data, 0)
        expected[:len(data)] = data
        for i in range(135):
            offset = i * 4096
            value = bytes((i, 10, 255, 0)) * 128
            disk.pwrite(value, offset)
            expected[offset:offset + len(value)] = value
        disk.trim(3 * 4096, 8192)
        expected[8192:5 * 4096] = bytes(3 * 4096)
        disk.flush()

        rig.child.kill()
        rig.child.wait()
        rig.child, disk = rig.open(batch_us=1000)
        check(disk.pread(len(expected), 0), expected, "journal rollover or cold read")
        gate = Barrier(8)
        socket_path = rig.directory / f"{rig.exporters}.sock"

        def parallel(i):
            handle = nbd.NBD()
            handle.connect_unix(str(socket_path))
            gate.wait(timeout=8)
            offset = 11 * 1024 * 1024 + i * 65536
            payload = bytes([i + 1]) * 65536
            handle.pwrite(payload, offset, nbd.CMD_FLAG_FUA)
            handle.shutdown()
            return offset, payload

        with ThreadPoolExecutor(8) as pool:
            for offset, payload in pool.map(parallel, range(8)):
                expected[offset:offset + len(payload)] = payload
        check(disk.pread(len(expected), 0), expected, "overlapping in-flight clients")

        for fault, published in (("always-before", False), ("always-after", True)):
            # This large write uploads an immutable payload ahead of the journal
            # publication. Every retry either misses publication or loses its receipt.
            value = bytes([77 if published else 53]) * (128 * 1024)
            rig.gate.fault = fault
            check(rejected(lambda: disk.pwrite(value, 0)), True, "ambiguous write returned success")
            check(rejected(disk.flush), True, "writer continued after unknown outcome")
            rig.gate.fault = None
            if published:
                expected[:len(value)] = value
            rig.child.kill()
            rig.child.wait()
            rig.child, disk = rig.open()
            check(disk.pread(len(expected), 0), expected, "unknown commit recovery")
        _, other = rig.open(create=True, namespace="other")
        check(other.pread(512, 0), bytes(512), "new namespace should start empty")
        other.pwrite(b"other", 0)
        disk.pwrite(b"default", 0)
        check(other.pread(5, 0), b"other", "write crossed namespaces")
        check(disk.pread(7, 0), b"default", "default namespace write")
        other.shutdown()
        disk.shutdown()
    print("PASS large requests, binary inline data, page rollover, concurrent FUA writes, ambiguous recovery and namespace isolation")


if __name__ == "__main__":
    run()
