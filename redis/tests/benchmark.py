#!/usr/bin/env python3
"""Compare native AOF, s3-append SSD, and optionally direct S3 via local RustFS."""
import argparse
import csv
from io import StringIO
import json
from pathlib import Path
import platform
import statistics
import subprocess
import tempfile

from recovery import backend, rustfs
from support import Client, RELEASE, encode, free_port, server


def measure(port, clients, depth, requests):
    result = subprocess.run(
        [RELEASE / "redis-benchmark", "-h", "127.0.0.1", "-p", str(port),
         "-t", "set,get", "-c", str(clients), "-P", str(depth), "-n", str(requests),
         "-d", "64", "-r", "4096", "--csv"],
        capture_output=True, text=True, check=True, timeout=180)
    return {row["test"].lower(): {k: float(row[k]) for k in ("rps", "p50_latency_ms", "p99_latency_ms")}
            for row in csv.DictReader(StringIO(result.stdout))}


def profile(binary, endpoint, repetitions, requests, serial_requests):
    port = free_port()
    options = ("--appendonly", "yes", "--appendfsync", "always") if not endpoint else ()
    with server(binary, endpoint=endpoint, name="benchmark", port=port, extra=options) as (path, child):
        with Client(path) as c:
            for first in range(0, 4096, 128):
                c.socket.sendall(b"".join(encode("SET", f"key:{i:012d}", b"x" * 64)
                                           for i in range(first, first + 128)))
                assert all(c.read() == "OK" for _ in range(128))
        measure(port, 32, 16, 16_384)
        results = {}
        for clients, depth, count in [(1, 1, serial_requests), (32, 16, requests)]:
            runs = [measure(port, clients, depth, count) for _ in range(repetitions)]
            assert child.poll() is None
            median = {op: {k: statistics.median(run[op][k] for run in runs) for k in runs[0][op]}
                      for op in ("set", "get")}
            results[f"c{clients}_p{depth}"] = dict(requests_per_operation=count, clients=clients,
                                                   pipeline=depth, median=median, runs=runs)
        return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, default=RELEASE / "redis-reference-server")
    parser.add_argument("--rustfs", action="store_true")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--requests", type=int, default=100_000)
    parser.add_argument("--serial-requests", type=int, default=500)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    params = (args.runs, args.requests, args.serial_requests)
    if min(params) < 1:
        parser.error("counts must be positive")
    data = dict(reference="Redis OSS 7.2.17", platform=platform.platform(),
                transport="loopback TCP", value_bytes=64, random_keys=4096, profiles={})
    profiles = data["profiles"]
    profiles["redis_aof_always"] = profile(args.reference.resolve(), None, *params)
    engine = RELEASE / "s3-redis-server"
    with tempfile.TemporaryDirectory() as directory, backend(directory, None) as (endpoint, _):
        profiles["append_ssd"] = profile(engine, endpoint, *params)
    if args.rustfs:
        with rustfs() as origin, tempfile.TemporaryDirectory() as directory, backend(directory, origin) as (endpoint, _):
            profiles["append_direct_rustfs"] = profile(engine, endpoint, *params)
    if args.out:
        args.out.write_text(json.dumps(data, indent=2) + "\n")
    print(json.dumps({backend_name: {case: values["median"] for case, values in cases.items()}
                      for backend_name, cases in profiles.items()}, indent=2))


if __name__ == "__main__":
    main()
