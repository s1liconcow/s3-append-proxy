#!/usr/bin/env python3
"""Measure throughput and small operations through each access method.

Writers use one gateway and readers use the other one, whose cache is cold.
Every write is synced before it counts. `--rustfs` commits to a local S3 server.
Options after `--` go to both gateways, for example `-- --max-staleness-ms 50`.
"""
import argparse
import subprocess
import sys
import tempfile
import time

from rig import PREFIX, Rig, storage

MIB = 1 << 20
WORKER = r"""
import os, sys, time, random
root, job, index, count, size = sys.argv[1], sys.argv[2], *map(int, sys.argv[3:])
data = os.urandom(size)
def write():
    fd = os.open(f'{root}/big{index}', os.O_WRONLY | os.O_CREAT, 0o644)
    for _ in range(count): os.write(fd, data)
    os.fsync(fd); os.close(fd)
def read():
    fd = os.open(f'{root}/big{index}', os.O_RDONLY); buffer = bytearray(size)
    while os.readv(fd, [buffer]): pass
def random_read():
    fd = os.open(f'{root}/big0', os.O_RDONLY); end = os.fstat(fd).st_size // size
    for _ in range(count): os.pread(fd, size, random.randrange(end) * size)
def create():
    for step in range(count):
        fd = os.open(f'{root}/small/{index}-{step}', os.O_WRONLY | os.O_CREAT, 0o644)
        os.write(fd, data); os.close(fd)
def stat():
    for step in range(count): os.stat(f'{root}/small/{index}-{step % 60}')
def append():
    fd = os.open(f'{root}/log', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    for _ in range(count): os.write(fd, data)
    os.close(fd)
print('ready', flush=True); sys.stdin.readline()
globals()[job]()
"""


def run(root, env, job, workers, count, size):
    """Seconds for all workers together, not counting their startup."""
    children = [subprocess.Popen(
        [sys.executable, "-c", WORKER, root, job, str(index), str(count), str(size)], env=env,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for index in range(workers)]
    for child in children:
        child.stdout.readline()
    started = time.perf_counter()
    for child in children:
        child.stdin.write("\n")
        child.stdin.flush()
    for child in children:
        if child.wait(120):
            raise RuntimeError(f"{job} failed below {root}")
    seconds = time.perf_counter() - started
    for child in children:
        child.communicate()
    return seconds


def bulk(workers, count, size, seconds):
    return f"{workers * count * size / MIB / seconds:.0f} MiB/s"


def rate(workers, count, _, seconds):
    return f"{workers * count / seconds:,.0f}/s"


JOBS = [
    ("Sequential write, 1 stream", "write", 0, 1, 256, MIB, bulk),
    ("Sequential read, 1 stream, cold cache", "read", 1, 1, 256, MIB, bulk),
    ("Sequential read, 1 stream, warm cache", "read", 1, 1, 256, MIB, bulk),
    ("Random 4 KiB read, 8 processes, warm cache", "random_read", 1, 8, 500, 4096, rate),
    ("Create and write a 4 KiB file, 8 processes", "create", 0, 8, 60, 4096, rate),
    ("stat, 8 processes", "stat", 1, 8, 300, 1, rate),
    ("Append 100 bytes to one file, 8 processes", "append", 0, 8, 100, 100, rate),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs", action="store_true")
    parser.add_argument("--embedded", action="store_true",
                        help="run the append service inside the first gateway")
    parser.add_argument("options", nargs="*")
    args = parser.parse_args()
    with storage(args.rustfs) as (proxy_args, env), tempfile.TemporaryDirectory() as directory, \
            Rig(directory, proxy_args, env, "first" if args.embedded else None) as rig:
        gateways = [rig.gateway(name, *args.options) for name in ("first", "second")]
        methods = {
            "FUSE": [(str(gateway.mount), None) for gateway in gateways],
            "LD_PRELOAD": [(PREFIX, gateway.preload_env()) for gateway in gateways],
        }
        mounted = [gateway.nfs_mount() for gateway in gateways]
        if all(mounted):
            methods["NFS"] = [(str(path), None) for path in mounted]
        table = {name: [] for name, *_ in JOBS}
        for method, places in methods.items():
            for root, extra in places[:1]:
                subprocess.run(["mkdir", "-p", f"{root}/{method}/small"], env=extra, check=True)
            for name, job, side, workers, count, size, show in JOBS:
                root, extra = places[side]
                seconds = run(f"{root}/{method}", extra, job, workers, count, size)
                table[name].append(show(workers, count, size, seconds))
        print("| Work | " + " | ".join(methods) + " |")
        print("| --- |" + " ---: |" * len(methods))
        for name, cells in table.items():
            print(f"| {name} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
