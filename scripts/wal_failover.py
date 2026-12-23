#!/usr/bin/env python3
"""Exercise the shared archive across a real three-voter leadership change."""
import argparse
import asyncio
from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile

import aiohttp
from compare_s2 import (ACCESS_KEY, BUCKET, Meter, ROOT, SECRET_KEY, checked,
                        clean_env, port, server, storage)


def ballot(directory):
    # HardState is an eraftpb message of uint64 varints. Read each voter's
    # persisted term/vote through a read-only connection.
    with sqlite3.connect(f"file:{directory}/shard-0.sqlite?mode=ro", uri=True) as db:
        buf = iter(db.execute("SELECT hard FROM meta").fetchone()[0])
    fields = {}

    def number(first):
        value, shift = 0, 0
        while True:
            value |= (first & 127) << shift
            if first < 128:
                return value
            first, shift = next(buf), shift + 7

    for byte in buf:
        field = number(byte)
        assert field & 7 == 0
        fields[field >> 3] = number(next(buf))
    return fields.get(1), fields.get(2)


async def scenario(args, client, meter, root):
    voters = [1, 2, 3]
    urls = {i: f"http://127.0.0.1:{port()}" for i in voters}
    peers = ",".join(f"{i}={url}" for i, url in urls.items())
    disks = {i: root / str(i) for i in voters}
    env = clean_env()
    env.update(AWS_ACCESS_KEY_ID=ACCESS_KEY, AWS_SECRET_ACCESS_KEY=SECRET_KEY,
               APPEND_RAFT_TOKEN="disposable-local-raft-test")
    processes = {}
    prefix = "raft-check"

    async def put(node, key, n):
        headers = {"Idempotency-Key": f"id-{n}", "Append-Offset": str(n * 8)}
        for _ in range(100):
            async with client.post(f"{urls[node]}/v1/objects/{key}", headers=headers,
                                   data=f"{n:08d}".encode()) as r:
                if r.status in (200, 201):
                    data = await r.json()
                    assert data["receipt"]["generation"] == n + 1
                    return data
                if r.status != 503:
                    raise RuntimeError(f"unexpected response {r.status} {await r.text()}")
            await asyncio.sleep(.1)
        raise TimeoutError("election or append failed")

    with ExitStack() as stack:
        for i in voters:
            cmd = [args.proxy, "--shared-wal", "--wal-inline-bytes", "0", "--ssd-dir", str(disks[i]),
                   "--raft-shards", "1", "--raft-peers", peers, "--node-id", str(i),
                   "--listen", urls[i].split("//")[1], "--endpoint", meter.endpoint,
                   "--allow-http", "--bucket", BUCKET, "--prefix", prefix]
            p = stack.enter_context(subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL))
            processes[i] = p
            stack.callback(p.kill)
        for i in voters:
            for _ in range(100):
                assert processes[i].poll() is None, f"voter {i} stopped"
                try:
                    await checked(client, "GET", urls[i] + "/healthz")
                    break
                except aiohttp.ClientError:
                    await asyncio.sleep(.05)
            else:
                raise TimeoutError("startup")
        keys = [f"log-{n}" for n in range(12)]
        meter.block = lambda path: path.endswith("/head")
        try:
            await asyncio.gather(*(put(1, key, 0) for key in keys))
            await asyncio.wait_for(meter.entered.wait(), 5)
            votes = Counter(ballot(d) for d in disks.values())
            (term, leader), count = votes.most_common(1)[0]
            assert count >= 2 and leader in voters
            processes[leader].kill()
            processes[leader].wait()
            survivors = [i for i in voters if i != leader]
            # Writes must still reach an SSD majority while publication stalls.
            await asyncio.gather(*(put(survivors[0], key, 1) for key in keys))
            replacement = [ballot(disks[i]) for i in survivors]
            assert replacement[0] == replacement[1]
            new_term, elected = replacement[0]
            assert new_term > term and elected in survivors
        finally:
            meter.release.set()
            meter.block = None
        for _ in range(150):
            pending = []
            for i in survivors:
                with sqlite3.connect(f"file:{disks[i]}/shard-0.sqlite?mode=ro", uri=True) as db:
                    pending.append(db.execute("SELECT COUNT(*) FROM pending").fetchone()[0])
            if pending == [0, 0]:
                break
            await asyncio.sleep(.1)
        assert pending == [0, 0], pending
        for key in keys:
            recovered = await checked(client, "GET", f"{urls[survivors[1]]}/v1/objects/{key}")
            assert recovered == b"0000000000000001"
            assert (await put(survivors[0], key, 0))["replayed"]
    # All voters have stopped. Rebuild from the bucket without any SQLite state.
    async with server("proxy", args, meter, prefix, 5, client) as cold:
        for key in keys:
            assert await checked(client, "GET", f"{cold}/v1/objects/{key}") == b"0000000000000001"
    return dict(killed_leader=leader, elected=elected, term=term, new_term=new_term,
                keys=len(keys), verified_records=2*len(keys), pending=pending,
                cold_bucket_recovery=True, stalled_head=True)


async def main(args):
    assert __debug__
    with tempfile.TemporaryDirectory() as root, storage(args.rustfs) as origin:
        async with aiohttp.ClientSession(auto_decompress=False) as backend, aiohttp.ClientSession() as client:
            meter = Meter(origin, backend)
            async with meter.serve():
                print(json.dumps(await scenario(args, client, meter, Path(root)), indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs")
    parser.add_argument("--proxy", default=str(ROOT / "target/release/append-proxy"))
    asyncio.run(main(parser.parse_args()))
