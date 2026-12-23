#!/usr/bin/env python3
"""Same-host, remote-WAL benchmark. Needs aiohttp, curl, s2, and RustFS or Docker."""
import argparse
import asyncio
import hashlib
import json
import math
import os
import platform
import shutil
import socket
import subprocess
import tempfile
import time
from collections import Counter
from contextlib import ExitStack, asynccontextmanager, contextmanager
from pathlib import Path

import aiohttp
from aiohttp import web
from yarl import URL
from rustfs_service import (ACCESS_KEY, BUCKET, REGION, RETRY_STARTUP, SECRET_KEY,
                            RUSTFS_IMAGE, curl, rustfs)

ROOT = Path(__file__).resolve().parents[1]
# Streams, payload size, records per atomic request, measured requests per stream
CASES = {
    "serial": (1, 64, 1, 100),
    "fanout": (32, 64, 1, 100),
    "4k": (32, 4096, 1, 80),
    "batch": (16, 256, 32, 80),
    "50ms": (32, 64, 1, 40),
}
S2_HEADERS = {"S2-Basin": "competition"}
JSON = {"Content-Type": "application/json"}
ENGINE = ("proxy", "s2")


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def clean_env():
    env = {k: v for k, v in os.environ.items() if not k.startswith(
        ("AWS_", "S2_", "SL8_", "S2LITE_", "APPEND_", "RUSTFS_"))}
    env.update(NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost")
    return env


@contextmanager
def local_rustfs(binary, directory, initialize):
    env = clean_env()
    env.update(RUSTFS_ACCESS_KEY=ACCESS_KEY, RUSTFS_SECRET_KEY=SECRET_KEY,
               RUSTFS_CONSOLE_ENABLE="false", RUSTFS_OBS_LOG_LEVEL="error")
    address = f"127.0.0.1:{port()}"
    origin = f"http://{address}"
    sig = ("--aws-sigv4", f"aws:amz:{REGION}:s3", "--user", f"{ACCESS_KEY}:{SECRET_KEY}")
    with subprocess.Popen(
            [binary, "server", "--address", address, directory], env=env,
            stdout=subprocess.DEVNULL) as process:
        try:
            curl(origin + "/", *sig, *RETRY_STARTUP)
            if initialize:
                curl(f"{origin}/{BUCKET}", *sig, "-X", "PUT", "--data", "")
            else:
                curl(f"{origin}/{BUCKET}", *sig, "--head", *RETRY_STARTUP)
            yield origin
        finally:
            process.kill()
            process.wait()


def disk_workspace():
    # /tmp is commonly tmpfs. Keep the bucket and the failover voters on
    # the project volume, and record the actual filesystem in the evidence.
    path = ROOT / ".tools"
    path.mkdir(exist_ok=True)
    return tempfile.TemporaryDirectory(prefix="rustfs-", dir=path)


@contextmanager
def storage(binary):
    if not binary:
        with rustfs() as origin:
            yield origin, "docker", None
        return
    with disk_workspace() as directory, ExitStack() as servers:
        fs = subprocess.check_output(
            ["findmnt", "-n", "-o", "FSTYPE", "-T", directory], text=True).strip()
        if not fs or fs in {"tmpfs", "ramfs", "devtmpfs"}:
            raise RuntimeError(f"benchmark requires a disk-backed working directory, found {fs!r}")

        def restart():
            servers.close()  # SIGKILL RustFS. Keep the data directory.
            return servers.enter_context(local_rustfs(binary, directory, False))

        yield servers.enter_context(local_rustfs(binary, directory, True)), fs, restart


class Meter:
    """Forward signed requests unchanged, including Host. Never log credentials."""
    def __init__(self, origin, client):
        self.origin, self.client = origin, client
        self.counts = Counter()
        self.block = None
        self.entered, self.release = asyncio.Event(), asyncio.Event()

    async def handle(self, req):
        data = await req.read()
        counts = self.counts
        counts[req.method] += 1
        counts["request_bytes"] += len(data)
        if req.method == "PUT" and self.block and self.block(req.path):
            self.entered.set()
            await self.release.wait()
        headers = req.headers.copy()
        for name in ("Transfer-Encoding", "Connection", "Expect"):
            headers.popall(name, None)
        async with self.client.request(
                req.method, URL(self.origin + req.raw_path, encoded=True), headers=headers,
                data=data if data else None, allow_redirects=False) as resp:
            body = await resp.read()
            counts["response_bytes"] += len(body)
            if resp.status >= 400:
                counts[str(resp.status)] += 1
            headers = resp.headers.copy()
            for name in ("Transfer-Encoding", "Connection"):
                headers.popall(name, None)
            return web.Response(status=resp.status, headers=headers, body=body)

    @asynccontextmanager
    async def serve(self):
        app = web.Application(client_max_size=128 << 20)
        app.router.add_route("*", "/{path:.*}", self.handle)
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        number = port()
        await web.TCPSite(runner, "127.0.0.1", number).start()
        self.endpoint = f"http://127.0.0.1:{number}"
        try:
            yield
        finally:
            self.release.set()
            await runner.cleanup()


@asynccontextmanager
async def server(engine, args, meter, prefix, period, client):
    env = clean_env()
    env.update(AWS_ACCESS_KEY_ID=ACCESS_KEY, AWS_SECRET_ACCESS_KEY=SECRET_KEY,
               AWS_REGION=REGION, AWS_EC2_METADATA_DISABLED="true", AWS_ALLOW_HTTP="true")
    number = port()
    address = f"127.0.0.1:{number}"
    url = f"http://{address}"
    if engine == "s2":
        cmd = [args.s2, "lite", "--bucket", BUCKET, "--path", prefix,
               "--bind-address", "127.0.0.1", "--port", str(number)]
        env.update(AWS_ENDPOINT_URL_S3=meter.endpoint, SL8_FLUSH_INTERVAL=f"{period}ms")
        health = "/health"
    else:
        cmd = [args.proxy, "--bucket", BUCKET, "--prefix", prefix, "--listen", address,
               "--endpoint", meter.endpoint, "--allow-http", "--max-inflight", "128"]
        if engine == "proxy":
            cmd += ["--shared-wal", "--wal-flush-ms", str(period)]
        health = "/healthz"
    with tempfile.TemporaryFile() as log, subprocess.Popen(
            cmd, env=env, stdout=log, stderr=subprocess.STDOUT) as p:
        try:
            for _ in range(1200):
                if p.poll() is not None:
                    raise RuntimeError(f"{engine} exited early")
                try:
                    async with client.get(url + health) as r:
                        if r.status == 200:
                            break
                except aiohttp.ClientError:
                    pass
                await asyncio.sleep(.05)
            else:
                raise TimeoutError("readiness")
            yield url
        except BaseException:
            log.seek(0)
            print(log.read()[-4000:].decode(errors="replace"), flush=True)
            raise
        finally:
            p.kill()  # deliberately no graceful flush
            p.wait()


async def checked(client, method, url, **kwargs):
    async with client.request(method, url, **kwargs) as r:
        data = await r.read()
        if not 200 <= r.status < 300:
            raise RuntimeError(f"{r.status} {url} {data[:400]!r}")
        return data


def payload(stream, idx, size):
    # Unique deterministic printable bytes. Generate before timing.
    return hashlib.shake_256(f"{stream}/{idx}".encode()).hexdigest(size // 2)


def prepare(engine, origin, stream, seq, bodies, size):
    if engine == "s2":
        records = [{"body": b} for b in bodies]
        obj = {"records": records, "match_seq_num": seq}
        route, headers = f"/v1/streams/{stream}/records", JSON | S2_HEADERS
    elif engine == "direct":
        assert len(bodies) == 1
        return (origin + f"/v1/objects/{stream}",
                {"Idempotency-Key": str(seq), "Append-Offset": str(seq * size)}, bodies[0].encode())
    else:
        records = [{"id": str(i), "body": b, "offset": i * size}
                   for i, b in enumerate(bodies, seq)]
        obj = {"records": records}
        route, headers = f"/v1/batches/{stream}", JSON
    return origin + route, headers, json.dumps(obj, separators=(",", ":")).encode()


async def send(client, request, engine, seq, n, size):
    url, headers, data = request
    t = time.perf_counter_ns()
    reply = await checked(client, "POST", url, headers=headers, data=data)
    elapsed = (time.perf_counter_ns() - t) / 1e6
    ack = json.loads(reply)
    if engine == "s2":
        assert (ack["start"]["seq_num"], ack["end"]["seq_num"]) == (seq, seq + n)
    else:
        acks = [ack] if engine == "direct" else ack
        assert len(acks) == n
        for i, item in enumerate(acks, seq):
            receipt = item["receipt"]
            assert (receipt["generation"], receipt["offset"], receipt["length"],
                    receipt["total_length"]) == (i + 1, i * size, size, (i + 1) * size)
    return elapsed


async def verify(client, url, engine, stream, records):
    if engine != "s2":
        result = await checked(client, "GET", f"{url}/v1/objects/{stream}")
        assert result == "".join(records).encode(), (stream, len(result))
        return
    seen = 0
    while seen < len(records):
        data = await checked(client, "GET", f"{url}/v1/streams/{stream}/records",
                             headers=S2_HEADERS, params={"seq_num": seen, "count": 1000, "wait": 0})
        batch = json.loads(data)["records"]
        assert batch
        for row in batch:
            assert seen == row["seq_num"] and row["body"] == records[seen]
            seen += 1
    result = await checked(client, "GET", f"{url}/v1/streams/{stream}/records/tail", headers=S2_HEADERS)
    assert json.loads(result)["tail"]["seq_num"] == seen


async def setup(client, url, engine):
    if engine == "s2":
        await checked(client, "POST", url + "/v1/basins",
                      json={"basin": "competition", "config": {"create_stream_on_append": True}})


async def gate(client, engine, url, meter):
    # Warm first, so the withheld operation commits a record to an existing stream.
    records = [payload("guard", i, 64) for i in range(2)]
    await send(client, prepare(engine, url, "guard", 0, records[:1], 64), engine, 0, 1, 64)
    meter.entered.clear()
    meter.release.clear()
    meter.block = (lambda path: "/wal/" in path and path.endswith(".sst")) if engine == "s2" else (
        (lambda path: path.endswith("/head")) if engine == "proxy" else (lambda path: path.endswith("/manifest.json")))
    task = asyncio.create_task(send(client, prepare(engine, url, "guard", 1, records[1:], 64), engine, 1, 1, 64))
    try:
        await asyncio.wait_for(meter.entered.wait(), 4)
        await asyncio.sleep(.20)
        assert not task.done(), "acknowledged before storage released"
    finally:
        meter.release.set()
        meter.block = None
    await task
    return records


def quantile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


async def trial(client, args, meter, engine, case, repeat, period, run_gate, restart):
    streams, size, batch, count = CASES[case]
    if args.smoke:
        streams, count = min(4, streams), 3
    prefix = f"{engine}-{case}-{repeat}"
    names = [f"log-{i}" for i in range(streams)]
    records = [[payload(s, j, size) for j in range((count + 1) * batch)] for s in names]
    async with server(engine, args, meter, prefix, period, client) as url:
        await setup(client, url, engine)
        guarded = await gate(client, engine, url, meter) if run_gate else None
        reqs = [[prepare(engine, url, s, j, row[j:j+batch], size)
                 for j in range(0, len(row), batch)] for s, row in zip(names, records)]
        await asyncio.gather(*(send(client, row[0], engine, 0, batch, size) for row in reqs))

        async def writer(row):
            return [await send(client, req, engine, j * batch, batch, size)
                    for j, req in enumerate(row[1:], 1)]

        meter.counts = Counter()
        t0 = time.perf_counter()
        series = await asyncio.gather(*(writer(row) for row in reqs))
        elapsed = time.perf_counter() - t0
        counters = dict(meter.counts)
    # SIGKILL above. Restart the storage server too when we own its volume.
    if restart:
        meter.origin = restart()
    t1 = time.perf_counter()
    async with server(engine, args, meter, prefix, period, client) as recovered:
        ready = time.perf_counter() - t1
        if guarded:
            await verify(client, recovered, engine, "guard", guarded)
        await asyncio.gather(*(verify(client, recovered, engine, s, row)
                               for s, row in zip(names, records)))
    lat = [x for row in series for x in row]
    n = len(lat) * batch
    return dict(case=case, repeat=repeat, engine=engine, flush_ms=None if engine=="direct" else period,
                streams=streams, bytes=size, batch=batch, records=n, seconds=elapsed,
                records_s=n/elapsed, p50_ms=quantile(lat, .5), p95_ms=quantile(lat, .95),
                p99_ms=quantile(lat, .99), storage=counters, restart_s=ready,
                verified=n + streams*batch + (2 if guarded else 0), gate=bool(guarded),
                storage_restarted=bool(restart))


async def main(args):
    if not __debug__:
        raise RuntimeError("verification requires Python assertions, remove -O")
    if args.rounds < 1:
        raise ValueError("rounds must be positive")
    executables = {"proxy": args.proxy, "s2": args.s2}
    if args.rustfs:
        executables["rustfs"] = args.rustfs

    def hashes():
        return {name + "_sha256": hashlib.sha256(Path(shutil.which(path) or path).read_bytes()).hexdigest()
                for name, path in executables.items()}

    binaries = hashes()
    out = dict(s2=subprocess.check_output([args.s2, "--version"], text=True).strip(),
               **binaries,
               rustfs=(subprocess.check_output([args.rustfs, "--version"], text=True).splitlines()[0]
                       if args.rustfs else RUSTFS_IMAGE),
               python=platform.python_version(), aiohttp=aiohttp.__version__, host=platform.machine(),
               smoke=args.smoke, trials=[])
    checked_gate = set()
    with storage(args.rustfs) as (origin, filesystem, restart):
        out["storage_filesystem"] = filesystem
        async with aiohttp.ClientSession(auto_decompress=False) as backend, aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=90)) as client:
            meter = Meter(origin, backend)
            async with meter.serve():
                for repeat in range(1, args.rounds+1):
                    for case in args.cases:
                        engines = list(ENGINE)
                        if args.direct and CASES[case][2] == 1 and case != "50ms":
                            engines.append("direct")
                        if (repeat + list(CASES).index(case)) % 2 == 0:
                            engines.reverse()
                        for engine in engines:
                            period = 50 if case == "50ms" else 5
                            result = await trial(client, args, meter, engine, case, repeat,
                                                 period, engine not in checked_gate, restart)
                            if hashes() != binaries:
                                raise RuntimeError("binary changed during measurement, rerun from stable executables")
                            checked_gate.add(engine)
                            print(json.dumps(result), flush=True)
                            out["trials"].append(result)
                            args.output.write_text(json.dumps(out, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--s2", default="s2")
    parser.add_argument("--proxy", default=str(ROOT / "target/release/append-proxy"))
    parser.add_argument("--rustfs", help="RustFS executable, otherwise use pinned Docker image")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--direct", action="store_true", help="include legacy direct PUT path")
    parser.add_argument("--cases", nargs="+", choices=list(CASES), default=list(CASES))
    parser.add_argument("--output", type=Path, default=Path("s2-comparison.json"))
    asyncio.run(main(parser.parse_args()))
