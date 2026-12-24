#!/usr/bin/env python3
"""Qualify the shared WAL against a real S3-compatible bucket.

Reads AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and optional AWS_SESSION_TOKEN.
All objects live under a fresh prefix, which is removed at the end."""
import argparse
import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import tempfile
import time
from urllib.parse import quote
import uuid
import xml.etree.ElementTree as ET

import aiohttp

from compare_s2 import port
from rustfs_service import ACCESS_KEY, BUCKET, REGION, SECRET_KEY, rustfs

ROOT = Path(__file__).resolve().parents[1]
CREDENTIALS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
KEYS, WRITERS, RECORDS = 4, 4, 12  # writers per key, records per writer


class Bucket:
    """Signed requests through curl, independent of the proxy's S3 client."""
    def __init__(self, args, env):
        self.args, self.env = args, env

    def request(self, method, key="", query="", body=None, **headers):
        # Credentials go through stdin so that they never appear in argv.
        env = self.env
        lines = [f'user = "{env["AWS_ACCESS_KEY_ID"]}:{env["AWS_SECRET_ACCESS_KEY"]}"']
        if env.get("AWS_SESSION_TOKEN"):
            lines.append(f'header = "x-amz-security-token: {env["AWS_SESSION_TOKEN"]}"')
        lines += [f'header = "{k.replace("_", "-")}: {v}"' for k, v in
                  ((k, v.replace('"', '\\"')) for k, v in headers.items())]
        with tempfile.NamedTemporaryFile() as data, tempfile.NamedTemporaryFile() as out:
            data.write(body or b"")
            data.flush()
            # --data-binary keeps the body in memory, which lets curl sign it.
            send = ["--data-binary", f"@{data.name}"] if body is not None else []
            result = subprocess.run(
                ["curl", "--silent", "--show-error", "--max-time", "30", "--config", "-",
                 "--aws-sigv4", f"aws:amz:{self.args.region}:s3", "--request", method, *send,
                 "--output", out.name, "--write-out", "%{http_code} %header{etag}",
                 f"{self.args.endpoint}/{self.args.bucket}/{quote(key)}{query}"],
                input="\n".join(lines), env=env, capture_output=True, text=True)
            if result.returncode:
                raise RuntimeError(f"{method} failed: {result.stderr.strip()}")
            status, _, etag = result.stdout.partition(" ")
            return int(status), etag, Path(out.name).read_bytes()

    def list(self, prefix):
        keys, token = [], None
        while True:
            query = f"?list-type=2&prefix={quote(prefix, safe='')}"
            if token:
                # SigV4 requires sorted query parameters.
                query = f"?continuation-token={quote(token, safe='')}&{query[1:]}"
            status, _, body = self.request("GET", query=query)
            if status != 200:
                raise RuntimeError(f"LIST returned {status}")
            tree = ET.fromstring(re.sub(rb'xmlns="[^"]*"', b"", body))
            keys += [node.text for node in tree.iterfind("Contents/Key")]
            token = tree.findtext("NextContinuationToken")
            if not token:
                return keys


def probe(bucket, prefix):
    """Check each storage rule that the WAL's safety argument relies on."""
    key = f"{prefix}/probe"
    create = {"if_none_match": "*"}
    with ThreadPoolExecutor(8) as pool:
        def race(name, bodies, headers):
            results = list(pool.map(
                lambda b: (bucket.request("PUT", name, body=b, **headers), b), bodies))
            won = [(r[1], b) for r, b in results if r[0] == 200]
            lost = Counter(r[0] for r, _ in results if r[0] != 200)
            # S3 may answer 409 for concurrent conditional writes.
            assert len(won) == 1 and set(lost) <= {409, 412}, (len(won), lost)
            status, etag, stored = bucket.request("GET", name)
            assert (status, etag, stored) == (200, *won[0]), "the winner is not visible"
            return etag, lost

        etag, creates = race(key, [b"create-%d" % i for i in range(8)], create)
        updates = Counter()
        for n in range(5):
            stale = etag
            etag, lost = race(key, [b"update-%d-%d" % (n, i) for i in range(8)],
                              {"if_match": stale})
            updates += lost
            assert bucket.request("PUT", key, body=b"stale", if_match=stale)[0] == 412
        for i in range(5):
            name = f"{prefix}/listed-{i}"
            assert bucket.request("PUT", name, body=b"x")[0] == 200
            assert name in bucket.list(prefix), "LIST missed a completed PUT"
            assert bucket.request("DELETE", name)[0] == 204
            assert name not in bucket.list(prefix), "LIST returned a deleted object"
            assert bucket.request("GET", name)[0] == 404
    return {"conditional_create_losers": dict(creates), "conditional_update_losers": dict(updates),
            "list_after_write_and_delete": True}


class Proxy:
    def __init__(self, args, env, prefix):
        self.log = tempfile.TemporaryFile()
        address = f"127.0.0.1:{port()}"
        self.url = f"http://{address}"
        cmd = [args.proxy, "--shared-wal", "--bucket", args.bucket, "--prefix", prefix,
               "--region", args.region, "--endpoint", args.endpoint, "--listen", address,
               "--max-inflight", "128", "--wal-compact-after", "4", "--wal-maintenance-ms", "1000"]
        if args.endpoint.startswith("http://"):
            cmd.append("--allow-http")
        self.process = subprocess.Popen(cmd, env=env, stdout=self.log, stderr=subprocess.STDOUT)

    async def ready(self, client):
        for _ in range(600):
            if self.process.poll() is not None:
                self.log.seek(0)
                raise RuntimeError(self.log.read()[-2000:].decode(errors="replace"))
            try:
                async with client.get(self.url + "/healthz") as reply:
                    if reply.status == 200:
                        return self
            except aiohttp.ClientError:
                pass
            await asyncio.sleep(.05)
        raise TimeoutError("proxy startup")

    def kill(self):
        self.process.kill()
        self.process.wait()


async def append(client, proxies, home, key, request_id, body, stats):
    """Retry the identical request until it resolves, moving off a dead proxy."""
    for attempt in range(60):
        proxy = proxies[(home + attempt) % len(proxies)]
        start = time.perf_counter()
        try:
            async with client.post(f"{proxy.url}/v1/objects/{key}", data=body,
                                   headers={"Idempotency-Key": request_id}) as reply:
                data = await reply.json()
                if reply.status in (200, 201):
                    if attempt == 0:
                        stats["ms"].append((time.perf_counter() - start) * 1e3)
                    stats["replayed"] += data["replayed"]
                    return data["receipt"]
                assert reply.status == 503, (reply.status, data)
                stats["503"] += 1
        except aiohttp.ClientError:
            stats["disconnected"] += 1
        await asyncio.sleep(.1)
    raise TimeoutError(f"{request_id} never resolved")


async def get(client, proxy, key):
    async with client.get(f"{proxy.url}/v1/objects/{key}") as reply:
        assert reply.status == 200, (reply.status, await reply.text())
        return await reply.read()


async def exercise(args, env, prefix, stack):
    def launch():
        proxy = Proxy(args, env, prefix)
        stack.callback(proxy.kill)
        return proxy

    stats = {"ms": [], "replayed": 0, "503": 0, "disconnected": 0}
    logs = {f"log-{k}": {} for k in range(KEYS)}
    total = KEYS * WRITERS * RECORDS
    done = 0
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=40)) as client:
        proxies = [launch(), launch()]
        for proxy in proxies:
            await proxy.ready(client)

        async def writer(key, w):
            nonlocal done
            for n in range(RECORDS):
                size = 4096 if n % 4 == 3 else 64
                request_id = f"{w}-{n}"
                body = hashlib.shake_256(f"{key}/{request_id}".encode()).hexdigest(size // 2).encode()
                receipt = await append(client, proxies, w % 2, key, request_id, body, stats)
                logs[key][request_id] = (receipt, body)
                done += 1

        async def assassin():
            while done < total // 2:
                await asyncio.sleep(.01)
            proxies[0].kill()

        start = time.perf_counter()
        await asyncio.gather(assassin(), *(writer(k, w) for k in logs for w in range(WRITERS)))
        seconds = time.perf_counter() - start

        def expected(key):
            rows = sorted(logs[key].values(), key=lambda row: row[0]["generation"])
            offset = 0
            for generation, (receipt, body) in enumerate(rows, 1):
                assert (receipt["generation"], receipt["offset"], receipt["length"]) == (
                    generation, offset, len(body)), f"{key} has a gap or a duplicate"
                offset += len(body)
            return b"".join(body for _, body in rows)

        for key in logs:
            assert await get(client, proxies[1], key) == expected(key)
        # Let compaction and collection run, then recover with no local state.
        await asyncio.sleep(args.settle)
        proxies[1].kill()
        cold = await launch().ready(client)
        for key, rows in logs.items():
            assert await get(client, cold, key) == expected(key), f"{key} changed after recovery"
            for request_id, (receipt, body) in list(rows.items())[::6]:
                check = {"ms": [], "replayed": 0, "503": 0, "disconnected": 0}
                again = await append(client, [cold], 0, key, request_id, body, check)
                assert again == receipt and check["replayed"] == 1
    ms = sorted(stats.pop("ms"))
    return {"records": total, "seconds": round(seconds, 2), **stats,
            "first_try_p50_ms": round(statistics.median(ms), 1),
            "first_try_p95_ms": round(ms[int(len(ms) * .95)], 1),
            "killed_one_proxy": True, "cold_recovery": True}


def main(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "APPEND_"))}
    env.update({k: os.environ[k] for k in CREDENTIALS if os.environ.get(k)},
               AWS_EC2_METADATA_DISABLED="true")
    with ExitStack() as outer:
        if args.rustfs:
            args.endpoint, args.bucket = outer.enter_context(rustfs()), BUCKET
            args.region = REGION
            env.update(AWS_ACCESS_KEY_ID=ACCESS_KEY, AWS_SECRET_ACCESS_KEY=SECRET_KEY)
            env.pop("AWS_SESSION_TOKEN", None)
        if not (args.endpoint and args.bucket and env.get("AWS_ACCESS_KEY_ID")
                and env.get("AWS_SECRET_ACCESS_KEY")):
            raise SystemExit("set --endpoint, --bucket and AWS credentials, or use --rustfs")
        bucket = Bucket(args, env)
        prefix = f"wal-qualification-{uuid.uuid4().hex[:12]}"
        result = {}
        try:
            result["storage_rules"] = probe(bucket, f"{prefix}/rules")
            with ExitStack() as stack:
                result["shared_wal"] = asyncio.run(exercise(args, env, f"{prefix}/wal", stack))
            blocks = [k for k in bucket.list(f"{prefix}/wal") if "/blocks/" in k]
            result["shared_wal"]["blocks_after_compaction"] = len(blocks)
        finally:
            leftovers = bucket.list(prefix + "/")
            with ThreadPoolExecutor(8) as pool:
                list(pool.map(lambda key: bucket.request("DELETE", key), leftovers))
            result["objects_left"] = len(bucket.list(prefix + "/"))
        print(json.dumps({"outcome": "PASS", **result}, indent=2))


if __name__ == "__main__":
    if not __debug__:
        sys.exit("verification requires Python assertions, remove -O")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", help="path-style origin, such as https://ACCOUNT.r2.cloudflarestorage.com")
    parser.add_argument("--bucket")
    parser.add_argument("--region", default="auto")
    parser.add_argument("--rustfs", action="store_true", help="try the script on a disposable local container")
    parser.add_argument("--settle", type=float, default=6)
    parser.add_argument("--proxy", default=str(ROOT / "target/release/append-proxy"))
    main(parser.parse_args())
