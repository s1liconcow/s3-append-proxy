#!/usr/bin/env python3
"""Exercise checkpoint publication, interrupted uploads and repeated collection on a real SSD tier."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import struct
import subprocess
import tempfile
import threading
import urllib.error
import urllib.request
from urllib.parse import unquote, urlsplit

from journal_faults import HTTPRelay, Relay, RELEASE, TOKEN, Worker, proxy
from support import free_port

NAME = "verification"
PREFIX = "kafka/gateway/v1/" + NAME + "/"
ENV = {**os.environ, "APPEND_BEARER_TOKEN": TOKEN}


def command(endpoint, *extra):
    return [RELEASE / "kafka-journal", "--name", NAME, "--endpoint", endpoint, "--allow-http", *extra]


def frames(*groups):
    return b"".join(struct.pack(">I", len(group)) + group for group in groups)


@contextmanager
def checkpoint(endpoint, path):
    with subprocess.Popen(command(endpoint, "--checkpoint-file", path), env=ENV, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as p:
        recovered = []
        while True:
            size, = struct.unpack(">I", p.stdout.read(4))
            if size == 0:
                break
            recovered.append(p.stdout.read(size))
        try:
            yield p, recovered
        finally:
            if p.poll() is None:
                p.kill()


def publish(p, success):
    out, err = p.communicate(b"\xa1", timeout=15)
    assert (p.returncode == 0, out) == (success, b"\x01" if success else b""), err


def request(endpoint, key, method, data=None, **headers):
    if method == "POST" and data is None:
        data = b"x"
    req = urllib.request.Request(endpoint + "/v1/objects/" + PREFIX + key,
                                 data=data,
                                 headers={"Authorization": "Bearer " + TOKEN, **headers}, method=method)
    try:
        with urllib.request.urlopen(req) as response:
            return response.status, response.read(), response.headers
    except urllib.error.HTTPError as error:
        return error.code, error.read(), error.headers


def legacy_blob(endpoint, group):
    # A v1 writer staged the chunk and published only a BLOB frame. It never
    # recorded a reservation. The old descriptor is enough to reclaim it.
    intent = bytes(range(16))
    chunk = "blob/" + intent.hex() + "/0000000000000000"
    page = "log/0000000000000000"
    data = frames(group)
    descriptor = b"RJL1" + bytes([2]) + struct.pack(">Q", len(data)) + intent + hashlib.sha256(data).digest()
    status, _, info = request(endpoint, page, "HEAD")
    assert status == 200
    assert request(endpoint, chunk, "POST", data, **{"Append-Offset": "0", "Idempotency-Key": intent.hex()})[0] == 201
    assert request(endpoint, page, "POST", descriptor,
                   **{"Append-Offset": info["Content-Length"], "Idempotency-Key": intent.hex()})[0] == 201
    return chunk


class InterruptUpload(Relay):
    def do_POST(self):
        key = unquote(self.path)
        if self.server.reject in key and ("/checkpoints/" in key or key.endswith("/0000000000000001")):
            self.server.rejected = key.split("/" + PREFIX, 1)[1]
            self.respond(507, headers=[("Content-Length", "0")])
        else:
            self.forward()


@contextmanager
def interrupted(endpoint, path):
    relay = HTTPRelay(("127.0.0.1", 0), InterruptUpload)
    relay.upstream = urlsplit(endpoint).netloc
    relay.fault = relay.lost = relay.rejected = None
    relay.reject = path
    relay.generation = relay.blob_posts = 0
    relay.lock = threading.Lock()
    thread = threading.Thread(target=relay.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
    thread.start()
    try:
        yield "http://127.0.0.1:" + str(relay.server_port), relay
        assert relay.rejected
    finally:
        relay.shutdown()
        thread.join()
        relay.server_close()


def state_bytes(directory):
    total = 0
    for shard in directory.glob("shard-*.sqlite"):
        with closing(sqlite3.connect(shard)) as db:
            total += db.execute("select size from meta").fetchone()[0]
    return total


def in_process(root):
    """Workers that run the storage themselves, including two groups sent at once."""
    address = f"127.0.0.1:{free_port()}"
    service = ["--listen", address, "--ssd-dir", str(root / "in-process")]
    # Inline and staged groups, each prepared while the other kind commits.
    pairs = [(b"a" * 9, b"b" * 300_000), (b"c" * 2_500_000, b"d")]
    expected = []
    for create in (True, False):
        with closing(Worker(create=create, service=service)) as writer:
            assert writer.recovered == expected
            for first, second in pairs:
                writer.p.stdin.write(struct.pack(">I", len(first) | 1 << 31) + first + frames(second))
                writer.p.stdin.flush()
                assert writer.p.stdout.read(2) == b"\x01\x01"
                expected += [first, second]
            if not create:
                # Another gateway can take the journal over through the listen address.
                with closing(Worker("http://" + address)) as other:
                    assert other.recovered == expected and other.put(b"replacement")
                    expected.append(b"replacement")
                    writer.p.stdin.write(struct.pack(">I", 4 | 1 << 31) + b"late" + frames(b"later"))
                    writer.p.stdin.flush()
                    assert writer.p.stdout.read(1) == b"" and writer.p.wait(5) != 0
    # The gateway closes the input to stop its worker. The port and disk are free at once.
    writer = Worker(service=service)
    writer.p.stdin.close()
    assert writer.p.wait(5) == 0
    writer.p.stdout.close()
    with closing(Worker(service=service)) as writer:
        assert writer.recovered == expected


def replicated(root):
    """Workers that are voters start together, and outlive the loss of one of them."""
    ports = [free_port() for _ in range(3)]
    peers = ",".join(f"{i}=http://127.0.0.1:{port}" for i, port in enumerate(ports, 1))
    env = {"APPEND_RAFT_TOKEN": "peers", "AWS_ACCESS_KEY_ID": "unused", "AWS_SECRET_ACCESS_KEY": "unused"}
    # The voters need no bucket until they drain.
    bucket = ["--bucket", "unused", "--allow-http", "--endpoint", f"http://127.0.0.1:{free_port()}"]
    services = [["--listen", f"127.0.0.1:{port}", "--ssd-dir", str(root / f"voter-{i}"), "--node-id", str(i),
                 "--raft-peers", peers, *bucket] for i, port in enumerate(ports, 1)]
    with ThreadPoolExecutor(3) as pool:
        workers = list(pool.map(lambda i: Worker(create=True, service=services[i], name=f"node-{i}", env=env), range(3)))
        try:
            assert all(pool.map(lambda worker: worker.put(b"before"), workers))
            for lost in range(3):
                # Whichever voters lead, some journals lose their leader here.
                workers[lost].close()
                rest = [worker for worker in workers if worker is not workers[lost]]
                for _ in range(3):
                    assert all(pool.map(lambda worker: worker.put(b"after"), rest))
                workers[lost] = Worker(service=services[lost], name=f"node-{lost}", env=env)
                assert workers[lost].recovered[0] == b"before"
        finally:
            for worker in workers:
                worker.close()


def main():
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        ssd = root / "ssd"
        snapshot = root / "projection"
        options = ["--ssd-dir", str(ssd), "--allow-retire"]
        large = b"historical" * 140000
        with proxy(root, extra=options) as (endpoint, _):
            with interrupted(endpoint, "/blob/") as (faulty, relay), closing(Worker(faulty, create=True)) as first:
                assert not first.put(large)
            missing_blob = relay.rejected
            with closing(Worker(endpoint, create=True)) as writer:
                assert writer.put(large)
                snapshot.write_bytes(frames(b"obsolete projection"))
                with checkpoint(endpoint, snapshot) as (stale, observed):
                    assert observed == [large]
                    assert writer.put(b"retained")
                    publish(stale, False)
            assert request(endpoint, "checkpoints/0000000000000001", "HEAD")[0] == 404

            legacy = b"legacy" * 50000
            old_chunk = legacy_blob(endpoint, legacy)
            original = [large, b"retained", legacy]
            snapshot.write_bytes(frames(large))
            with interrupted(endpoint, "/snapshot/") as (faulty, relay):
                with checkpoint(faulty, snapshot) as (partial, observed):
                    assert observed == original
                    publish(partial, False)
            missing = relay.rejected
            staged = missing.rsplit("/", 1)[0] + "/0000000000000000"
            assert request(endpoint, staged, "HEAD")[0] == 200
            assert request(endpoint, missing, "HEAD")[0] == 404
            # Fail the index publication after the tail seal. Recovery can still
            # walk the old pages, including the padded page, and retry the checkpoint.
            with interrupted(endpoint, "/checkpoints/") as (faulty, _):
                with checkpoint(faulty, snapshot) as (sealed, observed):
                    assert observed == original
                    publish(sealed, False)
            snapshot.write_bytes(frames(b"retained"))
            with checkpoint(endpoint, snapshot) as (compactor, observed):
                assert observed == original
                publish(compactor, True)

            with closing(Worker(endpoint)) as writer:
                assert writer.recovered == [b"retained"]
                assert writer.put(b"tail")

            # Interrupt collection after the first obsolete chunk has been retired.
            status, _, headers = request(endpoint, staged, "HEAD")
            assert status == 200
            assert request(endpoint, staged, "DELETE", **{"If-Match": headers["ETag"]})[0] == 204
            before = state_bytes(ssd)
            collect = command(endpoint, "--collect")
            subprocess.run(collect, env=ENV, check=True)
            assert state_bytes(ssd) < before - len(large)
            for key in (staged, missing, missing_blob, old_chunk, "log/0000000000000000"):
                assert request(endpoint, key, "HEAD")[0] == 410
                assert request(endpoint, key, "POST", **{"Append-Offset": "0", "Idempotency-Key": "late"})[0] == 410
            assert b"Retired 0 " in subprocess.check_output(collect, env=ENV)

            _, index, _ = request(endpoint, "checkpoints/0000000000000001", "GET")
            old_id = bytes(json.loads(index)["id"]).hex()
            snapshot.write_bytes(frames(b"second"))
            with checkpoint(endpoint, snapshot) as (compactor, observed):
                assert observed == [b"retained", b"tail"]
                publish(compactor, True)
            subprocess.run(collect, env=ENV, check=True)
            assert request(endpoint, f"snapshot/{old_id}/0000000000000000", "HEAD")[0] == 410

        with proxy(root, extra=options) as (endpoint, _), closing(Worker(endpoint)) as writer:
            assert writer.recovered == [b"second"] and writer.put(b"after restart")
        in_process(root)
        replicated(root)
        print("PASS stale checkpoint, interrupted upload and collection, two checkpoints, SSD reclamation, restart, and storage and voters in the workers")


if __name__ == "__main__":
    main()
