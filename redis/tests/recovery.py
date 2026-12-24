#!/usr/bin/env python3
"""Exercise native clients, concurrent pipelines, object rotation and cold recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
import sys
import tempfile
import time

from support import Client, ROOT, checkpoint, encode, proxy, server

sys.path.insert(0, str(ROOT / "scripts"))
from rustfs_service import ACCESS_KEY, BUCKET, REGION, SECRET_KEY, rustfs  # noqa: E402


def backend(directory, s3_endpoint):
    if s3_endpoint is None:
        return proxy(directory, extra=["--ssd-dir", str(Path(directory) / "ssd"), "--allow-retire"])
    return proxy(directory, extra=["--allow-retire", "--endpoint", s3_endpoint, "--allow-http", "--bucket", BUCKET,
                                    "--prefix", "redis-integration", "--region", REGION],
                 env={"AWS_ACCESS_KEY_ID": ACCESS_KEY, "AWS_SECRET_ACCESS_KEY": SECRET_KEY})


def kill(child):
    child.kill()
    child.wait(timeout=5)


def exercise(s3_endpoint, name, checkpoints):
    # Cross both the inline boundary and multiple 1 MiB staging chunks.
    large = bytes(range(256)) * 9000
    with tempfile.TemporaryDirectory() as directory:
        with backend(directory, s3_endpoint) as (endpoint, storage):
            with server(endpoint=endpoint, name=name) as (path, engine), Client(path) as c:
                assert c.call("SET", b"\0large\xff", large) == "OK"
                assert c.call("SELECT", 3) == "OK"
                assert c.call("FUNCTION", "LOAD", "#!lua name=checks\nredis.register_function('answer', function() return 42 end)") == b"checks"
                entry = c.call("XADD", "events", "*", "binary", b"\0\xff")
                assert isinstance(entry, bytes)
                assert c.call("SADD", "lot", "a", "b", "c") == 3
                removed = c.call("SPOP", "lot")
                assert removed in (b"a", b"b", b"c")
                assert c.call("HSET", "h", "f", b"\xff") == 1
                assert c.call("RPUSH", "list", "a", "b") == 2
                assert c.call("ZADD", "z", 1.25, "member") == 1
                assert c.call("MULTI") == "OK"
                assert c.call("SET", "atomic1", large) == "QUEUED"
                assert c.call("SET", "atomic2", "done") == "QUEUED"
                assert c.call("EXEC") == ["OK", "OK"]
                # Synchronous calls force more than a full journal part.
                for i in range(135):
                    assert c.call("INCR", "rotation") == i + 1

                if checkpoints:
                    checkpoint(c)

                def pipeline(_):
                    with Client(path) as conn:
                        conn.socket.sendall(encode("INCR", "concurrent") * 128)
                        return [conn.read() for _ in range(128)]

                with ThreadPoolExecutor(max_workers=12) as pool:
                    increments = [n for result in pool.map(pipeline, range(12)) for n in result]
                assert sorted(increments) == list(range(1, 1537))
                expiry = int(time.time() * 1000) + 60_000
                assert c.call("SET", "ttl", "live", "PXAT", expiry) == "OK"
                assert c.call("SET", "expired", "old", "PX", 10) == "OK"
                if checkpoints:
                    # Leave a tail in another database than the one the checkpoint ends with.
                    checkpoint(c)
                    assert c.call("SET", "tail", "after") == "OK"
                kill(engine)
            kill(storage)
        with backend(directory, s3_endpoint) as (endpoint, _):
            with server(endpoint=endpoint, name=name) as (path, _), Client(path) as c:
                assert c.call("GET", b"\0large\xff") == large
                assert c.call("GET", "concurrent") == b"1536"
                assert c.call("SELECT", 3) == "OK"
                assert c.call("GET", "rotation") == b"135"
                assert c.call("FCALL", "answer", 0) == 42
                assert c.call("XRANGE", "events", "-", "+") == [[entry, [b"binary", b"\0\xff"]]]
                assert set(c.call("SMEMBERS", "lot")) == {b"a", b"b", b"c"} - {removed}
                assert c.call("HGET", "h", "f") == b"\xff"
                assert c.call("LRANGE", "list", 0, -1) == [b"a", b"b"]
                assert c.call("ZSCORE", "z", "member") == b"1.25"
                assert c.call("MGET", "atomic1", "atomic2") == [large, b"done"]
                assert c.call("PEXPIRETIME", "ttl") == expiry
                assert c.call("GET", "expired") is None
                assert c.call("GET", "tail") == (b"after" if checkpoints else None)
                assert c.call("INCR", "rotation") == 136


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs", action="store_true", help="use a fresh Docker RustFS bucket")
    args = parser.parse_args()
    with (rustfs() if args.rustfs else nullcontext(None)) as origin:
        exercise(origin, "history", False)
        exercise(origin, "checkpoints", True)
    print("Cold recovery, checkpoint and concurrent pipeline checks passed on " +
          ("direct S3 via RustFS." if args.rustfs else "the SSD append tier."))
