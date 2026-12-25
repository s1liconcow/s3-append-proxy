#!/usr/bin/env python3
"""Exercise native clients, concurrent pipelines, object rotation and cold recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from support import Client, ENGINE, ROOT, checkpoint, encode, free_port, proxy, server

sys.path.insert(0, str(ROOT / "scripts"))
from rustfs_service import ACCESS_KEY, BUCKET, REGION, SECRET_KEY, rustfs  # noqa: E402


def storage_options(directory, s3_endpoint):
    if s3_endpoint is None:
        return ["--ssd-dir", str(Path(directory) / "ssd"), "--allow-retire"], {}
    return (["--allow-retire", "--endpoint", s3_endpoint, "--allow-http", "--bucket", BUCKET,
             "--prefix", "redis-integration", "--region", REGION],
            {"AWS_ACCESS_KEY_ID": ACCESS_KEY, "AWS_SECRET_ACCESS_KEY": SECRET_KEY})


def kill(child):
    child.kill()
    child.wait(timeout=5)


@contextmanager
def separate(directory, s3_endpoint, name):
    options, env = storage_options(directory, s3_endpoint)
    with proxy(directory, extra=options, env=env) as (endpoint, storage):
        with server(endpoint=endpoint, name=name) as (path, engine):
            yield path, [engine, storage]


@contextmanager
def embedded(directory, s3_endpoint, name):
    options, env = storage_options(directory, s3_endpoint)
    with server(name=name, env=env, service=["--listen", f"127.0.0.1:{free_port()}", *options]) as (path, engine):
        yield path, [engine]


def exercise(run, s3_endpoint, name, checkpoints):
    # Cross both the inline boundary and multiple 1 MiB staging chunks.
    large = bytes(range(256)) * 9000
    with tempfile.TemporaryDirectory() as directory:
        with run(directory, s3_endpoint, name) as (path, processes), Client(path) as c:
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
            for child in processes:
                kill(child)
        with run(directory, s3_endpoint, name) as (path, _), Client(path) as c:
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


def relative_disk():
    """The path of the disk starts where Redis starts, not in its data directory."""
    with tempfile.TemporaryDirectory() as data:
        service = ["--listen", f"127.0.0.1:{free_port()}", "--ssd-dir", "disk"]
        with server(name="relative", extra=["--dir", data], service=service) as (path, _):
            assert (path.parent / "disk").is_dir() and not (Path(data) / "disk").exists()


def orphan():
    """Restart at once, on the same port and disk, while a checkpoint's child survives."""
    with tempfile.TemporaryDirectory() as directory:
        listen, disk = f"127.0.0.1:{free_port()}", str(Path(directory) / "ssd")
        service = ["--listen", listen, "--ssd-dir", disk]
        with server(name="orphan", service=service, extra=["--rdb-key-save-delay", "2000000"]) as (path, engine):
            with Client(path) as c:
                assert [c.call("INCR", key) for key in "abc"] == [1, 1, 1]
                assert c.call("BGREWRITEAOF") == "Background append only file rewriting started"
                child = int(Path(f"/proc/{engine.pid}/task/{engine.pid}/children").read_text())
                kill(engine)
        with server(name="orphan", service=service) as (path, engine), Client(path) as c:
            assert Path(f"/proc/{child}").exists(), "the child ended too early for this test"
            assert c.call("MGET", "a", "b", "c") == [b"1", b"1", b"1"]
            # Another process can use the storage, and take over the database.
            with server(endpoint=f"http://{listen}", name="orphan") as (other, _), Client(other) as d:
                assert d.call("INCR", "a") == 2
                assert c.call("GET", "a") == b"1"
                try:
                    raise AssertionError(f"a displaced primary replied: {c.call('INCR', 'a')}")
                except (EOFError, ConnectionResetError):
                    assert engine.wait(timeout=5) == 1
        with server(name="orphan", service=service) as (path, engine), Client(path) as c:
            assert c.call("GET", "a") == b"2"
            engine.terminate()
            assert engine.wait(timeout=5) == 0
    failed = subprocess.run([ENGINE, "--port", "0", "--", "--memory", "--no-such-option"], capture_output=True, timeout=5)
    assert failed.returncode != 0 and b"--no-such-option" in failed.stderr, failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs", action="store_true", help="use a fresh Docker RustFS bucket")
    args = parser.parse_args()
    with (rustfs() if args.rustfs else nullcontext(None)) as origin:
        for run in (separate, embedded):
            exercise(run, origin, f"{run.__name__}-history", False)
            exercise(run, origin, f"{run.__name__}-checkpoints", True)
    if not args.rustfs:
        orphan()
        relative_disk()
    print("Cold recovery, checkpoint and concurrent pipeline checks passed on " +
          ("direct S3 via RustFS" if args.rustfs else "the SSD append tier") + ", in its own process and in the server's.")
