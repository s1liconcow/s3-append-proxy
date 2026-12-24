"""Process fixtures and a binary-safe RESP client for the Redis integration tests."""
import contextlib
import dataclasses
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
RELEASE = ROOT / "target/release"
ENGINE = RELEASE / "s3-redis-server"
TOKEN = "redis-integration-test-token"


@dataclasses.dataclass(frozen=True)
class Error:
    message: str


def encode(*args):
    fields = [x if isinstance(x, bytes) else str(x).encode() for x in args]
    return b"*%d\r\n" % len(fields) + b"".join(
        b"$%d\r\n" % len(x) + x + b"\r\n" for x in fields)


class Client:
    def __init__(self, path):
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(10)
        self.socket.connect(str(path))
        self.input = self.socket.makefile("rb")

    def read(self):
        line = self.input.readline()
        if not line:
            raise EOFError("Redis closed the connection")
        assert line.endswith(b"\r\n"), line
        kind, body = line[:1], line[1:-2]
        if kind == b"+":
            return body.decode()
        if kind == b"-":
            return Error(body.decode())
        if kind == b":":
            return int(body)
        if kind in (b"$", b"="):
            size = int(body)
            if size == -1:
                return None
            value = self.input.read(size)
            assert len(value) == size and self.input.read(2) == b"\r\n"
            return value
        if kind in (b"*", b">", b"~"):
            size = int(body)
            return None if size == -1 else [self.read() for _ in range(size)]
        if kind == b"%":
            return {self.read(): self.read() for _ in range(int(body))}
        if kind == b"_":
            return None
        if kind == b"#":
            return body == b"t"
        if kind == b",":
            return float(body)
        raise AssertionError(f"unexpected RESP type {kind!r}")

    def call(self, *args):
        self.socket.sendall(encode(*args))
        return self.read()

    def close(self):
        self.input.close()
        self.socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def info(client):
    lines = client.call("INFO", "persistence").decode().splitlines()
    return dict(line.split(":", 1) for line in lines if ":" in line)


def wait_for(probe, what, seconds=20):
    deadline = time.monotonic() + seconds
    while not (result := probe()):
        if time.monotonic() > deadline:
            raise TimeoutError(what)
        time.sleep(.02)
    return result


def checkpoint(client):
    """Publish a checkpoint of the current dataset."""
    reply = client.call("BGREWRITEAOF")
    assert reply == "Background append only file rewriting started", reply
    wait_for(lambda: info(client)["aof_rewrite_in_progress"] == "0", "checkpoint did not finish")
    assert info(client)["aof_last_bgrewrite_status"] == "ok"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def process(argv, directory, env=None):
    with tempfile.TemporaryFile() as log:
        child = subprocess.Popen(argv, cwd=directory, env=env, stdout=log, stderr=log)
        try:
            yield child
        except BaseException:
            log.seek(0)
            import sys
            sys.stderr.write(log.read()[-4000:].decode(errors="replace"))
            raise
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)


def wait_ready(child, probe):
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise RuntimeError(f"process exited during startup ({child.returncode})")
        try:
            if probe():
                return
        except (OSError, EOFError):
            pass
        time.sleep(.015)
    raise TimeoutError("service startup timed out")


@contextlib.contextmanager
def proxy(directory, *, extra=None, env=None):
    address = f"127.0.0.1:{free_port()}"
    origin = f"http://{address}"
    child_env = {k: v for k, v in os.environ.items() if not k.startswith(("APPEND_", "AWS_"))}
    child_env.update(APPEND_BEARER_TOKEN=TOKEN, **(env or {}))
    options = extra if extra is not None else ["--ssd-dir", str(Path(directory) / "ssd")]
    with process([RELEASE / "append-proxy", "--listen", address, *options], directory, child_env) as child:
        def ready():
            with urllib.request.urlopen(origin + "/healthz", timeout=1) as response:
                return response.status == 200
        wait_ready(child, ready)
        yield origin, child


@contextlib.contextmanager
def server(executable=ENGINE, *, endpoint=None, name="integration", port=0, extra=(), service=(), env=None):
    # `service` holds append-proxy options, and runs one in the server's process.
    # Fresh directory on every launch; recovering a cache or old dump is impossible.
    with tempfile.TemporaryDirectory(prefix="s3-redis-") as directory:
        path = Path(directory) / "redis.sock"
        child_env = {k: v for k, v in os.environ.items() if not k.startswith(("S3_REDIS_", "APPEND_"))}
        child_env.update(env or {})
        if endpoint is not None:
            child_env.update(S3_REDIS_ENDPOINT=endpoint, S3_REDIS_NAME=name, APPEND_BEARER_TOKEN=TOKEN)
        if service:
            child_env.update(S3_REDIS_NAME=name, APPEND_BEARER_TOKEN=TOKEN)
            extra = [*extra, "--", *service]
        argv = [executable, "--bind", "127.0.0.1", "--port", str(port),
                "--unixsocket", path, "--save", "", *extra]
        with process(argv, directory, child_env) as child:
            def ready():
                with Client(path) as client:
                    return client.call("PING") == "PONG"
            wait_ready(child, ready)
            yield path, child
