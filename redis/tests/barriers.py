#!/usr/bin/env python3
"""Probe reply timing, a failed multi-chunk transaction and damage during recovery."""
from contextlib import ExitStack
import os
from pathlib import Path
import select
import subprocess
import tempfile
import urllib.request

from support import Client, ENGINE, TOKEN, encode, proxy
from verify import World


def barriers():
    with ExitStack() as stack:
        world = World(stack, False)
        with Client(world.client.socket.getpeername()) as reader:
            world.relay.fault = "hold"
            world.client.socket.sendall(encode("SET", "key", "before") + encode("GET", "key"))
            assert world.relay.waiting.wait(timeout=5)
            reader.socket.sendall(encode("GET", "key"))
            try:
                readable, _, _ = select.select([reader.socket, world.client.socket], [], [], .1)
                assert not readable, "a client saw data before the remote commit"
            finally:
                world.relay.release.set()
            assert world.client.read() == "OK" and world.client.read() == b"before"
            assert reader.read() == b"before"

        before = world.relay.blob_posts
        assert world.client.call("MULTI") == "OK"
        assert world.client.call("SET", "key", b"z" * 2_500_000) == "QUEUED"
        assert world.client.call("SET", "second", "uncommitted") == "QUEUED"
        world.relay.fault = "reject"
        try:
            reply = world.client.call("EXEC")
        except (EOFError, ConnectionResetError):
            pass
        else:
            raise AssertionError(f"failed remote commit returned a reply: {reply}")
        assert world.relay.blob_posts >= before + 3
        world.restart()
        assert world.client.call("MGET", "key", "second") == [b"before", None]


def corruption():
    with tempfile.TemporaryDirectory() as directory, proxy(directory) as (origin, _):
        # Valid framing and size, with a damaged SHA-256 on an inline record.
        frame = b"RJL1\x01" + (1).to_bytes(8, "big") + bytes(16 + 32) + b"x"
        url = origin + "/v1/objects/redis-aof/v1/damaged/log/0000000000000000"
        request = urllib.request.Request(url, data=frame,
                                         headers={"Idempotency-Key": "damaged-fixture", "Append-Offset": "0",
                                                  "Authorization": "Bearer " + TOKEN})
        with urllib.request.urlopen(request, timeout=5) as response:
            assert response.status == 201
        result = subprocess.run([ENGINE, "--port", "0", "--unixsocket", str(Path(directory) / "r.sock")],
                                cwd=directory, env=dict(os.environ, S3_REDIS_ENDPOINT=origin,
                                                       S3_REDIS_NAME="damaged", APPEND_BEARER_TOKEN=TOKEN),
                                capture_output=True, timeout=5)
        assert result.returncode != 0 and b"journal checksum mismatch" in result.stderr, result


if __name__ == "__main__":
    barriers()
    corruption()
    print("Reply barrier, abandoned chunks and recovery checksum checks passed.")
