#!/usr/bin/env python3
"""Kill the server around every storage write of a checkpoint and its cleanup."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import http.client
import json
import os
import random
import tempfile
import threading
from urllib.parse import unquote, urlsplit

from support import Client, TOKEN, checkpoint, info, proxy, server, wait_for
from verify import HTTPRelay, Relay

LOST = (EOFError, ConnectionResetError, BrokenPipeError)


class Tap(Relay):
    """Record every storage write, and stop the engine at a chosen one."""

    def write(self):
        state = self.server
        path = unquote(self.path).split("/v1/objects/redis-aof/v1/", 1)[1]
        with state.lock:
            state.touched.add(path)
            index = len(state.writes) if state.armed else None
            if state.armed:
                state.writes.append((self.command, path))
        if state.hold and state.hold in path:
            state.waiting.set()
            assert state.release.wait(timeout=20)
        when, target = state.crash or (None, None)
        if index is not None and index == target:
            if when == "before":
                state.victim.kill()
                state.victim.wait()
                self.close_connection = True
                return
            self.forward()
            state.victim.kill()
            return
        if index is not None and target is not None and index > target:
            # A dead process sends nothing more.
            self.close_connection = True
            return
        self.forward()

    do_POST = do_DELETE = write


@contextmanager
def tap(upstream):
    relay = HTTPRelay(("127.0.0.1", 0), Tap)
    relay.upstream = urlsplit(upstream).netloc
    relay.fault = relay.lost = relay.crash = relay.hold = relay.victim = None
    relay.generation = relay.blob_posts = 0
    relay.lock = threading.Lock()
    relay.waiting, relay.release = threading.Event(), threading.Event()
    relay.touched, relay.writes, relay.armed = set(), [], False
    threading.Thread(target=relay.serve_forever, kwargs={"poll_interval": .01}, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{relay.server_port}", relay
    finally:
        relay.shutdown()
        relay.server_close()


def storage(upstream, method, path):
    with closing(http.client.HTTPConnection(urlsplit(upstream).netloc, timeout=5)) as conn:
        conn.request(method, "/v1/objects/redis-aof/v1/" + path, headers={"Authorization": "Bearer " + TOKEN})
        response = conn.getresponse()
        return response.status, response.read()


def leftovers(upstream, name, touched):
    """Return superseded objects that are still readable, and check the rest."""
    indexes = []
    while (reply := storage(upstream, "GET", f"{name}/checkpoints/{len(indexes) + 1:016x}"))[0] == 200:
        indexes.append(json.loads(reply[1]))
    latest = indexes[-1]
    stale = []
    # The server may still be writing.
    for path in list(touched):
        _, kind, *rest = path.split("/")
        if kind == "checkpoints":
            continue
        live = (int(rest[0], 16) >= latest["first_part"] if kind == "log"
                else rest[0] == bytes(latest["id"]).hex() if kind == "snapshot" else False)
        status = storage(upstream, "HEAD", path)[0]
        if live:
            assert status in (200, 404), (path, status)
        elif status == 200:
            stale.append(path)
    return stale


def noise(seed, size):
    return random.Random(seed).randbytes(size)


def populate(c):
    """Leave a published checkpoint, a multi-chunk flush and small commits."""
    assert c.call("SET", "big", noise(1, 1_200_000)) == "OK"
    checkpoint(c)
    assert c.call("SET", "big", noise(2, 1_200_000)) == "OK"
    assert c.call("SELECT", 5) == "OK"
    for i in range(3):
        assert c.call("INCR", "counter") == i + 1


def verify(c, acknowledged):
    assert c.call("GET", "big") == noise(2, 1_200_000)
    assert c.call("GET", "counter") is None
    assert c.call("SELECT", 5) == "OK"
    value = int(c.call("GET", "counter"))
    # The last write may have committed without a reply reaching this client.
    assert acknowledged <= value <= acknowledged + 1, (value, acknowledged)
    return value


def crash(upstream, name, point):
    """Return the writes of an uninterrupted run if `point` is None."""
    with tap(upstream) as (endpoint, relay):
        acknowledged = 3
        with server(endpoint=endpoint, name=name) as (path, engine), Client(path) as c:
            populate(c)
            wait_for(lambda: not leftovers(upstream, name, relay.touched - {
                p for p in relay.touched if "/blob/" in p or "/log/" in p}), "first cleanup did not finish")
            relay.victim, relay.crash = engine, point
            relay.armed = True
            try:
                assert c.call("BGREWRITEAOF") == "Background append only file rewriting started"
                # Commits continue while the checkpoint is written and published.
                while acknowledged < 6:
                    acknowledged = c.call("INCR", "counter")
                if point is None:
                    wait_for(lambda: info(c)["aof_rewrite_in_progress"] == "0", "checkpoint did not finish")
                    wait_for(lambda: not leftovers(upstream, name, relay.touched), "cleanup did not finish")
                    return relay.writes
            except LOST:
                pass
            engine.wait(timeout=20)
        relay.armed, relay.crash = False, None
        with server(endpoint=endpoint, name=name) as (path, _), Client(path) as c:
            value = verify(c, acknowledged)
            checkpoint(c)
            assert c.call("INCR", "counter") == value + 1
            wait_for(lambda: not leftovers(upstream, name, relay.touched), f"{point} left obsolete data")
        with server(endpoint=endpoint, name=name) as (path, _), Client(path) as c:
            assert verify(c, value + 1) == value + 1


def crashes(upstream):
    writes = crash(upstream, "baseline", None)
    kinds = [(method, path.split("/")[1]) for method, path in writes]
    for kind in (("POST", "log"), ("POST", "snapshot"), ("POST", "checkpoints"),
                 ("DELETE", "snapshot"), ("DELETE", "blob"), ("DELETE", "log")):
        assert kind in kinds, (kind, kinds)
    points = [(when, i) for i in range(len(writes)) for when in ("before", "after")]
    with ThreadPoolExecutor(max_workers=os.cpu_count()) as pool:
        list(pool.map(lambda p: crash(upstream, f"crash-{p[0]}-{p[1]}", p), points))
    return len(points)


def replaced_primary(upstream):
    """A stalled primary resumes its checkpoint after a replacement published one."""
    with tap(upstream) as (slow, relay), server(endpoint=slow, name="replaced") as (old_path, old), \
            Client(old_path) as a:
        populate(a)
        relay.hold = "/checkpoints/"
        assert a.call("BGREWRITEAOF") == "Background append only file rewriting started"
        assert relay.waiting.wait(timeout=20)
        with tap(upstream) as (endpoint, other):
            with server(endpoint=endpoint, name="replaced") as (path, _), Client(path) as b:
                assert verify(b, 3) == 3
                assert b.call("INCR", "counter") == 4
                checkpoint(b)
                assert b.call("INCR", "counter") == 5
                # The old primary's staged snapshot is obsolete too.
                touched = relay.touched | other.touched
                wait_for(lambda: not leftovers(upstream, "replaced", touched), "cleanup did not finish")
                relay.release.set()
                wait_for(lambda: info(a)["aof_rewrite_in_progress"] == "0", "old checkpoint did not finish")
                assert info(a)["aof_last_bgrewrite_status"] == "err"
                try:
                    a.call("INCR", "counter")
                except LOST:
                    old.wait(timeout=5)
                else:
                    raise AssertionError("a replaced primary acknowledged a write")
                assert b.call("INCR", "counter") == 6
            with server(endpoint=endpoint, name="replaced") as (path, _), Client(path) as c:
                assert verify(c, 6) == 6


def automatic(upstream):
    """Growth alone bounds the replay of a small dataset with a long history."""
    options = ("--auto-aof-rewrite-min-size", "256kb")
    with server(endpoint=upstream, name="automatic", extra=options) as (path, _), Client(path) as c:
        for batch in range(2):
            before = int(info(c)["aof_rewrites"])
            for i in range(60):
                assert c.call("SET", "key", noise(60 * batch + i, 50_000)) == "OK"

            def settled():
                # The server checks its thresholds ten times a second, so a fast
                # host can finish the whole batch before the first checkpoint.
                state = info(c)
                return (int(state["aof_rewrites"]) > before and state["aof_rewrite_in_progress"] == "0"
                        and int(state["aof_current_size"]) <= 256 * 1024)

            wait_for(settled, "automatic checkpoints did not bound the replay")
            assert info(c)["aof_last_bgrewrite_status"] == "ok"
    with server(endpoint=upstream, name="automatic", extra=("--auto-aof-rewrite-percentage", "0")) as (path, _), \
            Client(path) as c:
        assert c.call("GET", "key") == noise(119, 50_000)
        size = int(info(c)["aof_current_size"])
        assert size <= 256 * 1024, f"replayed {size} of about 6000000 bytes"


def without_cleanup():
    """A service without retirement still gets checkpoints and keeps its history."""
    with tempfile.TemporaryDirectory() as directory, proxy(directory, extra=["--memory"]) as (upstream, _), \
            tap(upstream) as (endpoint, relay):
        with server(endpoint=endpoint, name="kept") as (path, _), Client(path) as c:
            populate(c)
            checkpoint(c)
            relay.armed = True
            assert c.call("INCR", "counter") == 4
        assert leftovers(upstream, "kept", relay.touched)
        with server(endpoint=endpoint, name="kept") as (path, _), Client(path) as c:
            assert verify(c, 4) == 4


def damaged(upstream):
    """Refuse to start, rather than fall back, if a published snapshot is unreadable."""
    with tap(upstream) as (endpoint, relay):
        with server(endpoint=endpoint, name="damaged") as (path, _), Client(path) as c:
            populate(c)
        chunk = max(p for p in relay.touched if "/snapshot/" in p)
        with closing(http.client.HTTPConnection(urlsplit(upstream).netloc, timeout=5)) as conn:
            auth = {"Authorization": "Bearer " + TOKEN}
            conn.request("HEAD", "/v1/objects/redis-aof/v1/" + chunk, headers=auth)
            response = conn.getresponse()
            response.read()
            conn.request("DELETE", "/v1/objects/redis-aof/v1/" + chunk,
                         headers={**auth, "If-Match": response.headers["ETag"]})
            assert conn.getresponse().status == 204
        try:
            with server(endpoint=endpoint, name="damaged"):
                pass
        except RuntimeError as error:
            assert "exited during startup" in str(error)
        else:
            raise AssertionError("the server started without its checkpoint")


def main():
    with tempfile.TemporaryDirectory() as directory, \
            proxy(directory, extra=["--memory", "--allow-retire"]) as (upstream, _):
        count = crashes(upstream)
        replaced_primary(upstream)
        automatic(upstream)
        damaged(upstream)
    without_cleanup()
    print(f"Recovered from {count} crash points. Replaced primary, automatic checkpoint, "
          "missing snapshot and retained history checks passed.")


if __name__ == "__main__":
    main()
