#!/usr/bin/env python3
"""Bounded byte-history oracle for the production Kafka journal worker."""
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import threading
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
# Both engines use the same append protocol, including its lost-receipt fault fixture.
sys.path.insert(0, str(ROOT / "redis/tests"))
from support import RELEASE, TOKEN, proxy
from verify import HTTPRelay, Relay

ACTIONS = {"append": "workload", "blob": "workload", "lost-receipt": "fault",
           "reject": "fault", "kill-after-commit": "fault", "takeover": "schedule"}


class Worker:
    def __init__(self, endpoint=None, create=False, service=(), name="verification", env=None):
        command = [RELEASE / "kafka-journal", "--name", name, *(["--create"] if create else [])]
        command += ["--", *service] if service else ["--allow-http", "--endpoint", endpoint]
        self.p = subprocess.Popen(command,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                  env={**os.environ, "APPEND_BEARER_TOKEN": TOKEN, **(env or {})})
        self.recovered = []
        while True:
            size, = struct.unpack(">I", self.p.stdout.read(4))
            if size == 0:
                break
            data = self.p.stdout.read(size)
            if len(data) != size:
                raise EOFError("incomplete replay")
            self.recovered.append(data)
        if not create:
            self.p.stdin.write(b"\xa1")
            self.p.stdin.flush()
            if self.p.stdout.read(1) != b"\x01":
                raise RuntimeError("failed validation handshake")

    def put(self, value):
        self.p.stdin.write(struct.pack(">I", len(value)) + value)
        self.p.stdin.flush()
        return self.p.stdout.read(1) == b"\x01"

    def close(self):
        if self.p.poll() is None:
            self.p.kill()
        self.p.wait()
        self.p.stdin.close()
        self.p.stdout.close()


class History:
    def __init__(self, stack):
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        origin, _ = stack.enter_context(proxy(directory, extra=["--memory"]))
        relay = HTTPRelay(("127.0.0.1", 0), Relay)
        relay.upstream = urlsplit(origin).netloc
        relay.fault = relay.lost = None
        relay.generation = relay.blob_posts = 0
        relay.lock = threading.Lock()
        relay.replayed = False
        threading.Thread(target=relay.serve_forever, kwargs={"poll_interval": .01}, daemon=True).start()
        stack.callback(relay.server_close)
        stack.callback(relay.shutdown)
        self.relay = relay
        self.endpoint = f"http://127.0.0.1:{relay.server_port}"
        self.worker = Worker(self.endpoint, create=True)
        stack.callback(lambda: self.worker.close())
        self.expected = [b"bootstrap"]
        assert self.worker.put(self.expected[0])
        self.seq = 0

    def step(self, action, mutant):
        self.seq += 1
        value = (self.seq.to_bytes(4, "big") * (80000 if action == "blob" else 1))
        checks = []
        def check(key, ok):
            checks.append({"id": key, "ok": ok, **({} if ok else {"signature": key})})
        old = self.worker
        if action == "takeover":
            self.worker = Worker(self.endpoint)
            check("kafka.fence", not old.put(value))
            old.close()
        else:
            fault = {"lost-receipt": "lose", "reject": "reject", "kill-after-commit": "kill"}.get(action)
            if mutant and action == "append":
                fault = "phantom"  # Return a plausible receipt without a committed effect.
            self.relay.fault = fault
            self.relay.victim = old.p
            self.relay.replayed = False
            ack = old.put(value)
            check("kafka.ack", ack == (action not in ("reject", "kill-after-commit"))
                  and (action != "lost-receipt" or self.relay.replayed))
            if action != "reject":
                self.expected.append(value)
            old.close()
            self.worker = Worker(self.endpoint)
        check("kafka.integrity", self.worker.recovered == self.expected)
        if action == "reject":
            check("kafka.refusal", value not in self.worker.recovered)
        return checks


def main():
    with ExitStack() as stack:
        for line in sys.stdin:
            request = json.loads(line)
            step = request["request_id"]
            if request["op"] == "reset":
                history = History(stack)
                checks, witnesses = [], []
            else:
                action = request["action"]["id"]
                checks = history.step(action, "--mutant" in sys.argv[1:])
                witnesses = [action]
            terminal = step >= 12
            observed = history.worker.recovered
            digest = hashlib.sha256(b"".join(observed)).hexdigest()
            print(json.dumps(dict(protocol=1, request_id=step, state=digest,
                  enabled=[] if terminal else [dict(id=k, kind=v) for k, v in ACTIONS.items()],
                  checks=checks, witnesses=witnesses, terminal=terminal,
                  observation={"expected_count": len(history.expected), "recovered_count": len(observed)})),
                  flush=True)


if __name__ == "__main__":
    main()
