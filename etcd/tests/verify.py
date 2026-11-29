#!/usr/bin/env python3
"""Bounded process-crash and append-receipt checks for the native Raft journal."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit

from client import encoded, request
from integration import ROOT, child, endpoint, wait_for

KEY = b"/journal-test"
STAGES = [("write", "transaction"), ("lost-receipt",), ("hold",), ("refuse",),
          ("takeover",), ("ack-crash",)]


class Gate(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def forward(self):
        gate = self.server
        data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        frame = json.loads(data) if self.command == "POST" and "/pages/" in self.path else {}
        ready = json.loads(base64.b64decode(frame["inline"])) if "inline" in frame else {}
        targeted = any(KEY in base64.b64decode(entry) for entry in ready.get("entries", []))
        intent = (self.headers.get("Idempotency-Key"), self.headers.get("Append-Offset"), data)
        if targeted and gate.fault == "hold":
            gate.waiting.set()
            gate.release.wait(timeout=5)
        if targeted and gate.fault == "refuse":
            self.send_error(409)
            return
        # The sensitivity check models a storage service falsely acknowledging
        # an unpublished suffix. Real commits always go to the production proxy.
        if targeted and gate.fault == "phantom":
            gate.phantom = True
        if gate.phantom and frame:
            size, offset = len(data), int(intent[1])
            total = size + offset
            receipt = dict(request_id=intent[0], offset=offset, length=size,
                           total_length=total, generation=frame["seq"] % 64 + 1)
            payload = json.dumps(dict(receipt=receipt, replayed=False)).encode()
            self.send_response(201)
            self.send_header("Content-Length", len(payload))
            self.end_headers()
            self.wfile.write(payload)
            return
        conn = HTTPConnection(gate.upstream, timeout=5)
        try:
            headers = {k: v for k, v in self.headers.items() if k.lower() in
                       {"idempotency-key", "append-offset", "range", "authorization"}}
            conn.request(self.command, self.path, body=data, headers=headers)
            reply = conn.getresponse()
            body, status = reply.read(), reply.status
            if targeted and gate.fault == "lost-receipt" and status == 201:
                gate.lost = intent
                self.send_error(503)
                return
            if gate.lost == intent and status == 200:
                gate.replayed = True
            self.send_response(status)
            for key, value in reply.getheaders():
                if key.lower() in ("content-length", "content-type", "content-range"):
                    self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        finally:
            conn.close()

    do_GET = do_HEAD = do_POST = forward


class World:
    def __init__(self, stack, mutant):
        self.stack = stack
        self.work = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("APPEND_", "ETCD_"))}
        self.env.update(GOMAXPROCS="2", TOKIO_WORKER_THREADS="2")
        origin = endpoint()
        proxy = stack.enter_context(child([ROOT / "target/release/append-proxy", "--memory", "--listen",
                                           urlsplit(origin).netloc], self.env, self.work / "proxy.log"))
        wait_for(lambda: request(origin + "/healthz"), proxy, "append service")
        gate = self.gate = ThreadingHTTPServer(("127.0.0.1", 0), Gate)
        gate.upstream = urlsplit(origin).netloc
        gate.fault, gate.lost, gate.replayed, gate.phantom = None, None, False, False
        gate.waiting, gate.release = threading.Event(), threading.Event()
        stack.callback(gate.server_close)
        threading.Thread(target=lambda: gate.serve_forever(.01), daemon=True).start()
        stack.callback(gate.shutdown)
        self.starts, self.value, self.revision, self.mutant = 0, None, 1, mutant
        self.start()

    def start(self):
        client, peer = endpoint(), endpoint()
        args = [ROOT / "target/release/append-etcd", "--endpoint", f"http://127.0.0.1:{self.gate.server_port}",
                "--allow-http", "--journal", "bounded", "--cache-dir", self.work]
        if self.starts == 0:
            args.append("--create")
        self.starts += 1
        args += ["--", f"--listen-client-urls={client}", f"--advertise-client-urls={client}",
                 f"--listen-peer-urls={peer}", f"--initial-advertise-peer-urls={peer}",
                 f"--initial-cluster=default={peer}", "--heartbeat-interval=20", "--election-timeout=100"]
        self.member = self.stack.enter_context(child(args, self.env, self.work / f"member-{self.starts}.log"))
        self.client = client
        wait_for(lambda: request(client + "/readyz").strip() == b"ok", self.member, "gateway")

    def put(self, value, txn=False):
        write = dict(key=encoded(KEY), value=encoded(value.encode()))
        if txn:
            response = request(self.client + "/v3/kv/txn", {
                "compare": [], "success": [{"request_put": write}, {"request_range": {"key": encoded(KEY)}}]})
            result = json.loads(response)
            assert result["succeeded"] and result["responses"][1]["response_range"]["kvs"][0]["value"] == write["value"]
        else:
            result = json.loads(request(self.client + "/v3/kv/put", write))
        return int(result["header"]["revision"])

    def observe(self, origin=None):
        raw = request((origin or self.client) + "/v3/kv/range", dict(key=encoded(KEY)), timeout=3)
        result = json.loads(raw)
        kv = result.get("kvs", [])
        return (base64.b64decode(kv[0]["value"]).decode() if kv else None, int(result["header"]["revision"]))

    def crash(self):
        self.member.kill()
        self.member.wait(timeout=5)

    def step(self, action, value):
        checks = []

        def check(prop, passed):
            checks.append(dict(id="etcd." + prop, ok=bool(passed), signature=prop + "-mismatch"))

        if action == "takeover":
            old, client = self.member, self.client
            self.start()
            try:
                self.observe(client)
                refused = False
            except (HTTPException, OSError):
                refused = True
            check("fence", refused and old.wait(timeout=5) != 0)
        elif action == "refuse":
            self.gate.fault = action
            try:
                self.put(value)
                refused = False
            except (HTTPException, OSError):
                refused = True
            check("publish", refused and self.member.wait(timeout=5) != 0)
            self.gate.fault = None
            self.start()
        else:
            self.gate.fault = "phantom" if self.mutant and action == "ack-crash" else action
            with ThreadPoolExecutor(1) as executor:
                write = executor.submit(self.put, value, action == "transaction")
                if action == "hold":
                    try:
                        assert self.gate.waiting.wait(timeout=5)
                        # The RPC must still be pending after the target entry reached storage.
                        time.sleep(.075)
                        check("publish", not write.done())
                    finally:
                        self.gate.release.set()
                check("revision", write.result(timeout=8) == self.revision + 1)
            if action == "lost-receipt":
                check("retry", self.gate.replayed)
            self.value, self.revision = value, self.revision + 1
            if action == "ack-crash":
                self.crash()
                self.gate.fault, self.gate.phantom = None, False
                self.start()
            self.gate.fault = None
        observed = self.observe()
        check("recovery", observed == (self.value, self.revision))
        return checks, observed


def main():
    with ExitStack() as stack:
        for step, line in enumerate(sys.stdin):
            req = json.loads(line)
            if req["protocol"] != 1 or req["request_id"] != step:
                raise ValueError("invalid protocol envelope")
            if step == 0:
                assert req["op"] == "reset"
                world = World(stack, "--phantom" in sys.argv)
                checks, observed, witnesses = [], world.observe(), []
            else:
                op = req["action"]["id"]
                checks, observed = world.step(op, f"{op}-{step}")
                witnesses = [op]
            terminal = step == len(STAGES) or any(not c["ok"] for c in checks)
            enabled = [] if terminal else [dict(id=op, kind="workload" if step == 0 else "fault")
                                           for op in STAGES[step]]
            state = sha256(json.dumps([step, world.value, world.revision, observed]).encode()).hexdigest()
            print(json.dumps(dict(protocol=1, request_id=step, state=state, enabled=enabled, checks=checks,
                                  terminal=terminal, witnesses=witnesses, observation=observed)), flush=True)
            if terminal:
                return


if __name__ == "__main__":
    main()
