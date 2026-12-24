#!/usr/bin/env python3
"""verify-local JSONL adapter that runs two release gateways on one volume."""
import json
import os
import signal
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from rig import EAGER, PREFIX, CApi, Http, Posix, Rig, lock

LEASE = 2
OPTIONS = ("--lease-seconds", str(LEASE), *EAGER)
STAGES = [("create",), ("overwrite", "truncate"), ("append", "rename"), ("before",), ("after",),
          ("crash",), ("unlink", "replace"), ("race",), ("pause",)]
FAULTS = {"before", "after", "crash", "race", "pause"}


class Gate(BaseHTTPRequestHandler):
    """Relays one gateway's requests and alters chosen journal commits."""
    protocol_version = "HTTP/1.1"

    def relay(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        headers = dict(self.headers)
        server = self.server
        journal = self.command == "POST" and "epoch" in self.path
        fault = server.fault if journal and server.marker in body else None
        if fault in ("before", "after"):
            server.fault = None
            server.hits.add(fault)
        expected = self.headers.get("Append-Offset")
        unsafe = journal and server.drop_offset and expected
        if unsafe:
            headers = {key: value for key, value in headers.items() if key.lower() != "append-offset"}
        status, reply, content = 503, [], b""
        if fault != "before":
            connection = HTTPConnection("127.0.0.1", server.upstream, timeout=20)
            connection.request(self.command, self.path, body, headers)
            response = connection.getresponse()
            result = response.status, response.getheaders(), response.read()
            connection.close()
            if unsafe:
                # Pretend that the condition held, as a store without it would.
                answer = json.loads(result[2])
                answer["receipt"]["offset"] = int(expected)
                answer["receipt"]["total_length"] = int(expected) + len(body)
                result = result[0], [], json.dumps(answer).encode()
            if fault != "after":
                status, reply, content = result
        self.send_response(status)
        for key, value in reply:
            if key.lower() not in ("connection", "transfer-encoding", "date"):
                self.send_header(key, value)
        if not any(key.lower() == "content-length" for key, _ in reply):
            self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(content)

    do_POST = do_PUT = do_GET = do_HEAD = do_DELETE = relay

    def log_message(self, *args):
        pass


class System:
    def __init__(self, rig, mutant):
        self.rig = rig
        self.mutant = mutant
        self.gate = ThreadingHTTPServer(("127.0.0.1", 0), Gate)
        self.gate.daemon_threads = True
        self.gate.upstream = int(rig.origin.rsplit(":", 1)[1])
        self.gate.fault, self.gate.marker, self.gate.drop_offset = None, b"", False
        self.gate.hits = set()
        threading.Thread(target=self.gate.serve_forever, daemon=True).start()
        self.second = rig.gateway("second", *OPTIONS, mount=False)
        self.others = {"second C": CApi(self.second.socket), "second HTTP": Http(self.second.http),
                       "second preload": Posix(PREFIX, self.second.preload_env())}
        self.start()
        self.others["second C"].mkdir("/w")
        self.others["second C"].write("/lock", b"")
        self.model = {}
        self.main = "/w/file"

    def start(self):
        self.first = self.rig.gateway("first", *OPTIONS, mount=False,
                                      proxy=f"http://127.0.0.1:{self.gate.server_port}")
        self.c = CApi(self.first.socket)
        self.mine = {"first C": self.c, "first HTTP": Http(self.first.http),
                     "first preload": Posix(PREFIX, self.first.preload_env())}

    def agrees(self):
        """Whether every interface of both gateways shows exactly the model."""
        names = sorted(path.removeprefix("/w/") for path in self.model)
        for name, client in {**self.mine, **self.others}.items():
            try:
                seen = client.list("/w"), {path: client.read(path) for path in self.model}
            except OSError as error:
                print(f"{name}: {error}", file=sys.stderr)
                return False
            if seen != (names, self.model):
                print(f"{name} shows {seen[0]}, expected {names}", file=sys.stderr)
                return False
        return True

    def pause(self):
        """Outlast the first gateway's lease, then write through its old handle."""
        handle = self.c.open(self.main, os.O_WRONLY)
        holder = lock(PREFIX, "flock", "wait", self.first.preload_env())
        waiter = None
        try:
            held = holder.stdout.readline() == "held\n"
            self.first.child.send_signal(signal.SIGSTOP)
            waiter = lock(PREFIX, "flock", "wait", self.second.preload_env())
            taken = waiter.stdout.readline() == "held\n"
            self.gate.drop_offset = self.mutant
            self.first.child.send_signal(signal.SIGCONT)
            try:
                self.c.call("pwrite", handle, b"stale", 5, 0)
                refused = False
            except OSError:
                refused = True
            return held and taken and refused
        finally:
            for child in filter(None, (holder, waiter)):
                child.kill()
                child.communicate()

    def race(self):
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL

        def create(client):
            try:
                client.call("close", client.open("/w/raced", flags))
                return True
            except FileExistsError:
                return False

        with ThreadPoolExecutor(2) as pool:
            won = list(pool.map(create, (self.c, self.others["second C"])))
        self.model["/w/raced"] = b""
        return won.count(True) == 1


def run(rig, mutant):
    system = System(rig, mutant)
    model = system.model
    witnesses, enabled, seed = set(), [], None
    for step, line in enumerate(sys.stdin):
        request = json.loads(line)
        if request["protocol"] != 1 or request["request_id"] != step:
            raise ValueError("invalid envelope")
        checks = []

        def check(name, ok):
            result = {"id": f"volume.{name}", "ok": bool(ok)}
            if not ok:
                result["signature"] = f"{name}_mismatch"
            checks.append(result)

        if step == 0:
            if request["op"] != "reset":
                raise ValueError("expected reset")
            seed = request["seed"]
        else:
            if request["op"] != "step" or request["action"] not in enabled:
                raise ValueError("disabled action")
            op = request["action"]["id"]
            path = system.main
            # Both small writes, which travel in the journal, and larger ones.
            data = f"{seed}:{step}:".encode() * (3 + (seed + step) % 2 * 4000)
            if op == "create":
                system.mine["first preload"].write(path, data)
                model[path] = data
            elif op == "overwrite":
                system.others["second HTTP"].write(path, data)
                model[path] = data
            elif op == "truncate":
                system.c.truncate(path, 7)
                model[path] = model[path][:7]
            elif op == "append":
                system.others["second preload"].append(path, data)
                model[path] += data
            elif op == "rename":
                system.main = "/w/moved"
                system.mine["first preload"].rename(path, system.main)
                model[system.main] = model.pop(path)
            elif op in ("before", "after"):
                record = f"record {seed} {step}\n".encode()
                system.gate.marker, system.gate.fault = record, op
                reply = json.loads(system.mine["first HTTP"].call("POST", path, record, op="append"))
                start = len(model[path])
                model[path] += record
                stored = system.others["second C"].read(path)
                check("once", reply == {"offset": start, "length": len(record)}
                      and stored.count(record) == 1)
                if op in system.gate.hits:
                    witnesses.add(f"retry-{op}")
            elif op == "crash":
                system.first.crash()
                system.start()
                check("recovery", system.agrees())
                witnesses.add("gateway-killed")
            elif op == "unlink":
                system.others["second C"].unlink(path)
                system.main = "/w/next"
                system.c.write(system.main, data)
                del model[path]
                model[system.main] = data
            elif op == "replace":
                system.c.write("/w/new", data)
                system.others["second HTTP"].rename("/w/new", path)
                model[path] = data
            elif op == "race":
                check("exclusion", system.race())
                witnesses.add("create-raced")
            elif op == "pause":
                check("fencing", system.pause())
                witnesses.add("lease-expired")
        check("visibility", system.agrees())
        terminal = step == len(STAGES) or any(not result["ok"] for result in checks)
        enabled = [] if terminal else [
            {"id": op, "kind": "fault" if op in FAULTS else "workload"} for op in STAGES[step]]
        state = sha256(repr((step, sorted(model.items()))).encode()).hexdigest()
        print(json.dumps(dict(protocol=1, request_id=step, state=state, enabled=enabled,
                              checks=checks, witnesses=sorted(witnesses), terminal=terminal,
                              observation={"files": len(model)})), flush=True)
        if terminal:
            return


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory, Rig(directory) as rig:
        run(rig, sys.argv[1:] == ["--drop-fence"])
