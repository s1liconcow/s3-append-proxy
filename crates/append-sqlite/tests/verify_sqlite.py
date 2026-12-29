#!/usr/bin/env python3
"""verify-local JSONL adapter. Drives the release extension from several processes.

With --client it is one of those processes: a SQLite connection that takes statements
from its standard input. A gate between them and the append service fails, delays or
hides single commits.
"""
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from random import Random
from urllib.parse import unquote
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[3]
CONTRACT = json.loads(Path(__file__).with_name("contract.json").read_bytes())
RELEASE = ROOT / "target/release"
EXTENSION = RELEASE / ("libappend_sqlite.dylib" if sys.platform == "darwin" else "libappend_sqlite.so")
ROWS = "SELECT k, v FROM t ORDER BY k"


def client(name):
    loader = sqlite3.connect(":memory:")
    loader.enable_load_extension(True)
    loader.load_extension(str(EXTENSION))
    db = sqlite3.connect(f"file:{name}?vfs=s3append", uri=True, isolation_level=None)
    print(json.dumps({"rows": []}), flush=True)
    for line in sys.stdin:
        try:
            for statement in json.loads(line):
                rows = db.execute(*statement).fetchall()
            reply = {"rows": rows}
        except sqlite3.Error as error:
            reply = {"error": error.sqlite_errorname}
            if db.in_transaction:
                db.execute("ROLLBACK")
        print(json.dumps(reply), flush=True)


@contextmanager
def process(args, **options):
    with subprocess.Popen(args, **options) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=5)


def http(port, method, path, body=None, headers=None):
    connection = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        connection.request(method, path, body=body, headers=headers or {})
        response = connection.getresponse()
        return response.status, response.getheaders(), response.read()
    finally:
        connection.close()


class Gate(BaseHTTPRequestHandler):
    """Alter commits at the chosen side of their real effect."""
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def relay(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        headers = dict(self.headers)
        gate = self.server
        commit = self.command == "POST" and "/journal/" in unquote(self.path)
        # Without this, a renewed lease could be hit instead of a transaction.
        commit = commit and b'"ids"' in body[:4096]
        fault = gate.fault if commit else None
        if fault in ("before", "after"):
            gate.fault = None
        if commit and gate.drop_offset:
            headers = {k: v for k, v in headers.items() if k.lower() != "append-offset"}
        if fault == "hold-before":
            self.hold()
            return
        if fault == "before":
            status, reply_headers, content = 503, [], b""
        else:
            status, reply_headers, content = http(gate.upstream, self.command, self.path, body, headers)
        if fault == "hold-after":
            self.hold()
            return
        if fault == "after":
            status, reply_headers, content = 503, [], b""
        self.send_response(status)
        length = str(len(content))
        for key, value in reply_headers:
            if key.lower() == "content-length":
                length = value
            elif key.lower() not in ("connection", "transfer-encoding", "date", "server"):
                self.send_header(key, value)
        self.send_header("Content-Length", length)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(content)

    do_POST = do_GET = do_HEAD = do_DELETE = relay

    def hold(self):
        """Never answer. The client is killed meanwhile."""
        self.server.held.set()
        self.server.release.wait()
        self.close_connection = True

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        # A killed client leaves broken connections behind.
        if not isinstance(sys.exception(), OSError):
            super().handle_error(request, client_address)


class Client:
    def __init__(self, rig, name):
        self.child = rig.stack.enter_context(process(
            [sys.executable, __file__, "--client", name], env=rig.environment,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=sys.stderr, text=True))
        self.receive()

    def send(self, *statements):
        statements = [s if isinstance(s, list) else [s] for s in statements]
        self.child.stdin.write(json.dumps(statements) + "\n")
        self.child.stdin.flush()

    def receive(self):
        line = self.child.stdout.readline()
        if not line:
            raise RuntimeError("a client stopped")
        return json.loads(line)

    def run(self, *statements):
        self.send(*statements)
        return self.receive()

    def rows(self):
        reply = self.run(ROWS)
        return dict(reply["rows"]) if "rows" in reply else reply

    def kill(self):
        self.child.kill()
        self.child.wait()


class Rig:
    def __init__(self, stack, mutant):
        self.stack = stack
        with socket.socket() as port:
            port.bind(("127.0.0.1", 0))
            upstream = port.getsockname()[1]
        proxy = stack.enter_context(process(
            [RELEASE / "append-proxy", "--memory", "--allow-retire", "--listen", f"127.0.0.1:{upstream}"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=sys.stderr))
        for _ in range(500):
            if proxy.poll() is not None:
                raise RuntimeError("append proxy failed to start")
            try:
                if http(upstream, "GET", "/healthz")[0] == 200:
                    break
            except OSError:
                time.sleep(.01)
        self.gate = Server(("127.0.0.1", 0), Gate)
        self.gate.upstream = upstream
        self.gate.fault = None
        self.gate.drop_offset = mutant
        self.gate.held = threading.Event()
        self.gate.release = threading.Event()
        stack.callback(self.gate.server_close)
        threading.Thread(target=lambda: self.gate.serve_forever(.01), daemon=True).start()
        stack.callback(self.gate.shutdown)
        stack.callback(self.gate.release.set)
        self.coordinator = None
        # Otherwise time would decide when a client coordinates. Jepsen tests that.
        self.environment = dict(
            os.environ, APPEND_ENDPOINT=f"http://127.0.0.1:{self.gate.server_port}",
            S3_APPEND_SQLITE_COORDINATION="standalone")
        self.direct = dict(os.environ, APPEND_ENDPOINT=f"http://127.0.0.1:{upstream}")

    def tool(self, *args):
        return subprocess.run([RELEASE / "append-sqlite", *args], env=self.direct, check=True,
                              capture_output=True, text=True, timeout=20).stdout

    def coordinate(self):
        """Start a coordinator, and wait until everyone can know of it."""
        self.coordinator = self.stack.enter_context(process(
            [RELEASE / "append-sqlite", "serve", "main", "--listen", "127.0.0.1:0", "--lease", "1s"],
            env=self.environment, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True))
        url = self.coordinator.stdout.readline().split()[-1]
        if "coordinating" not in self.coordinator.stdout.readline():
            raise RuntimeError("the coordinator failed to start")
        if f"coordinator: {url}\n" not in self.tool("info", "main"):
            raise RuntimeError("the journal does not name the coordinator")

    def stop(self, kill):
        self.coordinator.kill() if kill else self.coordinator.terminate()
        self.coordinator.wait(timeout=10)
        self.coordinator = None

    def commits(self):
        """The number of commits, or None if the stored history does not fit together."""
        try:
            return int(re.search(r"commits: (\d+)", self.tool("info", "main"))[1])
        except subprocess.CalledProcessError:
            return None


def put(key, value):
    return ["INSERT OR REPLACE INTO t VALUES (?, ?)", [key, value]]


ACTIONS = ("write", "large", "overlap", "merge", "skew", "undo", "upkeep", "upkeep-overlap", "branch",
           "branch-write", "delete-branch")
FAULTS = ("before", "after", "crash-before", "crash-after")
# These start a coordinator if there is none.
LEADING = ("lead", "lead-stop", "lead-kill", "lead-kill-before", "lead-kill-after")


def run(stack, mutant):
    rig = Rig(stack, mutant)
    model = {}
    wide = {k: 0 for k in range(1, 6)}
    branches = {}
    witnesses = set()
    clients = []
    enabled = []
    refused = -10
    # A lease adds commits by time, so what depends on their number cannot be repeated.
    led = False
    made = 0
    for step, line in enumerate(sys.stdin):
        req = json.loads(line)
        if req["protocol"] != 1 or req["request_id"] != step:
            raise ValueError("invalid envelope")
        checks = {}

        def check(prop, ok):
            checks[prop] = checks.get(prop, True) and bool(ok)

        if step == 0:
            if req["op"] != "reset":
                raise ValueError("expected reset")
            random = Random(req["seed"])
            clients = [Client(rig, "main") for _ in range(CONTRACT["workers"])]
            clients[0].run("CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)")
            clients[0].run("CREATE TABLE wide(k INTEGER PRIMARY KEY, v INTEGER, pad BLOB)")
            clients[0].run("INSERT INTO wide SELECT value, 0, zeroblob(3500) FROM json_each('[1,2,3,4,5]')")
            # Fill a journal object and more, so that maintenance has something to do.
            for i in range(CONTRACT["seed_commits"]):
                model[i] = f"{i} " * 1500
                clients[i % 2].run(put(i, model[i]))
        else:
            if req["op"] != "step" or req["action"] not in enabled:
                raise ValueError("disabled action")
            op = req["action"]["id"]
            i = random.randrange(2)
            writer, other = clients[i], clients[1 - i]
            key, value = random.randrange(90), f"step {step} " * random.randrange(1, 900)
            before = rig.commits()
            expected = 1
            if op in LEADING and rig.coordinator is None:
                rig.coordinate()
                led = True
            if op in ("overlap", "merge", "skew", "upkeep-overlap"):
                # After a conflict, writers take turns for 2 s and would wait for each other.
                time.sleep(max(0, refused + 2.2 - time.monotonic()))
            if op in ("write", "before", "after"):
                rig.gate.fault = op if op != "write" else None
                reply = writer.run("BEGIN", put(key, value), put(200, str(step)), "COMMIT")
                check("contents", "rows" in reply)
                model.update({key: value, 200: str(step)})
                if op != "write" and rig.gate.fault is None:
                    witnesses.add("retry-" + op)
            elif op == "large":
                # More than fits in the journal, with pages written before the commit.
                rows = {k: f"{step} {k} " * 900 for k in range(300, 350)}
                reply = writer.run("PRAGMA cache_size=5", "BEGIN", *(put(k, v) for k, v in rows.items()), "COMMIT")
                check("contents", "rows" in reply)
                model.update(rows)
                witnesses.add("large")
            elif op == "undo":
                writer.run("PRAGMA cache_size=5", "BEGIN", "UPDATE t SET v = v || 'x'", "ROLLBACK")
                expected = 0
            elif op == "overlap":
                writer.run("BEGIN", put(key, "refused"), put(201, "refused"))
                check("contents", "rows" in other.run(put(key, value)))
                reply = writer.run("COMMIT")
                check("atomicity", reply.get("error") == "SQLITE_BUSY_SNAPSHOT")
                model[key] = value
                refused = time.monotonic()
                witnesses.add("refused")
            elif op == "merge":
                # Rows in pages of their own, so that both commits can stand. The first one
                # makes the writer forget the pages of its last query, which would count.
                check("contents", "rows" in other.run(["UPDATE wide SET v = ? WHERE k = 2", [-step]]))
                writer.run("BEGIN", ["UPDATE wide SET v = ? WHERE k = 1", [step]])
                check("contents", "rows" in other.run(["UPDATE wide SET v = ? WHERE k = 2", [step]]))
                reply = writer.run("COMMIT")
                check("atomicity", "rows" in reply)
                wide.update({1: step, 2: step})
                expected = 3
                witnesses.add("merged")
            elif op == "skew":
                # Each changes a row after reading the one that the other changes.
                read = "SELECT sum(v) FROM wide WHERE k IN (3, 4)"
                writer.run("BEGIN", read, ["UPDATE wide SET v = ? WHERE k = 3", [-step]])
                check("contents", "rows" in other.run("BEGIN", read, ["UPDATE wide SET v = ? WHERE k = 4", [step]], "COMMIT"))
                reply = writer.run("COMMIT")
                check("atomicity", reply.get("error") == "SQLITE_BUSY_SNAPSHOT")
                wide[4] = step
                refused = time.monotonic()
                witnesses.add("skew-refused")
            elif op == "lead":
                expected = None
            elif op in ("lead-stop", "lead-kill"):
                rig.stop(kill=op == "lead-kill")
                # The next transaction has to go on without it.
                check("contents", "rows" in writer.run(put(key, value)))
                model[key] = value
                expected = None
                witnesses.add(op)
            elif op in ("lead-kill-before", "lead-kill-after"):
                # It dies with a transaction in its hands. The writer finds out what became
                # of that, and stores it itself if need be.
                rig.gate.held.clear()
                rig.gate.release.clear()
                rig.gate.fault = "hold-" + op.rsplit("-")[-1]
                writer.send("BEGIN", put(key, value), ["UPDATE wide SET v = v + 1 WHERE k = 5"], "COMMIT")
                if not rig.gate.held.wait(10):
                    raise TimeoutError("no commit arrived")
                rig.gate.fault = None
                rig.stop(kill=True)
                rig.gate.release.set()
                check("recovery", "rows" in writer.receive())
                model[key] = value
                wide[5] += 1
                expected = None
                witnesses.add(op)
            elif op in ("crash-before", "crash-after"):
                rig.gate.held.clear()
                rig.gate.release.clear()
                rig.gate.fault = op.replace("crash", "hold")
                writer.send("BEGIN", put(key, value), put(200, str(step)), "COMMIT")
                if not rig.gate.held.wait(10):
                    raise TimeoutError("no commit arrived")
                rig.gate.fault = None
                writer.kill()
                rig.gate.release.set()
                clients[i] = Client(rig, "main")
                stored = op == "crash-after"
                if stored:
                    model.update({key: value, 200: str(step)})
                check("recovery", clients[i].rows() == model)
                expected = int(stored)
                witnesses.add(op)
            elif op in ("upkeep", "upkeep-overlap"):
                if op == "upkeep-overlap":
                    writer.run("BEGIN", put(key, value))
                report = rig.tool("maintain", "main", *branches, "--keep", "0s")
                if op == "upkeep-overlap":
                    check("contents", "rows" in writer.run("COMMIT"))
                    model[key] = value
                    witnesses.add("commit-across-upkeep")
                if not led and re.search(r"main: moved [1-9]", report):
                    witnesses.add("moved")
                if not led and re.search(r"main: .*removed [1-9]", report):
                    witnesses.add("removed")
                expected = None
            elif op == "branch":
                made += 1
                name = f"branch-{made}"
                rig.tool("branch", "main", name)
                branches[name] = dict(model)
                expected = 0
            elif op == "branch-write":
                name = random.choice(sorted(branches))
                branch = Client(rig, name)
                check("branches", "rows" in branch.run(put(key, value)))
                branch.kill()
                branches[name][key] = value
                expected = 0
                witnesses.add("branch-written")
            else:
                name = random.choice(sorted(branches))
                rig.tool("delete", name)
                del branches[name]
                expected = 0
                witnesses.add("branch-deleted")
            if expected is not None and not led:
                check("publication", rig.commits() == before + expected)
        # A history that is already known to be wrong may not open any more.
        if all(checks.values()):
            fresh = Client(rig, "main")
            check("contents", all(c.rows() == model for c in (*clients, fresh)))
            rows = [list(row) for row in wide.items()]
            check("contents", all(c.run("SELECT k, v FROM wide").get("rows") == rows for c in (*clients, fresh)))
            check("contents", fresh.run("PRAGMA integrity_check").get("rows") == [["ok"]])
            fresh.kill()
            for name, rows in branches.items():
                branch = Client(rig, name)
                check("branches", branch.rows() == rows)
                branch.kill()
        checks = [{"id": f"sqlite.{name}", "ok": ok} | ({} if ok else {"signature": f"{name}_mismatch"})
                  for name, ok in checks.items()]
        terminal = step == 12 or any(not c["ok"] for c in checks)
        names = [op for op in ACTIONS + FAULTS
                 if branches or op not in ("branch-write", "delete-branch")]
        names += LEADING[1:] if rig.coordinator else LEADING
        if rig.coordinator:
            # The faults hit the coordinator instead of a writer, which has its own cases.
            # Branches do not involve it.
            names = [op for op in names if not op.startswith("crash") and "branch" not in op]
        enabled = [] if terminal else [
            {"id": op, "kind": "fault" if op in FAULTS or op.startswith("lead-kill") else "workload"} for op in names]
        state = sha256(json.dumps([step, model, wide, branches], sort_keys=True).encode()).hexdigest()
        print(json.dumps(dict(protocol=1, request_id=step, state=state, enabled=enabled, checks=checks,
                              witnesses=sorted(witnesses), terminal=terminal,
                              observation={"commits": None if led else rig.commits(), "branches": len(branches)})), flush=True)
        if terminal:
            return


if __name__ == "__main__":
    if sys.argv[1:2] == ["--client"]:
        client(sys.argv[2])
    else:
        with ExitStack() as stack:
            run(stack, sys.argv[1:] == ["--drop-offset"])
