#!/usr/bin/env python3
"""verify-local JSONL adapter exercising the release NBD plugin through libnbd."""
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote
import json
import socket
import subprocess
import sys
import tempfile
import threading
import time

import nbd

ROOT = Path(__file__).resolve().parents[3]
CONTRACT = json.loads(Path(__file__).with_name("contract.json").read_bytes())
RELEASE = ROOT / "target/release"


@contextmanager
def process(args):
    with subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                          stderr=sys.stderr) as child:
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
    """Alter one journal HTTP request at the specified side of the real commit."""
    def relay(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        headers = dict(self.headers)
        journal = self.command == "POST" and "/journal/" in unquote(self.path)
        fault = self.server.fault if journal else None
        if fault in ("before", "after"):
            self.server.fault = None
        if fault == "drop-offset":
            headers = {k: v for k, v in headers.items() if k.lower() != "append-offset"}
        if fault in ("before", "always-before"):
            status, reply_headers, content = 503, [], b""
        else:
            status, reply_headers, content = http(self.server.upstream, self.command, self.path, body, headers)
            if fault in ("after", "always-after"):
                # The service really published the record. Hide its receipt.
                status, reply_headers, content = 503, [], b""
        self.send_response(status)
        for key, value in reply_headers:
            if key.lower() in ("content-range", "content-length", "content-type"):
                self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(content)

    do_POST = do_GET = do_HEAD = relay

    def log_message(self, *args):
        pass


class Rig:
    def __init__(self, stack):
        self.stack = stack
        self.directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        with socket.socket() as port:
            port.bind(("127.0.0.1", 0))
            self.upstream = port.getsockname()[1]
        proxy = stack.enter_context(process([RELEASE / "append-proxy", "--memory", "--listen",
                                             f"127.0.0.1:{self.upstream}"]))
        for _ in range(200):
            if proxy.poll() is not None:
                raise RuntimeError("append proxy failed to start")
            try:
                if http(self.upstream, "GET", "/healthz")[0] == 200:
                    break
            except OSError:
                time.sleep(.01)
        self.gate = ThreadingHTTPServer(("127.0.0.1", 0), Gate)
        self.gate.upstream = self.upstream
        self.gate.fault = None
        stack.callback(self.gate.server_close)
        threading.Thread(target=lambda: self.gate.serve_forever(.01), daemon=True).start()
        stack.callback(self.gate.shutdown)
        self.exporters = 0
        self.child, self.disk = self.open(create=True)

    def open(self, create=False, batch_us=0, *, plugin=RELEASE / "libappend_nbdkit.so", namespace=None):
        self.exporters += 1
        socket_path = self.directory / f"{self.exporters}.sock"
        args = ["nbdkit", "-f", "--exit-with-parent", "-t", "4", "-U", socket_path,
                plugin,
                f"endpoint=http://127.0.0.1:{self.gate.server_port}", "allow-http=true",
                "volume=verified", "cache=8K", f"batch-us={batch_us}"]
        if namespace is not None:
            args.append(f"namespace={namespace}")
        if create:
            args.append(f"create-size={CONTRACT['disk_bytes']}")
        child = self.stack.enter_context(process(args))
        for _ in range(200):
            if child.poll() is not None:
                raise RuntimeError("volume exporter failed to start")
            if socket_path.exists():
                disk = nbd.NBD()
                try:
                    disk.connect_unix(str(socket_path))
                except nbd.Error:
                    time.sleep(.01)
                    continue
                if disk.get_size() != CONTRACT["disk_bytes"]:
                    raise RuntimeError("wrong NBD geometry")
                return child, disk
            time.sleep(.01)
        raise TimeoutError("NBD socket")

    def publications(self):
        # Count real durable records in the append object, independently of NBD
        # return codes and the forwarding gate's view of requests.
        path = "/v1/objects/nbd/volumes/v1/verified/journal/0000000000000000"
        status, _, data = http(self.upstream, "GET", path)
        if status != 200:
            raise RuntimeError(f"journal GET returned {status}")
        count = 0
        while data:
            header, data = data.split(b"\n", 1)
            size = json.loads(header).get("inline", 0)
            if not 0 <= size <= len(data):
                raise ValueError("truncated durable journal")
            data = data[size:]
            count += 1
        return count


def rejected(call):
    try:
        call()
    except nbd.Error:
        return True
    return False


STAGES = [("write",), ("overwrite", "write-tail"), ("trim", "zero"), ("before",),
          ("after",), ("crash",), ("overwrite", "trim"), ("crash",), ("takeover",)]
FAULTS = {"before", "after", "crash", "takeover"}


def run(stack, mutant):
    rig = Rig(stack)
    model = bytearray(CONTRACT["observation_bytes"])
    witnesses = set()
    seed = None
    enabled = []
    for step, line in enumerate(sys.stdin):
        req = json.loads(line)
        if req["protocol"] != 1 or req["request_id"] != step:
            raise ValueError("invalid envelope")
        checks = []

        def check(prop, ok):
            result = {"id": "volume." + prop, "ok": bool(ok)}
            if not ok:
                result["signature"] = prop + "_mismatch"
            checks.append(result)

        if step == 0:
            if req["op"] != "reset":
                raise ValueError("expected reset")
            seed = req["seed"]
        else:
            if req["op"] != "step" or req["action"] not in enabled:
                raise ValueError("disabled action")
            op = req["action"]["id"]
            before = rig.publications()
            offset = (seed % 4) * 512
            if op == "crash":
                rig.child.kill()
                rig.child.wait()
                rig.child, rig.disk = rig.open()
                check("recovery", rig.disk.pread(len(model), 0) == model)
                witnesses.add("cold-reopen")
            elif op == "takeover":
                old = rig.disk
                rig.child, rig.disk = rig.open()
                if mutant:
                    rig.gate.fault = "drop-offset"
                failed_write = rejected(lambda: old.pwrite(b'x' * 512, offset))
                failed_flush = rejected(old.flush)
                rig.gate.fault = None
                check("fencing", failed_write and failed_flush and rig.publications() == before + 1)
                witnesses.add("stale-writer")
            elif op in ("zero", "trim"):
                getattr(rig.disk, op)(1536, offset + 512)
                model[offset+512:offset+2048] = bytes(1536)
                check("publication", rig.publications() == before + 1)
                witnesses.add("range-cleared")
            else:
                if op == "write-tail":
                    offset += 3584
                elif op != "write":
                    offset += 1024
                length = 4096 if op == "write" else 2048
                data = bytes([(step + seed) % 251 + 1]) * length
                if op in ("before", "after"):
                    rig.gate.fault = op
                rig.disk.pwrite(data, offset, nbd.CMD_FLAG_FUA)
                rig.disk.flush()
                model[offset:offset+length] = data
                check("publication", rig.publications() == before + 1)
                if op in ("before", "after") and rig.gate.fault is None:
                    witnesses.add("retry-" + op)
        actual = rig.disk.pread(len(model), 0)
        check("bytes", actual == model)
        terminal = step == len(STAGES) or any(not c["ok"] for c in checks)
        enabled = [] if terminal else [
            {"id": op, "kind": "fault" if op in FAULTS else "workload"} for op in STAGES[step]]
        state = sha256(bytes(model) + bytes([step])).hexdigest()
        print(json.dumps(dict(protocol=1, request_id=step, state=state, enabled=enabled, checks=checks,
                              witnesses=sorted(witnesses), terminal=terminal,
                              observation={"journal_records": rig.publications()})), flush=True)
        if terminal:
            return


if __name__ == "__main__":
    with ExitStack() as stack:
        run(stack, sys.argv[1:] == ["--drop-fence"])
