#!/usr/bin/env python3
"""verify-local JSONL adapter around native Redis and the actual append HTTP service."""
from contextlib import ExitStack
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sys
import tempfile
import threading
from urllib.parse import unquote, urlsplit

from support import Client, checkpoint, proxy, server


class Relay(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *_):
        pass

    def respond(self, status, data=b"", headers=()):
        self.send_response(status)
        for key, value in headers:
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def forward(self):
        state = self.server
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        # Kinds 3 and 4 only reserve chunks. They do not publish a flush.
        log_post = (self.command == "POST" and "/log/" in unquote(self.path)
                    and body[4] not in (3, 4))
        intent = (self.path, self.headers.get("Idempotency-Key"), self.headers.get("Append-Offset"), body)
        if self.command == "POST" and "/blob/" in unquote(self.path):
            with state.lock:
                state.blob_posts += 1
        if log_post and state.fault == "hold":
            state.waiting.set()
            if not state.release.wait(timeout=5):
                raise TimeoutError("commit barrier was never released")
            state.fault = None
        if log_post and state.fault == "reject":
            state.fault = None
            self.respond(507, headers=[("Content-Length", "0")])
            return
        if log_post and state.fault == "phantom":
            # Seeded defect for oracle sensitivity only. Return a plausible ack
            # without publishing this record. The next action is a cold restart.
            state.fault = None
            offset = int(intent[2])
            receipt = dict(request_id=intent[1], length=len(body), offset=offset,
                           total_length=offset + len(body), generation=state.generation + 1)
            data = json.dumps(dict(receipt=receipt, replayed=False)).encode()
            self.respond(201, data, [("Content-Length", str(len(data)))])
            return
        conn = http.client.HTTPConnection(state.upstream, timeout=5)
        headers = {k: v for k, v in self.headers.items() if k.lower() in {
            "authorization", "idempotency-key", "append-offset", "range", "content-type",
            "if-match", "if-none-match"}}
        try:
            conn.request(self.command, self.path, body=body, headers=headers)
            response = conn.getresponse()
            data = response.read()
            status = response.status
            headers = [(k, v) for k, v in response.getheaders()
                       if k.lower() in {"content-length", "content-range", "content-type", "etag"}]
        finally:
            conn.close()
        if log_post and status in (200, 201):
            state.generation = json.loads(data)["receipt"]["generation"]
            if state.fault == "lose":
                state.fault, state.lost = None, intent
                self.respond(503, headers=[("Content-Length", "0")])
                return
            if state.lost is not None:
                state.replayed = intent == state.lost and status == 200
                state.lost = None
            if state.fault == "kill":
                state.fault = None
                state.victim.kill()
                self.close_connection = True
                return
        self.respond(status, data, headers)

    do_HEAD = do_GET = do_POST = do_DELETE = forward


class HTTPRelay(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        # A killed engine may close an idle HTTP/1.1 connection abruptly.
        if not isinstance(sys.exc_info()[1], (ConnectionResetError, BrokenPipeError)):
            super().handle_error(request, client_address)


ACTIONS = {
    "increment": "workload", "transaction": "workload", "restart": "fault",
    "ack-then-crash": "fault", "lost-receipt": "fault", "commit-then-kill": "fault",
    "refused-before-commit": "fault", "takeover": "schedule", "checkpoint": "schedule",
}


class World:
    def __init__(self, stack, mutant):
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        upstream, _ = stack.enter_context(proxy(directory, extra=["--memory", "--allow-retire"]))
        self.relay = HTTPRelay(("127.0.0.1", 0), Relay)
        self.relay.upstream = urlsplit(upstream).netloc
        self.relay.fault = self.relay.lost = None
        self.relay.replayed = False
        self.relay.generation = self.relay.blob_posts = 0
        self.relay.lock = threading.Lock()
        self.relay.waiting = threading.Event()
        self.relay.release = threading.Event()
        self.mutant = mutant
        self.expected = 0
        self.origin = f"http://127.0.0.1:{self.relay.server_port}"
        thread = threading.Thread(target=self.relay.serve_forever, kwargs={"poll_interval": .01}, daemon=True)
        thread.start()
        stack.callback(self.relay.server_close)
        stack.callback(self.relay.shutdown)
        self.primary = ExitStack()
        stack.callback(lambda: self.primary.close())
        self.open()

    def open(self):
        path, self.child = self.primary.enter_context(server(endpoint=self.origin))
        self.client = self.primary.enter_context(Client(path))
        self.relay.victim = self.child

    def restart(self):
        if self.child.poll() is None:
            self.child.kill()
        self.child.wait(timeout=5)
        self.primary.close()
        self.open()

    def refused(self, client):
        try:
            client.call("INCR", "counter")
        except (EOFError, ConnectionResetError, BrokenPipeError):
            return True
        return False

    def step(self, action):
        checks = []
        def check(prop, passed):
            checks.append(dict(id=prop, ok=passed, **({} if passed else {"signature": prop})))

        if action in ("increment", "lost-receipt", "ack-then-crash"):
            if action == "lost-receipt":
                self.relay.fault = "lose"
                self.relay.replayed = False
            if action == "ack-then-crash" and self.mutant:
                self.relay.fault = "phantom"
            self.expected += 1
            reply = self.client.call("INCR", "counter")
            check("redis.ack", reply == self.expected and
                  (action != "lost-receipt" or self.relay.replayed))
            if action == "ack-then-crash":
                self.restart()
        elif action == "transaction":
            assert self.client.call("MULTI") == "OK"
            assert self.client.call("INCR", "counter") == "QUEUED"
            assert self.client.call("INCR", "counter") == "QUEUED"
            check("redis.ack", self.client.call("EXEC") == [self.expected + 1, self.expected + 2])
            self.expected += 2
        elif action in ("commit-then-kill", "refused-before-commit"):
            self.relay.fault = "kill" if action == "commit-then-kill" else "reject"
            check("redis.ack", self.refused(self.client))
            self.expected += int(action == "commit-then-kill")
            self.restart()
        elif action == "restart":
            self.restart()
        elif action == "checkpoint":
            # The next action can restart the server while history is collected.
            checkpoint(self.client)
        elif action == "takeover":
            previous, self.primary = self.primary, ExitStack()
            old_client, old_child = self.client, self.child
            try:
                self.open()
                check("redis.fence", self.refused(old_client))
                old_child.wait(timeout=5)
            finally:
                previous.close()
        observed = self.client.call("GET", "counter")
        check("redis.recovery", observed == (str(self.expected).encode() if self.expected else None))
        return checks, observed.decode() if observed is not None else None


def main():
    with ExitStack() as stack:
        for line in sys.stdin:
            request = json.loads(line)
            if request["op"] == "reset":
                stack.close()
                world = World(stack, "--mutant" in sys.argv)
                checks, witnesses, observed = [], [], None
            else:
                action = request["action"]["id"]
                checks, observed = world.step(action)
                witnesses = [action]
            terminal = request["request_id"] >= 16
            if terminal or any(not check["ok"] for check in checks):
                stack.close()
            print(json.dumps(dict(protocol=1, request_id=request["request_id"],
                                  state=f"counter-{world.expected}", terminal=terminal,
                                  enabled=[] if terminal else [dict(id=k, kind=v) for k, v in ACTIONS.items()],
                                  checks=checks, witnesses=witnesses,
                                  observation={"expected": world.expected, "observed": observed})), flush=True)


if __name__ == "__main__":
    main()
