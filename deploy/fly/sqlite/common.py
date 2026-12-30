"""Small, bounded HTTP interface shared by the gateway and the private nodes."""
import hmac
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Problem(Exception):
    def __init__(self, code, message):
        self.code, self.message = code, message


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(12)
        super().setup()

    def log_message(self, *args):
        pass  # Never log request URLs, tokens, or user text.

    def send(self, status, data, mime="application/json"):
        if not isinstance(data, bytes):
            data = json.dumps(data, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        self.wfile.write(data)

    def authorize(self, key, *, allow_code=False):
        supplied = self.headers.get("Authorization", "").encode()
        if key and hmac.compare_digest(supplied, ("Bearer " + key).encode()):
            return
        if allow_code:
            hour = int(time.time() // 3600)
            for issued in (hour, hour - 1):
                if hmac.compare_digest(supplied, ("Bearer " + code(key, issued)).encode()):
                    return
        raise Problem(401, "Enter your demo key.")

    def read_data(self):
        length = self.headers.get("Content-Length", "")
        if self.headers.get_content_type() != "application/json" or not length.isdecimal():
            raise Problem(400, "Expected JSON.")
        if len(length) > 4 or int(length) > 2048:
            raise Problem(413, "Request too large.")
        try:
            data = json.loads(self.rfile.read(int(length)))
            if isinstance(data, dict):
                return data
        except (ValueError, RecursionError):
            pass
        raise Problem(400, "Invalid JSON.")

    def do_GET(self):
        try:
            self.route()
        except Problem as error:
            self.send(error.code, {"error": error.message})

    do_POST = do_GET


class Server(ThreadingHTTPServer):
    request_queue_size = 64


def secret(name):
    key = os.environ[name]
    if len(key) < 24:
        raise RuntimeError(f"Missing or short {name}")
    return key


def code(key, hour):
    return hmac.digest(key.encode(), f"sqlite-demo:{hour}".encode(), "sha256").hex()[:32]


if __name__ == "__main__":
    # Only available to operators with Fly SSH access. Never log the root key.
    print(code(secret("DEMO_KEY"), int(time.time() // 3600)))
