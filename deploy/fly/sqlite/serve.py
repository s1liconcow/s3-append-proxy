"""Front end and process supervisor, independent of the three failure domains."""
import concurrent.futures
import http.client
import json
import os
import secrets
import signal
import ssl
import subprocess
import sys
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

from common import Handler, Problem, secret, Server

HERE = Path(__file__).resolve().parent
IDS = (1, 2, 3)
LOCAL = sys.argv[1:] == ["local"]
STOP = threading.Event()
ASSETS = {"/": ("index.html", "text/html"), "/app.js": ("app.js", "text/javascript"),
          "/style.css": ("style.css", "text/css")}
POOL = concurrent.futures.ThreadPoolExecutor(max_workers=12)


def supervise(node):
    env = dict(os.environ, NODE_ID=str(node), S3_APPEND_SQLITE_COORDINATION="none",
               S3_APPEND_SQLITE_STALENESS="0s", APPEND_ENDPOINT=origins[node] if LOCAL else "http://127.0.0.1:8787",
               NODE_PORT=str(9090 + node if LOCAL else 9090),
               DATA_DIR=str(root / f"data{node}" if LOCAL else root))
    env.pop("DEMO_KEY", None)
    while not STOP.is_set():
        proc = subprocess.Popen([sys.executable, HERE / "node.py"], env=env, start_new_session=True)
        try:
            while proc.poll() is None and not STOP.wait(0.1):
                pass
        finally:
            # Reap a surviving proxy as well if its writer failed independently.
            try:
                os.killpg(proc.pid, signal.SIGTERM if STOP.is_set() else signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
        if not STOP.is_set():
            print(f"Node {node} exited {proc.returncode}. Reopening its disk in 8s.", flush=True)
            STOP.wait(8)


def call(node, operation, data=None):
    url = urlsplit(addresses[node])
    if LOCAL:
        conn = http.client.HTTPConnection(url.hostname, url.port, timeout=2 if data is None else 8)
    else:
        conn = http.client.HTTPSConnection(url.hostname, url.port, context=tls, timeout=2 if data is None else 8)
    try:
        headers = {"Authorization": "Bearer " + peer_key, "Content-Type": "application/json"}
        conn.request("GET" if data is None else "POST", "/node/" + operation,
                     None if data is None else json.dumps(data), headers)
        response = conn.getresponse()
        answer = json.loads(response.read())
        if response.status >= 400:
            raise Problem(response.status, answer.get("error", "Node refused request."))
        return answer
    except (OSError, http.client.HTTPException, ValueError) as error:
        raise Problem(503, f"Node {node} unavailable. Its reply could not be confirmed.") from error
    finally:
        conn.close()


def observe(node):
    try:
        data = call(node, "state")
        if data["id"] == node:
            return data
    except Problem:
        pass
    return {"id": node, "offline": True}


def cluster():
    nodes = list(POOL.map(observe, IDS))
    up = [n for n in nodes if not n.get("offline")]
    newest = max(up, key=lambda n: n["seq"], default={})
    incident = max((n["incident"] for n in up if n.get("incident")), key=lambda x: x["at"], default=None)
    log = max((n["log"] for n in up), default=0)
    for node in up:
        node["synced"] = (node["log"] == log and node["seq"] == newest["seq"]
                          and node["digest"] == newest["digest"])
    converged = len(up) == 3 and all(n["synced"] for n in up)
    now = int(time.time() * 1000)
    cooldown = max(0, incident["at"] + 30000 - now) if incident else 0
    data = {k: newest.get(k, []) for k in ("records", "events")}
    data.update(count=newest.get("count", 0), seq=newest.get("seq", 0), incident=incident, at=now,
                canKill=converged and not cooldown, cooldown=cooldown, bucket=os.environ["APPEND_S3_BUCKET"],
                region=os.getenv("FLY_REGION", "local"), local=LOCAL, version=os.getenv("DEMO_VERSION", "dev"))
    data["nodes"] = [{k: v for k, v in n.items() if k not in ("events", "records", "incident")} for n in nodes]
    return data


class Gateway(Handler):
    def route(self):
        if self.command == "GET" and self.path in ASSETS:
            name, mime = ASSETS[self.path]
            return self.send(200, (HERE / name).read_bytes(), mime + "; charset=utf-8")
        if self.command == "GET" and self.path == "/healthz":
            # First deployment can start one machine at a time. A voter must
            # listen for peers before the first database quorum is possible.
            port = 8788 if LOCAL else 8787
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            try:
                connection.request("GET", "/healthz")
                return self.send(connection.getresponse().status, {})
            except OSError:
                return self.send(503, {})
            finally:
                connection.close()
        if self.headers.get("X-SQLite-Demo") != "1" or self.headers.get("Sec-Fetch-Site") == "cross-site":
            raise Problem(403, "Use the demo console.")
        if key:
            self.authorize(key, allow_code=True)
        if self.command == "GET" and self.path == "/api/state":
            return self.send(200, cluster())
        if self.command != "POST" or self.path not in ("/api/write", "/api/kill"):
            raise Problem(404, "Unknown operation.")
        data = self.read_data()
        node = data.pop("node", None)
        if type(node) is not int or node not in IDS:
            raise Problem(400, "Choose a voter.")
        if self.path == "/api/kill":
            state = cluster()
            if not state["canKill"] or data.get("boot") != state["nodes"][node - 1].get("boot"):
                raise Problem(409, "Wait until all three voters are in sync and the cooldown ends.")
            return self.send(202, call(node, "kill", {"boot": data["boot"]}))
        self.send(200, call(node, "write", data))


if __name__ == "__main__":
    if not os.environ.get("APPEND_S3_BUCKET") or not os.environ.get("APPEND_S3_ENDPOINT"):
        raise SystemExit("An archive bucket and endpoint are required.")
    if LOCAL:
        root = Path(os.environ["DEMO_DIR"]).resolve()
        origins = {n: f"http://127.0.0.1:{8787+n}" for n in IDS}
        addresses = {n: f"http://127.0.0.1:{9090+n}" for n in IDS}
        os.environ["RAFT_PEERS"] = ",".join(f"{n}={origins[n]}" for n in IDS)
        for name in ("APPEND_RAFT_TOKEN", "APPEND_BEARER_TOKEN", "DEMO_PEER_KEY"):
            os.environ[name] = secrets.token_hex(32)
        key = os.getenv("DEMO_KEY")
        host = "0.0.0.0" if os.getenv("PRIVATE_SPRITE") == "1" else "127.0.0.1"
        nodes = IDS
    else:
        root = Path("/data")
        nodes = [int(sys.argv[1])]
        key = secret("DEMO_KEY")
        host = "0.0.0.0"
        tls = ssl.create_default_context(cafile="/etc/append/tls/ca.crt")
        addresses = {int(k): url for k, url in (p.split("=", 1) for p in os.environ["RAFT_PEERS"].split(","))}
        if sorted(addresses) != list(IDS) or not all(url.startswith("https://") for url in addresses.values()):
            raise SystemExit("Three HTTPS peers are required.")
    peer_key = secret("DEMO_PEER_KEY")
    httpd = Server((host, int(os.getenv("PORT", "8080"))), Gateway)
    workers = [threading.Thread(target=supervise, args=(n,)) for n in nodes]
    for worker in workers:
        worker.start()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        httpd.serve_forever()
    finally:
        STOP.set()
        httpd.server_close()
        for worker in workers:
            worker.join()
