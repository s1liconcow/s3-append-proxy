"""One SQLite writer and its local Raft voter. These die together on SIGKILL."""
import hashlib
import json
import os
import random
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from contextlib import closing
from pathlib import Path

from common import Handler, Problem, secret, Server

NODE = int(os.environ["NODE_ID"])
BOOT = uuid.uuid4().hex[:12]
DISK = Path(os.environ["DATA_DIR"])
PEER_KEY = secret("DEMO_PEER_KEY")
DB = "file:field-notes.db?vfs=s3append&coordination=none"
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS records(
       id INTEGER PRIMARY KEY, body TEXT NOT NULL, version INTEGER NOT NULL,
       writer INTEGER NOT NULL, changed INTEGER NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS events(
       seq INTEGER PRIMARY KEY, request TEXT UNIQUE NOT NULL, writer INTEGER NOT NULL,
       record INTEGER NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, at INTEGER NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS incident(
       id INTEGER PRIMARY KEY CHECK(id=1), target INTEGER, boot TEXT, at INTEGER, seq INTEGER)""",
)
STARTERS = ["Deploy the first voter", "Open the shared database", "Check the archive"]
lock = threading.Lock()


def now():
    return int(time.time() * 1000)


def transaction(action, write=True):
    # Each node has its own connection. Retry the entire transaction on a
    # snapshot race. An ambiguous I/O failure goes back to the caller.
    if not lock.acquire(timeout=2):
        raise Problem(503, "Writer busy. Try again.")
    try:
        for attempt in range(9):
            try:
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                result = action()
                db.commit()
                return result
            except Exception as error:
                db.rollback()
                if not isinstance(error, sqlite3.Error) or getattr(error, "sqlite_errorcode", 0) & 255 != sqlite3.SQLITE_BUSY:
                    raise
                time.sleep(random.uniform(0.003, min(0.18, 0.008 * 2**attempt)))
        raise Problem(503, "Write contention. Retry with the same request ID.")
    except sqlite3.Error as error:
        print(f"voter {NODE}: {error}", file=sys.stderr, flush=True)
        raise Problem(503, "Commit or read unconfirmed. Reconnecting to quorum.") from error
    finally:
        lock.release()


def one(query, args=()):
    row = db.execute(query, args).fetchone()
    return dict(row) if row else None


def positive(x):
    return type(x) is int and 0 < x < 2**53


def mutate(data):
    request, body = data.get("request"), data.get("body")
    if not isinstance(request, str) or not re.fullmatch("[0-9a-f]{32}", request):
        raise Problem(400, "Invalid request ID.")
    if not isinstance(body, str) or not 1 <= len(body.strip()) <= 100 or not body.isprintable():
        raise Problem(400, "Enter 1 to 100 printable characters.")
    body = body.strip()
    record, version = data.get("record"), data.get("version")
    if (record, version) != (None, None) and not (positive(record) and positive(version)):
        raise Problem(400, "Invalid record or version.")
    before = one("SELECT * FROM events WHERE request=?", (request,))
    if before:
        if (before["body"] != body or before["version"] != (version or 0) + 1
                or (record and before["record"] != record)):
            raise Problem(409, "That request ID already identifies a different change.")
        return before
    at = now()
    if record is None:
        record = db.execute(
            "INSERT INTO records(body,version,writer,changed) VALUES(?,1,?,?)", (body, NODE, at)
        ).lastrowid
        version = 0
    else:
        updated = db.execute(
            "UPDATE records SET body=?,version=version+1,writer=?,changed=? WHERE id=? AND version=?",
            (body, NODE, at, record, version),
        )
        if updated.rowcount != 1:
            raise Problem(409, "This row changed. Reopen it to edit the latest version.")
    db.execute("INSERT INTO events(request,writer,record,version,body,at) VALUES(?,?,?,?,?,?)",
               (request, NODE, record, version + 1, body, at))
    return one("SELECT * FROM events WHERE request=?", (request,))


def incident():
    return one("SELECT target,boot,at,seq FROM incident")


def reserve_crash(data):
    # Serialize crash requests even if they arrived at different gateways.
    # A fresh check of all three nodes is also required before every request.
    last = incident()
    if data.get("boot") != BOOT or (last and now() - last["at"] < 30000):
        raise Problem(409, "Another recovery is in progress. Wait for the cooldown.")
    db.execute("INSERT OR REPLACE INTO incident VALUES(1,?,?,?,(SELECT max(seq) FROM events))",
               (NODE, BOOT, now()))
    return incident()


def snapshot():
    rows = [dict(row) for row in db.execute("SELECT * FROM records ORDER BY id")]
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()[:12]
    events = [dict(row) for row in db.execute(
        "SELECT seq,writer,record,version,body,at FROM events ORDER BY seq DESC LIMIT 12")]
    counts = dict(db.execute("SELECT writer,count(*) FROM events GROUP BY writer"))
    return dict(seq=events[0]["seq"] if events else 0, count=len(rows), digest=digest,
                records=sorted(rows, key=lambda row: row["changed"], reverse=True)[:60],
                events=events, writes=counts.get(NODE, 0), incident=incident())


def log_index():
    # VFS reads can be forwarded by a follower. Report this disk's actual log
    # position separately. The materialized state may trail the durable log.
    with closing(sqlite3.connect(f"file:{DISK}/shard-0.sqlite?mode=ro", uri=True, timeout=0.3)) as local:
        return local.execute("SELECT max(base,coalesce((SELECT max(idx) FROM log),0)) FROM meta").fetchone()[0]


class Node(Handler):
    def route(self):
        self.authorize(PEER_KEY)
        if self.command == "GET" and self.path == "/node/state":
            state = transaction(snapshot, write=False)
            try:
                idx = log_index()
            except sqlite3.Error as error:
                raise Problem(503, "Waiting for local disk.") from error
            self.send(200, dict(state, id=NODE, boot=BOOT, ready=ready, log=idx))
        elif self.command == "POST" and self.path == "/node/write":
            data = self.read_data()
            self.send(200, transaction(lambda: mutate(data)))
        elif self.command == "POST" and self.path == "/node/kill":
            data = self.read_data()
            ticket = transaction(lambda: reserve_crash(data))
            # Kill our isolated process group, including the real append-proxy
            # process, even if the client disconnects after the reservation.
            threading.Timer(0.2, os.killpg, (os.getpgrp(), signal.SIGKILL)).start()
            self.send(202, ticket)
        else:
            raise Problem(404, "Unknown node operation.")


def initialize():
    global db, ready
    loader = sqlite3.connect(":memory:")
    loader.enable_load_extension(True)
    loader.load_extension(os.environ["DEMO_VFS"])
    loader.enable_load_extension(False)
    for attempt in range(120):
        try:
            db = sqlite3.connect(DB, uri=True, isolation_level=None, timeout=1, check_same_thread=False)
            db.row_factory = sqlite3.Row
            transaction(lambda: [db.execute(sql) for sql in SCHEMA])
            starter = {"request": f"{NODE:032x}", "body": STARTERS[NODE - 1]}
            transaction(lambda: mutate(starter))
            transaction(snapshot, write=False)
            ready = now()
            return loader  # Keep the extension loaded for the lifetime of this process.
        except (sqlite3.Error, Problem):
            if "db" in globals():
                db.close()
            time.sleep(0.3)
    raise RuntimeError("No database quorum at startup")


if __name__ == "__main__":
    if os.getpgrp() != os.getpid() or NODE not in (1, 2, 3):
        raise SystemExit("Start this worker through serve.py in its own process group.")
    address = os.environ["APPEND_ENDPOINT"].removeprefix("http://")
    command = [os.environ["DEMO_PROXY"], "--listen", address, "--ssd-dir", str(DISK),
               "--node-id", str(NODE), "--raft-shards", "1", "--raft-peers", os.environ["RAFT_PEERS"],
               "--allow-retire", "--max-entries", "100000", "--local-state-bytes", "268435456"]
    if os.environ["APPEND_S3_ENDPOINT"].startswith("http://127.0.0.1:"):
        command.append("--allow-http")
    subprocess.run(command + ["--prepare"], check=True, timeout=90)
    voter = subprocess.Popen(command)
    threading.Thread(target=lambda: os._exit(voter.wait() or 1), daemon=True).start()
    extension = initialize()
    print(f"Voter {NODE} ready ({BOOT})", flush=True)
    Server(("127.0.0.1", int(os.environ["NODE_PORT"])), Node).serve_forever()
