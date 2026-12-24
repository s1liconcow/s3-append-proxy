#!/usr/bin/env python3
"""Compare stock etcd with the public gateway and cold-open a Raft-archived member."""
import argparse
import base64
from contextlib import contextmanager, ExitStack, nullcontext
from http.client import HTTPException
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen
from uuid import uuid4

from client import Client, check_reopened, encoded, exercise, identity, request

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from rustfs_service import ACCESS_KEY, BUCKET, REGION, SECRET_KEY, rustfs


def endpoint():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{sock.getsockname()[1]}"


@contextmanager
def child(command, env, log):
    with log.open("wb") as output:
        proc = subprocess.Popen(command, env=env, stdin=subprocess.DEVNULL, stdout=output, stderr=output)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=120)


def wait_for(check, proc, what):
    deadline = time.monotonic() + 150
    while proc.poll() is None and time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (OSError, sqlite3.OperationalError):
            pass
        time.sleep(.2)
    raise RuntimeError(f"{what} did not become ready (process status {proc.poll()})")


def member_flags(client):
    peer = endpoint()
    return [f"--listen-client-urls={client.endpoint}", f"--advertise-client-urls={client.endpoint}",
            f"--listen-peer-urls={peer}", f"--initial-advertise-peer-urls={peer}",
            f"--initial-cluster=default={peer}", "--snapshot-count=10"]


def storage_barrier(origin, name, proc):
    req = Request(f"{origin}/v1/objects/{name}", data=b"barrier",
                  headers={"Authorization": "Bearer integration-client", "Idempotency-Key": name})
    def committed():
        with urlopen(req, timeout=10) as result:
            return result.status in (200, 201)
    wait_for(committed, proc, name)


def archived(db):
    # All journal keys share one shard in this fixture. Seeing the post-shutdown
    # barrier applied and zero pending rows in one SQLite read proves drain completion.
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as connection:
        return connection.execute(
            "SELECT EXISTS(SELECT 1 FROM objects WHERE key='gateway-stopped') "
            "AND NOT EXISTS(SELECT 1 FROM pending)"
        ).fetchone()[0]


def crash_member(gateway):
    gateway.kill()
    assert gateway.wait(timeout=15) != 0


def change_member(client, gateway, *args):
    def submit():
        reply = client.run("member", *args, check=False)
        if reply.returncode == 0:
            return reply
        # etcd requires connected voters to stay healthy across a reconfiguration
        # and a learner to catch up before it can vote.
        if b"unhealthy cluster" in reply.stderr or b"in sync with leader" in reply.stderr:
            return None
        raise RuntimeError(reply.stderr.decode())
    return wait_for(submit, gateway, "member " + args[0])


def check_cluster(work, env, origins):
    clients = [Client(endpoint(), env) for _ in range(3)]
    peers = [endpoint() for _ in clients]
    prefix = "cluster-" + uuid4().hex
    with ExitStack() as stack:
        def start(i, create):
            known = peers[:i + 1] if create else peers
            cluster = ",".join(f"node{j}={peer}" for j, peer in enumerate(known))
            flags = [f"--name=node{i}", f"--initial-cluster={cluster}", f"--listen-peer-urls={peers[i]}",
                     f"--initial-advertise-peer-urls={peers[i]}", f"--listen-client-urls={clients[i].endpoint}",
                     f"--advertise-client-urls={clients[i].endpoint}", "--heartbeat-interval=300",
                     "--election-timeout=3000", "--snapshot-count=8", "--snapshot-catchup-entries=2"]
            if i > 0:
                flags.append("--initial-cluster-state=existing")
            args = [ROOT / "target/release/append-etcd", "--journal", f"{prefix}-{i}", "--cache-dir", work,
                    "--endpoint", origins[i % 2], "--allow-http"]
            if create:
                args.append("--create")
            return stack.enter_context(child([*args, "--", *flags], env, work / f"node-{i}-{create}.log"))

        gateways = [start(0, True)]
        wait_for(lambda: request(clients[0].endpoint + "/readyz").strip() == b"ok", gateways[0], "first member")
        for i in (1, 2):
            added = change_member(clients[0], gateways[0], "add", f"node{i}", "--learner", f"--peer-urls={peers[i]}")
            ident = f"{json.loads(added.stdout)['member']['ID']:x}"
            gateways.append(start(i, True))
            change_member(clients[0], gateways[i], "promote", ident)
            wait_for(lambda: request(clients[i].endpoint + "/readyz").strip() == b"ok", gateways[i], "promoted member")
        members = clients[0].call("member", "list")["members"]
        ids = [next(m["ID"] for m in members if m["name"] == f"node{i}") for i in range(len(clients))]
        def leader(i):
            # The field is absent while the member knows no leader, as in an election.
            return clients[i].call("endpoint", "status")[0]["Status"].get("leader")
        initial = ids.index(leader(0))
        target = (initial + 1) % len(clients)
        clients[target].call("put", "/before", "one")
        clients[initial].run("move-leader", f"{ids[target]:x}")
        wait_for(lambda: leader(initial) == ids[target], gateways[initial], "etcd leadership transfer")
        crash_member(gateways[target])
        wait_for(lambda: leader(initial) in set(ids) - {ids[target]}, gateways[initial], "new etcd leader")
        # Force the surviving peers to compact past the crashed member's log.
        for n in range(24):
            clients[initial].call("put", "/advance", str(n))
        clients[initial].call("put", "/after", "two")
        assert clients[initial].call("get", "/before")["kvs"][0]["value"] == encoded(b"one")
        reopened = start(target, False)
        wait_for(lambda: request(clients[target].endpoint + "/readyz").strip() == b"ok", reopened, "rejoined member")
        recovered = clients[target].call("get", "/after")
        assert recovered["header"]["member_id"] == ids[target]
        assert recovered["kvs"][0]["value"] == encoded(b"two")
        journal = f"{origins[0]}/v1/objects/etcd/v1/{prefix}-{target}/pages"
        # Observe the actual incoming Raft snapshot publication before another cold boot.
        snapshot = False
        page = 0
        while not snapshot:
            records = request(f"{journal}/{page:016x}", headers={"Authorization": "Bearer integration-client"})
            frames = list(map(json.loads, records.splitlines()))
            snapshot = any("database" in json.loads(base64.b64decode(f["inline"]))
                           for f in frames if f["kind"] == "ready" and "inline" in f)
            if len(frames) < 64:
                break
            page += 1
        assert snapshot, "rejoining member did not install a Raft backend snapshot"
        crash_member(reopened)
        again = start(target, False)
        wait_for(lambda: request(clients[target].endpoint + "/readyz").strip() == b"ok", again, "snapshot replay")
        assert clients[target].call("get", "/after")["kvs"][0]["value"] == encoded(b"two")
    print("Three etcd members transferred leadership, committed after a leader crash and rejoined", flush=True)


def compare_and_reopen(work, s3):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("APPEND_", "AWS_", "ETCD_", "ETCDCTL_"))}
    env.update(AWS_ACCESS_KEY_ID=ACCESS_KEY, AWS_SECRET_ACCESS_KEY=SECRET_KEY, AWS_REGION=REGION,
               APPEND_BEARER_TOKEN="integration-client", APPEND_RAFT_TOKEN="integration-peer",
               APPEND_PREFIX="etcd-tests-" + uuid4().hex)
    stock, client = Client(endpoint(), env), Client(endpoint(), env)
    (work / "stock").mkdir()
    (work / "candidate").mkdir()
    with child(["etcd", f"--data-dir={work}/stock/data", *member_flags(stock)], env, work / "stock.log") as proc:
        wait_for(lambda: request(stock.endpoint + "/readyz").strip() == b"ok", proc, "stock etcd")
        expected = exercise(stock, work / "stock")
    print(f"Stock etcd served {len(expected['rpc'])} distinct gRPC methods", flush=True)

    origins = [endpoint() for _ in range(3)]
    peers = ",".join(f"{i}={origin}" for i, origin in enumerate(origins, 1))
    common = [ROOT / "target/release/append-proxy", "--bucket", BUCKET, "--endpoint", s3, "--allow-http"]
    flags = member_flags(client)
    name = "member-" + uuid4().hex
    serve = [ROOT / "target/release/append-etcd", "--journal", name, "--allow-http", "--cache-dir", work]
    marker = b"written-with-two-storage-voters"
    with ExitStack() as stack:
        voters = []
        for index, origin in enumerate(origins, 1):
            args = [*common, "--listen", origin.removeprefix("http://"), "--ssd-dir", work / f"ssd-{index}",
                    "--node-id", str(index), "--raft-peers", peers, "--raft-shards", "1"]
            if index == 3:
                args.append("--raft-only")
            voters.append(stack.enter_context(child(args, env, work / f"voter-{index}.log")))
        storage_barrier(origins[0], "initialized", voters[0])
        check_cluster(work, env, origins)
        with child([*serve, "--endpoint", origins[0], "--create", "--", *flags],
                   env, work / "create.log") as gateway:
            wait_for(lambda: request(client.endpoint + "/readyz").strip() == b"ok", gateway, "append-backed etcd")
            actual = exercise(client, work / "candidate")
            assert actual == expected, (actual, expected)
            voters[2].kill()
            voters[2].wait(timeout=10)
            storage_barrier(origins[0], "majority", voters[0])
            # The Ready containing this entry exceeds one blob chunk.
            large = bytes(range(256)) * 4608
            client.run("put", "/large", user="root:secret", data=large)
            client.call("put", "/majority", marker.decode(), user="root:secret")
            committed = identity(client)
            crash_member(gateway)
        storage_barrier(origins[0], "gateway-stopped", voters[0])
        wait_for(lambda: archived(work / "ssd-1/shard-0.sqlite"), voters[0], "S3 archive")
        quorum = Client(endpoint(), env)
        probe = [ROOT / "target/release/append-etcd", "--journal", "quorum-check", "--cache-dir", work,
                 "--create", "--endpoint", origins[0], "--allow-http", "--", *member_flags(quorum)]
        with child(probe, env, work / "quorum.log") as isolated:
            wait_for(lambda: request(quorum.endpoint + "/readyz").strip() == b"ok", isolated, "quorum probe")
            quorum.call("put", "/probe", "ok")
            voters[1].kill()
            voters[1].wait(timeout=10)
            try:
                for rpc in ("range", "put"):
                    try:
                        request(quorum.endpoint + "/v3/kv/" + rpc, {"key": encoded(b"/probe")}, timeout=3)
                    except (OSError, HTTPException):
                        continue
                    raise AssertionError(f"storage minority acknowledged {rpc}")
            finally:
                isolated.kill()
    print("All registered RPCs matched. Two storage voters committed; one refused reads and writes", flush=True)

    # Reopen using a native config file whose original disk paths point elsewhere.
    config = dict(flag[2:].split("=", 1) for flag in flags)
    config.update({"snapshot-count": 10, "data-dir": str(work / "unused-backend"),
                   "wal-dir": str(work / "unused-wal")})
    config_file = work / "reopen.json"
    config_file.write_text(json.dumps(config))
    fresh = endpoint()
    with child([*common, "--listen", fresh.removeprefix("http://")], env, work / "direct.log") as proxy:
        wait_for(lambda: request(fresh + "/healthz"), proxy, "fresh direct S3 proxy")
        page = request(f"{fresh}/v1/objects/etcd/v1/{name}/pages/0000000000000000",
                         headers={"Authorization": "Bearer integration-client"})
        frames = list(map(json.loads, page.splitlines()))
        assert frames[0]["kind"] == "claim" and any(f["kind"] == "ready" for f in frames)
        with child([*serve, "--endpoint", fresh, "--", "--config-file", config_file], env, work / "reopen.log") as gateway:
            wait_for(lambda: request(client.endpoint + "/readyz").strip() == b"ok", gateway, "reopened etcd")
            check_reopened(client, expected, committed, marker)
            assert client.call("get", "/large", user="root:secret")["kvs"][0]["value"] == encoded(large)
            put = client.call("put", "/resumed", "ok", user="root:secret")
            assert put["header"]["revision"] == committed[2] + 1
    assert not (work / "unused-backend").exists() and not (work / "unused-wal").exists()
    assert json.loads(config_file.read_text()) == config
    print("Recovered cluster ID, member ID, MVCC, compaction and auth from RustFS alone", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--s3-endpoint", help="Existing disposable RustFS fixture with the test bucket")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="etcd-integration-") as temp:
        work = Path(temp)
        try:
            with (nullcontext(args.s3_endpoint) if args.s3_endpoint else rustfs()) as origin:
                compare_and_reopen(work, origin)
        except BaseException:
            for log in sorted(work.glob("*.log")):
                print(log.name, log.read_bytes()[-3000:].decode(errors="replace"), file=sys.stderr)
            raise
