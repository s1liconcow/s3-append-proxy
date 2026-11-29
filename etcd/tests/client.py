"""Exercise upstream gRPC and JSON clients against one disposable etcd cluster."""
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import re
import select
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


# Client services registered by the pinned etcd release, including the two
# coordination services registered after gRPC metric initialization.
RPC_METHODS = {
    "etcdserverpb.KV": "Range RangeStream Put DeleteRange Txn Compact",
    "etcdserverpb.Watch": "Watch",
    "etcdserverpb.Lease": "LeaseGrant LeaseRevoke LeaseKeepAlive LeaseTimeToLive LeaseLeases",
    "etcdserverpb.Cluster": "MemberAdd MemberRemove MemberUpdate MemberList MemberPromote",
    "etcdserverpb.Maintenance": "Alarm Status Defragment Hash HashKV Snapshot MoveLeader Downgrade",
    "etcdserverpb.Auth": ("AuthEnable AuthDisable AuthStatus Authenticate UserAdd UserGet UserList UserDelete "
                          "UserChangePassword UserGrantRole UserRevokeRole RoleAdd RoleGet RoleList RoleDelete "
                          "RoleGrantPermission RoleRevokePermission"),
    "v3lockpb.Lock": "Lock Unlock",
    "v3electionpb.Election": "Campaign Proclaim Leader Observe Resign",
    "grpc.health.v1.Health": "Check List Watch",
}


def open_request(url, body=None, headers=None, timeout=15):
    data = None if body is None else json.dumps(body).encode()
    return urlopen(Request(url, data, {"Content-Type": "application/json", **(headers or {})}), timeout=timeout)


def request(url, body=None, headers=None, timeout=15):
    with open_request(url, body, headers, timeout) as response:
        return response.read()


def health_checks(endpoint):
    import grpc
    from grpc_health.v1 import health_pb2, health_pb2_grpc

    with grpc.insecure_channel(endpoint.removeprefix("http://")) as channel:
        health = health_pb2_grpc.HealthStub(channel)
        query = health_pb2.HealthCheckRequest()
        serving = health_pb2.HealthCheckResponse.SERVING
        assert health.Check(query, timeout=10).status == serving
        assert health.List(health_pb2.HealthListRequest(), timeout=10).statuses[""].status == serving
        watch = health.Watch(query, timeout=10)
        try:
            assert next(watch).status == serving
        finally:
            watch.cancel()


def rpc_surface(endpoint):
    counts = {}
    for line in request(endpoint + "/metrics").decode().splitlines():
        if line.startswith("grpc_server_started_total{"):
            labels = dict(re.findall(r'(\w+)="([^"]+)"', line))
            method = (labels["grpc_service"], labels["grpc_method"], labels["grpc_type"])
            counts[method] = float(line.rsplit(" ", 1)[1])
    expected = {(service, method) for service, methods in RPC_METHODS.items() for method in methods.split()}
    called = {(service, method) for (service, method, _), count in counts.items() if count > 0}
    assert called == expected, f"Missing RPCs: {expected - called}, unexpected RPCs: {called - expected}"
    assert all(counts.values()), f"Unexercised RPCs: {[m for m, n in counts.items() if not n]}"
    return sorted(counts)


def check_coordination(client):
    leases = [client.call("lease", "grant", "300")["ID"] for _ in range(2)]
    lock = {"name": encoded(b"/mutex"), "lease": str(leases[0])}
    holder = client.post("lock/lock", lock)["key"]
    assert client.post("lock/lock", lock)["key"] == holder
    with ThreadPoolExecutor(1) as executor:
        next_holder = executor.submit(client.post, "lock/lock", {**lock, "lease": str(leases[1])})
        try:
            deadline = time.monotonic() + 8
            while client.call("get", "/mutex/", "--prefix")["count"] != 2:
                if time.monotonic() >= deadline:
                    raise TimeoutError("second lock request did not enter the wait queue")
                time.sleep(.05)
            assert not next_holder.done()
        finally:
            client.post("lock/unlock", {"key": holder})
        successor = next_holder.result(timeout=10)["key"]
        assert successor != holder
        client.post("lock/unlock", {"key": successor})

    election = {"name": encoded(b"/election")}
    first, second = encoded(b"first"), encoded(b"second")
    leader = client.post("election/campaign", {**election, "lease": str(leases[0]), "value": first})["leader"]
    assert leader["name"] == election["name"] and int(leader["lease"]) == leases[0]
    assert client.post("election/leader", election)["kv"]["value"] == first
    with open_request(client.endpoint + "/v3/election/observe", election) as updates:
        def observed():
            kv = json.loads(updates.readline())["result"]["kv"]
            assert kv["key"] == leader["key"] and kv["create_revision"] == leader["rev"]
            return kv["value"]
        assert observed() == first
        client.post("election/proclaim", {"leader": leader, "value": second})
        assert observed() == second
    client.post("election/resign", {"leader": leader})
    try:
        client.post("election/leader", election)
    except HTTPError as error:
        assert "no leader" in json.load(error)["message"]
    else:
        raise AssertionError("resigned election still has a leader")
    for lease in leases:
        client.run("lease", "revoke", f"{lease:x}")


def check_membership(client):
    added = client.call("member", "add", "spare", "--learner", "--peer-urls=http://127.0.0.1:1")
    learner = added["member"]
    assert learner["isLearner"]
    ident = f"{learner['ID']:x}"
    client.run("member", "update", ident, "--peer-urls=http://127.0.0.1:2")
    promote = client.run("member", "promote", ident, check=False)
    assert promote.returncode and b"in sync with leader" in promote.stderr
    client.run("member", "remove", ident)
    try:
        client.post("maintenance/transfer-leadership", {"targetID": str(learner["ID"])})
    except HTTPError as error:
        result = json.load(error)
        assert result["code"] == 9 and "bad leader transferee" in result["message"]
    else:
        raise AssertionError("leadership transfer to removed member succeeded")


def encoded(value):
    return base64.b64encode(value).decode()


class Client:
    def __init__(self, endpoint, env):
        self.endpoint = endpoint
        self.env = env
        self.options = ["etcdctl", "--endpoints", endpoint, "--command-timeout=15s", "-w", "json"]

    def run(self, *args, user=None, check=True, data=None):
        env = self.env if user is None else {**self.env, "ETCDCTL_USER": user}
        reply = subprocess.run([*self.options, *args], env=env, capture_output=True, timeout=25, input=data)
        if check and reply.returncode:
            raise RuntimeError(f"etcdctl {args[0]} failed: {reply.stderr.decode().strip()}")
        return reply

    def call(self, *args, user=None):
        return json.loads(self.run(*args, user=user).stdout)

    def post(self, route, body):
        return json.loads(request(f"{self.endpoint}/v3/{route}", body))

    def watch(self, revision):
        command = [*self.options, "watch", "--prefix", "--prev-kv", f"--rev={revision}", "/test/"]
        with subprocess.Popen(command, env=self.env, stdout=subprocess.PIPE) as stream:
            try:
                if not select.select([stream.stdout], [], [], 20)[0]:
                    raise TimeoutError("watch did not deliver the historical transaction")
                return json.loads(stream.stdout.readline())["Events"]
            finally:
                stream.terminate()


def exercise(client, directory):
    """Return deterministic protocol observations for comparison with stock etcd."""
    binary = b"\x00\xff\r\n"
    key = "/test/a"
    health_checks(client.endpoint)
    first = client.call("put", key, binary.hex())["header"]["revision"]
    write = client.post("kv/txn", {
        "compare": [{"target": "MOD", "key": encoded(key.encode()), "mod_revision": str(first)}],
        "success": [{"request_put": {"key": encoded(k), "value": encoded(v), "prev_kv": True}}
                    for k, v in [(key.encode(), binary), (b"/test/b\0", b"second")]],
        "failure": [{"request_range": {"key": encoded(key.encode())}}],
    })
    assert write["succeeded"]
    revision = int(write["header"]["revision"])
    assert revision == first + 1
    assert write["responses"][0]["response_put"]["prev_kv"]["value"] == encoded(binary.hex().encode())
    historical = client.call("get", key, f"--rev={first}")["kvs"][0]
    current = client.call("get", "/test/", "--prefix")["kvs"]
    assert [kv["value"] for kv in current] == [encoded(binary), encoded(b"second")]
    assert all(kv["mod_revision"] == revision for kv in current)
    assert client.call("get", "/test/", "--prefix", "--stream")["kvs"] == current
    events = client.watch(revision)
    assert [event["kv"] for event in events] == current
    assert events[0]["prev_kv"] == historical
    failed = client.post("kv/txn", {
        "compare": [{"target": "VERSION", "key": encoded(key.encode()), "version": "1"}],
        "failure": [{"request_range": {"key": encoded(key.encode())}}],
    })
    assert not failed.get("succeeded") and len(failed["responses"]) == 1

    kv_hash = client.call("endpoint", "hashkv", f"--rev={revision}")[0]["HashKV"]["hash"]
    lease = client.call("lease", "grant", "300")["ID"]
    assert lease in [item["id"] for item in client.call("lease", "list")["leases"]]
    lease_hex = f"{lease:x}"
    client.call("put", "/leased", "temporary", f"--lease={lease_hex}")
    assert client.call("lease", "timetolive", lease_hex, "--keys")["keys"] == [encoded(b"/leased")]
    client.call("lease", "keep-alive", lease_hex, "--once")
    client.call("lease", "revoke", lease_hex)
    assert not client.call("get", "/leased").get("kvs")
    check_coordination(client)

    client.call("put", "/disposable", "gone")
    assert client.call("del", "/disposable", "--prev-kv")["deleted"] == 1
    client.run("compaction", str(revision))
    compacted = client.run("get", key, f"--rev={first}", check=False)
    assert compacted.returncode and b"required revision has been compacted" in compacted.stderr
    client.run("defrag")
    assert not client.call("alarm", "list").get("alarms")
    assert isinstance(client.post("maintenance/hash", {})["hash"], int)
    check_membership(client)
    client.run("downgrade", "validate", "3.6")
    status = client.call("endpoint", "status")[0]["Status"]
    member = client.call("member", "list")["members"][0]
    assert status["leader"] == member["ID"] == status["header"]["member_id"]

    client.run("snapshot", "save", directory / "backup.db")
    snapshot = json.loads(subprocess.check_output(
        ["etcdutl", "snapshot", "status", directory / "backup.db", "-w", "json"], env=client.env))
    assert snapshot["revision"] == status["header"]["revision"] and snapshot["totalKey"] >= 2

    client.run("user", "add", "root", "--new-user-password=secret")
    client.run("user", "grant-role", "root", "root")
    client.run("role", "add", "reader")
    client.run("role", "grant-permission", "reader", "read", "/test/", "--prefix")
    client.run("user", "add", "reader", "--new-user-password=test")
    client.run("user", "grant-role", "reader", "reader")
    client.run("user", "add", "spare", "--new-user-password=temp")
    client.post("auth/user/changepw", {"name": "spare", "password": "changed"})
    client.run("role", "add", "transient")
    client.run("role", "grant-permission", "transient", "read", "/spare")
    client.run("user", "grant-role", "spare", "transient")
    assert "transient" in client.call("user", "get", "spare")["roles"]
    assert "spare" in client.call("user", "list")["users"]
    assert "transient" in client.call("role", "list")["roles"]
    assert client.call("role", "get", "transient")["perm"]
    client.run("user", "revoke-role", "spare", "transient")
    client.run("role", "revoke-permission", "transient", "/spare")
    client.run("user", "delete", "spare")
    client.run("role", "delete", "transient")
    client.run("auth", "enable")
    assert client.call("auth", "status", user="root:secret")["enabled"]
    client.run("auth", "disable", user="root:secret")
    client.run("auth", "enable")
    assert client.call("get", key, user="reader:test")["kvs"][0] == current[0]
    denied = client.run("put", key, "forbidden", user="reader:test", check=False)
    assert denied.returncode and b"permission denied" in denied.stderr
    return {
        "release": json.loads(request(client.endpoint + "/version")), "historical": historical,
        "current": current, "events": events, "compacted": revision, "snapshot": snapshot["revision"],
        "server": status["version"], "storage": status["storageVersion"],
        "rpc": rpc_surface(client.endpoint), "hash": kv_hash,
    }


def identity(client, user="root:secret"):
    header = client.call("get", "/test/", "--prefix", user=user)["header"]
    return header["cluster_id"], header["member_id"], header["revision"]


def check_reopened(client, expected, committed, marker):
    assert identity(client) == committed
    assert client.call("get", "/test/", "--prefix", user="reader:test")["kvs"] == expected["current"]
    assert client.call("get", "/majority", user="root:secret")["kvs"][0]["value"] == encoded(marker)
    previous = client.run("get", "/test/a", f"--rev={expected['compacted'] - 1}",
                          user="root:secret", check=False)
    assert previous.returncode and b"required revision has been compacted" in previous.stderr
    denied = client.run("get", "/majority", user="reader:test", check=False)
    assert denied.returncode and b"permission denied" in denied.stderr
