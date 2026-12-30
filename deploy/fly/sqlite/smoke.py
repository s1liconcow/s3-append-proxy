"""Exercise the deployed demo. Leaves a few records, including recovery evidence."""
import concurrent.futures
import json
import os
import sys
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

URL = sys.argv[1].rstrip("/")
headers = {"X-SQLite-Demo": "1", "Content-Type": "application/json"}
if os.getenv("DEMO_KEY"):
    headers["Authorization"] = "Bearer " + os.environ["DEMO_KEY"]


def api(path="/api/state", data=None):
    body = json.dumps(data).encode() if data else None
    req = Request(URL + path, data=body, headers=headers)
    try:
        with urlopen(req, timeout=12) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, error.read()[:150]
    except (URLError, TimeoutError):
        return 0, None


def until(predicate, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        code, state = api()
        if code == 200 and predicate(state):
            return state
        time.sleep(0.25)
    raise AssertionError(f"Timed out waiting for cluster. Last response {code} {state}")


def change(node, text, item=None):
    data = dict(node=node, body=text, request=uuid.uuid4().hex)
    if item:
        data.update(record=item["record"], version=item["version"])
    return data


def submit(data):
    for _ in range(12):
        code, result = api("/api/write", data)
        if code not in (0, 502, 503, 504):
            return code, result
        time.sleep(0.2)
    raise AssertionError("Write never confirmed")


def write(data):
    status, event = submit(data)
    assert status == 200 and data["request"] == event["request"], (status, event)
    return event


def converged(state):
    return (all(n.get("synced") for n in state["nodes"]) and
            len({(n["log"], n["digest"], n["seq"]) for n in state["nodes"]}) == 1)


start = until(lambda s: s["canKill"], 150)
assert len(start["nodes"]) == 3 and converged(start)
assert api("/api/write", {"node": 4})[0] == 400
assert api("/api/write", change(1, " "))[0] == 400
assert api("/node/state")[0] == 404
with concurrent.futures.ThreadPoolExecutor(3) as workers:
    created = list(workers.map(write, [change(n, f"Probe from node {n}") for n in (1, 2, 3)]))
    assert [item["writer"] for item in created] == [1, 2, 3]
    race = [change(n, f"Updated by node {n}", created[0]) for n in (2, 3)]
    results = list(workers.map(submit, race))
    assert sorted(code for code, _ in results) == [200, 409], results
    winner = next(i for i, (code, _) in enumerate(results) if code == 200)
    replay = write(dict(race[winner], node=1))
    assert replay == results[winner][1] and replay["version"] == 2
    before = until(lambda s: converged(s) and s["canKill"])
    assert before["seq"] == start["seq"] + 4
    print("Three concurrent inserts, one edit wins, stale edit refused, retry deduplicated", flush=True)
    tickets = [dict(node=n["id"], boot=n["boot"]) for n in before["nodes"][:2]]
    crashes = list(workers.map(lambda t: api("/api/kill", t), tickets))
    assert sorted(code for code, _ in crashes) == [202, 409], crashes
    killed = next(ticket for code, ticket in crashes if code == 202)
victim = killed["target"]
down = until(lambda s: s["nodes"][victim - 1].get("offline") and
             sum(bool(n.get("boot")) for n in s["nodes"]) == 2, 7)
assert not down["canKill"]
assert api("/api/kill", {"node": 3, "boot": down["nodes"][2]["boot"]})[0] == 409
assert api("/api/write", change(victim, "Unreachable"))[0] == 503
survivors = [n for n in (1, 2, 3) if n != victim]
a = write(change(survivors[0], f"Added while node {victim} was offline"))
b = write(change(survivors[1], f"Edited while node {victim} was offline", a))
assert b["version"] == 2 and b["writer"] == survivors[1]
assert until(lambda s: s["seq"] >= b["seq"], 5)["nodes"][victim - 1].get("offline")
print(f"Node {victim} offline, survivors {survivors} committed through change {b['seq']}", flush=True)

after = until(lambda s: converged(s) and s["nodes"][victim - 1]["boot"] != killed["boot"])
recovered = after["nodes"][victim - 1]
assert recovered["seq"] == before["seq"] + 2 and recovered["log"] > before["nodes"][victim - 1]["log"]
assert next(row for row in after["records"] if row["id"] == b["record"])["body"] == b["body"]
assert api("/api/kill", tickets[0])[0] == 409
c = write(change(victim, f"Node {victim} rejoined and wrote v3", b))
final = until(lambda s: converged(s) and s["seq"] == c["seq"])
assert c["writer"] == victim and c["version"] == 3
assert final["count"] == start["count"] + 4
print(f"New boot {recovered['boot']} after {(recovered['ready']-killed['at'])/1000:.2f}s. "
      f"All voters match at change {c['seq']}, log {final['nodes'][0]['log']}, digest {final['nodes'][0]['digest']}")
