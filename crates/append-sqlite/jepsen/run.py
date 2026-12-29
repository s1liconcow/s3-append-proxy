#!/usr/bin/env python3
"""Run the Jepsen test. Makes five hosts out of network namespaces, starts a bucket and the
append service for them, and passes its arguments to Jepsen. Needs root and Linux.

A `--` separates the arguments of several tests that run one after the other. `--invalid`
says that a test must find a violation.
"""
from contextlib import contextmanager, nullcontext
from itertools import groupby
from pathlib import Path
import os
import shutil
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
RELEASE = ROOT / "target/release"
sys.path.insert(0, str(ROOT / "scripts"))
import rustfs_service  # noqa: E402

NODES = [f"10.77.0.{i}" for i in range(1, 6)]
BRIDGE = "jepsen0"
STORAGE = "10.77.0.100"


def ip(*args, check=True):
    subprocess.run(["ip", *args], check=check, stderr=None if check else subprocess.DEVNULL)


def clear():
    for node in NODES:
        ip("netns", "del", node, check=False)
    ip("link", "del", BRIDGE, check=False)


@contextmanager
def hosts():
    clear()
    forward = ["FORWARD", "-i", BRIDGE, "-o", BRIDGE, "-j", "ACCEPT"]
    try:
        ip("link", "add", BRIDGE, "type", "bridge")
        # Jepsen comes from the first address, and so keeps its connections when a node
        # is cut off from the second.
        ip("addr", "add", "10.77.0.254/24", "dev", BRIDGE)
        ip("addr", "add", f"{STORAGE}/24", "dev", BRIDGE)
        ip("link", "set", BRIDGE, "up")
        # Docker drops what it does not know.
        subprocess.run(["iptables", "-I", *forward], check=True)
        for i, node in enumerate(NODES, 1):
            ip("netns", "add", node)
            ip("link", "add", f"jep{i}", "type", "veth", "peer", "name", "eth0", "netns", node)
            ip("link", "set", f"jep{i}", "master", BRIDGE, "up")
            ip("-n", node, "addr", "add", f"{node}/24", "dev", "eth0")
            ip("-n", node, "link", "set", "eth0", "up")
            ip("-n", node, "link", "set", "lo", "up")
        yield
    finally:
        subprocess.run(["iptables", "-D", *forward], check=False)
        clear()


@contextmanager
def service(origin):
    environment = {
        **os.environ, "APPEND_BEARER_TOKEN": "jepsen",
        "AWS_ACCESS_KEY_ID": rustfs_service.ACCESS_KEY,
        "AWS_SECRET_ACCESS_KEY": rustfs_service.SECRET_KEY,
    }
    log = open("/tmp/append-jepsen/service.log", "wb")
    with subprocess.Popen(
        [RELEASE / "append-proxy", "--listen", f"{STORAGE}:8787", "--endpoint", origin,
         "--allow-http", "--bucket", rustfs_service.BUCKET, "--prefix", f"jepsen-{time.time_ns()}",
         "--allow-retire", "--max-inflight", "256"],
        env=environment, stdout=log, stderr=log,
    ) as child:
        try:
            rustfs_service.curl(f"http://{STORAGE}:8787/healthz", *rustfs_service.RETRY_STARTUP)
            yield
        finally:
            child.terminate()


def jepsen(args):
    invalid = "--invalid" in args
    args = [arg for arg in args if arg != "--invalid"]
    print("== jepsen", *args, flush=True)
    command = os.environ.get("JEPSEN", "lein run").split()
    nodes = ["--nodes", ",".join(NODES), "--concurrency", "4n", "--bin", str(RELEASE)]
    code = subprocess.run([*command, "test", *nodes, *args], cwd=HERE).returncode
    results = HERE / "store/latest/results.edn"
    valid = code == 0
    if invalid:
        # Other failures do not count.
        return code == 1 and ":strong-serializable" in results.read_text()
    return valid


def main():
    shutil.rmtree("/tmp/append-jepsen", ignore_errors=True)
    Path("/tmp/append-jepsen").mkdir()
    tests = [list(args) for split, args in groupby(sys.argv[1:], lambda arg: arg == "--") if not split]
    given = os.environ.get("JEPSEN_S3")
    with (nullcontext(given) if given else rustfs_service.rustfs()) as origin, hosts(), service(origin):
        failed = [args for args in tests or [[]] if not jepsen(args)]
    for args in failed:
        print("FAILED:", *args)
    sys.exit(bool(failed))


if __name__ == "__main__":
    main()
