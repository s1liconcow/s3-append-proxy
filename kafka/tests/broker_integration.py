#!/usr/bin/env python3
"""Compare Kafka listeners and clients on a three-voter s3-append cluster backed by RustFS."""
import argparse
import base64
import hashlib
import json
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid

from api_versions import versions

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from rustfs_service import ACCESS_KEY, BUCKET, REGION, SECRET_KEY, rustfs

RELEASE = ROOT / "target/release"


def random_id():
    """Like Kafka's own IDs, without a leading dash that would read as an option."""
    while (made := base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")).startswith("-"):
        pass
    return made


def run(*args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


# Linux assigns outgoing connections ports from 32768 up. Stay below them, or a
# client socket can take a port between this check and the server's bind.
PORTS = iter(random.sample(range(20000, 32768), 2000))


def port():
    for number in PORTS:
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", number))
            except OSError:
                continue
            return number
    raise RuntimeError("no free listener port")


@contextmanager
def child(args, log, env=None):
    with log.open("wb") as output:
        proc = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=output, stderr=output, env=env)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    proc.kill()
            proc.wait()


def wait(proc, condition):
    deadline = time.monotonic() + 90
    while proc.poll() is None and time.monotonic() < deadline:
        try:
            if condition():
                return
        except (OSError, ValueError, subprocess.CalledProcessError):
            pass
        time.sleep(.1)
    raise RuntimeError(f"service startup failed with exit status {proc.poll()}")


def properties(path, data=None):
    broker, controller = (f"127.0.0.1:{port()}" for _ in range(2))
    settings = (ROOT / "kafka/single-node.properties").read_text().replace(
        "127.0.0.1:9092", broker).replace("127.0.0.1:9093", controller)
    settings += ("\noffsets.topic.num.partitions=1\ntransaction.state.log.num.partitions=1\n"
                 "share.coordinator.state.topic.num.partitions=1\ngroup.initial.rebalance.delay.ms=0\nlog.cleaner.backoff.ms=100\n")
    if data:
        settings += f"log.dirs={data}/data\nmetadata.log.dir={data}/metadata\n"
    path.write_text(settings)
    return broker, controller


def check_librdkafka(broker, topic, phase):
    common = ["kcat", "-b", broker, "-q", "-t", topic]
    data = b"binary:\x00\xffabc\n"
    if phase == "write":
        run(*common, "-P", "-p", "1", "-K:", "-X", "enable.idempotence=true",
            input=data, timeout=60)
    args = [*common, "-C", "-o", "beginning", "-e", "-X", "isolation.level=read_committed"]
    committed = subprocess.check_output([*args, "-p", "0", "-f", "%o:%k:%s\n"], timeout=60)
    binary = subprocess.check_output([*args, "-p", "1", "-f", "%k:%s\n"], timeout=60)
    if committed != b"0:key:committed\n" or binary != data:
        raise AssertionError("librdkafka record data or transaction isolation mismatch")


def wire_cases(work, kafka, address, role):
    output = subprocess.check_output(["java", "-cp", f"{work}:{kafka}/libs/*", "WireChecks", address, role],
                                     text=True, timeout=100)
    return {line.split()[1]: line.split()[2] for line in output.splitlines() if line.startswith("WIRE ")}


def start_voters(stack, work, phase, endpoints, origin, env):
    peers = ",".join(f"{i}=http://{address}" for i, address in enumerate(endpoints, 1))
    voters = []
    for i, address in enumerate(endpoints, 1):
        voters.append(stack.enter_context(child([RELEASE / "append-proxy", "--listen", address,
            "--ssd-dir", work / f"ssd-{i}", "--node-id", str(i), "--raft-peers", peers,
            "--raft-shards", "4", "--local-state-bytes", "134217728",
            "--bucket", BUCKET, "--endpoint", origin, "--allow-http", "--allow-retire"], work / f"{phase}-voter-{i}.log", env)))
    # A linearizable missing-key lookup requires an elected leader, unlike /healthz.
    for proc, address in zip(voters, endpoints):
        wait(proc, lambda: subprocess.check_output(["curl", "-s", "-o", os.devnull, "-w", "%{http_code}",
                "-H", "Authorization: Bearer " + env["APPEND_BEARER_TOKEN"],
                f"http://{address}/v1/objects/integration-probe"]).decode() == "404")
    return voters


def journal_hash(name, endpoint, env):
    command = [RELEASE / "kafka-journal", "--name", name, "--endpoint", "http://" + endpoint,
               "--allow-http", "--replay-only"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=env) as reader:
        digest = hashlib.file_digest(reader.stdout, "sha256").hexdigest()
        if reader.wait() != 0:
            return None
        return digest


def validate_archive(stack, work, name, voter, origin, env):
    direct = f"127.0.0.1:{port()}"
    archive = stack.enter_context(child([RELEASE / "append-proxy", "--listen", direct,
        "--bucket", BUCKET, "--endpoint", origin, "--allow-http", "--allow-retire"], work / "archive-reader.log", env))
    expected = journal_hash(name, voter, env)
    assert expected is not None
    wait(archive, lambda: journal_hash(name, direct, env) == expected)
    run(ROOT / "kafka/serve", name, "--collect", "--allow-http", "--endpoint", "http://" + direct, env=env)
    assert journal_hash(name, direct, env) == expected
    print(f"Raft and direct RustFS checkpoint plus tail matched after collection: {expected}", flush=True)
    return expected


def replicated_brokers(stack, work, kafka, endpoints, env):
    cluster = random_id()
    brokers = [f"127.0.0.1:{port()}" for _ in range(3)]
    controllers = [f"127.0.0.1:{port()}" for _ in range(3)]
    initial = ",".join(f"{i}@{address}:" + random_id()
                       for i, address in enumerate(controllers, 1))
    base = (ROOT / "kafka/single-node.properties").read_text()
    commands, nodes = [], []
    for i, (b, c) in enumerate(zip(brokers, controllers), 1):
        config = work / f"replica-{i}.properties"
        props = base.replace("127.0.0.1:9092", b).replace("127.0.0.1:9093", c).replace("node.id=1", f"node.id={i}")
        config.write_text(props + "\ncontroller.quorum.bootstrap.servers=" + ",".join(controllers) + "\n")
        command = [ROOT / "kafka/serve", f"replica-{i}", "--cache-dir", work / f"cache-{i}",
                   "--config", config, "--allow-http"]
        for address in endpoints:
            command += ["--endpoint", "http://" + address]
        commands.append(command)
        nodes.append(stack.enter_context(child([*command, "--create", "--cluster-id", cluster,
            "--initial-controllers", initial], work / f"replica-{i}.log", env)))
    for node, broker in zip(nodes, brokers):
        wait(node, lambda: versions(broker))
    def check(phase):
        run("java", "-cp", f"{work}:{kafka}/libs/*", "ReplicaChecks", ",".join(brokers), "replicated", phase)
    check("seed")
    nodes[1].kill()
    nodes[1].wait()
    check("failover")
    new = stack.enter_context(child(commands[1], work / "replica-2-rejoin.log", env))
    wait(new, lambda: versions(brokers[1]))
    check("rejoin")


def exercise(work, origin, kafka, benchmark, replication):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "APPEND_"))}
    env.update(KAFKA_HOME=str(kafka), AWS_ACCESS_KEY_ID=ACCESS_KEY, AWS_SECRET_ACCESS_KEY=SECRET_KEY,
               AWS_REGION=REGION, APPEND_RAFT_TOKEN="integration-private-raft-token",
               APPEND_BEARER_TOKEN="integration-public-api-token",
               KAFKA_HEAP_OPTS="-Xms128m -Xmx512m", LOG_DIR=str(work / "logs"))
    tools = kafka / "bin"
    cluster = subprocess.check_output([tools / "kafka-storage.sh", "random-uuid"], env=env, text=True).strip()
    reference_config = work / "reference.properties"
    ref_broker, ref_controller = properties(reference_config, work / "reference")
    config = work / "candidate.properties"
    broker, controller = properties(config)
    run("javac", "-proc:none", "-cp", str(kafka / "libs/*"), "-d", work,
        ROOT / "kafka/tests/ClientChecks.java", ROOT / "kafka/tests/WireChecks.java",
        ROOT / "kafka/tests/LifecycleChecks.java", ROOT / "kafka/tests/ReplicaChecks.java")
    run(tools / "kafka-storage.sh", "format", "--standalone", "-t", cluster, "-c", reference_config, env=env)
    with child([tools / "kafka-server-start.sh", reference_config], work / "reference.log", env) as reference:
        wait(reference, lambda: versions(ref_broker))
        expected = [versions(ref_broker), versions(ref_controller)]
        reference_cases = [wire_cases(work, kafka, address, role) for address, role in
                           [(ref_broker, "broker"), (ref_controller, "controller")]]
    name = "kafka-test-" + uuid.uuid4().hex
    endpoints = [f"127.0.0.1:{port()}" for _ in range(3)]
    cache = work / "cache"
    offsets_before_checkpoint = {}
    for phase in ("write", "recover"):
        with ExitStack() as stack:
            voters = start_voters(stack, work, phase, endpoints, origin, env)
            args = [ROOT / "kafka/serve", name, "--config", config, "--cache-dir", cache, "--data-dirs", "2", "--allow-http"]
            for address in endpoints:
                args.extend(["--endpoint", "http://" + address])
            if phase == "write":
                args += ["--create", "--cluster-id", cluster]
            else:
                run(*args, "--checkpoint", env=env, timeout=150)
                run(*args, "--collect", env=env, timeout=150)
            candidate = stack.enter_context(child(args, work / f"{phase}-gateway.log", env))
            wait(candidate, lambda: versions(broker))
            observed = [versions(broker), versions(controller)]
            if observed != expected:
                raise AssertionError("broker/controller API version ranges differ from Apache Kafka")
            for role, ranges in zip(("broker", "controller"), observed):
                print(f"{phase} {role}: {len(ranges)} keys; {sum(b-a+1 for a,b in ranges.values())} versions", flush=True)
            if phase == "write":
                for (address, role), expected_cases in zip([(broker, "broker"), (controller, "controller")], reference_cases):
                    actual = wire_cases(work, kafka, address, role)
                    if actual != expected_cases or not actual:
                        raise AssertionError(f"{role} wire differences: {actual.items() ^ expected_cases.items()}")
                    print(f"{role}: {len(actual)} version-specific request cases matched", flush=True)
            run("java", "-cp", f"{work}:{kafka}/libs/*", "ClientChecks", broker, "append-check", phase)
            run("java", "-cp", f"{work}:{kafka}/libs/*", "LifecycleChecks", broker, phase)
            if phase == "write" and benchmark:
                run(sys.executable, ROOT / "kafka/benchmark.py", broker, "--records", str(benchmark),
                    "--topic", "qualification-bench", "--consume", env=env)
                run(sys.executable, ROOT / "kafka/benchmark.py", broker, "--records", str(benchmark // 2),
                    "--rate", "2000", "--topic", "qualification-paced", env=env)
            if benchmark:
                for topic, count in [("qualification-bench", benchmark), ("qualification-paced", benchmark // 2)]:
                    lines = subprocess.check_output([tools / "kafka-get-offsets.sh", "--bootstrap-server", broker,
                                                     "--topic", topic], text=True, env=env).splitlines()
                    offsets = sorted(lines)
                    assert len(offsets) == 4 and sum(int(row.rsplit(":", 1)[1]) for row in offsets) == count
                    if phase == "write":
                        offsets_before_checkpoint[topic] = offsets
                    else:
                        assert offsets == offsets_before_checkpoint[topic], (topic, offsets)
            if phase == "write":
                # Lose the configured first append endpoint. The Java broker stays live.
                voters[0].kill()
                voters[0].wait()
            check_librdkafka(broker, "append-check", phase)
            if phase == "write":
                voters[1].kill()
                voters[1].wait()
                denied = subprocess.run(["kcat", "-b", broker, "-P", "-p", "1", "-t", "append-check",
                                         "-X", "acks=all", "-X", "message.timeout.ms=4000"],
                                        input=b"without-a-quorum\n", timeout=15, capture_output=True)
                if denied.returncode == 0:
                    raise AssertionError("produce acknowledged without a storage majority")
                print("Two voters unavailable: no acks=all acknowledgement", flush=True)
                candidate.kill()
                candidate.wait()
                shutil.rmtree(cache)  # Only this test's isolated scratch directory.
            print(f"{phase} passed Java and librdkafka checks", flush=True)
            if phase == "recover":
                candidate.terminate()
                candidate.wait(timeout=45)
                archived = validate_archive(stack, work, name, endpoints[0], origin, env)
                if replication:
                    replicated_brokers(stack, work, kafka, endpoints, env)

    # All readers and drainers of this disposable prefix have now exited.
    sweep = [RELEASE / "append-proxy", "--bucket", BUCKET, "--endpoint", origin,
             "--allow-http", "--collect-segments"]
    preview = json.loads(subprocess.check_output(sweep, env=env))
    applied = json.loads(subprocess.check_output([*sweep, "--apply-offline"], env=env))
    assert preview["orphan_segments"] == applied["deleted_segments"] > 0
    assert preview["orphan_bytes"] == applied["orphan_bytes"] > 0
    assert json.loads(subprocess.check_output(sweep, env=env))["orphan_segments"] == 0
    address = f"127.0.0.1:{port()}"
    with child([RELEASE / "append-proxy", "--listen", address, "--bucket", BUCKET,
                "--endpoint", origin, "--allow-http"], work / "swept-archive.log", env) as reader:
        wait(reader, lambda: journal_hash(name, address, env) == archived)
    print(f"Collected {applied['deleted_segments']} RustFS segments ({applied['orphan_bytes']} bytes) and verified cold replay",
          flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--benchmark", type=int, default=0, metavar="RECORDS")
    parser.add_argument("--replication", action="store_true", help="Exercise three gateway brokers and controllers")
    options = parser.parse_args()
    kafka = Path(os.environ.get("KAFKA_HOME", ROOT / ".tools/kafka_2.13-4.4.0")).resolve()
    with tempfile.TemporaryDirectory(prefix="kafka-gateway-test-") as temp, rustfs() as origin:
        work = Path(temp)
        try:
            exercise(work, origin, kafka, options.benchmark, options.replication)
        except BaseException:
            for log in sorted(work.glob("*.log")):
                print(log.name, log.read_bytes()[-3500:].decode(errors="replace"), file=sys.stderr)
            raise
