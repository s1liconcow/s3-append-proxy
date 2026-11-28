#!/usr/bin/env python3
"""Compare live Kafka listeners and reopen a disposable RustFS-backed broker."""
import argparse
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import re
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


def run(*args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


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
        except (OSError, ValueError):
            pass
        time.sleep(.1)
    raise RuntimeError(f"service startup failed with exit status {proc.poll()}")


def properties(path, data=None):
    broker, controller = (f"127.0.0.1:{port()}" for _ in range(2))
    settings = (ROOT / "kafka/single-node.properties").read_text().replace(
        "127.0.0.1:9092", broker).replace("127.0.0.1:9093", controller)
    settings += "\noffsets.topic.num.partitions=1\ntransaction.state.log.num.partitions=1\ngroup.initial.rebalance.delay.ms=0\n"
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


def exercise(work, device, origin, kafka):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "APPEND_"))}
    env.update(KAFKA_HOME=str(kafka), AWS_ACCESS_KEY_ID=ACCESS_KEY, AWS_SECRET_ACCESS_KEY=SECRET_KEY,
               AWS_REGION=REGION, KAFKA_HEAP_OPTS="-Xms128m -Xmx384m", LOG_DIR=str(work / "logs"))
    tools = kafka / "bin"
    cluster = subprocess.check_output([tools / "kafka-storage.sh", "random-uuid"], env=env, text=True).strip()
    reference_config = work / "reference.properties"
    ref_broker, ref_controller = properties(reference_config, work / "reference")
    config = work / "broker.properties"
    broker, controller = properties(config)
    run("javac", "-proc:none", "-cp", str(kafka / "libs/*"), "-d", work, ROOT / "kafka/tests/ClientChecks.java")
    run(tools / "kafka-storage.sh", "format", "--standalone", "-t", cluster, "-c", reference_config, env=env)
    with child([tools / "kafka-server-start.sh", reference_config], work / "reference.log", env) as reference:
        wait(reference, lambda: versions(ref_broker))
        expected = [versions(ref_broker), versions(ref_controller)]
        name = "kafka-test-" + uuid.uuid4().hex
        for phase in ("write", "recover"):
            with ExitStack() as stack:
                endpoint = f"127.0.0.1:{port()}"
                proxy = stack.enter_context(child([RELEASE / "append-proxy", "--listen", endpoint,
                    "--bucket", BUCKET, "--endpoint", origin, "--allow-http"], work / f"{phase}-proxy.log", env))
                wait(proxy, lambda: subprocess.run(["curl", "-sf", f"http://{endpoint}/healthz"],
                                                   stdout=subprocess.DEVNULL).returncode == 0)
                args = [ROOT / "kafka/serve", name, "--device", device, "--config", config,
                        "--endpoint", f"http://{endpoint}", "--allow-http"]
                if phase == "write":
                    args += ["--create-size", "1G", "--cluster-id", cluster]
                candidate = stack.enter_context(child(args, work / f"{phase}-broker.log", env))
                wait(candidate, lambda: versions(broker))
                run("curl", "-fsSI", f"http://{endpoint}/v1/objects/kafka/volumes/v1/{name}/format",
                    stdout=subprocess.DEVNULL)
                if [versions(broker), versions(controller)] != expected:
                    raise AssertionError("broker/controller API version ranges differ from Apache Kafka")
                run("java", "-cp", f"{work}:{kafka}/libs/*", "ClientChecks", broker, "append-check", phase)
                check_librdkafka(broker, "append-check", phase)
                print(f"{phase} matched {len(expected[0])} broker and {len(expected[1])} controller API keys")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", type=Path, required=True, help="Unused Linux kernel NBD device")
    args = parser.parse_args()
    if not re.fullmatch(r"/dev/nbd\d+", str(args.device)) or not args.device.is_block_device():
        parser.error("provide an unused /dev/nbdN block device")
    kafka = Path(os.environ["KAFKA_HOME"]).resolve()
    with tempfile.TemporaryDirectory(prefix="kafka-test-") as temp, rustfs() as origin:
        work = Path(temp)
        try:
            exercise(work, args.device, origin, kafka)
        except BaseException:
            for log in sorted(work.glob("*.log")):
                print(log.name, log.read_bytes()[-2500:].decode(errors="replace"), file=sys.stderr)
            raise
