"""Runs three voters from the deployment image, configured by the Terraform
module, against a RustFS bucket. Stops one, erases the disk of another.

    docker build -f deploy/image/Dockerfile -t append-proxy:test .
    python3 deploy/tests/cluster.py
"""
import base64
import http.client
import json
import os
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts"))
from rustfs_service import ACCESS_KEY, BUCKET, REGION, RUSTFS_IMAGE, SECRET_KEY, curl  # noqa: E402

IMAGE = os.environ.get("APPEND_IMAGE", "append-proxy:test")
NETWORK = "append-deploy-test"


def run(*command, check=True, **options):
    result = subprocess.run(command, text=True, capture_output=True, **options)
    if check and result.returncode:
        raise RuntimeError(f"{' '.join(map(str, command))}\n{result.stdout}{result.stderr}")
    return result.stdout + result.stderr if not check else result.stdout


def terraform(directory):
    source = directory / "deploy"
    for name in ("tests", "modules"):
        shutil.copytree(HERE.parent / name, source / name, ignore=shutil.ignore_patterns(".terraform*"))
    run("terraform", "init", "-input=false", cwd=source / "tests")
    run("terraform", "apply", "-input=false", "-auto-approve", cwd=source / "tests")
    return {k: v["value"] for k, v in json.loads(run("terraform", "output", "-json", cwd=source / "tests")).items()}


def request(node, method, body=None, headers=None, key="log"):
    connection = http.client.HTTPSConnection(f"10.88.0.1{node}", 8443, timeout=10, context=tls)
    connection.request(method, f"/v1/objects/{key}", body, {"Authorization": f"Bearer {token}", **(headers or {})})
    response = connection.getresponse()
    return response.status, response.read()


def retry(action, seconds=30):
    deadline = time.monotonic() + seconds
    while True:
        try:
            status, body = action()
        except OSError as error:
            status, body = 0, str(error)
        if 200 <= status < 300:
            return body
        if time.monotonic() > deadline:
            raise RuntimeError(f"still {status} {body!r}")
        time.sleep(0.2)


def append(node, number):
    record = f"{number:04};".encode()
    headers = {"Idempotency-Key": f"record-{number}", "Append-Offset": str(5 * number)}
    return retry(lambda: request(node, "POST", record, headers))


def expect_log(node, count):
    body = retry(lambda: request(node, "GET"))
    assert body == b"".join(f"{i:04};".encode() for i in range(count)), body


def start(node):
    run("docker", "run", "--detach", "--name", f"append-voter-{node}", "--network", NETWORK,
        "--ip", f"10.88.0.1{node}", "--env-file", f"{work}/{node}/etc/append/node.env",
        "--volume", f"{work}/{node}/etc/append/tls:/etc/append/tls:ro",
        "--volume", f"append-voter-{node}:/data", IMAGE)


def clean():
    run("docker", "rm", "--force", "--volumes", "append-test-bucket", *(f"append-voter-{n}" for n in (1, 2, 3)), check=False)
    run("docker", "volume", "rm", *(f"append-voter-{n}" for n in (1, 2, 3)), check=False)
    run("docker", "network", "rm", NETWORK, check=False)


clean()
with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    try:
        outputs = terraform(work)
        token = outputs["bearer_token"]
        for node, document in outputs["user_data"].items():
            assert document.startswith("#cloud-config\n")
            for file in yaml.safe_load(document)["write_files"]:
                path = work / node / file["path"].lstrip("/")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(base64.b64decode(file["content"]))
        tls = ssl.create_default_context(cafile=f"{work}/1/etc/append/tls/ca.crt")

        run("docker", "network", "create", "--subnet", "10.88.0.0/24", NETWORK)
        run("docker", "run", "--detach", "--name", "append-test-bucket", "--network", NETWORK, "--ip", "10.88.0.200",
            "--env", f"RUSTFS_ACCESS_KEY={ACCESS_KEY}", "--env", f"RUSTFS_SECRET_KEY={SECRET_KEY}",
            "--env", "RUSTFS_CONSOLE_ENABLE=false", RUSTFS_IMAGE)
        sigv4 = ("--aws-sigv4", f"aws:amz:{REGION}:s3", "--user", f"{ACCESS_KEY}:{SECRET_KEY}")
        curl(f"http://10.88.0.200:9000/{BUCKET}", *sigv4, "--request", "PUT", "--data", "",
             "--retry", "20", "--retry-delay", "1", "--retry-all-errors")

        for node in (1, 2, 3):
            start(node)
        for number in range(30):
            append(1 + number % 3, number)
        for node in (1, 2, 3):
            expect_log(node, 30)
        assert request(1, "GET", headers={"Authorization": "Bearer wrong"})[0] == 401
        print("three voters accept and serve appends over TLS")

        run("docker", "kill", "append-voter-1")
        for number in range(30, 60):
            append(2 + number % 2, number)
        run("docker", "start", "append-voter-1")
        expect_log(1, 60)
        print("two voters continue without the third, which then catches up")

        run("docker", "stop", "--time", "20", "append-voter-2")
        code = run("docker", "inspect", "--format", "{{.State.ExitCode}}", "append-voter-2").strip()
        assert code != "137", "the node ignored the request to stop"
        run("docker", "rm", "append-voter-2")
        run("docker", "volume", "rm", "append-voter-2")
        start(2)
        code = run("docker", "wait", "append-voter-2").strip()
        log = run("docker", "logs", "append-voter-2", check=False)
        assert code != "0" and "ran with another disk" in log, (code, log)
        append(1, 60)
        expect_log(3, 61)
        print("a voter with an erased disk refuses to start, and the others continue")

        gateway = ("docker", "run", "--rm", "--network", NETWORK, "--entrypoint", "s3afs",
                   "--volume", f"{work}/1/etc/append/tls/ca.crt:/ca.crt:ro", "--env", "SSL_CERT_FILE=/ca.crt",
                   "--env", "S3AFS_PROXY=https://10.88.0.11:8443", "--env", f"S3AFS_PROXY_TOKEN={token}",
                   "--env", "S3AFS_VOLUME=team", IMAGE)
        run(*gateway, "format")
        run(*gateway, "check", "--data")
        print("the filesystem uses the cluster")
    except BaseException:
        for node in (1, 2, 3):
            print(run("docker", "logs", "--tail", "20", f"append-voter-{node}", check=False), file=sys.stderr)
        raise
    finally:
        clean()
