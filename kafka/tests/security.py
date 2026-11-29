#!/usr/bin/env python3
"""Verify an authenticated TLS listener and ACL recovery using disposable credentials."""
import os
from pathlib import Path
import subprocess
import tempfile
from broker_integration import ROOT, RELEASE, child, port, properties, run, versions, wait


def main(work):
    kafka = Path(os.environ.get("KAFKA_HOME", ROOT / ".tools/kafka_2.13-4.4.0")).resolve()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("APPEND_", "AWS_"))}
    env.update(KAFKA_HOME=str(kafka), LOG_DIR=str(work / "logs"), KAFKA_HEAP_OPTS="-Xms128m -Xmx384m")
    keyfile, cert, trust = [work / name for name in ["node.p12", "certificate.pem", "trust.p12"]]
    run("keytool", "-genkeypair", "-alias", "node", "-keyalg", "RSA", "-keysize", "2048", "-validity", "2",
        "-dname", "CN=localhost", "-ext", "SAN=IP:127.0.0.1", "-storetype", "PKCS12",
        "-keystore", keyfile, "-storepass", "test-store", "-keypass", "test-store")
    run("keytool", "-exportcert", "-alias", "node", "-keystore", keyfile, "-storepass", "test-store", "-file", cert)
    run("keytool", "-importcert", "-noprompt", "-alias", "node", "-storetype", "PKCS12",
        "-keystore", trust, "-storepass", "test-store", "-file", cert)
    run("javac", "-proc:none", "-cp", str(kafka / "libs/*"), "-d", work, ROOT / "kafka/tests/SecurityChecks.java")
    config = work / "secure.properties"
    broker, controller = properties(config)
    client = f"127.0.0.1:{port()}"
    with config.open("a") as out:
        out.write(f"""
listeners=PLAINTEXT://{broker},CONTROLLER://{controller},CLIENT://{client}
advertised.listeners=PLAINTEXT://{broker},CLIENT://{client}
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,CLIENT:SASL_SSL
listener.name.client.sasl.enabled.mechanisms=PLAIN
listener.name.client.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_admin="test-admin" user_reader="test-reader";
ssl.keystore.type=PKCS12
ssl.keystore.location={keyfile}
ssl.keystore.password=test-store
ssl.key.password=test-store
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:ANONYMOUS;User:admin
""")
    address = f"127.0.0.1:{port()}"
    with child([RELEASE / "append-proxy", "--ssd-dir", work / "ssd", "--listen", address], work / "proxy.log", env) as proxy:
        wait(proxy, lambda: subprocess.run(["curl", "-fs", "http://" + address + "/healthz"],
                                          stdout=subprocess.DEVNULL).returncode == 0)
        for phase in ("write", "recover"):
            cmd = [ROOT / "kafka/serve", "security-test", "--cache-dir", work / "cache", "--config", config,
                   "--endpoint", "http://" + address, "--allow-http"]
            with child(cmd + (["--create"] if phase == "write" else []), work / (phase + ".log"), env) as node:
                wait(node, lambda: versions(broker))
                run("java", "-cp", f"{work}:{kafka}/libs/*", "SecurityChecks", client, trust, phase)
                if phase == "write":
                    node.kill()
                    node.wait()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="kafka-security-") as d:
        main(Path(d))
