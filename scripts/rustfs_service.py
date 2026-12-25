"""Disposable pinned RustFS server used by real S3 client integration tests."""
import subprocess
from contextlib import contextmanager

RUSTFS_IMAGE = (
    "rustfs/rustfs:1.0.7@"
    "sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c"
)
ACCESS_KEY = "append-rustfs-test"
SECRET_KEY = "append-rustfs-test-secret"
REGION = "us-east-1"
BUCKET = "append-rustfs-tests"
RETRY_STARTUP = ("--retry", "20", "--retry-delay", "1", "--retry-all-errors")


def curl(url, *args):
    result = subprocess.run(
        ["curl", "--noproxy", "*", "--fail", "--silent", "--show-error",
         "--max-time", "5", *args, url],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, timeout=35,
    )
    if result.returncode:
        raise RuntimeError(f"Request to {url} failed. {result.stderr.strip()}")


@contextmanager
def rustfs():
    container = subprocess.check_output(
        ["docker", "run", "--detach", "--publish", "127.0.0.1::9000",
         "--env", f"RUSTFS_ACCESS_KEY={ACCESS_KEY}",
         "--env", f"RUSTFS_SECRET_KEY={SECRET_KEY}",
         "--env", "RUSTFS_CONSOLE_ENABLE=false", RUSTFS_IMAGE],
        text=True, timeout=180,
    ).strip()
    try:
        address = subprocess.check_output(
            ["docker", "port", container, "9000/tcp"], text=True, timeout=10,
        ).strip()
        origin = f"http://{address}"
        sigv4 = ("--aws-sigv4", f"aws:amz:{REGION}:s3", "--user", f"{ACCESS_KEY}:{SECRET_KEY}")
        # A signed S3 request waits for storage initialization as well as HTTP startup.
        curl(f"{origin}/", *sigv4, *RETRY_STARTUP)
        curl(f"{origin}/{BUCKET}", *sigv4, "--request", "PUT", "--data", "")
        yield origin
    except BaseException:
        subprocess.run(["docker", "logs", container], check=False, timeout=10)
        raise
    finally:
        subprocess.run(
            ["docker", "rm", "--force", "--volumes", container],
            check=True, stdout=subprocess.DEVNULL, timeout=300,
        )
