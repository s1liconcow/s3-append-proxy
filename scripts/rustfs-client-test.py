#!/usr/bin/env python3
"""Exercise independent B+ tree and SQLAlchemy clients against real RustFS."""

import os
import socket
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Barrier

from sqlalchemy import LargeBinary, column, create_engine, select, table
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from s3_append_proxy import AppendClient, BTree, ConflictError

PROXY = Path(__file__).resolve().parents[1] / "target/release/append-proxy"
RUSTFS_IMAGE = (
    "rustfs/rustfs:1.0.7@"
    "sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c"
)
ACCESS_KEY = "append-rustfs-test"
SECRET_KEY = "append-rustfs-test-secret"
APPEND_TOKEN = "rustfs-test-append-token"
REGION = "us-east-1"
BUCKET = "append-rustfs-tests"
STORE = "catalog"
SKU = b"A-100"
LABEL = b"Travel mug"
NEW_LABEL = b"Insulated mug"
PRICE = 1299
RETRY_STARTUP = ("--retry", "20", "--retry-delay", "1", "--retry-connrefused")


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
            check=True, stdout=subprocess.DEVNULL, timeout=10,
        )


@contextmanager
def proxy(rustfs_origin):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    origin = f"http://{address}"
    env = {key: value for key, value in os.environ.items() if not key.startswith(("AWS_", "APPEND_"))}
    env.update(
        AWS_ACCESS_KEY_ID=ACCESS_KEY,
        AWS_SECRET_ACCESS_KEY=SECRET_KEY,
        APPEND_BEARER_TOKEN=APPEND_TOKEN,
        NO_PROXY="127.0.0.1,localhost",
    )
    command = [
        str(PROXY), "--listen", address, "--endpoint", rustfs_origin,
        "--bucket", BUCKET, "--prefix", "multi-client", "--region", REGION, "--allow-http",
    ]
    with tempfile.TemporaryFile() as log, subprocess.Popen(
        command, stdout=log, stderr=subprocess.STDOUT, env=env,
    ) as process:
        try:
            curl(f"{origin}/healthz", *RETRY_STARTUP)
            yield origin
        except BaseException:
            log.seek(0)
            print(log.read().decode(errors="replace"), file=sys.stderr)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def client(origin):
    return AppendClient(origin, bearer_token=APPEND_TOKEN, allow_http=True)


@contextmanager
def catalog_engine(origin):
    engine = create_engine("sqlite+append://", connect_args={"client": client(origin), "name": STORE})
    try:
        yield engine
    finally:
        engine.dispose()


class Base(DeclarativeBase):
    pass


class Product(Base):
    __tablename__ = "products"

    sku: Mapped[bytes] = mapped_column(LargeBinary, primary_key=True)
    price_cents: Mapped[int]


def product(session):
    labels = table("shared_btree", column("key", LargeBinary), column("value", LargeBinary))
    query = (
        select(labels.c.value, Product.price_cents)
        .join_from(Product, labels, Product.sku == labels.c.key)
        .where(Product.sku == SKU)
    )
    return session.execute(query).one()


def change_label(tree, barrier=None):
    with tree.transaction() as entries:
        assert entries[SKU] == LABEL
        entries[SKU] = NEW_LABEL
        if barrier is not None:
            barrier.wait()


def increase_price(engine, barrier=None):
    with Session(engine) as session, session.begin():
        row = session.get(Product, SKU)
        assert row is not None and row.price_cents == PRICE
        row.price_cents += 1
        if barrier is not None:
            session.flush()
            barrier.wait()


def commit_if_current(write, *args):
    try:
        write(*args)
    except ConflictError:
        return False
    except DBAPIError as error:
        if isinstance(error.orig, ConflictError):
            return False
        raise
    return True


def exercise_clients(tree_origin, sql_origin):
    tree = BTree(client(tree_origin), STORE)
    with tree.transaction() as entries:
        entries.update({SKU: LABEL})

    with catalog_engine(sql_origin) as writer, catalog_engine(tree_origin) as reader:
        Base.metadata.create_all(writer)
        with Session(writer) as session, session.begin():
            session.add(Product(sku=SKU, price_cents=PRICE))

        with Session(reader) as pinned:
            assert product(pinned) == (LABEL, PRICE)
            # Both writers finish preparing locally before either starts its append.
            barrier = Barrier(2, timeout=15)
            with ThreadPoolExecutor(max_workers=2) as pool:
                tree_write = pool.submit(commit_if_current, change_label, tree, barrier)
                sql_write = pool.submit(commit_if_current, increase_price, writer, barrier)
                tree_won, sql_won = tree_write.result(), sql_write.result()
            assert tree_won != sql_won, f"expected one commit, got B+ tree={tree_won}, SQL={sql_won}"
            assert product(pinned) == (LABEL, PRICE), "open reader lost its snapshot"

        expected = (NEW_LABEL, PRICE) if tree_won else (LABEL, PRICE + 1)
        with Session(reader) as fresh:
            assert product(fresh) == expected, "a fresh snapshot must see only the winning write"
        if tree_won:
            increase_price(writer)
        else:
            change_label(tree)
        with Session(reader) as fresh:
            assert product(fresh) == (NEW_LABEL, PRICE + 1)


def main():
    with rustfs() as backend:
        with proxy(backend) as tree_origin, proxy(backend) as sql_origin:
            exercise_clients(tree_origin, sql_origin)

        with proxy(backend) as recovered, catalog_engine(recovered) as engine:
            with Session(engine) as fresh:
                assert product(fresh) == (NEW_LABEL, PRICE + 1), "failed to recover from RustFS"
            with BTree(client(recovered), STORE).transaction() as entries:
                assert dict(entries) == {SKU: NEW_LABEL}

    print("RustFS multi-client test passed. Verified a pinned snapshot, one winner, retry, and recovery.")


if __name__ == "__main__":
    main()
