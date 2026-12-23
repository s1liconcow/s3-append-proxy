#!/usr/bin/env python3
"""Exercise independent B+ tree and SQLAlchemy clients against real RustFS."""

import json
import os
import socket
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Barrier
from urllib.request import Request, urlopen

from sqlalchemy import LargeBinary, column, create_engine, select, table
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from rustfs_service import ACCESS_KEY, BUCKET, REGION, RETRY_STARTUP, SECRET_KEY, curl, rustfs
from s3_append_proxy import AppendClient, BTree, ConflictError

PROXY = Path(__file__).resolve().parents[1] / "target/release/append-proxy"
APPEND_TOKEN = "rustfs-test-append-token"
STORE = "catalog"
SKU = b"A-100"
LABEL = b"Travel mug"
NEW_LABEL = b"Insulated mug"
PRICE = 1299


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


def snapshot_request(origin, index=None, byte_range=None):
    headers = {"Authorization": f"Bearer {APPEND_TOKEN}"}
    body = None
    if index is not None:
        headers.update({"Idempotency-Key": f"id-{index}", "Append-Offset": str(index)})
        body = bytes([index])
    if byte_range:
        headers["Range"] = byte_range
    with urlopen(Request(f"{origin}/v1/objects/rollover", body, headers), timeout=15) as response:
        if index is None:
            assert response.status == (206 if byte_range else 200)
            return response.read()
        result = json.load(response)
        assert response.status == (200 if result["replayed"] else 201)
        assert result["receipt"]["generation"] == index + 1
        assert result["receipt"]["offset"] == index
        return result["replayed"]


def main():
    with rustfs() as backend:
        with proxy(backend) as tree_origin, proxy(backend) as sql_origin:
            exercise_clients(tree_origin, sql_origin)
            # Cross two immutable pages. Each writer observes its peer's commits.
            for i in range(129):
                assert not snapshot_request(tree_origin if i % 2 else sql_origin, i)
            assert snapshot_request(sql_origin, 0)
            assert snapshot_request(tree_origin, byte_range="bytes=63-65") == bytes(range(63, 66))

        with proxy(backend) as recovered, catalog_engine(recovered) as engine:
            assert snapshot_request(recovered, 64)
            assert snapshot_request(recovered) == bytes(range(129))
            with Session(engine) as fresh:
                assert product(fresh) == (NEW_LABEL, PRICE + 1), "failed to recover from RustFS"
            with BTree(client(recovered), STORE).transaction() as entries:
                assert dict(entries) == {SKU: NEW_LABEL}

    print("RustFS multi-client test passed. Verified a pinned snapshot, one winner, paged retries, and recovery.")


if __name__ == "__main__":
    main()
