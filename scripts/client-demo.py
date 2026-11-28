#!/usr/bin/env python3
"""Write a Python dict to the Rust B+ tree and read it with SQLAlchemy."""

import argparse
import os

from sqlalchemy import LargeBinary, column, create_engine, select, table
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

from s3_append_proxy import AppendClient, BTree

LOCAL_ENDPOINT = "http://127.0.0.1:8787"


class Base(DeclarativeBase):
    pass


class Product(Base):
    __tablename__ = "products"

    sku: Mapped[bytes] = mapped_column(LargeBinary, primary_key=True)
    price_cents: Mapped[int]


def write_labels(client, name):
    labels = {b"A-200": b"Notebook", b"A-100": b"Travel mug"}
    tree = BTree(client, name)
    with tree.transaction() as entries:
        entries.update(labels)
    with tree.transaction() as entries:
        assert entries[b"A-100"] == b"Travel mug"
        assert entries.scan(b"A-100", b"A-201", limit=2) == sorted(labels.items())


def query_catalog(client, name):
    engine = create_engine("sqlite+append://", connect_args={"client": client, "name": name})
    try:
        Base.metadata.create_all(engine)
        with Session(engine) as session, session.begin():
            session.merge(Product(sku=b"A-100", price_cents=1299))
            session.merge(Product(sku=b"A-200", price_cents=499))

        labels = table("shared_btree", column("key", LargeBinary), column("value", LargeBinary))
        query = (
            select(Product.sku, labels.c.value, Product.price_cents)
            .join(labels, labels.c.key == Product.sku)
            .where(Product.sku.in_([b"A-100", b"A-200"]))
            .order_by(Product.sku)
        )
        with Session(engine) as session:
            rows = session.execute(query).all()
        assert rows == [(b"A-100", b"Travel mug", 1299), (b"A-200", b"Notebook", 499)]
        for sku, label, cents in rows:
            print(f"{sku.decode()}  {label.decode()}  {cents} cents")
    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", default=LOCAL_ENDPOINT)
    parser.add_argument("--store", default="python-catalog")
    parser.add_argument("--allow-http", action="store_true")
    args = parser.parse_args()
    options = {
        "bearer_token": os.environ.get("APPEND_BEARER_TOKEN"),
        "allow_http": args.allow_http or args.endpoint == LOCAL_ENDPOINT,
    }
    write_labels(AppendClient(args.endpoint, **options), args.store)
    query_catalog(AppendClient(args.endpoint, **options), args.store)


if __name__ == "__main__":
    main()
