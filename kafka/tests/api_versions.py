#!/usr/bin/env python3
"""Compare negotiated Kafka API keys and their inclusive version ranges."""
import argparse
import json
import socket
import struct


def versions(address):
    host, port = address.rsplit(":", 1)
    with socket.create_connection((host.strip("[]"), int(port)), timeout=20) as sock:
        client = b"append-api-check"
        request = struct.pack(">hhih", 18, 0, 412, len(client)) + client
        sock.sendall(struct.pack(">i", len(request)) + request)
        with sock.makefile("rb") as wire:
            header = wire.read(4)
            if len(header) != 4:
                raise ValueError("incomplete Kafka response header")
            size, = struct.unpack(">i", header)
            if not 10 <= size <= 1024 * 1024:
                raise ValueError(f"invalid response size {size}")
            body = wire.read(size)
    if len(body) != size:
        raise ValueError("incomplete Kafka response body")
    correlation, error, count = struct.unpack_from(">ihi", body)
    if correlation != 412 or error or size != 10 + 6 * count:
        raise ValueError("invalid ApiVersions v0 response")
    ranges = {key: (low, high) for key, low, high in struct.iter_unpack(">hhh", body[10:])}
    if len(ranges) != count or any(high < low for low, high in ranges.values()):
        raise ValueError("invalid API ranges")
    return ranges


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("reference")
    args.add_argument("candidate")
    options = args.parse_args()
    expected = versions(options.reference)
    observed = versions(options.candidate)
    if observed != expected:
        raise SystemExit(f"API differences: {set(expected.items()) ^ set(observed.items())}")
    print(json.dumps({"matching_api_keys": len(expected), "api_versions": observed}, sort_keys=True))
