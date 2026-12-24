#!/usr/bin/env python3
"""Compare live, successful command executions to a clean Redis OSS 7.2.17."""
import argparse
import hashlib
import json
from pathlib import Path
import shlex
import tempfile
import time

from support import Client, Error, RELEASE, info as persistence, proxy, server, wait_for


def equivalent(args, reference, candidate):
    name = args[0].upper()
    if name in ("TTL", "PTTL"):
        bound = 60 if name == "TTL" else 60_000
        return (0 < reference <= bound and 0 < candidate <= bound
                and abs(reference - candidate) <= (1 if name == "TTL" else 1000))
    if name == "LASTSAVE":
        return all(abs(time.time() - x) < 60 for x in (reference, candidate))
    if name == "TIME":
        return all(len(x) == 2 and abs(time.time() - int(x[0])) < 10
                   and 0 <= int(x[1]) < 1_000_000 for x in (reference, candidate))
    if name == "INFO":
        return all(b"redis_version:7.2.17\r\n" in x and b"redis_mode:standalone\r\n" in x
                   for x in (reference, candidate))
    if name == "ROLE":
        return all(x[0] == b"master" and type(x[1]) is int and x[2] == []
                   for x in (reference, candidate))
    if name == "HELLO":
        return all(x[b"proto"] == 3 and x[b"version"] == b"7.2.17" and x[b"role"] == b"master"
                   for x in (reference, candidate))
    return reference == candidate


def compare(reference_path, candidate_path):
    passed = set()
    cases = 0
    with Client(reference_path) as ref, Client(candidate_path) as app:
        def check(*args, clients=(ref, app)):
            nonlocal cases
            a, b = [client.call(*args) for client in clients]
            if isinstance(a, Error) or isinstance(b, Error) or not equivalent(args, a, b):
                raise AssertionError(f"{args[:3]}: reference={a!r}, s3-append={b!r}")
            if a != "QUEUED":
                passed.add(args[0].lower())
            cases += 1
            return a

        def catalog(client):
            roots = client.call("COMMAND")
            metadata = {}
            def visit(row):
                metadata[row[0]] = row[:-1]
                for subcommand in row[-1]:
                    visit(subcommand)
            for row in roots:
                visit(row)
            return {row[0].decode() for row in roots}, metadata

        baseline, reference_info = catalog(ref)
        registered, candidate_info = catalog(app)
        for name, info in candidate_info.items():
            assert info == reference_info[name], f"command metadata differs for {name!r}"
        for line in Path(__file__).with_name("commands.txt").read_text().splitlines():
            if line and not line.startswith("#"):
                check(*(arg.replace(r"\n", "\n") for arg in shlex.split(line)))
        script = hashlib.sha1(b"return 42").hexdigest()
        check("EVALSHA", script, 0)
        check("EVALSHA_RO", script, 0)
        binary = bytes(range(256))
        check("SET", b"\x00key\xff", binary)
        dump = check("DUMP", b"\x00key\xff")
        check("RESTORE", "restored", 0, dump)
        check("RESTORE-ASKING", "restored2", 0, dump)
        assert check("MGET", "restored", "restored2") == [binary, binary]

        for subscribe, publish, unsubscribe in (
                ("SUBSCRIBE", "PUBLISH", "UNSUBSCRIBE"),
                ("PSUBSCRIBE", "PUBLISH", "PUNSUBSCRIBE"),
                ("SSUBSCRIBE", "SPUBLISH", "SUNSUBSCRIBE")):
            with Client(reference_path) as x, Client(candidate_path) as y:
                check(subscribe, "topic", clients=(x, y))
                assert check(publish, "topic", binary) == 1
                assert x.read() == y.read()
                check(unsubscribe, "topic", clients=(x, y))

        with Client(reference_path) as x, Client(candidate_path) as y:
            check("HELLO", 3, clients=(x, y))
            check("HSET", "resp3", "f", binary, clients=(x, y))
            assert check("HGETALL", "resp3", clients=(x, y)) == {b"f": binary}
            check("QUIT", clients=(x, y))

        # A transaction invalidated by another connection returns a null array.
        with Client(reference_path) as x, Client(candidate_path) as y:
            check("WATCH", "watched")
            check("SET", "watched", "updated", clients=(x, y))
            check("MULTI")
            check("SET", "watched", "stale")
            assert check("EXEC") is None
        assert check("GET", "watched") == b"updated"

        # Both servers refuse to start this while a BGSAVE child is running.
        for client in (ref, app):
            wait_for(lambda: persistence(client)["rdb_bgsave_in_progress"] == "0", "BGSAVE did not finish")
        check("BGREWRITEAOF")

        # Compare real error responses too. These do not increase command coverage.
        for args in [("HGET", "watched", "f"), ("INCR", "watched"), ("SET",),
                     ("SET", "ab", "cd", "EX", "-1"), ("no-such-command",)]:
            a, b = ref.call(*args), app.call(*args)
            assert isinstance(a, Error) and a == b, (args, a, b)
        for args in [("CONFIG", "SET", "appendonly", "no"),
                     ("CONFIG", "SET", "appendfsync", "no"),
                     ("EVAL", "redis.set_repl(redis.REPL_NONE)", 0)]:
            assert isinstance(app.call(*args), Error)
        assert app.call("GET", "watched") == b"updated"
    assert passed <= baseline and passed <= registered
    return {
        "reference": "Redis OSS 7.2.17 standalone",
        "baseline_top_level_commands": len(baseline),
        "candidate_registered": len(registered),
        "reference_command_and_subcommand_entries": len(reference_info),
        "matching_command_and_subcommand_entries": len(candidate_info),
        "successful_differential_requests": cases,
        "distinct_commands_exercised": len(passed),
        "coverage_percent": round(100 * len(passed) / len(baseline), 2),
        "unregistered": sorted(baseline - registered),
        "not_exercised": sorted(baseline - passed),
        "exercised": sorted(passed),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, default=RELEASE / "redis-reference-server")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory, proxy(directory) as (endpoint, _), \
            server(args.reference.resolve(), extra=("--appendonly", "yes", "--appendfsync", "always")) as (ref, _), \
            server(endpoint=endpoint) as (app, _):
        result = compare(ref, app)
    if args.out:
        args.out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: v for k, v in result.items() if k != "exercised"}))
    if result["coverage_percent"] < 90:
        raise SystemExit("differential command coverage below 90%")


if __name__ == "__main__":
    main()
