#!/usr/bin/env python3
"""Unpack the Linux source on a FUSE mount and compile it there.

The archive is an uncompressed tar with one top directory, so that the time is
the filesystem's and not a decompressor's. The first run on a machine should
use `--native`, which measures a local directory. Its image digest is what the
other runs must reproduce.
"""
import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

from rig import SHARDS, Rig, storage

BUILD = {"KBUILD_BUILD_TIMESTAMP": "2026-01-01", "KBUILD_BUILD_USER": "bench",
         "KBUILD_BUILD_HOST": "bench", "LC_ALL": "C"}


def timed(*command, cwd):
    started = time.perf_counter()
    subprocess.run([str(part) for part in command], cwd=cwd, check=True,
                   stdout=subprocess.DEVNULL, env={**os.environ, **BUILD})
    return round(time.perf_counter() - started, 2)


def measure(directory, args):
    result = {"untar": timed("tar", "-xf", args.archive, *args.members, cwd=directory)}
    if args.members:
        return result
    tree, = (path for path in Path(directory).iterdir() if path.is_dir())
    result["configure"] = timed("make", "-s", args.config, cwd=tree)
    result["compile"] = timed("make", "-s", f"-j{args.jobs}", args.target, cwd=tree)
    result[args.target] = hashlib.sha256((tree / args.target).read_bytes()).hexdigest()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--members", nargs="*", default=[], help="unpack only these, and compile nothing")
    parser.add_argument("--config", default="tinyconfig")
    parser.add_argument("--target", default="vmlinux")
    parser.add_argument("--jobs", type=int, default=os.cpu_count())
    parser.add_argument("--native", action="store_true")
    parser.add_argument("--rustfs", action="store_true", help="store appends in an S3 server")
    parser.add_argument("--ssd", action="store_true", help="also stage appends on this disk")
    parser.add_argument("--embedded", action="store_true",
                        help="run the append service inside the gateway")
    parser.add_argument("--options", default="", help="options for the gateway")
    args = parser.parse_args()
    args.archive = args.archive.resolve()
    with tempfile.TemporaryDirectory() as directory:
        if args.native:
            print(json.dumps(measure(directory, args)))
            return
        with storage(args.rustfs or args.ssd) as (proxy_args, env):
            if args.ssd:
                proxy_args += ("--ssd-dir", f"{directory}/tier", *SHARDS)
            with Rig(directory, proxy_args, env, "first" if args.embedded else None) as rig:
                gateway = rig.gateway("first", *args.options.split())
                result = measure(gateway.mount, args)
                url = f"http://127.0.0.1:{gateway.http}/fs/v1/volume"
                with urllib.request.urlopen(url) as reply:
                    info = json.load(reply)
                result.update({key: info[key]
                               for key in ("inodes", "revision", "epoch", "gateway")})
                print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
