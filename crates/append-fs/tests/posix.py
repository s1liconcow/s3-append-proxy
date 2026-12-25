#!/usr/bin/env python3
"""Run pjdfstest or xfstests on a strict FUSE mount. Linux only, as root.

Both suites are fetched at a fixed commit and built below .tools. xfstests
keeps its data in an S3 server in Docker, since it writes many gigabytes, and
needs a few users and a mount helper in /sbin, which this script adds.
docs/filesystem.md lists the packages to install first.
"""
import argparse
import os
import pwd
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from rig import BIN, ROOT, SHARDS, Rig, storage, unmount

HERE = Path(__file__).resolve().parent
TOOLS = ROOT / ".tools"
SOURCES = {
    "pjdfstest": ("https://github.com/pjd/pjdfstest",
                  "85a8aea9e685999ef0540392fd80535f873d7ff7"),
    "xfstests": ("https://github.com/kdave/xfstests",
                 "71641219a506ac62bfa231592394265ca812670e"),
}
DIFFERENCES = HERE / "xfstests-differences.txt"
HELPER = Path("/sbin/mount.fuse.s3afs")
USERS = ("fsgqa", "123456-fsgqa", "fsgqa2")


def run(*command, **options):
    subprocess.run([str(part) for part in command], check=True, **options)


def fetch(name, *build):
    """The suite's directory, built once for each commit."""
    url, commit = SOURCES[name]
    tree = TOOLS / f"{name}-{commit[:12]}"
    built = tree / ".s3afs-built"
    if built.exists():
        return tree
    tree.mkdir(parents=True, exist_ok=True)
    run("git", "init", "--quiet", tree)
    run("git", "-C", tree, "fetch", "--quiet", "--depth", "1", url, commit)
    run("git", "-C", tree, "checkout", "--quiet", "--force", "FETCH_HEAD")
    with open(tree / "build.log", "w") as log:
        for command in build:
            try:
                run(*command, cwd=tree, stdout=log, stderr=log)
            except (OSError, subprocess.CalledProcessError):
                log.flush()
                sys.exit((tree / "build.log").read_text(errors="replace")[-3000:]
                         + f"\nCould not build {name}.")
    built.touch()
    return tree


def pjdfstest(directory, args):
    tree = fetch("pjdfstest", ("autoreconf", "-ifs"), ("./configure",), ("make", "pjdfstest"))
    tests = [tree / "tests" / name for name in args.tests] or [tree / "tests"]
    with Rig(directory) as rig:
        gateway = rig.gateway("posix", "--allow-other", "-o", "dev,suid")
        work = gateway.mount / "work"
        work.mkdir()
        code = subprocess.run(["prove", "--recurse", *map(str, tests)], cwd=work).returncode
        os.sync()
        print(rig.s3afs("check", "--data"))
    return code


def selected(tree, args, env):
    """The tests to run, without the known differences. With `--part I/N`, every Nth from the Ith."""
    if args.tests:
        return args.tests
    listed = subprocess.run(["./check", "-n", "-g", args.group, "-E", str(DIFFERENCES)],
                            cwd=tree, env=env, capture_output=True, text=True)
    tests = sorted({line.split()[0] for line in listed.stdout.splitlines()
                    if re.match(r"generic/\d+\b(?!.*\[expunged\])", line)})
    if not tests:
        sys.exit(f"{listed.stdout}{listed.stderr}\nxfstests lists no tests.")
    return tests[args.part[0] - 1::args.part[1]]


def xfstests(directory, args):
    tree = fetch("xfstests", ("make", f"-j{os.cpu_count()}"))
    # It compares the type that a mount shows with the one it was asked to use.
    common = tree / "common/rc"
    text = common.read_text()
    known = "-e 's/fuse.ceph-fuse/ceph-fuse/'"
    if "fuse.s3afs" not in text:
        assert text.count(known) == 1
        common.write_text(text.replace(known, f"{known} -e 's/fuse.s3afs/fuse/'"))
    for name in USERS:
        try:
            pwd.getpwnam(name)
        except KeyError:
            run("useradd", "--badname", "--create-home", "--shell", "/bin/bash", name)
    results, config = directory / "results", directory / "local.config"
    volumes = {"TEST": "xfstest", "SCRATCH": "xfscratch"}
    points = {kind: directory / volume for kind, volume in volumes.items()}
    settings = {"FSTYP": "fuse", "FUSE_SUBTYP": ".s3afs", "RESULT_BASE": results,
                "TEST_DEV": volumes["TEST"], "TEST_DIR": points["TEST"],
                "SCRATCH_DEV": volumes["SCRATCH"], "SCRATCH_MNT": points["SCRATCH"]}
    config.write_text("".join(f"export {key}={value}\n" for key, value in settings.items()))
    for point in points.values():
        point.mkdir()
    # Users other than root work on the mounts below it.
    directory.chmod(0o755)
    shutil.copy(HERE / HELPER.name, HELPER)
    HELPER.chmod(0o755)
    with storage(True) as (proxy_args, env):
        cached = ("--ssd-dir", str(directory / "ssd"), *SHARDS)
        with Rig(directory, (*proxy_args, *cached), env) as rig:
            for volume in volumes.values():
                rig.s3afs("format", "--volume", volume, "--capacity-gib", "10")
            rig.env.update(HOST_OPTIONS=str(config), S3AFS_BIN=str(BIN / "s3afs"),
                           S3AFS_LOGS=str(directory))
            try:
                code = subprocess.run(["./check", *selected(tree, args, rig.env)], cwd=tree,
                                      env=rig.env).returncode
            finally:
                for point in points.values():
                    while unmount(point):
                        pass
                HELPER.unlink()
            for volume in volumes.values():
                print(rig.s3afs("check", "--volume", volume, "--data"))
    return code


def part(text):
    index, count = map(int, text.split("/"))
    if not 1 <= index <= count:
        raise ValueError
    return index, count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=SOURCES)
    parser.add_argument("tests", nargs="*", help="such as chmod/12.t or generic/001")
    parser.add_argument("--group", default="quick", help="group of xfstests to run")
    parser.add_argument("--part", type=part, default=(1, 1), metavar="I/N",
                        help="run only the Ith of N parts of xfstests")
    parser.add_argument("--keep", type=Path, metavar="DIRECTORY",
                        help="copy the results of xfstests and all logs there")
    args = parser.parse_args()
    if sys.platform != "linux" or os.getuid():
        sys.exit("This needs Linux and root.")
    with tempfile.TemporaryDirectory(prefix="s3afs-posix-") as directory:
        directory = Path(directory)
        try:
            return {"pjdfstest": pjdfstest, "xfstests": xfstests}[args.suite](directory, args)
        finally:
            if args.keep:
                args.keep.mkdir(parents=True, exist_ok=True)
                run("cp", "-r", *directory.glob("*.log"), *directory.glob("results"), args.keep)


if __name__ == "__main__":
    sys.exit(main())
