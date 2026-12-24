#!/usr/bin/env python3
"""Check that attributes the kernel keeps never hide a change.

Two gateways mount one volume and take read grants at the first chance, so that
their kernels keep attributes. Files grow through either mount and over HTTP
while processes stat them through both mounts. A size may never be smaller than
one that any process has seen before, on either mount.
"""
import argparse
import ctypes
import errno
import json
import multiprocessing
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request

from rig import EAGER, Http, LibNfs, Posix, Rig, storage

FILES = 4


def read(mount, seen, stop, failed):
    """Compare each size with the largest seen before the call began.

    Half of the files are only looked at through open descriptors. A path would
    make the kernel ask about the file's name, and learn its attributes too.
    """
    paths = [mount / f"grow{index}" for index in range(FILES)]
    files = [os.open(path, os.O_RDONLY) for path in paths]
    while not stop.value:
        for index in range(FILES):
            least = seen[index]
            size = os.stat(files[index] if index % 2 else paths[index]).st_size
            if size < least:
                failed.value = f"{paths[index]} showed {size} after {least}".encode()
                stop.value = 1
            with seen.get_lock():
                seen[index] = max(seen[index], size)


def stats(gateway):
    with urllib.request.urlopen(f"http://127.0.0.1:{gateway.http}/fs/v1/volume") as reply:
        return json.load(reply)["gateway"]


def stress(gateways, seconds):
    for index in range(FILES):
        (gateways[0].mount / f"grow{index}").touch()
    seen = multiprocessing.Array(ctypes.c_uint64, FILES)
    stop = multiprocessing.Value(ctypes.c_int, 0)
    failed = multiprocessing.Array(ctypes.c_char, 256)
    readers = [multiprocessing.Process(target=read, args=(gateway.mount, seen, stop, failed))
               for gateway in gateways for _ in range(2)]
    for reader in readers:
        reader.start()
    clients = [client(place) for gateway in gateways
               for client, place in ((Posix, gateway.mount), (Http, gateway.http))]
    sizes = [0] * FILES
    deadline = time.monotonic() + seconds
    turn = 0
    while time.monotonic() < deadline and not stop.value:
        # The pause lets the gateways take grants again.
        time.sleep(0.12)
        client = clients[turn % len(clients)]
        for index in (turn % FILES, turn % FILES, (turn + 1) % FILES):
            client.append(f"/grow{index}", b"x")
            sizes[index] += 1
            with seen.get_lock():
                seen[index] = max(seen[index], sizes[index])
        turn += 1
    stop.value = 1
    for reader in readers:
        reader.join()
        assert reader.exitcode == 0, "a reader failed"
    assert not failed.value, failed.value.decode()
    return turn


def hang(first, second):
    """A gateway that hangs delays others a little, and then shows no old attributes."""
    path, other = first.mount / "hang", second.mount / "hang"
    path.touch()
    look = "import os, sys; print(os.stat(sys.argv[1]).st_mode & 0o777)"
    busy = subprocess.Popen([sys.executable, "-c", "import os, sys\nwhile True: os.stat(sys.argv[1])",
                             path])
    time.sleep(0.3)
    first.child.send_signal(signal.SIGSTOP)
    started = time.monotonic()
    os.chmod(other, 0o600)
    took = time.monotonic() - started
    late = subprocess.Popen([sys.executable, "-c", look, path], stdout=subprocess.PIPE, text=True)
    time.sleep(0.5)
    assert late.poll() is None, "a hung gateway's kernel still answered"
    first.child.send_signal(signal.SIGCONT)
    assert late.communicate(timeout=10)[0] == f"{0o600}\n", "old attributes after a hang"
    busy.kill()
    busy.wait()
    assert took < 1, f"a hung gateway delayed a change by {took:.2f} s"
    return took


def buffered(gateway):
    """Changes that a client of the same gateway makes without a mount."""
    path = gateway.mount / "buffered"
    path.touch()
    nfs = LibNfs(gateway.nfs)
    client, handle = Http(gateway.http), nfs.open("/buffered", os.O_WRONLY)
    file = os.open(path, os.O_RDONLY)
    for size in range(100):
        # Take a grant again if need be, and let the kernel keep attributes.
        for _ in range(50):
            os.stat(path)
        # The gateway only buffers this.
        nfs.call("pwrite", handle, ctypes.c_uint64(size), ctypes.c_uint64(1), b"x")
        assert os.fstat(file).st_size == size + 1, "a buffered write was hidden"
        place = gateway.mount / f"gone{size}"
        place.mkdir()
        gone = os.open(place, os.O_RDONLY)
        for _ in range(5):
            os.stat(place)
            os.fstat(gone)
        client.rmdir(f"/gone{size}")
        try:
            links = os.fstat(gone).st_nlink
        except OSError as error:
            assert error.errno == errno.ESTALE, error
        else:
            assert links == 0, "a deleted directory still has links"
        os.close(gone)
    os.close(file)
    nfs.call("close", handle)


def run(proxy_args, env, seconds, embedded):
    with tempfile.TemporaryDirectory() as directory, \
            Rig(directory, proxy_args, env, embedded) as rig:
        # The second one starts first, since it may run the append service.
        gateways = [rig.gateway(name, *EAGER) for name in ("second", "first")][::-1]
        turns = stress(gateways, seconds)
        buffered(gateways[0])
        saved = [stats(gateway)["granted_reads"] for gateway in gateways]
        assert min(saved) > 0, "a gateway never used a grant"
        took = hang(*gateways)
        rig.s3afs("check")
        return f"{turns} bursts, {sum(saved)} reads under grants, {took * 1000:.0f} ms behind a hang"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=20)
    parser.add_argument("--rustfs", action="store_true")
    parser.add_argument("--embedded", action="store_true",
                        help="run the append service inside the second gateway")
    args = parser.parse_args()
    with storage(args.rustfs) as (proxy_args, env):
        print("ok ", run(proxy_args, env, args.seconds, "second" if args.embedded else None))


if __name__ == "__main__":
    main()
