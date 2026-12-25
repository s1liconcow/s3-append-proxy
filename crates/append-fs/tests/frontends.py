#!/usr/bin/env python3
"""Use a volume through every access method and compare what each one sees.

Needs release builds, FUSE, and permission to mount. NFS uses the kernel's
client if there is one, and otherwise libnfs. `--rustfs` stores data in a
disposable S3 server instead of the proxy's memory.
"""
import argparse
import errno
import fcntl
import hashlib
import os
import select
import shutil
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from rig import MACOS, PREFIX, ROOT, CApi, Http, LibNfs, Posix, Rig, lock, storage, unmount

LEASE = 4
F_OFD_SETLK = 37
# How old, in milliseconds, relaxed gateways may show changes.
STALE = 50


def check(actual, expected, reason):
    if actual != expected:
        shown = [value if len(repr(value)) < 300 else f"{len(value)} bytes"
                 for value in (actual, expected)]
        raise AssertionError(f"{reason}: got {shown[0]!r}, expected {shown[1]!r}")


def refused(code, call, *args):
    try:
        call(*args)
    except OSError as error:
        check(error.errno, code, f"error of {args}")
    else:
        raise AssertionError(f"{args} should have failed")


def pattern(size, seed):
    block = hashlib.sha256(str(seed).encode()).digest()
    return (block * (size // len(block) + 1))[:size]


def matrix(writers, readers):
    """Every change through one method is at once visible through all others."""
    for name, writer in writers.items():
        base = f"/{name}"
        writer.mkdir(base)
        path, moved = f"{base}/file", f"{base}/moved"

        def seen(where, expected, step):
            for other, reader in readers.items():
                check(reader.read(where), expected, f"{step} by {name}, read through {other}")
                check(reader.stat(where)[1], len(expected), f"{step} by {name}, size in {other}")

        for size in (1, 100_000, 5_000_001):
            data = pattern(size, (name, size))
            writer.write(path, data)
            seen(path, data, f"write of {size} bytes")
        data = pattern(70_000, name)
        writer.write(path, data)
        writer.append(path, b"tail")
        data += b"tail"
        seen(path, data, "append")
        writer.truncate(path, 65_000)
        writer.truncate(path, 66_000)
        data = data[:65_000] + bytes(1000)
        seen(path, data, "truncate")
        writer.write(moved, b"replaced")
        writer.rename(path, moved)
        seen(moved, data, "rename")
        writer.symlink("moved", f"{base}/link")
        for other, reader in readers.items():
            refused(errno.ENOENT, reader.stat, path)
            check(reader.list(base), ["link", "moved"], f"names from {name} in {other}")
            check(stat.S_ISLNK(reader.stat(f"{base}/link")[0]), True, f"link type in {other}")
            check(reader.stat(moved)[0], stat.S_IFREG | 0o644, f"mode from {name} in {other}")
        refused(errno.ENOTEMPTY, writer.rmdir, base)
        refused(errno.EEXIST, writer.mkdir, base)
        writer.unlink(f"{base}/link")
        writer.unlink(moved)
        for other, reader in readers.items():
            check(reader.list(base), [], f"names after unlink by {name} in {other}")
        writer.rmdir(base)
        for reader in readers.values():
            refused(errno.ENOENT, reader.stat, base)


def special(gateway, readers):
    """Fifos, sockets and devices work on Linux mounts, and other methods see what they are."""
    nfs = gateway.mount.with_name(f"{gateway.mount.name}-nfs")
    roots = [gateway.mount, *([nfs] if os.path.ismount(nfs) else [])]
    for root in roots:
        base = root / "special"
        base.mkdir()
        os.mkfifo(base / "fifo", 0o644)
        expected = {"fifo": stat.S_IFIFO | 0o644}
        # The NFS client of macOS lets nobody open a fifo, without asking the gateway.
        if not MACOS:
            with ThreadPoolExecutor(1) as pool:
                text = pool.submit((base / "fifo").read_text)
                (base / "fifo").write_text("through a fifo")
                check(text.result(10), "through a fifo", f"fifo on {root.name}")
            # The path of a socket must be short.
            here = os.getcwd()
            os.chdir(base)
            try:
                with (socket.socket(socket.AF_UNIX) as server,
                      socket.socket(socket.AF_UNIX) as client):
                    server.bind("socket")
                    server.listen()
                    client.connect("socket")
            finally:
                os.chdir(here)
            os.chmod(base / "socket", 0o755)
            expected["socket"] = stat.S_IFSOCK | 0o755
            os.mknod(base / "device", stat.S_IFCHR | 0o600, os.makedev(259, 70_000))
            expected["device"] = stat.S_IFCHR | 0o600
        for name, mode in expected.items():
            for other, client in readers.items():
                check(client.stat(f"/special/{name}")[0], mode, f"{name} from {root.name} in {other}")
        if not MACOS:
            for other in roots:
                check((other / "special/device").stat().st_rdev, os.makedev(259, 70_000), "device number")
            # The gateway mounts without devices. Opening it over NFS finds no driver instead.
            code = errno.EACCES if root == gateway.mount else errno.ENXIO
            refused(code, open, base / "device")
        shutil.rmtree(base)


def descriptions(gateway):
    """What a file descriptor on a mount keeps, and what goes with the last one."""
    base = gateway.mount / "descriptions"
    base.mkdir()
    # Linux names no process as the owner of these locks, only the open file.
    held, other = (os.open(base / "locked", os.O_RDWR | os.O_CREAT) for _ in range(2))
    whole = struct.pack("hhqqi4x", fcntl.F_WRLCK, 0, 0, 0, 0)
    fcntl.fcntl(held, F_OFD_SETLK, whole)
    refused(errno.EAGAIN, fcntl.fcntl, other, F_OFD_SETLK, whole)
    copy = os.dup(held)
    os.close(held)
    refused(errno.EAGAIN, fcntl.fcntl, other, F_OFD_SETLK, whole)
    os.close(copy)
    deadline = time.monotonic() + 5
    while True:
        try:
            fcntl.fcntl(other, F_OFD_SETLK, whole)
            break
        except OSError:
            # The kernel does not wait for the end of the last close.
            check(time.monotonic() < deadline, True, "lock of a closed file")
            time.sleep(0.01)
    os.write(other, b"text")
    os.unlink(base / "locked")
    with open(f"/proc/self/fd/{other}") as file:
        check(file.read(), "text", "unlinked file opened again")
    os.close(other)
    (base / "directory").mkdir()
    directory = os.open(base / "directory", os.O_RDONLY)
    (base / "directory").rmdir()
    check(os.fstat(directory).st_nlink, 0, "links of a removed directory that is open")
    os.close(directory)
    base.rmdir()


def appends(gateways, name="log"):
    """Concurrent appends through different methods and gateways never collide."""
    kinds = [make for gateway in gateways for make in (
        lambda g=gateway: Posix(g.mount), lambda g=gateway: Posix(PREFIX, g.preload_env()),
        lambda g=gateway: Http(g.http), lambda g=gateway: CApi(g.socket))]
    if MACOS:
        # The system picks the offset of an append to a mount, as over NFS.
        kinds = [make for index, make in enumerate(kinds) if index % 4]
    count = 40

    def run(index):
        client = kinds[index]()
        for step in range(count):
            client.append(f"/{name}", f"{index:02}:{step:03}:{'x' * (50 + index * 300)}\n".encode())
        client.close()

    with ThreadPoolExecutor(len(kinds)) as pool:
        list(pool.map(run, range(len(kinds))))
    time.sleep(2 * STALE / 1000)
    lines = (gateways[0].mount / name).read_text().splitlines()
    seen = {}
    for line in lines:
        index, step, fill = line.split(":")
        check(fill, "x" * (50 + int(index) * 300), "torn append")
        seen.setdefault(int(index), []).append(int(step))
    check(seen, {index: list(range(count)) for index in range(len(kinds))}, "append order")


def bash(script, env=None):
    shell = shutil.which("bash", path=env and env["PATH"])
    result = subprocess.run([shell, "-euo", "pipefail", "-c", script], env=env, text=True,
                            capture_output=True, timeout=60)
    if result.returncode:
        raise AssertionError(f"{script}\nexited with {result.returncode}: {result.stderr}")
    return result.stdout


def programs(gateway):
    """Unmodified programs on a mount, and without one under LD_PRELOAD."""
    source = ROOT / "crates/append-fs"
    expected = bash(f"cd {source} && find . -type f | sort | xargs sha256sum")
    manifest = (source / "Cargo.toml").read_text()
    env = gateway.preload_env()
    for root, env, other in ((gateway.mount, None, PREFIX), (PREFIX, env, gateway.mount)):
        name = "mounted" if env is None else "preloaded"
        base = f"{root}/{name}"
        bash(f"""
            mkdir {base}
            cp -r {source} {base}/tree
            tar -C {base} -cf {base}/tree.tar tree
            mkdir {base}/out
            tar -C {base}/out -xf {base}/tree.tar
            diff -r {source} {base}/out/tree
            mv {base}/out/tree {base}/moved
            rmdir {base}/out
            sed -i.old 's/^/# /' {base}/moved/Cargo.toml
            rm {base}/moved/Cargo.toml.old
            ln -s moved/Cargo.toml {base}/link
            sed 's/^/# /' {source}/Cargo.toml | cmp - {base}/link
            cat {base}/link >> {base}/copy
            cat {base}/link >> {base}/copy
        """, env)
        reader = None if env else gateway.preload_env()
        listing = "find . -type f | sort | xargs sha256sum"
        check(bash(f"cd {other}/{name}/tree && {listing}", reader), expected, f"{name} tree")
        check(int(bash(f"wc -c < {other}/{name}/copy", reader)),
              2 * (len(manifest) + 2 * manifest.count(chr(10))),
              f"{name} redirections")
        bash(f"rm -r {base}", env)


PRELOADED = r"""
import ctypes, errno, fcntl, mmap, os, shutil, sqlite3, subprocess, sys, tempfile
macos = sys.platform == 'darwin'
shell = shutil.which('bash')
root = os.environ['S3AFS_ROOT']
os.mkdir(root + '/w'); os.chdir(root + '/w')
assert os.getcwd() == root + '/w'
with open('text', 'w') as file:
    file.write('line\n' * 50000)
assert os.path.realpath('../w/./text') == root + '/w/text'
with open(root + '/w/text') as file:
    assert sum(1 for _ in file) == 50000
    # Children share the offset of an inherited descriptor.
    file.seek(5)
    os.lseek(file.fileno(), 5, 0)
    assert subprocess.run(['head', '-c5'], stdin=file, capture_output=True).stdout == b'line\n'
    # A private mapping is a copy. A shared one is refused.
    view = mmap.mmap(file.fileno(), 0, flags=mmap.MAP_PRIVATE, prot=mmap.PROT_READ)
    assert view[:5] == b'line\n' and len(view) == 250000
    try:
        mmap.mmap(file.fileno(), 0)
    except OSError as error:
        assert error.errno == errno.ENODEV
    else:
        raise AssertionError('shared mapping')
# Output of children, from their working directory, through a shared description.
with open('out', 'w') as out:
    subprocess.run('pwd; ls; cat < text | wc -l; echo end >&2', shell=True, executable=shell, stdout=out, stderr=out, check=True)
    subprocess.run([sys.executable, '-c', 'print("python")'], stdout=out, check=True)
assert open('out').read() == f'{root}/w\nout\ntext\n50000\nend\npython\n', open('out').read()
pid = os.fork()
if pid == 0:
    with open('forked', 'w') as file:
        file.write('child')
    os._exit(0)
os.waitpid(pid, 0)
assert open('forked').read() == 'child'
database = sqlite3.connect('data.db')
database.execute('create table t (a)')
with database:
    database.executemany('insert into t values (?)', ((i,) for i in range(1000)))
assert database.execute('select sum(a) from t').fetchone() == (499500,)
database.close()
with tempfile.NamedTemporaryFile(dir='.') as file:
    file.write(b'x'); file.flush()
    assert os.path.getsize(file.name) == 1
# A call that bypasses the library cannot reach another file by mistake.
descriptor = os.open('text', os.O_RDWR)
raw = ctypes.CDLL(None, use_errno=True).syscall
raw.argtypes = [ctypes.c_long]  # The rest are variable arguments.
buffer = ctypes.create_string_buffer(10)
SYS_read, SYS_write = map(ctypes.c_long, (3, 4) if macos else (0, 1))
assert raw(SYS_read, descriptor, buffer, 10) == -1 and ctypes.get_errno() == errno.EAGAIN
assert raw(SYS_write, descriptor, buffer, 10) == -1 and ctypes.get_errno() == errno.EBADF
# Some paths are confined below a directory. GNU tar relies on this.
def beneath(path, resolve=8):
    if macos:
        O_RESOLVE_BENEATH, O_NOFOLLOW_ANY, ENOTCAPABLE = 0x1000, 0x20000000, 107
        flags = {8: O_RESOLVE_BENEATH, 4: O_NOFOLLOW_ANY, 0: 0}[resolve]
        try:
            os.close(os.open(path, flags, dir_fd=here))
        except OSError as error:
            return 'EXDEV' if error.errno == ENOTCAPABLE else errno.errorcode[error.errno]
        return 'opened'
    how = (ctypes.c_uint64 * 3)(os.O_RDONLY, 0, resolve)
    result = raw(ctypes.c_long(437), here, path, how, ctypes.c_size_t(24))
    if result < 0:
        return errno.errorcode[ctypes.get_errno()]
    os.close(result)
    return 'opened'
os.mkdir('sub'); os.symlink('../text', 'sub/up'); os.symlink('text', 'sub/same')
os.symlink('/etc/passwd', 'sub/out')
with open('sub/text', 'w'): pass
here = os.open('sub', os.O_RDONLY)
paths = b'text', b'same', b'../sub/text', b'up', b'out', b'/etc/passwd'
found = [beneath(path) for path in paths]
assert found == ['opened'] * 2 + ['EXDEV'] * 4, found
assert beneath(b'same', 4) == 'ELOOP' and beneath(b'up', 0) == beneath(b'out', 0) == 'opened'
os.close(here)
copy = os.dup(descriptor); os.close(descriptor)
assert os.read(copy, 4) == b'line'
os.lseek(copy, 0, os.SEEK_SET); os.close(copy)
os.chdir('/')
assert os.getcwd() == '/' and os.path.exists('etc') and not os.path.exists(root + '/etc')
"""


def preload(gateway):
    result = subprocess.run([sys.executable, "-c", PRELOADED], env=gateway.preload_env(),
                            capture_output=True, text=True, timeout=60)
    check((result.returncode, result.stderr), (0, ""), "preloaded program")
    env = {**gateway.preload_env(), "S3AFS_SOCKET": "/nonexistent.sock"}
    result = subprocess.run(["touch", f"{PREFIX}/lost"], env=env, capture_output=True)
    check(result.returncode != 0, True, "an unreachable gateway must not mean a local write")
    check(os.path.exists(PREFIX), False, "a managed path reached the local filesystem")


def attributes(places):
    """macOS keeps extended attributes in `._*` files, but not for its own tag alone."""
    def call(*command):
        result = subprocess.run(command, capture_output=True, text=True)
        check(result.returncode, 0, f"status of {' '.join(map(str, command))}: {result.stderr}")
        return result.stdout

    def names(directory):
        return sorted(path.name for path in directory.iterdir())

    for name, place in places.items():
        place = place / f"attributes-{name}"
        place.mkdir()
        file = place / "file"
        file.write_text("text")
        check(names(place), ["file"], f"a new file over {name}")
        call("/usr/bin/xattr", "-w", "user.tag", "value", file)
        check(call("/usr/bin/xattr", "-p", "user.tag", file), "value\n", f"attribute over {name}")
        check(names(place), ["._file", "file"], f"a file with an attribute over {name}")
        with tempfile.TemporaryDirectory() as local:
            download = Path(local, "download")
            download.write_text("text")
            # macOS may change the flags and take the program's name out, but keeps the id.
            mark = "0081;00000000;test;" + str(uuid.uuid4()).upper()
            call("/usr/bin/xattr", "-w", "com.apple.quarantine", mark, download)
            call("/bin/cp", "-p", download, place)
            check((place / "download").read_text(), "text", f"downloaded file over {name}")
            kept = call("/usr/bin/xattr", "-p", "com.apple.quarantine", place / "download")
            check(kept.strip().split(";")[3], mark.split(";")[3], f"mark of a download over {name}")
        for left in ("file", "download"):
            (place / left).unlink()
        check(names(place), [], f"attributes of removed files over {name}")
        # It has names like `__init__.py`, for which rsync makes files named `.__*`.
        source = ROOT / "crates/s3-proxy-python"
        for tool in (["/bin/cp", "-Rp"], ["/usr/bin/ditto"], ["/usr/bin/rsync", "-a"]):
            copy = place / Path(tool[0]).name
            call(*tool, f"{source}/", copy)
            call("/usr/bin/diff", "-r", "-x", "._*", source, copy)
        call("/usr/bin/git", "init", "-q", place / "git")
        (place / "git/file").touch()
        git = ["/usr/bin/git", "-C", place / "git", "-c", "user.name=test", "-c", "user.email=test"]
        call(*git, "add", "-A")
        call(*git, "commit", "-qm", "test")
        call(*git, "fsck")
        extra = [str(path) for path in (place / "git").rglob("._*")]
        check(extra, [], f"files for extended attributes over {name}")
        shutil.rmtree(place)


def locks(first, second):
    """Locks exclude holders on other gateways and end with their process."""
    places = [(first.mount, None), (PREFIX, second.preload_env()), (second.mount, None)]
    for kind in ("posix", "flock"):
        for index, (root, env) in enumerate(places):
            holder = lock(root, kind, "wait", env)
            check(holder.stdout.readline(), "held\n", f"{kind} lock")
            waiters = [lock(*[places[i][0], kind, "wait", places[i][1]])
                       for i in range(3) if i != index]
            for other, other_env in places:
                with lock(other, kind, "try", other_env) as attempt:
                    check(attempt.stdout.readline(), "", f"{kind} lock was not exclusive")
            holder.kill()
            holder.wait()
            # The waiters get the lock one after the other.
            left = list(waiters)
            while left:
                readable, _, _ = select.select([w.stdout for w in left], [], [], 10)
                check(len(readable), 1, f"{kind} lock handed over")
                winner = next(w for w in left if w.stdout is readable[0])
                check(winner.stdout.readline(), "held\n", f"{kind} lock after a wait")
                winner.stdin.close()
                winner.wait(10)
                left.remove(winner)
            for child in (holder, *waiters):
                for stream in (child.stdin, child.stdout, child.stderr):
                    stream.close()


COUNTER = r"""
import fcntl, os, sys, time
take = {'posix': fcntl.lockf, 'flock': fcntl.flock}[sys.argv[2]]
end = time.monotonic() + float(sys.argv[3])
rounds = 0
while time.monotonic() < end:
    # Another file now and then, so that some process always closes the last open of one.
    file = os.open(f"{sys.argv[1]}/{int(time.monotonic() * 5)}", os.O_RDWR | os.O_CREAT)
    take(file, fcntl.LOCK_EX)
    count = int(os.pread(file, 20, 0) or 0)
    os.pwrite(file, str(count + 1).encode(), 0)
    if rounds % 2:
        take(file, fcntl.LOCK_UN)
    os.close(file)
    rounds += 1
print(rounds)
"""


def counters(gateway, seconds):
    """Processes that open, lock and close the same files at once: no lock is ignored and none
    hangs. macOS shares one open of a file among them, and miscounts it if the gateway lets two
    processes create the file."""
    for name, root, env in (("mount", gateway.mount, None),
                            ("preload", PREFIX, gateway.preload_env())):
        for kind in ("posix", "flock"):
            files = f"counters-{name}-{kind}"
            (gateway.mount / files).mkdir()
            children = [subprocess.Popen(
                [sys.executable, "-c", COUNTER, f"{root}/{files}", kind, str(seconds)], env=env,
                text=True, stdout=subprocess.PIPE) for _ in range(8)]
            try:
                rounds = [int(child.communicate(timeout=seconds + 40)[0]) for child in children]
            finally:
                for child in children:
                    child.kill()
            counted = sum(int(file.read_text()) for file in (gateway.mount / files).iterdir())
            # The NFS client of macOS tells flock owners apart by the address of the open file. It
            # may take a process for one that closed the file before, and lock in that one's name.
            if not (MACOS and name == "mount" and kind == "flock"):
                check(counted, sum(rounds), f"rounds counted under {kind} locks over {name}")


def crash(rig, first, second):
    """Synced data outlives a gateway, and its locks expire with its lease."""
    data = pattern(3_000_000, "crash")
    with open(first.mount / "survivor", "wb") as file:
        file.write(data)
        file.flush()
        os.fsync(file.fileno())
    holder = lock(PREFIX, "flock", "wait", first.preload_env())
    check(holder.stdout.readline(), "held\n", "lock before the crash")
    waiter = lock(second.mount, "flock", "wait")
    first.crash()
    started = time.monotonic()
    check((second.mount / "survivor").read_bytes(), data, "synced data after a crash")
    check(waiter.stdout.readline(), "held\n", "lock after its holder's gateway died")
    check(time.monotonic() - started < 6 * LEASE, True, "lock expiry took too long")
    holder.communicate()
    waiter.communicate()
    first = rig.gateway("first", "--lease-seconds", str(LEASE))
    check((first.mount / "survivor").read_bytes(), data, "read after a restart")
    return first


def write_back(rig, second):
    """Buffered writes become visible elsewhere when they are synced or closed."""
    lazy = rig.gateway("lazy", "--lease-seconds", str(LEASE), "--writeback")
    data = pattern(20_000_000, "lazy")
    with open(lazy.mount / "lazy", "wb", buffering=0) as file:
        for at in range(0, len(data), 131_072):
            file.write(data[at:at + 131_072])
        check((lazy.mount / "lazy").stat().st_size, len(data), "size of buffered data")
        os.fsync(file.fileno())
        check((second.mount / "lazy").read_bytes(), data, "synced write-back data")
        os.pwrite(file.fileno(), b"last", 10)
    check((second.mount / "lazy").read_bytes()[10:14], b"last", "closed write-back data")


def relaxed(rig):
    """The page cache of relaxed mounts must not split appends."""
    options = ("--lease-seconds", str(LEASE), "--max-staleness-ms", str(STALE), "--writeback")
    appends([rig.gateway(name, *options) for name in ("relaxed-1", "relaxed-2")], "relaxed-log")


def run(proxy_args, env, kernel_nfs, embedded):
    with tempfile.TemporaryDirectory() as directory, \
            Rig(directory, proxy_args, env, embedded) as rig:
        options = ("--lease-seconds", str(LEASE))
        # It starts first, since it may run the append service.
        second = rig.gateway("second", *options)
        first = rig.gateway("first", *options)
        writers, readers = first.clients(), second.clients()
        nfs = "libnfs" if isinstance(writers["nfs"], LibNfs) else "the kernel's NFS client"
        if kernel_nfs:
            check(nfs, "the kernel's NFS client", "NFS client")
        steps = [
            (f"changes through one method seen by the others, with {nfs}",
             lambda: matrix(writers, readers)),
            ("fifos, sockets and devices", lambda: special(first, readers)),
            ("concurrent appends", lambda: appends([first, second])),
            ("programs on a mount and under LD_PRELOAD", lambda: programs(first)),
            ("process features under LD_PRELOAD", lambda: preload(second)),
            ("locks", lambda: locks(first, second)),
            ("locks of processes that open and close the same files",
             lambda: counters(first, 3)),
        ]
        if not MACOS:
            steps.append(("open files on a mount", lambda: descriptions(first)))
        if MACOS:
            mounts = {"mount": first.mount, "nfs": rig.directory / "first-nfs"}
            steps.append(("extended attributes and copies with the tools of macOS", lambda: attributes(mounts)))
        for name, step in steps:
            started = time.monotonic()
            step()
            print(f"ok  {name} ({time.monotonic() - started:.1f} s)", flush=True)
        for client in (*writers.values(), *readers.values()):
            client.close()
        for mounted in [path for path in rig.mounts if path.endswith("-nfs")]:
            check(unmount(mounted), True, f"unmounting {mounted}")
        crash(rig, first, second)
        print("ok  gateway crash", flush=True)
        write_back(rig, second)
        print("ok  write-back", flush=True)
        relaxed(rig)
        print("ok  concurrent appends with relaxed freshness", flush=True)
        if embedded:
            second.crash()
            second = rig.gateway("second", *options)
            print("ok  restart of the gateway that runs the append service", flush=True)
        # Exits with an error if it finds a problem.
        print("ok  volume check:", " ".join(rig.s3afs("check", "--data").split()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustfs", action="store_true")
    parser.add_argument("--embedded", action="store_true",
                        help="run the append service inside the second gateway")
    parser.add_argument("--kernel-nfs", action="store_true", help="fail if it cannot be used")
    args = parser.parse_args()
    with storage(args.rustfs) as (proxy_args, env), tempfile.TemporaryDirectory() as ssd:
        if args.embedded and not args.rustfs:
            proxy_args = ("--ssd-dir", ssd)
        run(proxy_args, env, args.kernel_nfs, "second" if args.embedded else None)


if __name__ == "__main__":
    main()
