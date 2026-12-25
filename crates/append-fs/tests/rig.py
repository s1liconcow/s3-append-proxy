"""Starts a proxy and gateways, and offers one interface to every access method."""
import ctypes
import errno
import http.client
import json
import os
import pickle
import socket
import stat
import struct
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[3]
BIN = Path(os.environ.get("S3AFS_TEST_BIN", ROOT / "target/release"))
# Take read grants at the first chance.
EAGER = ("--grant-probes", "1", "--grant-quiet-ms", "40")
SHARDS = ("--local-state-bytes", "530000000", "--raft-shards", "8")
MACOS = sys.platform == "darwin"
LIBRARY = ".dylib" if MACOS else ".so"
# System programs on macOS drop DYLD_INSERT_LIBRARIES, so use Homebrew's.
BREW = Path("/opt/homebrew/opt" if os.uname().machine == "arm64" else "/usr/local/opt")
TOOLS = [*map(str, sorted(BREW.glob("*/libexec/gnubin"))), f"{BREW}/bash/bin",
         f"{BREW}/diffutils/bin"] if MACOS else []
PREFIX = "/s3afs-test"  # Never exists locally, so a bypass cannot go unnoticed.


@contextmanager
def storage(rustfs):
    """Proxy arguments and environment for its memory or for an S3 server."""
    if not rustfs:
        yield ("--memory",), {}
        return
    sys.path.insert(0, str(ROOT / "scripts"))
    from rustfs_service import ACCESS_KEY, BUCKET, REGION, SECRET_KEY, rustfs as server
    with server() as endpoint:
        yield (("--endpoint", endpoint, "--bucket", BUCKET, "--prefix", "filesystem",
                "--region", REGION, "--allow-http"),
               {"AWS_ACCESS_KEY_ID": ACCESS_KEY, "AWS_SECRET_ACCESS_KEY": SECRET_KEY})


def unmount(path):
    """Unmount even if the gateway behind the mount is gone."""
    how = "-f" if MACOS else "-l"
    return subprocess.run(["umount", how, str(path)], stderr=subprocess.DEVNULL).returncode == 0


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Rig:
    """`proxy_args` choose the storage behind the proxy. If `embedded` names a
    gateway, that one must start first and runs the proxy in its own process."""

    def __init__(self, directory, proxy_args=("--memory",), env=None, embedded=None):
        self.directory = Path(directory)
        self.env = {**os.environ, "NO_PROXY": "127.0.0.1", **(env or {})}
        self.children = []
        self.mounts = []
        port = free_port()
        self.origin = f"http://127.0.0.1:{port}"
        self.env.update(S3AFS_PROXY=self.origin, S3AFS_VOLUME="test")
        self.embedded = embedded
        self.proxy_args = ("--listen", f"127.0.0.1:{port}", "--max-inflight", "256",
                           *(SHARDS if "--memory" in proxy_args else []), *proxy_args)
        if embedded:
            return
        self.spawn("proxy", [BIN / "append-proxy", *self.proxy_args])
        self.wait(lambda: self.healthy(port), "the proxy to start")
        # Every method then acts as the user running the test.
        self.s3afs("format", "--uid", str(os.getuid()), "--gid", str(os.getgid()))

    def spawn(self, name, command, **env):
        log = open(self.directory / f"{name}.log", "ab")
        child = subprocess.Popen([str(part) for part in command], stdout=log, stderr=log,
                                 env={**self.env, **env})
        self.children.append(child)
        return child

    @staticmethod
    def wait(ready, what, seconds=30):
        deadline = time.monotonic() + seconds
        while not ready():
            if time.monotonic() > deadline:
                raise TimeoutError(f"Timed out waiting for {what}.")
            time.sleep(0.05)

    @staticmethod
    def healthy(port):
        try:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            connection.request("GET", "/healthz")
            return connection.getresponse().status == 200
        except OSError:
            return False

    def s3afs(self, *args):
        result = subprocess.run([BIN / "s3afs", *args], env=self.env, capture_output=True,
                                text=True, timeout=120)
        if result.returncode:
            raise RuntimeError(f"s3afs {args[0]} failed: {result.stderr}{result.stdout}")
        return result.stdout

    def gateway(self, name, *options, mount=True, proxy=None):
        return Gateway(self, name, options, mount, proxy or self.origin)

    def __enter__(self):
        return self

    def __exit__(self, kind, *_):
        for path in reversed(self.mounts):
            unmount(path)
        for child in reversed(self.children):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(10)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
        if kind:
            for log in sorted(self.directory.glob("*.log")):
                print(f"--- {log.name}\n{log.read_text(errors='replace')[-3000:]}", file=sys.stderr)


class Gateway:
    def __init__(self, rig, name, options, mount, proxy):
        self.rig = rig
        self.mount = rig.directory / name
        self.mount.mkdir(exist_ok=True)
        self.socket = rig.directory / f"{name}.sock"
        self.http, self.nfs = free_port(), free_port()
        log = rig.directory / f"{name}.log"
        before = log.stat().st_size if log.exists() else 0
        if mount:
            rig.mounts.append(str(self.mount))
            options = ("--mount", self.mount, *options)
        if name == rig.embedded:
            options = (*options, "--create", "--", *rig.proxy_args)
        self.child = rig.spawn(name, [
            BIN / "s3afs", "serve", "--socket", self.socket,
            "--http", f"127.0.0.1:{self.http}", "--nfs", f"127.0.0.1:{self.nfs}",
            "--nfs-no-root-squash", "--http-uid", os.getuid(), "--http-gid", os.getgid(),
            *options], S3AFS_PROXY=proxy)
        rig.wait(lambda: "\nready" in log.read_text(errors="replace")[before:]
                 or self.child.poll() is not None, f"gateway {name}")
        if self.child.poll() is not None:
            raise RuntimeError(f"Gateway {name} exited with status {self.child.returncode}.")

    def crash(self):
        self.child.kill()
        self.child.wait()
        if str(self.mount) in self.rig.mounts:
            unmount(self.mount)

    def preload_env(self):
        variable = "DYLD_INSERT_LIBRARIES" if MACOS else "LD_PRELOAD"
        path = os.pathsep.join([*TOOLS, os.environ["PATH"]])
        return {**os.environ, "PATH": path, variable: str(BIN / f"libs3afs_preload{LIBRARY}"),
                "S3AFS_ROOT": PREFIX, "S3AFS_SOCKET": str(self.socket)}

    def nfs_mount(self):
        """Mount with the kernel's client if this machine has one."""
        path = self.rig.directory / f"{self.mount.name}-nfs"
        path.mkdir(exist_ok=True)
        options = f"vers=3,tcp,noac,hard,port={self.nfs},mountport={self.nfs},"
        options += ("locallocks,nonegnamecache,nordirplus,rsize=1048576,wsize=262144,nobrowse"
                    if MACOS
                    else "nolock,lookupcache=none,mountproto=tcp")
        result = subprocess.run(["mount", "-t", "nfs", "-o", options, "127.0.0.1:/", path],
                                capture_output=True, text=True)
        if result.returncode:
            return None
        self.rig.mounts.append(str(path))
        return path

    def clients(self):
        mounted = self.nfs_mount()
        return {
            "fuse": Posix(self.mount),
            "preload": Posix(PREFIX, self.preload_env()),
            "http": Http(self.http),
            "c": CApi(self.socket),
            "nfs": Posix(mounted) if mounted else LibNfs(self.nfs),
        }


WORKER = r"""
import os, pickle, struct, sys
root = sys.argv[1]
pipe, out = os.fdopen(int(sys.argv[2]), 'rb'), os.fdopen(int(sys.argv[3]), 'wb')
def put(path, data, flags):
    fd = os.open(root + path, os.O_WRONLY | os.O_CREAT | flags, 0o644)
    try:
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]
        os.fsync(fd)
    finally:
        os.close(fd)
def read(path):
    with open(root + path, 'rb', buffering=0) as file:
        return file.readall()
def stat(path):
    result = os.lstat(root + path)
    return result.st_mode, result.st_size, result.st_nlink
ops = {
    'write': lambda path, data: put(path, data, os.O_TRUNC),
    'append': lambda path, data: put(path, data, os.O_APPEND),
    'read': read, 'stat': stat,
    'mkdir': lambda path: os.mkdir(root + path, 0o755),
    'unlink': lambda path: os.unlink(root + path),
    'rmdir': lambda path: os.rmdir(root + path),
    'rename': lambda a, b: os.rename(root + a, root + b),
    'symlink': lambda target, path: os.symlink(target, root + path),
    'truncate': lambda path, size: os.truncate(root + path, size),
    'list': lambda path: sorted(os.listdir(root + path)),
}
while head := pipe.read(4):
    name, args = pickle.loads(pipe.read(struct.unpack('I', head)[0]))
    try:
        result = ops[name](*args), None
    except OSError as error:
        result = None, error.errno
    result = pickle.dumps(result)
    out.write(struct.pack('I', len(result)) + result)
    out.flush()
"""


class Posix:
    """Ordinary system calls below a directory, made by a separate process."""

    def __init__(self, root, env=None):
        child_in, self.input = os.pipe()
        self.output, child_out = os.pipe()
        self.child = subprocess.Popen(
            [sys.executable, "-c", WORKER, str(root), str(child_in), str(child_out)],
            env=env, pass_fds=(child_in, child_out))
        os.close(child_in)
        os.close(child_out)
        self.input, self.output = os.fdopen(self.input, "wb"), os.fdopen(self.output, "rb")

    def __getattr__(self, name):
        def call(*args):
            message = pickle.dumps((name, args))
            self.input.write(struct.pack("I", len(message)) + message)
            self.input.flush()
            size, = struct.unpack("I", self.output.read(4))
            result, code = pickle.loads(self.output.read(size))
            if code:
                raise OSError(code, os.strerror(code), str(args[0]))
            return result
        return call

    def close(self):
        self.input.close()
        self.child.wait(10)


class Http:
    def __init__(self, port):
        self.connection = http.client.HTTPConnection("127.0.0.1", port, timeout=60)

    def call(self, method, path, body=None, headers=None, **query):
        text = "&".join(f"{key}={quote(str(value), safe='')}" for key, value in query.items())
        self.connection.request(method, f"/fs/v1/files{quote(path)}?{text}", body, headers or {})
        response = self.connection.getresponse()
        data = response.read()
        if response.status >= 400:
            code = json.loads(data).get("errno", 5) if data else 5
            # The API uses the numbers of Linux.
            code = {39: errno.ENOTEMPTY, 40: errno.ELOOP, 116: errno.ESTALE}.get(code, code)
            raise OSError(code, data.decode(), path)
        return data

    def write(self, path, data):
        self.call("PUT", path, data)

    def append(self, path, data):
        self.call("POST", path, data, op="append")

    def read(self, path):
        return self.call("GET", path)

    def stat(self, path):
        value = json.loads(self.call("POST", path, op="stat"))
        kind = {"file": stat.S_IFREG, "directory": stat.S_IFDIR, "symlink": stat.S_IFLNK,
                "fifo": stat.S_IFIFO, "socket": stat.S_IFSOCK,
                "character device": stat.S_IFCHR, "block device": stat.S_IFBLK}
        return kind[value["type"]] | int(value["mode"], 8), value["size"], value["links"]

    def mkdir(self, path):
        self.call("POST", path, op="mkdir")

    def unlink(self, path):
        self.call("DELETE", path)

    rmdir = unlink

    def rename(self, old, new):
        self.call("POST", old, op="rename", to=new)

    def symlink(self, target, path):
        self.call("POST", path, op="symlink", to=target)

    def truncate(self, path, size):
        self.call("POST", path, op="setattr", size=size)

    def list(self, path):
        entries = json.loads(self.call("GET", path))["entries"]
        return sorted(entry["name"] for entry in entries)

    def close(self):
        self.connection.close()


LOCK_HOLDER = r"""
import fcntl, sys
file = open(sys.argv[1], 'a')
take = {'posix': fcntl.lockf, 'flock': fcntl.flock}[sys.argv[2]]
take(file, fcntl.LOCK_EX | (fcntl.LOCK_NB if sys.argv[3] == 'try' else 0))
print('held', flush=True)
sys.stdin.read()
"""


def lock(root, kind, how, env=None):
    """A process that prints `held` once it has `/lock`, and keeps it until its input ends."""
    return subprocess.Popen(
        [sys.executable, "-c", LOCK_HOLDER, f"{root}/lock", kind, how], env=env, text=True,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def checked(result):
    if result < 0:
        raise OSError(-result, os.strerror(-result))
    return result


class Entry(ctypes.Structure):
    _fields_ = [("ino", ctypes.c_uint64), ("type", ctypes.c_uint8), ("name", ctypes.c_char * 256)]


class CApi:
    def __init__(self, path):
        self.lib = ctypes.CDLL(BIN / f"libs3afs{LIBRARY}")
        for name in ("pread", "pwrite", "readdir"):
            getattr(self.lib, f"s3afs_{name}").restype = ctypes.c_int64
        self.client = ctypes.c_void_p()
        checked(self.lib.s3afs_connect(os.fsencode(path), ctypes.byref(self.client)))

    def call(self, name, *args):
        args = [arg.encode() if isinstance(arg, str) else arg for arg in args]
        return checked(getattr(self.lib, f"s3afs_{name}")(self.client, *args))

    def open(self, path, flags):
        handle = ctypes.c_uint64()
        self.call("open", path, flags, 0o644, ctypes.byref(handle))
        return handle

    def write(self, path, data):
        handle = self.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
        at = 0
        while at < len(data):
            part = data[at:at + 8 * 1024 * 1024]
            at += self.call("pwrite", handle, part, ctypes.c_size_t(len(part)), ctypes.c_uint64(at))
        self.call("close", handle)

    def append(self, path, data):
        handle = self.open(path, os.O_WRONLY | os.O_CREAT)
        result = (ctypes.c_uint64 * 2)()
        self.call("append", handle, data, ctypes.c_size_t(len(data)), None, result)
        self.call("close", handle)

    def read(self, path):
        handle = self.open(path, os.O_RDONLY)
        buffer, data = ctypes.create_string_buffer(8 * 1024 * 1024), bytearray()
        while count := self.call("pread", handle, buffer, ctypes.c_size_t(len(buffer)),
                                 ctypes.c_uint64(len(data))):
            data += memoryview(buffer)[:count]
        self.call("close", handle)
        return bytes(data)

    def stat(self, path):
        # Offsets of st_nlink, st_mode and st_size differ between architectures.
        buffer = ctypes.create_string_buffer(256)
        self.call("lstat", path, buffer)
        if MACOS:
            mode, nlink = struct.unpack_from("HH", buffer, 4)
            return mode, struct.unpack_from("q", buffer, 96)[0], nlink
        if os.uname().machine == "x86_64":
            nlink, mode = struct.unpack_from("QI", buffer, 16)
        else:
            mode, nlink = struct.unpack_from("II", buffer, 16)
        return mode, struct.unpack_from("q", buffer, 48)[0], nlink

    def mkdir(self, path):
        self.call("mkdir", path, 0o755)

    def unlink(self, path):
        self.call("unlink", path)

    def rmdir(self, path):
        self.call("rmdir", path)

    def rename(self, old, new):
        self.call("rename", old, new)

    def symlink(self, target, path):
        self.call("symlink", target, path)

    def truncate(self, path, size):
        handle = self.open(path, os.O_WRONLY)
        self.call("ftruncate", handle, ctypes.c_uint64(size))
        self.call("close", handle)

    def list(self, path):
        handle = self.open(path, os.O_RDONLY | os.O_DIRECTORY)
        entries, names = (Entry * 100)(), []
        while count := self.call("readdir", handle, ctypes.c_uint64(len(names)), entries,
                                 ctypes.c_size_t(100)):
            names += [entry.name.decode() for entry in entries[:count]]
        self.call("close", handle)
        return sorted(set(names) - {".", ".."})

    def close(self):
        self.lib.s3afs_disconnect(self.client)


class NfsEntry(ctypes.Structure):
    pass


NfsEntry._fields_ = [("next", ctypes.POINTER(NfsEntry)), ("name", ctypes.c_char_p)]


class LibNfs:
    """A user-space NFSv3 client, for machines whose kernel has none."""

    def __init__(self, port):
        self.lib = ctypes.CDLL("libnfs.so.14")
        self.lib.nfs_init_context.restype = ctypes.c_void_p
        self.lib.nfs_get_error.restype = ctypes.c_char_p
        self.lib.nfs_readdir.restype = ctypes.POINTER(NfsEntry)
        self.lib.nfs_parse_url_dir.restype = ctypes.c_void_p
        self.nfs = ctypes.c_void_p(self.lib.nfs_init_context())
        url = f"nfs://127.0.0.1//?nfsport={port}&mountport={port}".encode()
        if not self.lib.nfs_parse_url_dir(self.nfs, url):
            raise RuntimeError(self.lib.nfs_get_error(self.nfs))
        self.call("mount", "127.0.0.1", "/")

    def call(self, name, *args):
        args = [arg.encode() if isinstance(arg, str) else arg for arg in args]
        return checked(getattr(self.lib, f"nfs_{name}")(self.nfs, *args))

    def open(self, path, flags):
        handle = ctypes.c_void_p()
        self.call("open2", path, flags, 0o644, ctypes.byref(handle))
        return handle

    def put(self, handle, data, at):
        done = 0
        while done < len(data):
            part = data[done:done + 1024 * 1024]
            done += self.call("pwrite", handle, ctypes.c_uint64(at + done),
                              ctypes.c_uint64(len(part)), part)
        self.call("fsync", handle)
        self.call("close", handle)

    def write(self, path, data):
        self.put(self.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC), data, 0)

    def append(self, path, data):
        # NFSv3 has no append, so a client writes at the size it last saw.
        size = self.stat(path)[1]
        self.put(self.open(path, os.O_WRONLY), data, size)

    def read(self, path):
        handle = self.open(path, os.O_RDONLY)
        buffer, data = ctypes.create_string_buffer(1024 * 1024), bytearray()
        while count := self.call("pread", handle, ctypes.c_uint64(len(data)),
                                 ctypes.c_uint64(len(buffer)), buffer):
            data += memoryview(buffer)[:count]
        self.call("close", handle)
        return bytes(data)

    def stat(self, path):
        fields = (ctypes.c_uint64 * 17)()
        self.call("lstat64", path, fields)
        return fields[2], fields[7], fields[3]

    def mkdir(self, path):
        self.call("mkdir", path)
        self.call("chmod", path, 0o755)

    def unlink(self, path):
        self.call("unlink", path)

    def rmdir(self, path):
        self.call("rmdir", path)

    def rename(self, old, new):
        self.call("rename", old, new)

    def symlink(self, target, path):
        self.call("symlink", target, path)

    def truncate(self, path, size):
        self.call("truncate", path, ctypes.c_uint64(size))

    def list(self, path):
        stream, names = ctypes.c_void_p(), []
        self.call("opendir", path, ctypes.byref(stream))
        while entry := self.lib.nfs_readdir(self.nfs, stream):
            names.append(entry.contents.name.decode())
        self.lib.nfs_closedir(self.nfs, stream)
        return sorted(set(names) - {".", ".."})

    def close(self):
        self.lib.nfs_destroy_context(self.nfs)
