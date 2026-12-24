set -x
sw_vers; uname -a; csrutil status; sysctl hw.ncpu hw.memsize; ulimit -n; id
which -a python3 bash tar; python3 -V; python3 -c 'import sys;print(sys.executable)'
SDK=$(xcrun --show-sdk-path); grep -rn "RESOLVE_BENEATH\|ENOTCAPABLE" $SDK/usr/include/sys/{fcntl,errno}.h
man mount_nfs | col -b | sed -n '1,420p' | grep -v '^$' > /tmp/man.txt; cat /tmp/man.txt
cargo test --release --locked -p append-fs-client -p append-fs 2>&1 | tail -40
cat > /tmp/probe.py <<'P'
import sys, tempfile, time, os, traceback, subprocess, faulthandler
faulthandler.dump_traceback_later(420, exit=True)
sys.path.insert(0, 'crates/append-fs/tests')
import frontends as f
from rig import *
def step(name, call):
    t = time.time()
    try:
        call(); print("OK", name, round(time.time() - t, 1), flush=True)
    except Exception:
        print("BAD", name, flush=True); traceback.print_exc(); sys.stderr.flush()
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    try:
        second = rig.gateway("second", "--lease-seconds", "4")
        first = rig.gateway("first", "--lease-seconds", "4")
        print(subprocess.run("mount", capture_output=True, text=True).stdout)
        for name, make in {
            "http": lambda g: Http(g.http), "c": lambda g: CApi(g.socket),
            "preload": lambda g: Posix(PREFIX, g.preload_env()),
            "fuse": lambda g: Posix(g.mount), "nfs": lambda g: Posix(g.nfs_mount())}.items():
            step("matrix " + name, lambda: f.matrix({name: make(first)}, {name: make(second), "http2": Http(second.http)}))
        print(subprocess.run("mount; nfsstat -m", shell=True, capture_output=True, text=True).stdout)
        step("appends", lambda: f.appends([first, second]))
        step("programs", lambda: f.programs(first))
        step("preload", lambda: f.preload(second))
        step("locks", lambda: f.locks(first, second))
        for mounted in [path for path in rig.mounts if path.endswith("-nfs")]:
            unmount(mounted)
        step("crash", lambda: f.crash(rig, first, second))
        step("writeback", lambda: f.write_back(rig, second))
        step("relaxed", lambda: f.relaxed(rig))
        step("check", lambda: print(rig.s3afs("check", "--data")))
    finally:
        for log in sorted(rig.directory.glob("*.log")):
            print("---", log.name, log.read_text(errors="replace")[-3000:])
        for path in reversed(rig.mounts): unmount(path)
        for c in rig.children: c.kill()
P
python3 /tmp/probe.py 2>&1
python3 crates/append-fs/tests/benchmark.py 2>&1 | tail -30
if [ "$(sw_vers -productVersion | cut -d. -f1)" -ge 27 ]; then
  brew install --cask macfuse 2>&1 | tail -3; bash scripts/macos-fskit-dev.sh
  cargo build --release --locked -p append-fs --no-default-features 2>&1 | tail -2
  sed 's/"http": lambda.*$//; s/^ *"preload": lambda.*$//; s/, "nfs": lambda.*items/}.items/' /tmp/probe.py > /tmp/probe2.py
  python3 /tmp/probe2.py 2>&1
fi
