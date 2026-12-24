set -x
sw_vers; uname -a; sysctl hw.ncpu hw.memsize; ulimit -n; id
which -a python3 bash tar; python3 -V
codesign -dv $(python3 -c 'import sys;print(sys.executable)') 2>&1 | grep -i flags
man mount_nfs | col -b | sed -n '1,420p' > /tmp/man.txt; grep -v '^$' /tmp/man.txt
cargo test --release --locked -p append-fs-client -p append-fs 2>&1 | tail -40
cat > /tmp/probe.py <<'P'
import sys, tempfile, time, os, traceback, subprocess
sys.path.insert(0, 'crates/append-fs/tests')
import frontends as f
from rig import *
with tempfile.TemporaryDirectory() as d, Rig(d) as rig:
    try:
        second = rig.gateway("second", "--lease-seconds", "4")
        first = rig.gateway("first", "--lease-seconds", "4")
        print(subprocess.run("mount", capture_output=True, text=True).stdout)
        for name, make in {
            "http": lambda g: Http(g.http), "c": lambda g: CApi(g.socket),
            "fuse": lambda g: Posix(g.mount), "nfs": lambda g: Posix(g.nfs_mount())}.items():
            t = time.time()
            try:
                f.matrix({name: make(first)}, {name: make(second), "http2": Http(second.http)})
                print("OK", name, time.time() - t, flush=True)
            except Exception:
                traceback.print_exc()
        print(subprocess.run("mount; nfsstat -m", shell=True, capture_output=True, text=True).stdout)
        print("CHECK", rig.s3afs("check", "--data"))
    finally:
        for log in sorted(rig.directory.glob("*.log")):
            print("---", log.name, log.read_text(errors="replace")[-3000:])
P
python3 /tmp/probe.py 2>&1
