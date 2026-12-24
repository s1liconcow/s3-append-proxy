import os, re, subprocess, sys, tempfile, time
sys.path.insert(0, 'crates/append-fs/tests')
from rig import *
MIB = 1 << 20
def counts():
    text = subprocess.run("nfsstat -c", shell=True, capture_output=True, text=True).stdout
    lines, found = text.splitlines(), {}
    for a, b in zip(lines, lines[1:]):
        names, values = re.split(r"\s{2,}", a.strip()), b.split()
        if values and all(v.isdigit() for v in values) and len(names) == len(values):
            for n, v in zip(names, values): found[n] = found.get(n, 0) + int(v)
    return found
def timed(name, call):
    before, t = counts(), time.time()
    call(); t = time.time() - t
    after = counts()
    delta = {k: v - before.get(k, 0) for k, v in after.items() if v - before.get(k, 0)}
    print(f"   {name}: {t*1000:.0f} ms", delta, flush=True)
def write(path, size, chunk):
    data = os.urandom(chunk)
    fd = os.open(path, os.O_CREAT | os.O_WRONLY, 0o644)
    for _ in range(size // chunk): os.write(fd, data)
    t = time.time(); os.fsync(fd); print("   fsync", round((time.time() - t) * 1000)); os.close(fd)
def read(path, chunk):
    fd = os.open(path, os.O_RDONLY)
    while os.read(fd, chunk): pass
    os.close(fd)
def small(base):
    for i in range(100):
        with open(f"{base}/s{i}", "wb") as f: f.write(b"x" * 4096)
def stats(base):
    for i in range(1000): os.stat(f"{base}/s{i % 100}")
def lab(name, here, there):
    print("==", name)
    for chunk in (MIB, 32768):
        timed(f"write 8 MiB by {chunk}", lambda: write(f"{here}/w{chunk}", 8 * MIB, chunk))
    timed("read cold other", lambda: read(f"{there}/w{MIB}", MIB))
    timed("read warm other", lambda: read(f"{there}/w{MIB}", MIB))
    timed("100 small files", lambda: small(here))
    timed("1000 stats", lambda: stats(there))
print(subprocess.run("nfsstat -c", shell=True, capture_output=True, text=True).stdout)
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    try:
        for n, extra in enumerate(["actimeo=0", "actimeo=1", "wsize=32768,rsize=32768", "wsize=65536,rsize=65536", "readahead=0", "actimeo=0,async"]):
            rig.env["S3AFS_DEV"] = extra
            pair = [rig.gateway(f"{side}{n}") for side in "ab"]
            for p in pair: os.makedirs(p.mount / f"m{n}", exist_ok=True)
            lab("mount " + extra, *[p.mount / f"m{n}" for p in pair])
            if n == 0:
                for v, o in enumerate(["noac", "actimeo=1", "noac,wsize=32768,rsize=32768", "noac,wsize=262144,rsize=262144"]):
                    dirs = []
                    for p in pair:
                        path = rig.directory / f"nfs{v}{p.mount.name}"; path.mkdir()
                        size = "" if "wsize" in o else ",rsize=1048576,wsize=1048576"
                        r = subprocess.run(["mount", "-t", "nfs", "-o", f"vers=3,tcp,hard,port={p.nfs},mountport={p.nfs},locallocks,nonegnamecache,nobrowse,{o}{size}", "127.0.0.1:/", path], capture_output=True, text=True)
                        if r.returncode: print(r.stderr)
                        rig.mounts.append(str(path)); dirs.append(path)
                    base = dirs[0] / f"v{v}"; base.mkdir()
                    lab("nfs3 " + o, base, dirs[1] / f"v{v}")
        rig.env["S3AFS_DEV"] = "actimeo=0"; rig.env["RUST_LOG"] = "debug,hyper=info,h2=info,reqwest=info"
        g = rig.gateway("debug")
        mark = (rig.directory / "debug.log").stat().st_size
        write(g.mount / "traced", 2 * MIB, MIB)
        time.sleep(1)
        log = (rig.directory / "debug.log").read_text(errors="replace")[mark:]
        print("DEBUG", len(log.splitlines())); print("\n".join(l[:260] for l in log.splitlines()[:90]))
    finally:
        for path in reversed(rig.mounts): unmount(path)
        for c in rig.children: c.kill()
