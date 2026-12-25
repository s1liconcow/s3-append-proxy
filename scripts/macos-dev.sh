cat > /tmp/probe.py <<'P'
import sys, tempfile, os, subprocess, re, time, collections
sys.path.insert(0, 'crates/append-fs/tests')
from rig import *
import frontends
os.environ["RUST_LOG"] = "info,fuser=debug,s3afs=debug,append_fs=debug"
def once(place, i, wait, writer):
    file = place / f"file{i}"
    if writer == "python": file.write_text("text")
    else: subprocess.run(["/bin/sh", "-c", f"echo text > '{file}'"], check=True)
    time.sleep(wait)
    r = subprocess.run(["/usr/bin/xattr", "-w", "user.tag", "value", file], capture_output=True, text=True)
    return r.returncode, r.stderr.strip()[-160:]
def batch(rig, g, label, log, wait=0, writer="python", n=20):
    place = g.mount / re.sub(r"\W", "-", label); place.mkdir()
    results = collections.Counter(); shown = False
    for i in range(n):
        size = log.stat().st_size
        code, err = once(place, i, wait, writer)
        results[(code, err.split(":")[-1] if code else "")] += 1
        if code and not shown:
            shown = True; print("FIRST FAILURE", label, i, err)
            with open(log, errors="replace") as f:
                f.seek(size)
                for l in f.read().splitlines()[-90:]: print("  LOG", re.sub(r"\x1b\[[0-9;]*m", "", l)[14:230])
    print("RESULT", label, dict(results), flush=True)
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    for old in (False, True):
        os.environ.pop("OLD_CREATE", None)
        if old: os.environ["OLD_CREATE"] = "1"
        for option in ("filter", "keep"):
            tag = f"{'old' if old else 'exist'}-{option}"
            name = f"g-{tag}"; g = rig.gateway(name, "--apple-double", option); log = rig.directory / f"{name}.log"
            batch(rig, g, f"{tag} fresh", log)
            batch(rig, g, f"{tag} waits 1.5 s", log, 1.5, n=8)
            batch(rig, g, f"{tag} shell", log, writer="sh")
            for i in range(3):
                try: frontends.attributes({f"{tag}{i}": g.mount}); print("RESULT", tag, "attributes ok", flush=True)
                except subprocess.CalledProcessError as e: print("RESULT", tag, "attributes FAILED", e.cmd[:4], repr(e.stderr)[-250:], flush=True)
                except Exception as e: print("RESULT", tag, "attributes FAILED", repr(e)[:250], flush=True)
            subprocess.run(["umount", str(g.mount)], capture_output=True, timeout=20); g.child.kill()
    for c in rig.children: c.kill()
    sys.stdout.flush(); os._exit(0)
P
sw_vers -productVersion; csrutil status
python3 /tmp/probe.py 2>&1
