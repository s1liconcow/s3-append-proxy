cat > /tmp/probe.py <<'P'
import sys, tempfile, os, subprocess, time
sys.path.insert(0, 'crates/append-fs/tests')
from rig import *
import frontends
def listing(place):
    names = 0
    for entry in os.scandir(place): entry.stat(); names += 1
    return names
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    for option in ("nordirplus", "rdirplus"):
        os.environ["RDIRPLUS"] = option
        g = rig.gateway(option); nfs = g.nfs_mount()
        print(subprocess.run("nfsstat -m | grep -iE 'from|flags|rdirplus' | cut -c1-300", shell=True, capture_output=True, text=True).stdout)
        for name, place in (("mount", g.mount), ("nfs", nfs)):
            for i in range(3):
                try: frontends.attributes({f"{name}{i}": place}); print("RESULT", option, name, "attributes ok", flush=True)
                except Exception as e: print("RESULT", option, name, "attributes FAILED", repr(e)[:400], flush=True)
        many = g.mount / "many"; many.mkdir()
        for i in range(3000): (many / f"f{i}").write_text("x")
        for name, place in (("mount", many), ("nfs", nfs / "many")):
            took = []
            for i in range(4):
                time.sleep(1.5); t = time.time(); n = listing(place); took.append(round(time.time() - t, 3))
            t = time.time(); listing(place); warm = round(time.time() - t, 3)
            time.sleep(1.5); t = time.time(); subprocess.run(["/bin/ls", place], capture_output=True); plain = round(time.time() - t, 3)
            print("RESULT", option, name, "list + stat of", n, "files", took, "at once again", warm, "ls", plain, flush=True)
        for path in (nfs, g.mount): subprocess.run(["umount", str(path)], capture_output=True, timeout=20)
        g.child.kill()
    for c in rig.children: c.kill()
    sys.stdout.flush(); os._exit(0)
P
python3 /tmp/probe.py 2>&1
