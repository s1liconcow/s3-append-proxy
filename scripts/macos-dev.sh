cat > /tmp/probe.py <<'P'
import sys, tempfile, os, subprocess, time
sys.path.insert(0, 'crates/append-fs/tests')
from rig import *
import frontends
RACE = r"""
import os, sys, time
end = time.time() + 4
while time.time() < end: os.close(os.open(f"{sys.argv[1]}/{int(time.time() * 20)}", os.O_RDWR | os.O_CREAT))
"""
def listing(place):
    names = 0
    for entry in os.scandir(place): entry.stat(); names += 1
    return names
def timed(f): t = time.time(); f(); return round(time.time() - t, 3)
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    for old in (False, True):
        for option in ("nordirplus", "rdirplus"):
            tag = f"{'old' if old else 'exist'}-{option}"
            # The rig copied the environment when it was made: change its copy.
            rig.env.pop("OLD_CREATE", None); rig.env["RDIRPLUS"] = option
            if old: rig.env["OLD_CREATE"] = "1"
            g = rig.gateway(tag)
            flags = subprocess.run(["nfsstat", "-m", str(g.mount)], capture_output=True, text=True).stdout.split(",")
            race = g.mount / f"race-{tag}"; race.mkdir()
            kids = [subprocess.Popen([sys.executable, "-c", RACE, str(race)]) for i in range(6)]
            try:
                for k in kids: k.wait(30)
            except subprocess.TimeoutExpired: print("RESULT", tag, "race HUNG", flush=True); [k.kill() for k in kids]
            log = (rig.directory / f"{tag}.log").read_text(errors="replace")
            print("SWITCH", tag, "mounted with", {f for f in flags if "rdirplus" in f}, "answers", {w: log.count(f"ANSWER {w}") for w in ("EXIST", "OPEN")}, flush=True)
            for i in range(3):
                try: frontends.attributes({f"{tag}{i}": g.mount}); print("RESULT", tag, "attributes ok", flush=True)
                except Exception as e: print("RESULT", tag, "attributes FAILED", repr(e)[:400], flush=True)
            if not old:
                many = g.mount / f"many-{tag}"; many.mkdir()
                for i in range(2000): (many / f"f{i}").write_text("x")
                stat, plain, tree = [], [], []
                for i in range(4):
                    time.sleep(1.5); stat.append(timed(lambda: listing(many)))
                    time.sleep(1.5); plain.append(timed(lambda: os.listdir(many)))
                    time.sleep(1.5); tree.append(timed(lambda: subprocess.run(["/bin/ls", "-l", many], capture_output=True)))
                print("RESULT", tag, "2000 files: scandir+stat", stat, "listdir", plain, "ls -l", tree, flush=True)
            subprocess.run(["umount", str(g.mount)], capture_output=True, timeout=20); g.child.kill()
    for c in rig.children: c.kill()
    sys.stdout.flush(); os._exit(0)
P
python3 /tmp/probe.py 2>&1
