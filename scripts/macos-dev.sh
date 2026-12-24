cat > /tmp/probe.py <<'P'
import sys, tempfile, os, subprocess, re, collections, ast
sys.path.insert(0, 'crates/append-fs/tests')
from rig import *
os.environ["RUST_LOG"] = "info,fuser=debug"
# mode: close = lock and close it; keep = lock it and never close; held = one more open of the
# file stays for the whole run, but the locked one is closed
CHILD = r"""
import fcntl, os, resource, sys, time
root, kind, mode, seconds, truth = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4]), sys.argv[5]
resource.setrlimit(resource.RLIMIT_NOFILE, (8000, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))
take = {'posix': fcntl.lockf, 'flock': fcntl.flock}[kind]
end = time.time() + seconds; rounds = 0; bad = 0; kept = []; extra = {}
while time.time() < end:
    name = str(int(time.time() * 5))
    if mode == 'held' and name not in extra: extra[name] = os.open(f"{root}/{name}", os.O_RDWR | os.O_CREAT)
    file = os.open(f"{root}/{name}", os.O_RDWR | os.O_CREAT)
    take(file, fcntl.LOCK_EX)
    try: os.close(os.open(f"{truth}/{name}", os.O_CREAT | os.O_EXCL)); alone = True
    except FileExistsError: alone = False; bad += 1
    time.sleep(0.0005)
    if alone: os.unlink(f"{truth}/{name}")
    if mode == 'keep' or rounds % 2: take(file, fcntl.LOCK_UN)
    if mode == 'keep': kept.append(file)
    else: os.close(file)
    rounds += 1
print((os.getpid(), rounds, bad))
"""
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    for turn in range(2):
        for kind, mode in (("flock", "close"), ("flock", "keep"), ("flock", "held"), ("posix", "close")):
            name = f"{kind}-{mode}{turn}"; g = rig.gateway(name)
            truth = rig.directory / f"{name}-truth"; truth.mkdir()
            kids = [subprocess.Popen([sys.executable, "-c", CHILD, str(g.mount), kind, mode, "15", str(truth)], stdout=subprocess.PIPE, text=True) for i in range(8)]
            try: out = [ast.literal_eval(k.communicate(timeout=60)[0]) for k in kids]
            except Exception as e:
                print("RESULT", name, "FAILED", repr(e)[:200], flush=True); [k.kill() for k in kids]; continue
            granted = collections.Counter()
            for l in open(rig.directory / f"{name}.log", errors="replace"):
                m = re.search(r"GRANTED Some\(\[(\d+), (\d+), (\d+), (\d+)\]\)", l)
                if m: granted[int.from_bytes(bytes(map(int, m.groups())), "big")] += 1
            print("RESULT", name, "rounds", sum(r for _, r, _ in out), "not alone", sum(b for _, _, b in out), "granted", sum(granted.values()), "wrong process", sum(abs(granted[p] - r) for p, r, _ in out) // 2, flush=True)
            print("    pid: rounds, granted", {p: (r, granted[p]) for p, r, _ in out}, flush=True)
            subprocess.run(["umount", str(g.mount)], capture_output=True, timeout=20); g.child.kill()
    for c in rig.children: c.kill()
    sys.stdout.flush(); os._exit(0)
P
sw_vers -productVersion 2>/dev/null
python3 /tmp/probe.py 2>&1
