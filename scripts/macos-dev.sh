cat > /tmp/hang.py <<'P'
import sys, tempfile, time, os, subprocess, re, collections, threading
sys.path.insert(0, 'crates/append-fs/tests')
from rig import *
os.environ["RUST_LOG"] = "info,fuser=debug"
def sh(c): return subprocess.run(c, shell=True, capture_output=True, text=True).stdout
WORK = r"""
import ctypes, fcntl, os, sys, time
root, job, seconds = sys.argv[1], sys.argv[2], float(sys.argv[3])
libc = ctypes.CDLL(None, use_errno=True); end = time.time() + seconds; n = 0; errors = {}
print('ready', flush=True); sys.stdin.readline()
while time.time() < end:
    path = f"{root}/{int(time.time() * 5)}"
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        if job == 'attributes':
            if libc.setxattr(path.encode(), b'user.tag', b'value', 5, 0, 0): errors['set %d' % ctypes.get_errno()] = errors.get('set %d' % ctypes.get_errno(), 0) + 1
        elif job == 'flock':
            fcntl.flock(fd, fcntl.LOCK_EX); fcntl.flock(fd, fcntl.LOCK_UN)
        elif job == 'posix':
            fcntl.lockf(fd, fcntl.LOCK_EX); fcntl.lockf(fd, fcntl.LOCK_UN)
        elif job == 'drop':
            fcntl.flock(fd, fcntl.LOCK_EX)
        os.write(fd, b'line\n'); os.close(fd)
    except OSError as e: errors[str(e.errno)] = errors.get(str(e.errno), 0) + 1
    n += 1
print(n, errors, flush=True)
"""
def stacks(name):
    print("STACKS", name); print(sh(f"sudo spindump {name} 1 10 -noBinary -stdout 2>/dev/null | grep -E '^ *[*]? *[0-9]+ ' | cut -c1-130 | head -60"), flush=True)
def round_(rig, job, option):
    name = f"{job}-{option}"
    g = rig.gateway(name, "--apple-double", option[:-1])
    log = rig.directory / f"{name}.log"
    kids = [subprocess.Popen([sys.executable, "-c", WORK, str(g.mount), job, "25"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for i in range(8)]
    for k in kids: k.stdout.readline()
    for k in kids: k.stdin.write("\n"); k.stdin.flush()
    end = time.time() + 45
    while time.time() < end and any(k.poll() is None for k in kids): time.sleep(0.1)
    hung = any(k.poll() is None for k in kids)
    text = log.read_text(errors="replace").splitlines()
    kinds = collections.Counter(re.sub(r".*COMPOUND ", "", l) for l in text if "COMPOUND" in l and not l.endswith("status 0"))
    print("RESULT", name, "HUNG" if hung else "ok", [k.stdout.readline().strip() for k in kids if k.poll() is not None], flush=True)
    for k, n in kinds.most_common(12): print("   ", n, k)
    ended = collections.Counter(re.sub(r"[0-9]+ (of node [0-9]+ )?", "", l.split("NFSv4 ")[1]) for l in text if "had ended" in l)
    print("ENDED", dict(ended), flush=True)
    if hung:
        stacks("Python")
        bad = [i for i, l in enumerate(text) if "status 10025" in l]
        for i in bad[:2]: print("\n".join(text[max(0, i - 12):i + 4])); print("=====")
    print("KERNEL", name); print(sh("sudo dmesg | grep -io 'nfs[^<>]*' | cut -c1-120 | sed -E 's/^\\[[^]]*\\]: //; s/0x[0-9a-f]+//g; s/(inode|seqid) [0-9]+//' | sort | uniq -c | sort -rn | head -12"), flush=True)
    sh("sudo dmesg -c > /dev/null")
    before = time.time()
    try: print("UMOUNT", subprocess.run(["umount", str(g.mount)], capture_output=True, text=True, timeout=15), round(time.time() - before, 1), flush=True)
    except subprocess.TimeoutExpired:
        print("UMOUNT HUNG", flush=True); stacks("umount")
        print("\n".join(log.read_text(errors="replace").splitlines()[-12:]))
    g.child.kill()
    for k in kids: k.kill()
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    import frontends
    for turn in range(2):
        g = rig.gateway(f"count{turn}")
        try: frontends.counters({f"mount{turn}": g.mount}, 15); print("RESULT counters ok", [sum(int(x.read_text()) for x in (g.mount / f"counters-mount{turn}-{k}").iterdir()) for k in ("posix", "flock")], flush=True)
        except Exception as e: print("RESULT counters FAILED", repr(e)[:300], flush=True)
        for job, option in [("drop", "filter"), ("posix", "filter"), ("attributes", "filter"), ("attributes", "keep")]:
            round_(rig, f"{job}", option + str(turn))
    slow = []
    for i in range(30):
        g = rig.gateway(f"cycle{i}"); (g.mount / "file").write_text("x"); before = time.time()
        try: subprocess.run(["umount", str(g.mount)], capture_output=True, timeout=15)
        except subprocess.TimeoutExpired: print("UMOUNT HUNG", i, flush=True)
        slow.append(round(time.time() - before, 2)); g.child.kill()
    print("RESULT umounts", max(slow), slow, flush=True)
    for c in rig.children: c.kill()
    sys.stdout.flush(); os._exit(0)
P
sw_vers -productVersion; sysctl hw.ncpu
python3 /tmp/hang.py 2>&1
