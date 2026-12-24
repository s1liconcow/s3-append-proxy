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
PROBE = r"""
import fcntl, os, sys, time, datetime
root, kind, seconds, truth = sys.argv[1], sys.argv[2], float(sys.argv[3]), sys.argv[4]
take = {'posix': fcntl.lockf, 'flock': fcntl.flock}[kind]
end = time.time() + seconds; rounds = 0; bad = []
def now(): return datetime.datetime.now(datetime.timezone.utc).strftime('%H:%M:%S.%f')
while time.time() < end:
    name = str(int(time.time() * 5))
    file = os.open(f"{root}/{name}", os.O_RDWR | os.O_CREAT)
    asked = now(); take(file, fcntl.LOCK_EX); got = now()
    alone = True
    try: guard = os.open(f"{truth}/{name}.guard", os.O_CREAT | os.O_EXCL | os.O_RDWR); os.write(guard, str(os.getpid()).encode()); os.close(guard)
    except FileExistsError: alone = False
    size = os.fstat(file).st_size; data = os.pread(file, 20, 0)
    try: want = open(f"{truth}/{name}").read()
    except FileNotFoundError: want = ''
    if not alone or data.decode() != want: bad.append((os.getpid(), name, asked, got, 'alone' if alone else 'NOT ALONE', data.decode(), size, want))
    count = str(int(want or 0) + 1)
    os.pwrite(file, count.encode(), 0)
    with open(f"{truth}/{name}", 'w') as t: t.write(count)
    if alone: os.unlink(f"{truth}/{name}.guard")
    if rounds % 2: take(file, fcntl.LOCK_UN)
    os.close(file); rounds += 1
print(rounds, bad[:3], len(bad))
"""
def probe(rig, turn):
    name = f"probe{turn}"; g = rig.gateway(name)
    for kind in ("flock", "posix"):
        (g.mount / f"{name}-{kind}").mkdir(); truth = rig.directory / f"{name}-{kind}-truth"; truth.mkdir()
        kids = [subprocess.Popen([sys.executable, "-c", PROBE, str(g.mount / f"{name}-{kind}"), kind, "20", str(truth)], stdout=subprocess.PIPE, text=True) for i in range(8)]
        out = [k.communicate(timeout=70)[0].strip() for k in kids]
        print("RESULT", name, kind, "ok" if all(o.endswith(" 0") for o in out) else "BAD", flush=True)
        for o in out: print("   ", o)
        import ast
        first = sorted((x for o in out for x in ast.literal_eval(o[o.index("["):o.rindex("]") + 1])), key=lambda x: x[3])
        if first:
            at = first[0][3]; t = float(at[6:]) + 60 * int(at[3:5])
            for l in (rig.directory / f"{name}.log").read_text(errors="replace").splitlines():
                l = re.sub(r"\x1b\[[0-9;]*m", "", l); m = re.search(r"T\d\d:(\d\d):([\d.]+)Z", l)
                if m and -0.03 < float(m[2]) + 60 * int(m[1]) - t < 0.01: print("LOG", l[14:27], re.sub(r"ino 0x0+", "ino ", l[28:])[:190])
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
        try: probe(rig, turn)
        except Exception as e: print("RESULT probe FAILED", repr(e)[:300], flush=True)
        g = rig.gateway(f"count{turn}")
        try: frontends.counters({f"mount{turn}": g.mount}, 15); print("RESULT counters ok", [sum(int(x.read_text()) for x in (g.mount / f"counters-mount{turn}-{k}").iterdir()) for k in ("posix", "flock")], flush=True)
        except Exception as e: print("RESULT counters FAILED", repr(e)[:300], flush=True)
        for job, option in [("drop", "filter"), ("attributes", "filter")]:
            round_(rig, f"{job}", option + str(turn))
    slow = []
    for i in range(20):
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
