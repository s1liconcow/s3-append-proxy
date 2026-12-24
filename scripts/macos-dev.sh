cat > /tmp/hang.py <<'P'
import sys, tempfile, time, os, subprocess, re, collections
sys.path.insert(0, 'crates/append-fs/tests')
import benchmark as b
from rig import *
os.environ["RUST_LOG"] = "info,fuser=debug"
def sh(c): return subprocess.run(c, shell=True, capture_output=True, text=True).stdout
def go(root, count):
    kids = [subprocess.Popen([sys.executable, "-c", b.WORKER, root, "append", str(i), str(count), "100"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for i in range(8)]
    for k in kids: k.stdout.readline()
    t = time.time()
    for k in kids: k.stdin.write("\n"); k.stdin.flush()
    while time.time() - t < 25:
        if all(k.poll() is not None for k in kids):
            return time.time() - t, [k.returncode for k in kids]
        time.sleep(0.02)
    return None, kids
with tempfile.TemporaryDirectory() as d:
    rig = Rig(d)
    g = rig.gateway("first")
    log = rig.directory / "first.log"
    if not log.exists(): print(sh(f"ls -la {rig.directory}"))
    end = time.time() + 240; rounds = 0; hung = False
    while time.time() < end and not hung:
        os.makedirs(f"{g.mount}/r{rounds}")
        seconds, codes = go(f"{g.mount}/r{rounds}", 100)
        rounds += 1
        if seconds is None or any(codes):
            hung = True
            print("HANG round", rounds, seconds, "at", time.strftime("%H:%M:%S", time.gmtime()), flush=True)
            print(sh("nfsstat -m"))
            print("KERNEL"); print(sh("sudo dmesg | grep -i nfs | tail -80"))
            text = log.read_text(errors="replace").splitlines()
            bad = [i for i, l in enumerate(text) if "COMPOUND" in l and "status 0" not in l and "Status(0)" not in l and "status OK" not in l.upper()]
            print(len(text), "lines,", len(bad), "not ok")
            kinds = collections.Counter(re.sub(r".*COMPOUND ", "", text[i]) for i in bad)
            for k, n in kinds.most_common(20): print(n, k)
            for i in bad[-3:]: print("\n".join(text[max(0, i - 40):i + 40])); print("=====")
            print("LAST"); print("\n".join(text[-60:]))
            print(sh(f"sample {g.child.pid} 1 2>/dev/null | head -150"))
        elif rounds % 20 == 1: print(rounds, round(seconds, 2), flush=True)
    print("ROUNDS", rounds, "hung", hung, flush=True)
    print("KERNEL"); print(sh("sudo dmesg | grep -i nfs | tail -30"))
    if not hung:
        text = log.read_text(errors="replace").splitlines()
        kinds = collections.Counter(re.sub(r".*COMPOUND ", "", l) for l in text if "COMPOUND" in l)
        for k, n in kinds.most_common(40): print(n, k)
    sys.stdout.flush()
    for c in rig.children: c.kill()
    os._exit(0)
P
sw_vers -productVersion; sysctl hw.ncpu
python3 /tmp/hang.py 2>&1
