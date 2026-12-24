#!/usr/bin/env python3
"""Exercise the shared S3 WAL under faults, crashes and an unsafe storage mutation."""
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent.parent
TOOL = ROOT / ".tools/bin/verify-local"
RUNS = 384
BOUNDS = ["--steps", 900, "--timeout", 10, "--seed", 0, "--max-output-bytes", 16 << 20]
PROPERTIES = ("append.wal.linearizable", "append.wal.durable", "append.wal.collection_safe")


def run(stage, args, expected_code, expected_outcome):
    command = subprocess.run([TOOL, *map(str, args)], cwd=ROOT, text=True,
                             capture_output=True, timeout=260)
    try:
        result = json.loads(command.stdout)
    except ValueError as error:
        raise SystemExit(command.stderr or command.stdout or str(error)) from error
    print(json.dumps({"stage": stage, **result}, separators=(",", ":")), flush=True)
    if command.returncode != expected_code or result["outcome"] != expected_outcome:
        raise SystemExit(f"{stage} returned unexpected verdict (exit {command.returncode})")
    return result


def main():
    (ROOT / ".verify").mkdir(exist_ok=True)
    out = Path(tempfile.mkdtemp(dir=ROOT / ".verify", prefix="wal-"))
    clean = run("shared-wal", ["run", "verify.wal.json", "--out", out / "correct",
                               "--runs", RUNS, "--seconds", 240, *BOUNDS],
                0, "NO_FAILURE_WITHIN_BOUNDS")
    coverage = json.loads(Path(clean["campaign"]).read_text())
    if ((clean["runs"], clean["replays"]) != (RUNS, RUNS)
            or any(trace["stop"] != "terminal" for trace in coverage["runs"])
            or coverage["properties"]["append.wal.linearizable"]
            != {"evaluations": RUNS, "failures": 0}):
        raise SystemExit("campaign did not check every complete history")

    manifest = "verify.wal-mutant.json"
    mutant = run("unconditional-root", ["run", manifest, "--out", out / "mutant",
                                        "--runs", 16, "--seconds", 45, *BOUNDS], 1, "FOUND")
    failure = mutant["failure"]
    if failure["property"] not in PROPERTIES:
        raise SystemExit("storage mutation did not violate the WAL contract")
    replay = run("replay-counterexample",
                 ["replay", manifest, mutant["artifacts"]["failure"]], 1, "FOUND")
    if replay["replay_match"] is not True or replay["failure"] != failure:
        raise SystemExit("counterexample did not replay exactly")
    print(json.dumps({"outcome": "PASS", "evidence": str(out)}, separators=(",", ":")))


if __name__ == "__main__":
    main()
