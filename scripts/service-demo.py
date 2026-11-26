#!/usr/bin/env python3
"""Exercise the full direct-S3 append path and an unsafe wire mutation."""
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent.parent
TOOL = ROOT / ".tools/bin/verify-local"
RUNS = 64
STEPS = 320


def run(stage, args, expected_code, expected_outcome):
    command = subprocess.run([TOOL, *map(str, args)], cwd=ROOT, text=True,
                             capture_output=True, timeout=120)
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
    out = Path(tempfile.mkdtemp(dir=ROOT / ".verify", prefix="service-"))
    baseline = run(
        "full-service",
        ["run", "verify.service.json", "--out", out / "correct",
         "--runs", RUNS, "--steps", STEPS, "--seconds", 90, "--seed", 0],
        0, "NO_FAILURE_WITHIN_BOUNDS",
    )
    coverage = json.loads(Path(baseline["campaign"]).read_text())
    if ((baseline["runs"], baseline["replays"]) != (RUNS, RUNS)
            or any(trace["stop"] != "terminal" for trace in coverage["runs"])
            or any(coverage["properties"][prop] != {"evaluations": RUNS, "failures": 0}
                   for prop in ("append.service.linearizable", "append.service.durable"))):
        raise SystemExit("campaign did not check every complete history")

    mutant_manifest = "verify.service-mutant.json"
    mutant = run(
        "missing-cas",
        ["run", mutant_manifest, "--out", out / "mutant",
         "--runs", 16, "--steps", STEPS, "--seconds", 45, "--seed", 0],
        1, "FOUND",
    )
    failure = mutant["failure"]
    if (failure["property"], failure["signature"]) != (
        "append.service.linearizable", "no_sequential_append_history",
    ):
        raise SystemExit("wire mutation did not violate the sequential contract")
    replay = run("replay-counterexample",
                 ["replay", mutant_manifest, mutant["artifacts"]["failure"]],
                 1, "FOUND")
    if replay["replay_match"] is not True or replay["failure"] != failure:
        raise SystemExit("counterexample did not replay exactly")
    print(json.dumps({"outcome": "PASS", "evidence": str(out)}, separators=(",", ":")))


if __name__ == "__main__":
    main()
