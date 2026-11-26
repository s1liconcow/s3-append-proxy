#!/usr/bin/env python3
"""Run the local-tier regression, seeded fault checks, and production Raft campaign."""
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent.parent
TOOL = ROOT / '.tools/bin/verify-local'
REGRESSION = ROOT / 'verification/evidence/tier/corrupt-payload-minimized.json'


def run(args, outcome, code=0, signature=None):
    completed = subprocess.run([TOOL, *map(str, args)], cwd=ROOT, capture_output=True,
                               text=True, timeout=320)
    try:
        result = json.loads(completed.stdout)
    except ValueError as error:
        raise SystemExit(completed.stderr or completed.stdout or str(error)) from error
    print(json.dumps(result, separators=(',', ':')), flush=True)
    if (completed.returncode != code or result.get('outcome') != outcome
            or (signature is not None and result.get('failure', {}).get('signature') != signature)):
        raise SystemExit(f'unexpected verification result for {args[0]} (exit {completed.returncode})')
    return result


def main():
    (ROOT / '.verify').mkdir(exist_ok=True)
    out = Path(tempfile.mkdtemp(dir=ROOT / '.verify', prefix='tier-'))
    regression = run(['regression', 'verify.tier.json', REGRESSION,
                      '--out', out / 'corrupt-payload-regression.json'], 'NO_FAILURE_WITHIN_BOUNDS')
    for mutant, signature in [('stale-read', 'read-without-valid-quorum'),
                              ('unconfirmed-eviction', 'evicted-before-confirmed-archive')]:
        run(['run', f'verify.tier-{mutant}.json', '--out', out / mutant,
             '--runs', 40, '--steps', 100, '--seconds', 45, '--seed', 1], 'FOUND', 1, signature)
    campaign = run(['run', 'verify.tier.json', '--out', out / 'correct',
                    '--runs', 120, '--steps', 120, '--seconds', 300, '--seed', 1],
                   'NO_FAILURE_WITHIN_BOUNDS')
    if (regression.get('candidate_replayed') is not True
            or (campaign.get('runs'), campaign.get('replays'), campaign.get('actions')) != (120, 120, 14400)):
        raise SystemExit('verification did not complete the retained tape or requested campaign')
    with Path(campaign['campaign']).open() as handle:
        coverage = json.load(handle)
    if 'memory_archive_recovery' not in coverage['witnesses']:
        raise SystemExit('campaign missed memory archive recovery')
    print(json.dumps({'outcome': 'PASS', 'evidence': str(out)}, separators=(',', ':')))


if __name__ == '__main__':
    main()
