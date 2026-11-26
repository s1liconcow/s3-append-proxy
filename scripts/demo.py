#!/usr/bin/env python3
"""Reproducible bounded verifier demonstration; every expected verdict is checked."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--skip-build', action='store_true')
    parser.add_argument('--out', type=Path, help='New evidence directory (default: unique .verify/demo-* directory)')
    args = parser.parse_args()
    if not args.skip_build:
        subprocess.run(['cargo', 'build', '--release', '--workspace', '--locked'], cwd=ROOT, check=True)
    installed = subprocess.run([sys.executable, str(ROOT / 'scripts/install-verifier.py')],
                               cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True)
    tool = json.loads(installed.stdout)
    if args.out:
        out = args.out.resolve()
        out.mkdir(parents=True, exist_ok=False)
    else:
        (ROOT / '.verify').mkdir(exist_ok=True)
        out = Path(tempfile.mkdtemp(prefix='demo-', dir=ROOT / '.verify'))
    executable = tool['executable']
    print(json.dumps({'stage':'verifier', **tool}, separators=(',', ':')), flush=True)
    results = {'toolchain':tool}

    def invoke(label, arguments, expected, code=0):
        completed = subprocess.run([executable, *map(str, arguments)], cwd=ROOT,
                                   capture_output=True, text=True, timeout=150)
        if len(completed.stdout) > 12 * 1024:
            raise AssertionError(f'{label}: exceeded compact-output budget')
        response = json.loads(completed.stdout)
        assert completed.returncode == code and response['outcome'] == expected, {
            'label':label, 'exit':completed.returncode, 'response':response,
            'stderr':completed.stderr[-2048:]
        }
        results[label] = response
        print(json.dumps({'stage':label, **response}, separators=(',', ':')), flush=True)
        return response

    invoke('doctor', ['doctor', 'verify.append.json'], 'READY')
    found = invoke('mutant', ['run', 'verify.append-mutant.json', '--out', out / 'mutant',
        '--runs', 100, '--steps', 100, '--seconds', 30, '--seed', 1], 'FOUND', 1)
    failure = found['artifacts']['failure']
    invoke('replay', ['replay', 'verify.append-mutant.json', failure], 'FOUND', 1)
    minimized = out / 'minimized.json'
    invoke('shrink', ['shrink', 'verify.append-mutant.json', failure, '--out', minimized,
        '--attempts', 250, '--seconds', 30], 'FOUND', 1)
    invoke('regression', ['regression', 'verify.append.json', minimized,
        '--out', out / 'regression.json'], 'NO_FAILURE_WITHIN_BOUNDS')
    invoke('correct', ['run', 'verify.append.json', '--out', out / 'correct',
        '--runs', 100, '--steps', 100, '--seconds', 60, '--seed', 1], 'NO_FAILURE_WITHIN_BOUNDS')
    (out / 'summary.json').write_text(json.dumps(results, indent=2) + '\n')
    print(json.dumps({'outcome':'PASS', 'summary':str(out / 'summary.json')}, separators=(',', ':')))


if __name__ == '__main__':
    main()
