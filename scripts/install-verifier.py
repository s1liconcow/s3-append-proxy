#!/usr/bin/env python3
"""Install the immutable verification-tool revision into this checkout's .tools."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
CONFIG = ROOT / 'verification/toolchain.json'
TOOLS = ROOT / '.tools'
RECEIPT = TOOLS / 'verify-local-install.json'


def digest(path):
    checksum = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(65536), b''):
            checksum.update(chunk)
    return checksum.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--force', action='store_true', help='Reinstall the pinned tool even when the receipt matches')
    args = parser.parse_args()
    config = json.loads(CONFIG.read_text())
    if (config.get('version') != 1
            or config.get('repository') != 'https://github.com/s1liconcow/verify-local'
            or not re.fullmatch(r'[0-9a-f]{40}', config.get('revision', ''))
            or config.get('package') != 'verify-local'
            or config.get('binary') != 'verify-local'):
        raise SystemExit('Invalid pinned verifier toolchain configuration')
    executable = TOOLS / 'bin' / config['binary']
    cached = None
    try:
        cached = json.loads(RECEIPT.read_text())
    except (OSError, ValueError):
        pass
    if (not args.force and executable.is_file() and os.access(executable, os.X_OK)
            and cached is not None and cached.get('source') == config
            and cached.get('sha256') == digest(executable)):
        result = {'outcome':'READY', 'cached':True, 'executable':str(executable), **cached}
    else:
        cargo = shutil.which('cargo')
        if cargo is None:
            candidate = Path.home() / '.cargo/bin/cargo'
            if candidate.is_file():
                cargo = str(candidate)
        if cargo is None:
            raise SystemExit('Cargo is required to install the pinned verifier')
        # Keep Cargo install artifacts separate across source revisions.
        target = ROOT / 'target' / 'verifier' / config['revision']
        subprocess.run([
            cargo, 'install', '--git', config['repository'], '--rev', config['revision'],
            '--locked', '--root', str(TOOLS), '--target-dir', str(target),
            '--force', config['package'],
        ], cwd=ROOT, check=True, stdout=sys.stderr, stderr=sys.stderr)
        receipt = {'source':config, 'sha256':digest(executable)}
        TOOLS.mkdir(exist_ok=True)
        with tempfile.NamedTemporaryFile(mode='w', dir=TOOLS, delete=False) as stream:
            stream.write(json.dumps(receipt, indent=2) + '\n')
            temporary = Path(stream.name)
        temporary.replace(RECEIPT)
        result = {'outcome':'READY', 'cached':False, 'executable':str(executable), **receipt}
    print(json.dumps(result, separators=(',', ':')))


if __name__ == '__main__':
    main()
