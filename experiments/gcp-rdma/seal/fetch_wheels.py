#!/usr/bin/env python3
"""Download the pinned PyYAML preparation wheels and verify every digest.

CI cannot reach the workstation wheel directory. This command reads the pin in
preparation-wheels.json, resolves each exact file name from the public PyPI
JSON index, downloads it, and verifies the pinned SHA-256. The seal then copies
the verified wheels inside the artifact.

  fetch_wheels.py --output <directory>
"""
import argparse
import hashlib
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

SEAL_ROOT = Path(__file__).resolve().parent
PIN_PATH = SEAL_ROOT / 'preparation-wheels.json'
INDEX = 'https://pypi.org/pypi/PyYAML/6.0.2/json'
MAX_WHEEL_BYTES = 16 << 20


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def read_url(url, attempts=3):
    error = None
    for _ in range(attempts):
        request = urllib.request.Request(url, headers={'User-Agent': 'tidehunter-seal'})
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                if response.status != 200:
                    raise ValueError('HTTP status: %d' % response.status)
                return response.read(MAX_WHEEL_BYTES + 1)
        except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError) as exc:
            error = exc
    raise RuntimeError('download failed for %s: %s' % (url, error)) from error


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--pin', type=Path, default=PIN_PATH)
    args = parser.parse_args(argv)
    pin = json.loads(args.pin.read_text())
    if pin.get('kind') != 'seal-preparation-wheels' or pin.get('schema_version') != 1:
        raise SystemExit('invalid preparation wheel pin')
    index = json.loads(read_url(INDEX).decode())
    available = {entry['filename']: entry for entry in index['urls']}
    output = args.output
    if output.exists() and any(output.iterdir()):
        raise SystemExit('output directory must be absent or empty: %s' % output)
    output.mkdir(parents=True, exist_ok=True)
    for name, digest in sorted(pin['files'].items()):
        entry = available.get(name)
        if entry is None or entry.get('packagetype') != 'bdist_wheel':
            raise SystemExit('pinned wheel is not on PyPI: ' + name)
        if entry.get('digests', {}).get('sha256') != digest:
            raise SystemExit('PyPI wheel digest differs from the pin: ' + name)
        data = read_url(entry['url'])
        if len(data) > MAX_WHEEL_BYTES or sha256(data) != digest:
            raise SystemExit('downloaded wheel digest differs from the pin: ' + name)
        (output / name).write_bytes(data)
    print(json.dumps({'output': str(output.resolve()),
                      'files': {name: digest for name, digest in sorted(pin['files'].items())}},
                     indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
