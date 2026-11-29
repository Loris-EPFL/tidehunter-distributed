#!/usr/bin/env python3
"""Download and verify the pinned nvmet-fix release asset.

CI cannot reach the workstation-only nvmet module. The module lives as a public
GitHub release asset. This command downloads the pinned asset, verifies its
digest and the digest of all four files, and writes a prefix that contains
exactly those four files. seal.sh admits that prefix again through the tracked
nvmet fix validator.

  fetch_nvmet_fix.py --output <prefix>

The pin file is nvmet-fix-release.json in this directory. No credentials are
needed: the repository and the release are public.
"""
import argparse
import hashlib
import io
import json
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

SEAL_ROOT = Path(__file__).resolve().parent
PIN_PATH = SEAL_ROOT / 'nvmet-fix-release.json'
FILES = ('nvmet.ko', 'abi-admission.json', 'source.json', 'partial-nowait-read.patch')
MAX_ASSET_BYTES = 64 << 20


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def load_pin(path=PIN_PATH):
    pin = json.loads(Path(path).read_text())
    if pin.get('kind') != 'nvmet-fix-release' or pin.get('schema_version') != 1:
        raise ValueError('invalid nvmet-fix release pin')
    if set(pin.get('files', {})) != set(FILES):
        raise ValueError('pin does not describe the four admitted files')
    if not str(pin.get('url', '')).startswith('https://'):
        raise ValueError('pin URL must use https')
    return pin


def download_with_gh(pin):
    """Use the authenticated gh client first; it also works before a public release."""
    if not shutil.which('gh'):
        return None
    with tempfile.TemporaryDirectory() as directory:
        process = subprocess.run(['gh', 'release', 'download', pin['release_tag'],
                                  '--repo', pin['repository'], '--pattern', pin['asset'],
                                  '--dir', directory], capture_output=True, text=True)
        if process.returncode:
            return None
        path = Path(directory) / pin['asset']
        if not path.is_file():
            return None
        return path.read_bytes()


def download(url, attempts=3):
    error = None
    for _ in range(attempts):
        request = urllib.request.Request(url, headers={'User-Agent': 'tidehunter-seal'})
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                if response.status != 200:
                    raise ValueError('release asset HTTP status: %d' % response.status)
                data = response.read(MAX_ASSET_BYTES + 1)
            if len(data) > MAX_ASSET_BYTES:
                raise ValueError('release asset exceeds the size bound')
            return data
        except (urllib.error.URLError, TimeoutError, ConnectionError, ValueError) as exc:
            error = exc
    raise RuntimeError('release asset download failed: %s' % error) from error


def extract(data, pin, output):
    if sha256_bytes(data) != pin['asset_sha256']:
        raise ValueError('release asset digest differs from the pin')
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        names = archive.namelist()
        if sorted(names) != sorted(FILES):
            raise ValueError('release asset must contain exactly the four pinned files')
        contents = {}
        for name in FILES:
            if name.startswith('/') or '..' in Path(name).parts:
                raise ValueError('unsafe release asset member: ' + name)
            info = archive.getinfo(name)
            if info.is_dir():
                raise ValueError('release asset member is a directory: ' + name)
            contents[name] = archive.read(name)
    for name in FILES:
        if sha256_bytes(contents[name]) != pin['files'][name]:
            raise ValueError('release asset file digest differs from the pin: ' + name)
    if sha256_bytes(contents['nvmet.ko']) != pin['module_sha256']:
        raise ValueError('release asset module digest differs from the pin')
    output = Path(output)
    if output.exists() and any(output.iterdir()):
        raise ValueError('output prefix must be absent or empty: ' + str(output))
    output.mkdir(parents=True, exist_ok=True)
    for name in FILES:
        (output / name).write_bytes(contents[name])
    return {name: sha256_bytes(contents[name]) for name in FILES}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--pin', type=Path, default=PIN_PATH)
    args = parser.parse_args(argv)
    pin = load_pin(args.pin)
    data = download_with_gh(pin)
    if data is None:
        data = download(pin['url'])
    files = extract(data, pin, args.output)
    print(json.dumps({'asset': pin['asset'], 'asset_sha256': pin['asset_sha256'],
                      'files': files, 'module_sha256': files['nvmet.ko'],
                      'output': str(args.output.resolve())}, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
