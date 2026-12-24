#!/usr/bin/env python3
"""Build the pinned nvmet-fix release asset and create the public release.

The four admitted files are packaged in a deterministic ZIP (stored entries,
fixed timestamps and modes) so the asset digest in nvmet-fix-release.json can be
pinned before the release exists. CI downloads that asset and verifies the
asset digest and every file digest before it uses the prefix.

  create_nvmet_release.py --prefix <local prefix> --print
  create_nvmet_release.py --prefix <local prefix> --create

--print writes nothing remote. --create needs an authenticated gh client and
fails when the release tag already exists.
"""
import argparse
import hashlib
import io
import json
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

SEAL_ROOT = Path(__file__).resolve().parent
PIN_PATH = SEAL_ROOT / 'nvmet-fix-release.json'
FILES = ('nvmet.ko', 'abi-admission.json', 'source.json', 'partial-nowait-read.patch')


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path):
    return sha256_bytes(Path(path).read_bytes())


def asset_bytes(prefix):
    prefix = Path(prefix)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_STORED) as archive:
        for name in FILES:
            path = prefix / name
            if path.is_symlink() or not path.is_file():
                raise ValueError('prefix entry must be a regular file: ' + name)
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_STORED
            info.create_system = 3
            info.external_attr = 0o644 << 16
            archive.writestr(info, path.read_bytes())
    return buffer.getvalue()


def load_pin(path=PIN_PATH):
    pin = json.loads(Path(path).read_text())
    if pin.get('kind') != 'nvmet-fix-release' or pin.get('schema_version') != 1:
        raise ValueError('invalid nvmet-fix release pin')
    if tuple(sorted(pin.get('files', {}))) != tuple(sorted(FILES)):
        raise ValueError('pin does not describe the four admitted files')
    return pin


def verify_prefix(prefix, pin):
    observed = {}
    for name in FILES:
        path = Path(prefix) / name
        if path.is_symlink() or not path.is_file():
            raise ValueError('missing regular prefix file: ' + name)
        observed[name] = sha256_file(path)
    if observed != pin['files']:
        raise ValueError('prefix file digests differ from the pin')
    if observed['nvmet.ko'] != pin['module_sha256']:
        raise ValueError('module digest differs from the pin')
    data = asset_bytes(prefix)
    digest = sha256_bytes(data)
    if digest != pin['asset_sha256']:
        raise ValueError('release asset digest differs from the pin: ' + digest)
    return data, digest, observed


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prefix', type=Path, required=True)
    parser.add_argument('--pin', type=Path, default=PIN_PATH)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--print', action='store_true', help='print the asset digest and pin body')
    action.add_argument('--create', action='store_true', help='create the public GitHub release')
    parser.add_argument('--repository')
    parser.add_argument('--tag')
    args = parser.parse_args(argv)
    pin = load_pin(args.pin)
    repository = args.repository or pin['repository']
    tag = args.tag or pin['release_tag']
    data, digest, observed = verify_prefix(args.prefix, pin)
    if args.print:
        print(json.dumps({'asset': pin['asset'], 'asset_sha256': digest,
                          'files': observed, 'tag': tag}, indent=2, sort_keys=True))
        return 0
    with tempfile.TemporaryDirectory() as directory:
        asset = Path(directory) / pin['asset']
        asset.write_bytes(data)
        command = ['gh', 'release', 'create', tag, str(asset), '--repo', repository,
                   '--title', 'Pinned nvmet fix ' + pin['module_sha256'][:12],
                   '--notes', ('Pinned guest-ABI nvmet module and its offline ABI admission '
                               'for the KV campaign seal. Four files. Do not rebuild.')]
        subprocess.run(command, check=True)
    print(json.dumps({'created': tag, 'asset': pin['asset'], 'sha256': digest},
                     indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
