#!/usr/bin/env python3
"""Tests for the deterministic nvmet-fix release asset and its verification."""
import hashlib
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import create_nvmet_release
import fetch_nvmet_fix

FILES = create_nvmet_release.FILES


def make_prefix(root):
    root.mkdir(parents=True)
    contents = {name: ('content-' + name).encode() for name in FILES}
    for name, data in contents.items():
        (root / name).write_bytes(data)
    return contents


def make_pin(prefix):
    contents = {name: (prefix / name).read_bytes() for name in FILES}
    files = {name: hashlib.sha256(data).hexdigest() for name, data in contents.items()}
    data = create_nvmet_release.asset_bytes(prefix)
    return {
        'schema_version': 1,
        'kind': 'nvmet-fix-release',
        'repository': 'Loris-EPFL/tidehunter-distributed',
        'release_tag': 'nvmet-fix-' + files['nvmet.ko'][:12],
        'asset': 'nvmet-fix-' + files['nvmet.ko'][:12] + '.zip',
        'asset_sha256': hashlib.sha256(data).hexdigest(),
        'url': 'https://example.invalid/asset.zip',
        'module_sha256': files['nvmet.ko'],
        'files': files,
    }


class NvmetReleaseTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.base = Path(self.directory.name)
        self.prefix = self.base / 'prefix'
        make_prefix(self.prefix)
        self.pin = make_pin(self.prefix)

    def tearDown(self):
        self.directory.cleanup()

    def test_asset_is_deterministic(self):
        self.assertEqual(create_nvmet_release.asset_bytes(self.prefix),
                         create_nvmet_release.asset_bytes(self.prefix))

    def test_verified_asset_extracts_exactly_the_four_files(self):
        data = create_nvmet_release.asset_bytes(self.prefix)
        output = self.base / 'output'
        files = fetch_nvmet_fix.extract(data, self.pin, output)
        self.assertEqual(set(files), set(FILES))
        self.assertEqual(sorted(path.name for path in output.iterdir()), sorted(FILES))

    def test_tampered_prefix_file_is_rejected(self):
        (self.prefix / 'source.json').write_bytes(b'changed')
        with self.assertRaises(ValueError):
            create_nvmet_release.verify_prefix(self.prefix, self.pin)

    def test_tampered_asset_is_rejected(self):
        data = bytearray(create_nvmet_release.asset_bytes(self.prefix))
        data[-1] ^= 1
        with self.assertRaises(ValueError):
            fetch_nvmet_fix.extract(bytes(data), self.pin, self.base / 'output')

    def test_extra_member_is_rejected(self):
        buffer = __import__('io').BytesIO()
        with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_STORED) as archive:
            for name in FILES:
                archive.writestr(name, (self.prefix / name).read_bytes())
            archive.writestr('extra.txt', b'x')
        pin = dict(self.pin, asset_sha256=hashlib.sha256(buffer.getvalue()).hexdigest())
        with self.assertRaises(ValueError):
            fetch_nvmet_fix.extract(buffer.getvalue(), pin, self.base / 'output')

    def test_non_empty_output_is_rejected(self):
        output = self.base / 'output'
        output.mkdir()
        (output / 'keep').write_text('x')
        data = create_nvmet_release.asset_bytes(self.prefix)
        with self.assertRaises(ValueError):
            fetch_nvmet_fix.extract(data, self.pin, output)

    def test_tracked_pin_matches_the_release_asset(self):
        pin = json.loads((Path(fetch_nvmet_fix.PIN_PATH)).read_text())
        self.assertEqual(tuple(sorted(pin['files'])), tuple(sorted(FILES)))
        self.assertEqual(pin['url'], 'https://github.com/%s/releases/download/%s/%s' % (
            pin['repository'], pin['release_tag'], pin['asset']))
        self.assertEqual(pin['module_sha256'],
                         '5ba7b96c3b232e7fc0d1200b674d6210324d87ed406f8b51f4b323609ccc233a')
        self.assertEqual(pin['release_tag'], 'nvmet-fix-' + pin['module_sha256'][:12])


if __name__ == '__main__':
    unittest.main()
