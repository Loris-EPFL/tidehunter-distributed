#!/usr/bin/env python3
"""Tests for fetch_seal.py digest verification and path rewriting."""
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import assemble_artifact
import fetch_seal

REVISION = 'a' * 40


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def sha(data):
    return hashlib.sha256(data).hexdigest()


ALL_CAMPAIGNS = ('five-owner', 'perf', 'native-twin')


def make_seal(root, engine, campaigns=ALL_CAMPAIGNS):
    """Minimal seal tree that satisfies every digest binding."""
    package = root / 'package'
    (package / 'runtime').mkdir(parents=True)
    (package / 'bundle.tar.gz').write_bytes(b'bundle')
    (package / 'runtime/kv-research').write_bytes(b'binary')
    (package / 'source.zip').write_bytes(b'source')
    (package / 'build.json').write_text(json.dumps({'source': str(engine / 'build')}) + '\n')
    manifest = {
        'features': ['valkey-rdma'],
        'binary_sha256': sha(b'binary'),
        'build_profile': None,
        'files': {},
    }
    write(package / 'manifest.json', manifest)
    receipt = {
        'archive_path': str(package / 'bundle.tar.gz'),
        'sha256': sha(b'bundle'),
        'source_sha256': sha(b'source'),
        'source_revision': REVISION,
        'binary_sha256': sha(b'binary'),
        'binary_blake2b512': hashlib.blake2b(b'binary').hexdigest(),
        'manifest_sha256': sha((package / 'manifest.json').read_bytes()),
        'abi': {'version_requirements': {'GLIBC': ['2.17', '2.34']}},
        'nvmet_fix': {'module_sha256': 'b' * 64},
    }
    write(root / 'package-receipt.json', receipt)
    gate = {
        'admit_package_full': 'pass',
        'features': ['valkey-rdma'],
        'runtime_abi_max_glibc': '2.34',
        'runtime': {},
        'static_dependencies': {},
        'proof': {'manifest_sha256': receipt['manifest_sha256'],
                  'binary_sha256': receipt['binary_sha256']},
    }
    write(root / 'full-profile-gate.json', gate)
    (root / 'full-profile-ldd.txt').write_text('ok\n')
    (root / 'fabric/lib').mkdir(parents=True)
    (root / 'fabric/lib/libfabric.so.1.32.0').write_bytes(b'fabric')
    (root / 'fabric/lib/libfabric.so.1').symlink_to('libfabric.so.1.32.0')
    sealed = {}
    for name in campaigns:
        spec = {'suite': 'kv', 'name': name}
        write(root / 'campaigns' / name / 'package-root/spec.json', spec)
        ids = [name + '-one', name + '-two']
        plan = {'matrix_sha256': sha((name + '-matrix').encode()), 'ids': ids}
        write(root / ('dry-run-' + name + '.json'), plan)
        sealed[name] = {
            'cell_count': len(ids),
            'matrix_sha256': plan['matrix_sha256'],
            'spec_sha256': fetch_seal.canonical(spec),
            'ids_sha256': fetch_seal.ids_digest(ids),
            'gate_line': '$1.00 + $2.00 = $3.00 <= $4.00',
            'ceiling_cents': 200,
            'stage_key': name + '-2026-11-30',
            'spec_path': str(root / 'campaigns' / name / 'package-root/spec.json'),
            'package_dir': str(root / 'campaigns' / name / 'package-root'),
            'dry_run_file': str(root / ('dry-run-' + name + '.json')),
            'run_arguments': {'wheels': [{'path': str(root / 'preparation-assets/w.whl'),
                                          'sha256': sha(b'wheel')}]},
        }
    wheel = root / 'preparation-assets/w.whl'
    wheel.parent.mkdir(parents=True)
    wheel.write_bytes(b'wheel')
    manifest_document = {
        'schema_version': 1,
        'kind': 'kv-campaign-seal',
        'revision': REVISION,
        'branch': '',
        'dirty': False,
        'directories': {
            'worktree': str(engine),
            'prepare_root': str(root),
            'package': str(package),
            'package_roots': {name: str(root / 'campaigns' / name / 'package-root')
                              for name in sealed},
            'specs': {name: sealed[name]['spec_path'] for name in sealed},
            'dry_runs': {name: sealed[name]['dry_run_file'] for name in sealed},
        },
        'package': {
            'bundle_sha256': receipt['sha256'],
            'manifest_sha256': receipt['manifest_sha256'],
            'source_sha256': receipt['source_sha256'],
            'binary_sha256': receipt['binary_sha256'],
            'binary_blake2b512': receipt['binary_blake2b512'],
            'max_glibc': '2.34',
            'build_profile': None,
            'features': ['valkey-rdma'],
            'builder_image': None,
            'nvmet_fix_module_sha256': 'b' * 64,
            'archive_path': str(package / 'bundle.tar.gz'),
            'valkey_rdma': {'source_commit': 'c' * 40, 'binaries': {}},
            'full_profile_gate': {
                'admit_package_full': 'pass',
                'file': str(root / 'full-profile-gate.json'),
                'ldd_file': str(root / 'full-profile-ldd.txt'),
                'runtime_abi_max_glibc': '2.34',
                'static_dependency_sites': [],
            },
        },
        'campaign_set': list(sealed),
        'campaigns': sealed,
    }
    write(root / 'campaign-manifest.json', manifest_document)
    for name in sealed:
        admission = {'package_dir': sealed[name]['package_dir'],
                     'receipt': {'archive_path': str(package / 'bundle.tar.gz')},
                     'source': {}}
        write(root / ('admission-' + name + '.json'), admission)
        write(root / 'campaigns' / name / 'package-root/package-receipt.json',
              dict(receipt, archive_path=str(package / 'bundle.tar.gz')))
    workflow = {'name': 'campaign-seal.yaml', 'run_id': '42', 'run_attempt': '1',
                'event': 'push', 'ref': 'refs/tags/seal/test'}
    record = assemble_artifact.build_record(root, REVISION, engine, workflow,
                                            created_at='2026-11-29T00:00:00+00:00')
    record['files'] = assemble_artifact.tree_digest(root)
    record['file_count'] = len(record['files'])
    return record


class FetchSealTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.base = Path(self.directory.name)
        self.engine = self.base / 'engine'
        self.engine.mkdir()
        self.seal = self.base / 'seal'
        self.seal.mkdir()
        self.record = make_seal(self.seal, self.engine)

    def tearDown(self):
        self.directory.cleanup()

    def test_verification_accepts_the_sealed_tree(self):
        receipt, manifest, gate = fetch_seal.verify_record(self.seal, self.record, REVISION)
        self.assertEqual(receipt['source_revision'], REVISION)
        self.assertEqual(manifest['kind'], 'kv-campaign-seal')
        self.assertEqual(gate['admit_package_full'], 'pass')

    def test_verification_rejects_a_tampered_dry_run(self):
        path = self.seal / 'dry-run-perf.json'
        path.write_text(path.read_text().replace('perf-two', 'perf-xxx'))
        with self.assertRaises(ValueError):
            fetch_seal.verify_record(self.seal, self.record, REVISION)

    def test_verification_rejects_a_tampered_package_manifest(self):
        path = self.seal / 'package/manifest.json'
        data = bytearray(path.read_bytes())
        data[-2] = ord(' ')
        path.write_bytes(bytes(data))
        with self.assertRaises(ValueError):
            fetch_seal.verify_record(self.seal, self.record, REVISION)

    def test_verification_rejects_a_missing_file(self):
        (self.seal / 'full-profile-ldd.txt').unlink()
        with self.assertRaises(ValueError):
            fetch_seal.verify_record(self.seal, self.record, REVISION)

    def test_verification_rejects_another_revision(self):
        with self.assertRaises(ValueError):
            fetch_seal.verify_record(self.seal, self.record, 'd' * 40)

    def test_two_campaign_seal_verifies_without_perf(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        base = Path(directory.name)
        engine = base / 'engine'
        engine.mkdir()
        seal = base / 'seal'
        seal.mkdir()
        record = make_seal(seal, engine, campaigns=('five-owner', 'native-twin'))
        receipt, manifest, gate = fetch_seal.verify_record(seal, record, REVISION)
        self.assertEqual(manifest['campaign_set'], ['five-owner', 'native-twin'])
        self.assertEqual(set(manifest['campaigns']), {'five-owner', 'native-twin'})
        self.assertEqual(receipt['source_revision'], REVISION)
        self.assertNotIn('admission-perf.json',
                         fetch_seal.rewrite_files(['five-owner', 'native-twin']))
        self.assertIn('admission-perf.json', fetch_seal.rewrite_files(ALL_CAMPAIGNS))

    def test_campaign_set_must_match_the_campaign_records(self):
        manifest = json.loads((self.seal / 'campaign-manifest.json').read_text())
        manifest['campaign_set'] = ['five-owner', 'perf']
        write(self.seal / 'campaign-manifest.json', manifest)
        with self.assertRaisesRegex(ValueError, 'campaign set differs'):
            fetch_seal.sealed_campaigns(manifest)
        manifest['campaign_set'] = ['perf', 'unknown']
        with self.assertRaisesRegex(ValueError, 'campaign set differs'):
            fetch_seal.sealed_campaigns(manifest)

    def test_record_names_every_campaign_with_its_digests(self):
        campaigns = self.record['campaigns']
        self.assertEqual(set(campaigns), {'five-owner', 'perf', 'native-twin'})
        native = campaigns['native-twin']
        self.assertEqual(native['ids_sha256'],
                         fetch_seal.ids_digest(['native-twin-one', 'native-twin-two']))
        self.assertTrue(native['gate_line'])

    def test_verification_rejects_a_tampered_native_twin_dry_run(self):
        path = self.seal / 'dry-run-native-twin.json'
        path.write_text(path.read_text().replace('native-twin-two', 'native-twin-xxx'))
        # Keep the inventory digest current so the campaign id digest, not the
        # file digest, is the check that rejects the tampered plan.
        self.record['files']['dry-run-native-twin.json'] = sha(path.read_bytes())
        with self.assertRaisesRegex(ValueError, 'id digest'):
            fetch_seal.verify_record(self.seal, self.record, REVISION)

    def test_verification_reads_specs_inside_a_relocated_artifact(self):
        # A downloaded artifact lives somewhere other than the build machine;
        # the recorded absolute spec_path cannot be read here.
        moved = self.base / 'downloaded-seal'
        self.seal.rename(moved)
        receipt, manifest, gate = fetch_seal.verify_record(moved, self.record, REVISION)
        self.assertEqual(receipt['source_revision'], REVISION)
        self.assertEqual(set(manifest['campaigns']), {'five-owner', 'perf', 'native-twin'})
        self.assertEqual(gate['admit_package_full'], 'pass')

    def test_assembly_rejects_a_changed_native_twin_spec(self):
        path = self.seal / 'campaigns/native-twin/package-root/spec.json'
        write(path, {'suite': 'kv', 'name': 'changed'})
        with self.assertRaises(ValueError):
            assemble_artifact.build_record(self.seal, REVISION, self.engine, {'run_id': '1'})

    def test_admit_campaigns_covers_every_campaign_root(self):
        calls = []

        def run(argv, **kwargs):
            calls.append(argv)
            result = {'source_revision': REVISION, 'dirty': False}
            return SimpleNamespace(returncode=0, stdout=json.dumps(result) + '\n', stderr='')

        with mock.patch.object(fetch_seal.subprocess, 'run', side_effect=run):
            results = fetch_seal.admit_campaigns(self.seal, self.engine, REVISION)
        self.assertEqual(set(results), {'five-owner', 'perf', 'native-twin'})
        roots = {Path(argv[5]).name + '/' + Path(argv[5]).parent.name for argv in calls}
        self.assertEqual(roots, {'package-root/five-owner', 'package-root/perf',
                                 'package-root/native-twin'})

    def test_finalize_accepts_with_skips(self):
        admissions, gate = fetch_seal.finalize(
            self.seal, self.record, self.engine, REVISION, 'image',
            skip_admit=True, skip_gate=True)
        self.assertIsNone(admissions)
        self.assertIsNone(gate)
        self.assertTrue(self.seal.is_dir())

    def test_finalize_moves_a_failed_seal_aside(self):
        with mock.patch.object(fetch_seal, 'admit_campaigns',
                               side_effect=ValueError('admission failed')):
            with self.assertRaises(ValueError):
                fetch_seal.finalize(self.seal, self.record, self.engine, REVISION,
                                    'image', skip_gate=True)
        rejected = self.seal.parent / 'seal.rejected'
        self.assertFalse(self.seal.exists())
        self.assertTrue(rejected.is_dir())

    def test_copy_tree_dereferences_symlinks(self):
        source = self.base / 'source'
        (source / 'lib').mkdir(parents=True)
        (source / 'lib/real.so').write_bytes(b'fabric')
        (source / 'lib/link.so').symlink_to('real.so')
        destination = self.base / 'copy'
        assemble_artifact.copy_tree(source, destination)
        self.assertFalse((destination / 'lib/link.so').is_symlink())
        self.assertEqual((destination / 'lib/link.so').read_bytes(), b'fabric')

    def test_assembly_rejects_an_escaping_symlink(self):
        (self.seal / 'escape').symlink_to('/etc/passwd')
        with self.assertRaises(ValueError):
            assemble_artifact.tree_digest(self.seal)

    def test_assembly_rejects_a_branch_seal(self):
        path = self.seal / 'campaign-manifest.json'
        document = json.loads(path.read_text())
        document['branch'] = 'feature'
        write(path, document)
        with self.assertRaises(ValueError):
            assemble_artifact.build_record(self.seal, REVISION, self.engine, {'run_id': '1'})

    def test_rewrite_changes_metadata_only(self):
        dest = self.base / 'seal-aaaaaaaa'
        worktree = self.base / 'worktrees' / REVISION
        worktree.mkdir(parents=True)
        dest.mkdir()
        # Move the whole tree to the destination, as fetch_seal does.
        for entry in list(self.seal.iterdir()):
            entry.rename(dest / entry.name)
        self.seal.rmdir()
        package_before = (dest / 'package/build.json').read_bytes()
        fetch_seal.rewrite_metadata(dest, [(str(self.engine), str(worktree)),
                                           (str(self.seal), str(dest))])
        receipt = json.loads((dest / 'package-receipt.json').read_text())
        self.assertEqual(receipt['archive_path'], str(dest / 'package/bundle.tar.gz'))
        native_receipt = json.loads(
            (dest / 'campaigns/native-twin/package-root/package-receipt.json').read_text())
        self.assertEqual(native_receipt['archive_path'], str(dest / 'package/bundle.tar.gz'))
        admission = json.loads((dest / 'admission-native-twin.json').read_text())
        self.assertEqual(admission['package_dir'], str(dest / 'campaigns/native-twin/package-root'))
        self.assertEqual((dest / 'package/build.json').read_bytes(), package_before)
        manifest = fetch_seal.bind_layout(dest, self.record)
        self.assertEqual(manifest['directories']['worktree'], str(worktree))


if __name__ == '__main__':
    unittest.main()
