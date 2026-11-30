"""N3 must bind the terminal export to the package SOURCE digest.

The controller receipt and every case-checkpoint manifest carry
``source_sha256``, which manual_campaign._terminal_export requires to equal the
campaign's ``state['source_sha256']`` -- the seal's package source digest. The
seal's ``manifest_sha256`` is a different digest, so the old N3 comparison
rejected a perfectly complete export.
"""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import manual_campaign
import rehearse_launch
import rehearse_pairs

BUCKET = 'mysten-research-bench-artifacts'
RUN = 'bench-0123456789abcdef'
SOURCE = 'a' * 64
MANIFEST = 'b' * 64
CASE_IDS = ['case-%02d' % index for index in range(68)]


def _digest(data):
    return hashlib.sha256(data).hexdigest()


class _Store:
    def __init__(self, root):
        self.root = Path(root)
        (self.root / 'objects').mkdir(parents=True)
        self.objects = {}
        self.generation = 0

    def put(self, key, data):
        self.generation += 1
        sha = _digest(data)
        (self.root / 'objects' / sha).write_bytes(data)
        self.objects[key] = {'generation': str(self.generation),
                             'size': len(data), 'sha256': sha}
        return self.objects[key]

    def write_index(self):
        (self.root / 'index.json').write_text(
            json.dumps({'objects': self.objects}, sort_keys=True))


def _fixture(tmp, *, receipt_source=SOURCE, checkpoint_source=SOURCE):
    store_dir = Path(tmp) / 'store'
    store = _Store(store_dir / BUCKET)
    prefix = RUN + '/results/'
    inventory = [{'case_id': case} for case in CASE_IDS]
    inventory_raw = json.dumps(inventory, sort_keys=True).encode()
    inventory_row = store.put(prefix + 'controller-inventory.json', inventory_raw)
    archive_raw = b'controller-archive' * 1024
    archive_row = store.put(prefix + 'controller.tar.gz', archive_raw)
    receipt = {'schema_version': 2, 'status': 'completed',
               'source_sha256': receipt_source,
               'sha256': archive_row['sha256'], 'bytes': archive_row['size'],
               'inventory': {'key': prefix + 'controller-inventory.json',
                             'generation': inventory_row['generation'],
                             'size': inventory_row['size'],
                             'sha256': inventory_row['sha256']}}
    store.put(prefix + 'receipt.json', json.dumps(receipt, sort_keys=True).encode())
    for case in CASE_IDS:
        entry_raw = ('checkpoint-' + case).encode()
        entry_row = store.put(prefix + 'case-checkpoints/' + case + '.tar.gz',
                              entry_raw)
        manifest = {'case_id': case, 'status': 'completed',
                    'source_sha256': checkpoint_source,
                    'archive': {'sha256': entry_row['sha256'],
                                'size': entry_row['size']}}
        store.put(prefix + 'case-checkpoints/' + case + '.json',
                  json.dumps(manifest, sort_keys=True).encode())
    store.write_index()

    seal = Path(tmp) / 'seal'
    seal.mkdir()
    (seal / 'package-receipt.json').write_text(json.dumps(
        {'source_revision': '0' * 40, 'source_sha256': SOURCE,
         'manifest_sha256': MANIFEST}, sort_keys=True))

    work = Path(tmp) / 'work'
    work.mkdir()
    (work / 'stage-receipts.json').write_text(json.dumps({
        'N1': {'status': 'passed', 'inputs_digest': '0' * 64,
               'outputs': {'package_manifest': MANIFEST,
                           'guest_names': ['bench-0123456789abcdef-0']}},
        'N2': {'status': 'passed', 'inputs_digest': '1' * 64,
               'outputs': {'complete': True, 'cells': 68, 'run_id': RUN,
                           'store': str(store_dir),
                           'output': str(work / 'N2' / 'run' / 'output'),
                           'teardown_path': str(work / 'N2' / 'teardown.json')}},
    }, sort_keys=True))
    return work, seal


class _Teardown:
    def __init__(self, _work):
        self.guest_names = []

    def teardown(self):
        return {'empty': True, 'containers': [], 'networks': [],
                'guest_names': self.guest_names}


class N3ExportProvenanceTest(unittest.TestCase):
    def _run(self, tmp, **fixture):
        work, seal = _fixture(tmp, **fixture)
        spec = {}
        jobs = [{'case_id': case} for case in CASE_IDS]
        with mock.patch.object(manual_campaign, 'native_twin_spec',
                               return_value=spec), \
             mock.patch.object(manual_campaign, '_reviewed_jobs',
                               return_value=jobs), \
             mock.patch.object(rehearse_pairs, 'assert_native_no_nvmet',
                               return_value={}), \
             mock.patch.object(rehearse_launch, 'NativeTeardown', _Teardown):
            return rehearse_launch.stage_n3(None, work, HERE_ENGINE,
                                            seal, '0' * 40)

    def test_accepts_the_sealed_source_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self._run(tmp)
        self.assertEqual(result['cells'], 68)
        self.assertEqual(result['checkpoints'], 68)

    def test_rejects_a_receipt_bound_to_the_manifest_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(
                    rehearse_launch.RehearsalError,
                    'not a completed export'):
                self._run(tmp, receipt_source=MANIFEST)

    def test_rejects_a_checkpoint_bound_to_the_manifest_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(
                    rehearse_launch.RehearsalError,
                    'case checkpoint manifest mismatch'):
                self._run(tmp, checkpoint_source=MANIFEST)

    def test_review_records_the_sealed_source_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            self._run(tmp)
            review = json.loads(
                (Path(tmp) / 'work' / 'N3' / 'export'
                 / 'review.json').read_text())
        self.assertEqual(review['package_manifest'], MANIFEST)
        self.assertEqual(review['package_source_sha256'], SOURCE)


HERE_ENGINE = Path(__file__).resolve().parents[2]

if __name__ == '__main__':
    unittest.main()
