import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import cloud_controller
import owner_ftrace
import replay_memory
import replay_review


REPLAY_JOB = {'case_kind': 'mainnet_replay', 'case_id': 'probe', 'repeat': 0,
              'backend': 'native', 'keys': 1024, 'value_size': 64, 'batch_size': 32,
              'client_shards': 1, 'repetitions': 64, 'native_wal_geometry': 'small',
              'concurrency': 8, 'checkpoint_pipeline_depth': 4}


def repo_root():
    return Path(replay_review.__file__).resolve().parents[2]


def campaign_shape(backend, repetitions, depth, callers):
    return {'case_kind': 'mainnet_replay', 'case_id': f'{backend}-{repetitions}-{depth}-{callers}',
            'repeat': 0, 'backend': backend, 'keys': 4096, 'value_size': 1024,
            'batch_size': 32, 'client_shards': 1, 'repetitions': repetitions,
            'native_wal_geometry': 'small', 'checkpoint_pipeline_depth': depth,
            'concurrency': callers, 'owner_count': 1}


class ReplayMemoryTests(unittest.TestCase):
    def test_terminal_evidence_requires_drain_and_promotes_an_uncensored_probe(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / 'experiments/sui-mainnet/fixture/manifest.json'
            fixture.parent.mkdir(parents=True)
            fixture.write_bytes(b'fixture')
            fixture_sha256 = hashlib.sha256(b'fixture').hexdigest()
            job = dict(REPLAY_JOB)
            workload = replay_memory.workload_sha256(job, fixture_sha256)
            shape = replay_memory.memory_workload_sha256(job, fixture_sha256)
            admission = {'workload_sha256': workload, 'memory_workload_sha256': shape,
                         'cap_bytes': 200, 'qualified_peak_bytes': None}
            service = root / 'client.service'
            service.mkdir()
            (service / 'memory.events').write_text('max 0\nhigh 0\noom 0\n')
            (service / 'memory.current').write_text('150\n')
            (service / 'memory.max').write_text('200\n')
            (service / 'memory.peak').write_text('160\n')
            (root / 'cgroup-memory.stop').touch()
            owner_ftrace.sample_memory(root, service, duration_seconds=1)
            path = root / 'cgroup-memory.json'
            client = json.loads(path.read_text())
            cloud_controller.dump_compact(path, {'client': client, 'owners': [], 'admission': admission,
                                                 'measurement_completed': False})
            binding = {'path': path.name, 'sha256': cloud_controller.digest(path)}
            receipt = {'cgroup_memory_evidence': binding}
            with self.assertRaisesRegex(cloud_controller.InfrastructureError, 'CGROUP_MEMORY_INCOMPLETE'):
                cloud_controller.finalize_replay_memory(root, receipt, admission, False)
            self.assertNotIn('replay_memory', receipt)
            self.assertFalse(json.loads(path.read_text())['measurement_completed'])
            cloud_controller.finalize_replay_memory(root, receipt, admission, True)
            self.assertEqual(receipt['replay_memory']['status'], 'exploratory')
            self.assertEqual(receipt['replay_memory']['peak_bytes'], 160)
            self.assertEqual(receipt['replay_memory']['memory_workload_sha256'], shape)
            measured = {k: v for k, v in job.items() if k not in ('case_id', 'repeat')}
            evidence_path = root / 'replay-evidence.json'
            cloud_controller.dump_compact(evidence_path, {
                'case_id': job['case_id'], 'window': 'unit',
                'job': measured, 'artifact': json.loads(path.read_text())})
            evidence_binding = {'path': evidence_path.name,
                                'sha256': cloud_controller.digest(evidence_path)}
            next_job = dict(job, case_id='qualification', repeat=1, concurrency=4,
                            checkpoint_pipeline_depth=9)
            policy = {shape: {'qualified_peak_bytes': 160, 'evidence': [evidence_binding]}}
            self.assertEqual(replay_memory.admit(policy, [next_job], root, 200), {shape: 160})
            with self.assertRaisesRegex(ValueError, '25% headroom'):
                replay_memory.admit(policy, [next_job], root, 199)
            with self.assertRaisesRegex(ValueError, 'invalid replay_memory entry'):
                replay_memory.admit(policy, [dict(next_job, repetitions=32)], root, 200)
            evidence_binding['sha256'] = '0' * 64
            with self.assertRaisesRegex(ValueError, 'digest'):
                replay_memory.admit(policy, [next_job], root, 200)

    def test_evidence_must_belong_to_the_admitted_memory_shape(self):
        root = repo_root()
        fixture_sha256 = replay_review.fixture_sha256(root)
        native = campaign_shape('native', 4096, 4, 8)
        shape = replay_memory.memory_workload_sha256(native, fixture_sha256)
        entry = replay_review.REVIEWED[('tidehunter_nvme_rdma', 4096)]
        policy = {shape: {
            'qualified_peak_bytes': entry['qualified_peak_bytes'],
            'evidence': [{'path': replay_review.EVIDENCE + name, 'sha256': digest}
                         for name, digest in entry['evidence']]}}
        with self.assertRaisesRegex(ValueError, 'different memory shape'):
            replay_memory.admit(policy, [native], root, 32 * 1024**3)

    def test_every_campaign_replay_shape_has_a_reviewed_peak(self):
        root = repo_root()
        fixture_sha256 = replay_review.fixture_sha256(root)
        jobs = [campaign_shape(backend, repetitions, depth, callers)
                for backend in ('native', 'tidehunter_nvme_rdma')
                for repetitions in (4096, 6144)
                for depth in (1, 4, 16)
                for callers in (1, 2, 4, 8, 16, 32, 64)]
        policy = replay_review.policy(jobs, fixture_sha256)
        admitted = replay_memory.admit(policy['workloads'], jobs, root, 32 * 1024**3)
        shapes = {replay_memory.memory_workload_sha256(job, fixture_sha256) for job in jobs}
        self.assertEqual(len(shapes), 4)
        self.assertEqual(set(admitted), shapes)
        self.assertEqual(set(admitted.values()),
                         {7_072_100_352, 7_096_778_752, 10_560_966_656, 8_959_832_064})

    def test_requalify_rewrites_a_trimmed_window_against_the_reviewed_table(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / 'experiments/sui-mainnet/fixture/manifest.json'
            fixture.parent.mkdir(parents=True)
            fixture.write_bytes(b'fixture')
            fixture_sha256 = hashlib.sha256(b'fixture').hexdigest()
            job = campaign_shape('native', 4096, 4, 8)
            full = replay_memory.workload_sha256(job, fixture_sha256)
            shape = replay_memory.memory_workload_sha256(job, fixture_sha256)
            cap, peak = 32 * 1024**3, 1024
            directory = root / 'cases' / job['case_id']
            directory.mkdir(parents=True)
            artifact = directory / 'cgroup-memory.json'
            cloud_controller.dump_compact(artifact, {
                'admission': {'workload_sha256': full, 'cap_bytes': cap,
                              'qualified_peak_bytes': None},
                'measurement_completed': True, 'owners': [],
                'client': {'available': True, 'samples': [
                    {'memory.max': cap, 'memory.current': peak, 'memory.peak': peak,
                     'memory.events': {'max': 0, 'high': 0, 'oom': 0}}]}})
            row = {'case_id': job['case_id'], 'job': job, 'status': 'exploratory',
                   'classification': {'source': 'replay_memory', 'status': 'exploratory',
                                      'reasons': ['no reviewed qualified peak']},
                   'replay_memory': {'status': 'exploratory', 'qualified_peak_bytes': None}}
            summary = directory / 'case-summary.json'
            summary.write_text(json.dumps(row))
            receipt = {'job': job, 'status': 'completed',
                       'cgroup_memory_evidence': {'path': 'cgroup-memory.json',
                                                  'sha256': cloud_controller.digest(artifact)},
                       'replay_memory': row['replay_memory'],
                       'case_summary': {'path': 'case-summary.json',
                                        'sha256': cloud_controller.digest(summary)}}
            (directory / 'receipt.json').write_text(json.dumps(receipt))
            (root / 'matrix.json').write_text(json.dumps({'spec': {}, 'jobs': [job]}))
            self.assertEqual(replay_review.requalify(root, source=root),
                             {'requalified': 1, 'shapes': 1})
            matrix = json.loads((root / 'matrix.json').read_text())
            self.assertIn(shape, matrix['spec']['replay_memory']['workloads'])
            updated = json.loads((directory / 'receipt.json').read_text())
            self.assertEqual(updated['replay_memory']['status'], 'qualified')
            updated_row = json.loads(summary.read_text())
            self.assertEqual(updated_row['status'], 'completed')
            self.assertNotIn('classification', updated_row)
            self.assertEqual(updated_row['replay_memory']['memory_workload_sha256'], shape)
            self.assertEqual(updated['case_summary']['sha256'],
                             cloud_controller.digest(summary))

    def test_a_legacy_job_without_memory_fields_has_no_shape(self):
        root = repo_root()
        fixture_sha256 = replay_review.fixture_sha256(root)
        legacy = {'case_kind': 'mainnet_replay', 'case_id': 'legacy', 'repeat': 0}
        self.assertIsNone(
            replay_memory.optional_memory_workload_sha256(legacy, fixture_sha256))
        with self.assertRaisesRegex(ValueError, 'memory fields'):
            replay_memory.memory_workload_sha256(legacy, fixture_sha256)

    def test_any_pressure_or_near_cap_peak_censors_a_qualified_run(self):
        admission = {'cap_bytes': 200, 'qualified_peak_bytes': 150}
        for event in replay_memory.PRESSURE_EVENTS + ('peak_within_5_percent_of_cap', None):
            with self.subTest(event=event):
                sample = {'memory.current': 120, 'memory.peak': 130, 'memory.max': 200,
                          'memory.events': {'max': 0, 'high': 0, 'oom': 0}}
                if event == 'peak_within_5_percent_of_cap':
                    sample['memory.peak'] = 190
                elif event:
                    sample['memory.events'][event] = 1
                artifact = {'measurement_completed': True, 'admission': admission,
                            'client': {'available': True, 'samples': [sample]}}
                observed = replay_memory.assess(artifact, admission)
                self.assertEqual(observed['status'], 'censored' if event else 'qualified')
                self.assertEqual(observed['reasons'], [event] if event else [])
        sample['memory.max'] = 'max'
        with self.assertRaisesRegex(ValueError, 'memory.max differs'):
            replay_memory.assess(artifact, admission)

    def test_archive_cli_classifies_land4_q0_without_modifying_saved_results(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            jobs = [{'case_id': f'G37S-{name}', 'case_kind': 'mainnet_replay'}
                    for name in ('capped', 'clear', 'missing', 'tampered')]
            matrix = {'spec': {'mode': 'focused'}, 'jobs': jobs + [
                {'case_id': 'G37W-put', 'case_kind': 'remote_put'}]}
            (root / 'matrix.json').write_text(json.dumps(matrix))
            (root / 'comparison.json').write_text('saved primary report\n')
            for job in jobs:
                directory = root / 'cases' / job['case_id']
                directory.mkdir(parents=True)
                receipt = {'job': job, 'status': 'completed'}
                if job['case_id'] != 'G37S-missing':
                    sample = {'memory.current': 120, 'memory.peak': 125, 'memory.max': 200,
                              'memory.events': {'max': int(job['case_id'] == 'G37S-capped'),
                                                'high': 0, 'oom': 0}}
                    artifact = directory / 'cgroup-memory.json'
                    artifact.write_text(json.dumps({'client': {'available': True, 'samples': [sample]},
                                                    'owners': []}))
                    receipt['cgroup_memory_evidence'] = {'path': artifact.name, 'sha256': cloud_controller.digest(artifact)}
                    if job['case_id'] == 'G37S-tampered':
                        artifact.write_text('{}')
                (directory / 'receipt.json').write_text(json.dumps(receipt))
            before = {p: p.read_bytes() for p in root.rglob('*') if p.is_file()}
            output = subprocess.check_output(
                [sys.executable, '-B', replay_memory.__file__, str(root)], text=True)
            rows = json.loads(output)
            self.assertEqual([row['status'] for row in rows],
                             ['censored', 'valid', 'memory_unqualified', 'memory_unqualified'])
            self.assertEqual(rows[0]['reasons'], ['max'])
            self.assertEqual(rows[1]['peak_bytes'], 125)
            self.assertIn('digest', rows[3]['reason'])
            self.assertEqual({p: p.read_bytes() for p in root.rglob('*') if p.is_file()}, before)


if __name__ == '__main__':
    unittest.main()
