"""Offline admission of the reviewed performance-plan campaign.

Three properties the plan needs: the reviewed cell set is exact, the campaign-cap
gate passes at the declared spend, and every generated RunConfig is admitted by
the real engine prepare and validate commands (not a prepared-document stub).
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'experiments/gcp-rdma'), str(ROOT / 'experiments/kv-comparison')]

import manual_campaign as manual  # noqa: E402
import cloud_campaign as cloud  # noqa: E402
import cloud_controller as controller  # noqa: E402

CELLS = cloud.PERF_CELL_COUNT
CEILING_CENTS = 9668
BINARY = Path(os.environ.get('KV_RESEARCH_BIN', ROOT / 'target' / 'debug' / 'kv-research'))


def _offline_config():
    """The controller fields the prepare document needs; no cloud client is read."""
    return {'spec': {'mode': 'standard-with-live-nvmeof',
                     'backends': ['tidehunter_nvme_rdma']},
            'fleet': {'coordinator': {'address': '127.0.0.10'},
                      'nodes': [{'address': f'127.0.0.1{index + 1}'} for index in range(5)]}}


class PerfSpecTest(unittest.TestCase):
    def test_reviewed_cells_and_digest(self):
        jobs = manual._reviewed_jobs(manual.perf_spec())
        self.assertEqual(len(jobs), CELLS)
        self.assertEqual(manual._digest(manual._json(jobs)), manual.PERF_MATRIX_SHA256)
        self.assertEqual([job['case_id'] for job in jobs],
                         [f"pf-{index:02d}-{cell['id']}"
                          for index, cell in enumerate(cloud.PERF_CELLS_V1)])
        self.assertEqual(jobs[0]['case_id'], 'pf-00-base-read-8k-c16')

    def test_cells_cover_every_plan_axis(self):
        cells = {cell['id']: cell for cell in cloud.PERF_CELLS_V1}
        self.assertEqual({cell['read_cache_bytes'] for cell in cells.values()},
                         {0, 256 * 1024**2, 1024**3, 4 * 1024**3})
        self.assertIn(1000, {cell['value_cache_size'] for cell in cells.values()})
        self.assertEqual({cell['read_lanes'] for cell in cells.values()}, {2, 4, 8})
        self.assertTrue(any(cell['pin_read_lanes'] for cell in cells.values()))
        self.assertEqual({cell['io_queues'] for cell in cells.values()}, {4, 8, 16})
        self.assertEqual({cell['poll_queues'] for cell in cells.values()}, {0, 1, 2})
        self.assertEqual({cell['offered_ops_per_second'] for cell in cells.values()},
                         {None, 50_000, 100_000, 200_000, 400_000, 800_000})
        self.assertEqual({cell.get('batch_size') for cell in cells.values()
                          if cell['profile'] == 'read-many'}, {2, 8, 26, 64, 128})
        self.assertEqual({cell.get('batch_size') for cell in cells.values()
                          if cell['profile'] == 'write-batch'}, {2, 26, 64})
        self.assertTrue(any(cell['profile'] == 'point-write' for cell in cells.values()))

    def test_changed_spec_is_refused(self):
        for changed in (dict(manual.perf_spec(), max_cases=CELLS - 1),
                        dict(manual.perf_spec(), perf_variant='perf-v2'),
                        dict(manual.perf_spec(), repeats=2)):
            with self.assertRaises(ValueError):
                manual._reviewed_jobs(changed)

    def test_dry_run_prints_cells_window_and_gate(self):
        plan = manual.dry_run(manual.perf_spec())
        self.assertEqual(plan['cells'], CELLS)
        self.assertEqual(plan['reservation_hours'], manual.PERF_WINDOW_HOURS)
        self.assertEqual(plan['reservation_seconds'], manual.PERF_WINDOW_HOURS * 3600)
        self.assertEqual(plan['ceiling_cents'], CEILING_CENTS)
        self.assertEqual(plan['matrix_sha256'], manual.PERF_MATRIX_SHA256)
        self.assertLessEqual(plan['modeled_minutes'], manual.PERF_WINDOW_HOURS * 60)
        self.assertEqual(plan['campaign']['total_cents'],
                         plan['campaign']['spent_cents'] + CEILING_CENTS)

    def test_gate_passes_at_the_declared_spend(self):
        budget = json.loads((ROOT / 'experiments/gcp-rdma/budget.json').read_text())
        budget['campaign']['spent_usd'] = 371.63
        admitted = manual.admit_campaign_cap(CEILING_CENTS, value=budget)
        self.assertEqual(admitted['spent_cents'], 37163)
        self.assertEqual(admitted['total_cents'], 37163 + CEILING_CENTS)
        self.assertLessEqual(admitted['total_cents'], admitted['limit_cents'])
        refused = json.loads(json.dumps(budget))
        refused['campaign']['spent_usd'] = 398.40
        with self.assertRaises(ValueError):
            manual.admit_campaign_cap(CEILING_CENTS, value=refused)


class PreparedAdmissionTest(unittest.TestCase):
    """Every generated config goes through the real prepare and validate CLI."""

    def setUp(self):
        if not BINARY.is_file():
            self.skipTest(f'build {BINARY} (cargo build -p kv-research) to admit generated configs')

    def _prepare(self, job, case_dir):
        batch_rows = controller.planned_write_batches_per_partition(dict(job, owner_count=5))
        prep = controller.external_prepare_input(
            _offline_config(), job, str(case_dir / 'guest'), storage_batches=batch_rows)
        source = case_dir / 'prepare-input.json'
        source.write_text(json.dumps(prep))
        prepared = case_dir / 'prepared'
        result = subprocess.run([str(BINARY), '--prepare-external-case', str(source),
                                 '--output', str(prepared)],
                                capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, f"{job['case_id']}: {result.stderr[-800:]}")
        return prep, json.loads((prepared / 'remote.json').read_text()), prepared

    def test_every_cell_is_prepared_and_admitted(self):
        jobs = manual._reviewed_jobs(manual.perf_spec())
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for job in jobs:
                case_dir = root / job['case_id']
                case_dir.mkdir()
                prep, remote, prepared = self._prepare(job, case_dir)
                options = {'path': str(prepared / 'database'),
                           'evidence': str(case_dir / 'read-evidence'), 'owners': 5,
                           'key_count': max(1048576, job['keys']),
                           'max_batches_per_partition': prep['max_batches_per_partition'],
                           'coordinator_read_cache_bytes': job['coordinator_cache_bytes'],
                           'external_remote_config': remote, 'durability_tier': 'native',
                           'external_owner_durability_receipts': []}
                if job.get('value_cache_size'):
                    options['value_cache_size'] = job['value_cache_size']
                config = cloud.make_run_config(job, case_dir, options, 'a' * 40)
                planned = cloud.perf_planned_knobs(job)
                emitted = config['backend']['options']
                actual = emitted['external_remote_config']
                self.assertEqual(emitted['coordinator_read_cache_bytes'],
                                 planned['read_cache_bytes'], job['case_id'])
                self.assertEqual(emitted['value_cache_size'],
                                 planned['value_cache_size'], job['case_id'])
                self.assertEqual(actual['read_lanes'], planned['read_lanes'], job['case_id'])
                self.assertEqual(actual['pin_read_lanes'], planned['pin_read_lanes'], job['case_id'])
                self.assertEqual(actual['live_nvme']['queue_geometry'],
                                 planned['queue_geometry'], job['case_id'])
                self.assertEqual(actual['read_memory_allowance_bytes'],
                                 planned['read_memory_allowance_bytes'], job['case_id'])
                if job.get('batch_limits') is not None:
                    self.assertEqual(actual['storage']['batch_limits']['max_operations'],
                                     job['batch_limits']['max_operations'], job['case_id'])
                if job.get('batch_size'):
                    self.assertEqual(config['workload']['batch_size'],
                                     job['batch_size'], job['case_id'])
                expected_mode = 'open_loop' if job['offered_ops_per_second'] else 'closed_loop'
                self.assertEqual(config['execution']['mode'], expected_mode, job['case_id'])
                path = case_dir / 'config.json'
                path.write_text(json.dumps(config))
                checked = subprocess.run(
                    [str(BINARY), '--config', str(path), '--output', str(case_dir / 'run'),
                     '--validate-config'],
                    capture_output=True, text=True, timeout=60)
                self.assertEqual(checked.returncode, 0,
                                 f"{job['case_id']}: {checked.stderr[-800:]}")

    def test_perf_cell_without_prepared_document_is_refused(self):
        job = manual._reviewed_jobs(manual.perf_spec())[0]
        with self.assertRaises(ValueError):
            cloud.make_run_config(job, '/tmp/perf-case', {}, 'a' * 40)


class DiagnosticToolTest(unittest.TestCase):
    def test_probe_records_tool_presence(self):
        script = ROOT / 'experiments/kv-comparison/perf_diagnostics.py'
        result = subprocess.run([sys.executable, '-B', str(script), 'probe'],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        value = json.loads(result.stdout)
        self.assertEqual(value['status'], 'completed')
        self.assertEqual(set(value['tools']),
                         {'ib_read_lat', 'ib_send_lat', 'fio', 'bpftrace', 'nvme'})
        self.assertIsInstance(value['namespace_devices'], list)


if __name__ == '__main__':
    unittest.main()
