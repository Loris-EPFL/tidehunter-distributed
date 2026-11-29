"""Offline admission of the reviewed performance-plan campaign.

The tests bind three properties the plan needs: the reviewed cell set is exact,
the campaign-cap gate passes at the declared spend, and every per-cell knob
reaches the generated RunConfig.
"""
import json
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'experiments/gcp-rdma'), str(ROOT / 'experiments/kv-comparison')]

import manual_campaign as manual  # noqa: E402

cloud = manual.workflow_input.cloud_campaign
CELLS = cloud.PERF_CELL_COUNT
CEILING_CENTS = 9668


def _prepared_remote():
    """A structurally valid prepared document; the builder owns the read knobs."""
    return {
        'storage': {'partitions': [0] * 5,
                    'batch_limits': {'max_operations': 519, 'max_encoded_bytes': 500000}},
        'endpoints': [], 'tls': {}, 'timeout': {'secs': 30, 'nanos': 0},
        'max_admitted_batches': 8192, 'max_pending_batches': 64,
        'max_pending_bytes': 33554432, 'max_pending_reads': 256,
        'max_pending_read_bytes': 67108864,
        'live_nvme': {'host_nqn': 'nqn.2026-11.test:perf',
                      'host_id': [1] * 16, 'max_inflight_requests': 32,
                      'max_inflight_bytes': 4194304, 'connect_timeout_ms': 10000,
                      'io_timeout_ms': 30000, 'leased_durability': 'native'},
    }


def _prepared_options():
    return {'path': '/tmp/perf-case/database', 'owners': 5,
            'coordinator_read_cache_bytes': 0,
            'external_remote_config': _prepared_remote(),
            'durability_tier': 'native',
            'external_owner_durability_receipts': []}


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


class PerfRunConfigTest(unittest.TestCase):
    def test_every_cell_knob_reaches_the_run_config(self):
        for job in manual._reviewed_jobs(manual.perf_spec()):
            config = cloud.make_run_config(job, '/tmp/perf-case', _prepared_options(), 'a' * 40)
            options = config['backend']['options']
            remote = options['external_remote_config']
            planned = cloud.perf_planned_knobs(job)
            self.assertEqual(options['coordinator_read_cache_bytes'], planned['read_cache_bytes'],
                             job['case_id'])
            self.assertEqual(options['value_cache_size'], planned['value_cache_size'],
                             job['case_id'])
            self.assertEqual(remote['read_cache_bytes'], planned['read_cache_bytes'])
            self.assertEqual(remote['read_memory_allowance_bytes'],
                             planned['read_memory_allowance_bytes'])
            self.assertEqual(remote['read_lanes'], planned['read_lanes'])
            self.assertEqual(remote['pin_read_lanes'], planned['pin_read_lanes'])
            self.assertEqual(remote['live_nvme']['queue_geometry'], planned['queue_geometry'])
            if job.get('batch_size'):
                self.assertEqual(config['workload']['batch_size'], job['batch_size'])
            expected_mode = 'open_loop' if job['offered_ops_per_second'] else 'closed_loop'
            self.assertEqual(config['execution']['mode'], expected_mode)
            if job['offered_ops_per_second']:
                self.assertEqual(config['execution']['offered_ops_per_second'],
                                 job['offered_ops_per_second'])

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
