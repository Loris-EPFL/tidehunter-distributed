"""Offline admission of the reviewed performance-plan campaign.

Three properties the plan needs: the reviewed cell set is exact, the campaign-cap
gate passes at the declared spend, and every generated RunConfig is admitted by
the real engine prepare and validate commands (not a prepared-document stub).
"""
import importlib.util
import inspect
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'experiments/gcp-rdma'), str(ROOT / 'experiments/kv-comparison')]

import manual_campaign as manual  # noqa: E402
import cloud_campaign as cloud  # noqa: E402
import cloud_controller as controller  # noqa: E402

CELLS = cloud.PERF_CELL_COUNT
CEILING_CENTS = 9668


def planned_budget(spent_usd):
    """The repository budget document at one admissible spend total.

    The recorded spend (860.00) plus the four-hour perf ceiling (96.68) is
    956.68, inside the 1120.00 watch stop; the plan tests exercise their own
    arithmetic at a fixed synthetic spend.
    """
    value = json.loads((ROOT / 'experiments/gcp-rdma/budget.json').read_text())
    value['campaign'] = dict(value['campaign'], spent_usd=spent_usd)
    return value
BINARY = Path(os.environ.get('KV_RESEARCH_BIN', ROOT / 'target' / 'debug' / 'kv-research'))


def _offline_config():
    """The controller fields the prepare document needs; no cloud client is read."""
    # live_nvme_preparation resolves this case's owner count from the matrix,
    # so the config states the reviewed spec, not a standard-mode stub.
    return {'spec': manual.perf_spec(),
            'fleet': {'coordinator': {'address': '127.0.0.10'},
                      # The campaign prepares on the coordinator host, so the
                      # client CPU count is the preparing host's count here.
                      # The reviewed coordinator memory is 16 GiB.
                      'client_cpus': os.cpu_count() or 16,
                      'client_memory_mib': 16384,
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
        # The owner decision disables both caches in every cell.
        self.assertEqual({cell['read_cache_bytes'] for cell in cells.values()}, {0})
        self.assertEqual({cell['value_cache_size'] for cell in cells.values()}, {0})
        # None is the engine's automatic lane count at c16 point read.
        self.assertEqual({cell['read_lanes'] for cell in cells.values()},
                         {None, 2, 4, 8, 16})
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

    def test_lanes8_five_owner_cell_plans_and_opens(self):
        """The widest reviewed read cell is budgeted for the whole grant cache."""
        jobs = manual._reviewed_jobs(manual.perf_spec())
        job = next(job for job in jobs if job['perf_cell'] == 'lanes8')
        self.assertEqual(job['owner_count'], 5)
        self.assertEqual(job['read_lanes'], 8)
        # lanes x owners x grants x rings x 16 MiB rings, plus the pending window.
        expected = (8 * 5 * cloud.LIVE_READ_CACHE_CAPACITY * 16 * 1024**2
                    + cloud.READ_PENDING_BYTES)
        self.assertEqual(expected, 5 * 1024**3 + 64 * 1024**2)
        # The reviewed 16 GiB coordinator keeps three quarters: 12 GiB.
        self.assertLessEqual(expected, 16384 * 1024**2 * 3 // 4)
        self.assertEqual(job['coordinator_read_memory_allowance_bytes'], expected)
        prep = controller.external_prepare_input(
            _offline_config(), job, '/tmp/perf-lanes8/guest', storage_batches=16384)
        self.assertEqual(prep['coordinator_read_memory_allowance_bytes'], expected)
        self.assertEqual(prep['read_lanes'], 8)
        self.assertEqual(len(prep['addresses']), 5)
        # The engine's own gate accepts this document in
        # PreparedAdmissionTest.test_every_perf_cell_is_prepared_and_admitted,
        # and `remote_db` tests validate the same charge arithmetic.

    def test_automatic_lane_arm_resolves_from_the_reviewed_coordinator(self):
        """The planner never needs the preparing host to size the auto arm."""
        self.assertEqual(cloud.PERF_COORDINATOR_VCPUS, 16)
        self.assertEqual(cloud.resolved_read_lanes(None, 16, 5), 8)
        with mock.patch.object(manual.gcp_budget, 'load', return_value=planned_budget(370.0)):
            plan = manual.dry_run(manual.perf_spec())
        self.assertEqual(plan['matrix_sha256'], manual.PERF_MATRIX_SHA256)
        jobs = manual._reviewed_jobs(manual.perf_spec())
        auto = next(job for job in jobs if job['perf_cell'] == 'lanesauto')
        self.assertIsNone(auto['read_lanes'], 'the auto arm stays automatic')
        expected = cloud.coordinator_read_allowance_bytes(
            owners=5, read_lanes=None, coordinator_cpus=16, requests=32,
            poll_queues=0, cache_bytes=0)
        self.assertEqual(expected, 5 * 1024**3 + 64 * 1024**2)
        self.assertEqual(auto['coordinator_read_memory_allowance_bytes'], expected)
        planned = cloud.perf_planned_knobs(auto)
        self.assertIsNone(planned['read_lanes'])
        self.assertEqual(planned['read_lanes_resolved'], 8)
        self.assertEqual(planned['read_memory_allowance_bytes'], expected)
        # Prepare derives that same budget on any host and pins the resolved
        # count in the prepared document, so the engine validates 8 lanes.
        prep = controller.external_prepare_input(
            _offline_config(), auto, '/tmp/perf-lanesauto/guest', storage_batches=16384)
        self.assertEqual(prep['coordinator_read_memory_allowance_bytes'], expected)
        self.assertEqual(prep['read_lanes'], 8)
        # The five-owner matrix keeps its reviewed binding.
        two_tier = manual._reviewed_jobs(manual.two_tier_spec())
        self.assertEqual(manual._digest(manual._json(two_tier)), manual.TWO_TIER_MATRIX_SHA256)
        self.assertEqual(manual.TWO_TIER_MATRIX_SHA256,
                         '901970a0e921694d10adcf8e2cf72be37d4206d2e47bf6cec27b4114ecb42e15')

    def test_case_admission_requires_the_planned_client_lane_count(self):
        jobs = manual._reviewed_jobs(manual.perf_spec())
        for cell, lanes in (('lanesauto', 8), ('lanes8', 8)):
            job = next(job for job in jobs if job['perf_cell'] == cell)
            evidence = {
                'schema_version': 1,
                'backend': controller.cloud_campaign.diagnostic_backend(job),
                'coordinator': {'read_rpc_count': 0,
                                'cache': {'budget_bytes': job['coordinator_cache_bytes']}},
                'effective_configuration': {
                    'coordinator': {'read_memory_allowance_bytes':
                                    job['coordinator_read_memory_allowance_bytes']},
                    'client': {'read_lanes': lanes}}}
            controller.verify_counter_evidence(job, evidence)
            evidence['effective_configuration']['client']['read_lanes'] = lanes + 3
            with self.subTest(cell=cell), \
                    self.assertRaisesRegex(controller.SafetyError, 'planned lane count'):
                controller.verify_counter_evidence(job, evidence)

    def test_dry_run_prints_cells_window_and_gate(self):
        with mock.patch.object(manual.gcp_budget, 'load', return_value=planned_budget(370.0)):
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
        # One cent past the admitted limit: the gate refuses above it, not at it.
        refused['campaign']['spent_usd'] = (admitted['limit_cents'] - CEILING_CENTS + 1) / 100
        with self.assertRaises(ValueError):
            manual.admit_campaign_cap(CEILING_CENTS, value=refused)
        refused['campaign']['spent_usd'] = (admitted['limit_cents'] - CEILING_CENTS) / 100
        self.assertEqual(manual.admit_campaign_cap(CEILING_CENTS, value=refused)['total_cents'],
                         admitted['limit_cents'])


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

    def _admit(self, submitted, root):
        jobs = manual._reviewed_jobs(submitted)
        for job in jobs:
            case_dir = root / job['case_id']
            case_dir.mkdir()
            prep, remote, prepared = self._prepare(job, case_dir)
            tier = cloud.durability_tier(job)
            options = {'path': str(prepared / 'database'),
                       'evidence': str(case_dir / 'read-evidence'), 'owners': 5,
                       'key_count': max(1048576, job['keys']),
                       'max_batches_per_partition': prep['max_batches_per_partition'],
                       'coordinator_read_cache_bytes': job['coordinator_cache_bytes'],
                       'external_remote_config': remote, 'durability_tier': tier,
                       'external_owner_durability_receipts': []}
            if job.get('value_cache_size'):
                options['value_cache_size'] = job['value_cache_size']
            config = cloud.make_run_config(job, case_dir, options, 'a' * 40)
            emitted = config['backend']['options']
            actual = emitted['external_remote_config']
            if job.get('live_io_queues') is not None:
                # A queue probe pins the io queue count; its poll count is the
                # cell's own reviewed value (zero unless the cell polls).
                self.assertEqual(actual['live_nvme']['queue_geometry'],
                                 {'io_queues': job['live_io_queues'], 'queue_size': 128,
                                  'poll_queues': job.get('live_poll_queues', 0)}, job['case_id'])
            if job.get('perf_family'):
                planned = cloud.perf_planned_knobs(job)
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
        return len(jobs)

    def test_every_perf_cell_is_prepared_and_admitted(self):
        with tempfile.TemporaryDirectory() as temporary:
            self.assertEqual(self._admit(manual.perf_spec(), Path(temporary)), CELLS)

    def test_every_five_owner_cell_is_prepared_and_admitted(self):
        """The 70-cell launch matrix shares this prepare path and its default limits."""
        with tempfile.TemporaryDirectory() as temporary:
            self.assertEqual(self._admit(manual.two_tier_spec(), Path(temporary)),
                             manual.TWO_TIER_CELLS)

    def test_every_native_twin_cell_is_admitted_locally(self):
        """The native twin's 68 configs go through the real engine admission."""
        jobs = manual._reviewed_jobs(manual.native_twin_spec())
        self.assertEqual(len(jobs), manual.NATIVE_TWIN_CELLS)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for job in jobs:
                case_dir = root / job['case_id']
                case_dir.mkdir()
                options = {'path': str(case_dir / 'database'),
                           'key_count': max(1048576, job['keys']),
                           'durability': job['native_durability']}
                config = cloud.make_run_config(job, case_dir, options, 'a' * 40)
                emitted = config['backend']['options']
                self.assertEqual(emitted['durability'], job['native_durability'])
                self.assertEqual(emitted['native_wal_geometry'], 'native_default')
                path = case_dir / 'config.json'
                path.write_text(json.dumps(config))
                checked = subprocess.run(
                    [str(BINARY), '--config', str(path), '--output', str(case_dir / 'run'),
                     '--validate-config'],
                    capture_output=True, text=True, timeout=60)
                self.assertEqual(checked.returncode, 0,
                                 f"{job['case_id']}: {checked.stderr[-800:]}")

    def test_five_owner_prepare_tide_runs_the_real_engine(self):
        """The controller's own prepare path admits the real 5-owner remote document."""
        import threading
        import yaml
        job = manual._reviewed_jobs(manual.two_tier_spec())[0]
        snapshot = BINARY.parents[1]
        libraries = [entry for entry in os.environ.get('LD_LIBRARY_PATH', '').split(':') if entry]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = {
                'fleet': {'data_root': str(root / 'data'),
                          'coordinator': {'address': '10.0.0.1'},
                          'nodes': [{'address': f'10.0.0.{index + 2}'} for index in range(5)]},
                'spec': {'mode': 'standard-with-live-nvmeof',
                         'backends': ['tidehunter_nvme_rdma'], 'case_deadline_seconds': 60},
                'binary': str(BINARY), 'repository_root': str(snapshot / 'source'),
                'fdb_library_dir': libraries[0] if libraries else str(snapshot / 'lib'),
                'source_revision': 'a' * 40, 'source_sha256': 'b' * 64, 'prefix': 'run',
                'deadline_utc': '2099-01-01T02:00:00Z', 'binary_blake2b512': 'd' * 128}
            runtime = controller.Controller.__new__(controller.Controller)
            runtime.config = config
            runtime.clients = {}
            runtime.root = root / 'results'
            runtime.root_owned = True
            runtime.remaining = mock.Mock(return_value=300)
            runtime.request = mock.Mock(return_value={'receipt': 'proof'})
            runtime.sequence, runtime.active_tide = 0, None
            runtime.sequence_lock = threading.Lock()
            for name in ('local_mode', 'active_backend', 'shared_tide', 'active_nvme',
                         'perf_trace_case', 'expiry', 'package', 'resource_io_complete'):
                setattr(runtime, name, None)
            runtime.monitoring_attempted = False
            runtime.monitoring_complete = True
            runtime.monitoring_events = []
            runtime.tide_cleanup_forbidden = False
            runtime.perf_trace_pending = False
            directory = runtime.root / 'cases' / job['case_id']
            directory.mkdir(parents=True)

            def command(argv, **kwargs):
                result = subprocess.run(argv, capture_output=True, text=True, timeout=120,
                                        env=kwargs.get('env'))
                self.assertEqual(result.returncode, 0, result.stderr[-800:])

            with mock.patch.object(controller, 'command', side_effect=command), \
                 mock.patch.object(controller, 'upload_object'), \
                 mock.patch.object(controller, 'persist_json', return_value={}), \
                 mock.patch.object(controller, 'confirm_owner_durability',
                                   side_effect=lambda proof, tier, index, nonce: {'partition': index}):
                options = runtime.prepare_tide(job, directory)
                checkpoint = runtime.checkpoint_case(job, {'status': 'completed'})
                report = runtime.export(None)
            self.assertEqual(checkpoint, {})
            # No monitoring was attempted here, so the export is honestly incomplete.
            self.assertFalse(report['complete'])
            self.assertEqual(json.loads((runtime.root / 'receipt.json').read_text())['status'],
                             'incomplete')
            self.assertTrue((root / 'controller-export.tar.gz').is_file())
            with tarfile.open(root / 'case-checkpoints' / (job['case_id'] + '.tar.gz')) as bundle:
                names = bundle.getnames()
            self.assertIn('prepared/remote.json', names)
            self.assertIn('prepared/node-4/launch.yaml', names)
            self.assertEqual(options['owners'], 5)
            self.assertEqual(len(options['external_owner_durability_receipts']), 5)
            identities = options['external_remote_config']['live_nvme']['owner_identities']
            self.assertEqual(sorted(identities), [str(index) for index in range(5)])
            self.assertEqual(runtime.request.call_count, 5)
            for index in range(5):
                launch = yaml.safe_load(
                    (directory / 'prepared' / f'node-{index}' / 'launch.yaml').read_text())
                self.assertEqual(launch['partition'], index)
                self.assertEqual(launch['host']['live_target_pool'],
                                 controller.live_target_pool_for_owner(
                                     config, job['case_id'], index, 'rdma'))

    def test_rehearsal_perf_spec_admits_the_tcp_route(self):
        rehearsal = dict(manual.perf_spec(), backends=['tidehunter_nvme_tcp'], rehearsal=True)
        jobs = cloud.make_matrix({key: value for key, value in rehearsal.items()
                                  if key != 'suite'})
        self.assertEqual(len(jobs), CELLS)
        self.assertEqual({job['backend'] for job in jobs}, {'tidehunter_nvme_tcp'})
        config = {'spec': dict(rehearsal), 'jobs': jobs,
                  'fleet': _offline_config()['fleet']}
        prep = controller.live_nvme_preparation(config, jobs[0]['case_id'], 'tcp')
        self.assertEqual(prep['transport'], 'tcp')
        self.assertEqual(len(prep['addresses']), 5)

    def test_cloud_refuses_the_rehearsal_flag(self):
        for flag in (True, None):
            rehearsal = dict(manual.perf_spec(), backends=['tidehunter_nvme_tcp'],
                             rehearsal=flag)
            with self.assertRaises(ValueError):
                manual._reviewed_jobs(rehearsal)
            with self.assertRaises(ValueError):
                manual.dry_run(rehearsal)
            with self.assertRaises(controller.SafetyError):
                # Rejected before the platform or matrix dispatch.
                controller.validate_config({'spec': {'rehearsal': flag}})

    def test_rehearsal_requires_tcp_and_the_reviewed_spec_requires_rdma(self):
        # The flag admits TCP only, and TCP without the flag is refused.
        tcp = dict(manual.perf_spec(), backends=['tidehunter_nvme_tcp'])
        with self.assertRaises(ValueError):
            cloud.make_matrix({key: value for key, value in tcp.items() if key != 'suite'})
        rdma_with_flag = dict(manual.perf_spec(), rehearsal=True)
        with self.assertRaises(ValueError):
            cloud.make_matrix({key: value for key, value in rdma_with_flag.items()
                               if key != 'suite'})

    def test_perf_cell_without_prepared_document_is_refused(self):
        job = manual._reviewed_jobs(manual.perf_spec())[0]
        with self.assertRaises(ValueError):
            cloud.make_run_config(job, '/tmp/perf-case', {}, 'a' * 40)


class PerfDiagnosticTest(unittest.TestCase):
    def test_start_and_stop_share_one_state_directory(self):
        case = 'pf-00-base-read-8k-c16'
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.assertEqual(controller.perf_diagnostic_state(root, case, 'nvmet-start'),
                             controller.perf_diagnostic_state(root, case, 'nvmet-stop'))
            self.assertEqual(controller.perf_diagnostic_state(root, case, 'fabric-serve'),
                             controller.perf_diagnostic_state(root, case, 'fabric-stop'))
            self.assertNotEqual(controller.perf_diagnostic_state(root, case, 'fabric-start'),
                                controller.perf_diagnostic_state(root, case, 'nvmet-start'))
            self.assertIsNone(controller.perf_diagnostic_state(root, case, 'probe'))
            self.assertIsNone(controller.perf_diagnostic_state(root, case, 'fio'))
            self.assertEqual(controller.perf_diagnostic_state(root, case, 'nvmet-kill'),
                             controller.perf_diagnostic_state(root, case, 'nvmet-start'))

    def test_stop_signals_only_a_verified_identity(self):
        script = ROOT / 'experiments/kv-comparison/perf_diagnostics.py'

        def start_ticks(pid):
            return int(Path(f'/proc/{pid}/stat').read_text().split()[21])

        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            sleeper = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                                       start_new_session=True, stdout=subprocess.DEVNULL,
                                       stderr=subprocess.DEVNULL)
            try:
                (state / 'nvmet-trace.out').write_bytes(b'histogram-rows\n')
                # A wrong recorded start time proves the pid was reused: do not signal.
                (state / 'trace.json').write_text(json.dumps(
                    {'pid': sleeper.pid, 'start': start_ticks(sleeper.pid) + 1}))
                result = subprocess.run([sys.executable, '-B', str(script), 'nvmet-stop',
                                         '--state-dir', str(state)],
                                        capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                value = json.loads(result.stdout)
                self.assertTrue(value['confirmed'])
                self.assertFalse(value['alive'])
                self.assertIsNone(sleeper.poll(), 'a reused pid must never be signalled')
                # The recorded identity of the live process is signalled and confirmed.
                (state / 'trace.json').write_text(json.dumps(
                    {'pid': sleeper.pid, 'start': start_ticks(sleeper.pid)}))
                (state / 'nvmet-trace.out').write_bytes(b'histogram-rows\n')
                result = subprocess.run([sys.executable, '-B', str(script), 'nvmet-stop',
                                         '--state-dir', str(state)],
                                        capture_output=True, text=True, timeout=30)
                self.assertEqual(result.returncode, 0, result.stderr)
                value = json.loads(result.stdout)
                self.assertEqual(value['status'], 'stopped')
                self.assertTrue(value['confirmed'])
                self.assertFalse(value['alive'])
                self.assertEqual(value['histogram'], 'histogram-rows\n')
                self.assertEqual(sleeper.wait(timeout=10), -15)
            finally:
                if sleeper.poll() is None:
                    sleeper.kill()
                    sleeper.wait(timeout=10)

    def test_tracer_has_an_os_enforced_lifetime(self):
        spec = importlib.util.spec_from_file_location(
            'perf_diagnostics_module', ROOT / 'experiments/kv-comparison/perf_diagnostics.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        argv = module._trace_argv('/usr/bin/bpftrace', 300)
        if shutil.which('timeout'):
            self.assertEqual(Path(argv[0]).name, 'timeout')
            self.assertIn('--signal=KILL', argv)
            self.assertIn('300', argv)
            self.assertIn('/usr/bin/bpftrace', argv)
        else:
            self.assertEqual(argv, ['/usr/bin/bpftrace', '-e', module.NVME_TRACE_PROGRAM])

    def _bare_controller(self, root):
        instance = object.__new__(controller.Controller)
        instance.root = root
        instance.config = {'spec': {'perf_diagnostics': True}}
        instance.perf_trace_case = None
        instance.perf_trace_pending = False
        instance.persist = lambda *a, **k: None
        return instance

    def test_start_result_is_evidence_and_any_attempt_keeps_cleanup_intent(self):
        with tempfile.TemporaryDirectory() as temporary:
            instance = self._bare_controller(Path(temporary))
            instance.perf_diagnostic = lambda *a, **k: {'status': 'not_available',
                                                       'reason': 'bpftrace missing'}
            instance.perf_nvmet_start('pf-00-base-read-8k-c16')
            self.assertTrue(instance.perf_trace_pending)
            self.assertEqual(instance.perf_trace_case, 'pf-00-base-read-8k-c16')
            recorded = json.loads((Path(temporary) / 'perf-trace-start.json').read_text())
            self.assertEqual(recorded['result']['status'], 'not_available')
            # A failed stop keeps the intent; a confirmed stop clears it.
            instance.perf_diagnostic = lambda *a, **k: {'status': 'failed'}
            self.assertFalse(instance.confirm_perf_trace_stopped(attempts=1))
            self.assertTrue(instance.perf_trace_pending)
            instance.perf_diagnostic = lambda *a, **k: {'status': 'not_available',
                                                       'reason': 'no trace state'}
            self.assertTrue(instance.confirm_perf_trace_stopped(attempts=1))
            self.assertFalse(instance.perf_trace_pending)
            self.assertIsNone(instance.perf_trace_case)

    def test_unknown_start_still_requests_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary:
            instance = self._bare_controller(Path(temporary))

            def explode(*args, **kwargs):
                raise TimeoutError('start reply lost')

            instance.perf_diagnostic = explode
            instance.perf_nvmet_start('pf-00-base-read-8k-c16')
            self.assertTrue(instance.perf_trace_pending)
            recorded = json.loads((Path(temporary) / 'perf-trace-start.json').read_text())
            self.assertEqual(recorded['result']['status'], 'failed')
            self.assertIn('TimeoutError', recorded['result']['error'])

    def test_lost_stop_falls_back_to_a_run_owned_kill(self):
        with tempfile.TemporaryDirectory() as temporary:
            instance = self._bare_controller(Path(temporary))
            calls = []

            def dispatch(index, case, mode, params=None, timeout=90):
                calls.append((mode, dict(params or {})))
                if mode == 'nvmet-start':
                    return {'status': 'started', 'pid': 4242, 'start': 999}
                if mode == 'nvmet-stop':
                    return {'status': 'failed', 'error': 'reply lost'}
                if mode == 'nvmet-kill':
                    return {'status': 'stopped', 'confirmed': True, 'alive': False}
                raise AssertionError(mode)

            instance.perf_diagnostic = dispatch
            instance.perf_nvmet_start('pf-00-base-read-8k-c16')
            self.assertTrue(instance.confirm_perf_trace_stopped(attempts=1))
            self.assertIn(('nvmet-kill', {}), calls)
            self.assertFalse(instance.perf_trace_pending)

    def test_lost_stop_and_kill_fail_closed(self):
        with tempfile.TemporaryDirectory() as temporary:
            instance = self._bare_controller(Path(temporary))

            def dispatch(index, case, mode, params=None, timeout=90):
                if mode == 'nvmet-start':
                    return {'status': 'started', 'pid': 4242, 'start': 999}
                if mode in ('nvmet-stop', 'nvmet-kill'):
                    return {'status': 'failed', 'confirmed': False}
                raise AssertionError(mode)

            instance.perf_diagnostic = dispatch
            instance.perf_nvmet_start('pf-00-base-read-8k-c16')
            self.assertFalse(instance.confirm_perf_trace_stopped(attempts=1))
            self.assertTrue(instance.perf_trace_pending,
                            'an unconfirmed tracer must keep cleanup intent')

    def test_real_diagnostic_arguments_pass_admission(self):
        plan = controller.perf_diagnostic_plan(_offline_config(), 'pf-00-base-read-8k-c16')
        seen = set()
        for request in plan['requests']:
            mode, params = controller.admit_perf_diagnostic(
                request['index'], {'mode': request['mode'],
                                   'params': request['params'] or {}})
            seen.add(mode)
            if params:
                self.assertIn('port', params)
                self.assertTrue(1 <= params['port'] <= 65535)
        self.assertEqual(seen, {'fabric-serve', 'fabric-run', 'fabric-stop'})
        # The trace lifetime, the scoped kill, the parked-window fio request and
        # a real NVMe-oF port.
        controller.admit_perf_diagnostic(0, {'mode': 'nvmet-start',
                                             'params': {'seconds': controller.PERF_TRACE_SECONDS}})
        controller.admit_perf_diagnostic(0, {'mode': 'nvmet-kill', 'params': {}})
        with self.assertRaises(controller.SafetyError):
            # The kill is authorized by run-owned state, never by a request pid.
            controller.admit_perf_diagnostic(
                0, {'mode': 'nvmet-kill', 'params': {'pid': 4242, 'start': 999}})
        controller.admit_perf_diagnostic(0, {'mode': 'fio',
                                             'params': {'seconds': 2, 'timeout': 15}})
        controller.admit_perf_diagnostic(0, {'mode': 'fabric-serve',
                                             'params': {'tool': 'ib_read_lat',
                                                        'device': 'irdma0', 'port': 4420,
                                                        'size': 4096, 'iterations': 2000,
                                                        'timeout': 30}})
        for key, value in (('port', 0), ('port', 70000), ('size', 2 * 1024**2),
                           ('iterations', 2_000_000), ('timeout', 601)):
            mode = 'fio' if key in ('seconds', 'timeout') else 'fabric-serve'
            params = {'seconds': 2, 'timeout': 15} if mode == 'fio' else {
                'tool': 'ib_read_lat', 'device': 'irdma0', 'port': 4420,
                'size': 4096, 'iterations': 2000, 'timeout': 30}
            params[key] = value
            with self.assertRaises(controller.SafetyError):
                controller.admit_perf_diagnostic(0, {'mode': mode, 'params': params})

    def test_fio_runs_in_the_parked_post_measurement_window(self):
        source = inspect.getsource(controller.Controller.run_case)
        self.assertLess(source.index('measurement-end.json'),
                        source.index('post_measurement_diagnostics'))
        self.assertLess(source.index('post_measurement_diagnostics'),
                        source.index('measurement.observed'))
        self.assertIn('perf_fio_deadline(self.clock(), end, runner_deadline,', source)
        self.assertIn('runner_deadline = self.clock() + int(config["limits"]["deadline_seconds"])',
                      source)
        self.assertLess(source.index('confirm_perf_trace_stopped()'),
                        source.index('measurement-before.json'))
        self.assertIn('nvmet tracer exit is unconfirmed', source)
        diagnostics = inspect.getsource(controller.Controller.run_perf_diagnostics)
        self.assertNotIn('perf_diagnostic(0, case, "fio"', diagnostics)

    def test_post_measurement_diagnostics_records_without_raising(self):
        instance = object.__new__(controller.Controller)
        instance.config = {'spec': {'perf_diagnostics': True},
                           'repository_root': str(ROOT),
                           'fdb_library_dir': str(ROOT)}
        instance.perf_fio_attempted = False
        instance.clock = time.monotonic
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            job = {'nvmeof_route': 'live'}
            instance.post_measurement_diagnostics(job, directory, time.monotonic() + 60)
            evidence = json.loads((directory / 'perf-fio-diagnostic.json').read_text())
            self.assertIn(evidence['status'], {'completed', 'not_available', 'failed'})
            self.assertIsNone(instance.post_measurement_diagnostics(
                job, directory, time.monotonic() + 60))

    def test_fio_skips_when_case_slack_is_short(self):
        instance = object.__new__(controller.Controller)
        instance.config = {'spec': {'perf_diagnostics': True},
                           'repository_root': str(ROOT),
                           'fdb_library_dir': str(ROOT)}
        instance.perf_fio_attempted = False
        instance.clock = time.monotonic
        with tempfile.TemporaryDirectory() as temporary, \
                mock.patch.object(controller, 'command',
                                  side_effect=AssertionError('fio must not run')):
            directory = Path(temporary)
            job = {'nvmeof_route': 'live'}
            evidence = instance.post_measurement_diagnostics(
                job, directory, time.monotonic() + controller.PERF_FIO_RESERVE_SECONDS - 1)
            self.assertEqual(evidence['status'], 'skipped')
            self.assertEqual(evidence['reason'], 'insufficient case slack')
            self.assertLess(evidence['slack_seconds'], controller.PERF_FIO_RESERVE_SECONDS)
            recorded = json.loads((directory / 'perf-fio-diagnostic.json').read_text())
            self.assertEqual(recorded, evidence)


    def test_short_runner_slack_skips_despite_unit_slack(self):
        now = 1000.0
        instance = object.__new__(controller.Controller)
        instance.config = {'spec': {'perf_diagnostics': True},
                           'repository_root': str(ROOT),
                           'fdb_library_dir': str(ROOT)}
        instance.perf_fio_attempted = False
        instance.clock = lambda: now
        # The campaign clamp left the RunConfig limit at 8 s while the unit
        # still runs limit + 30 s: the runner gives up 30 s before the unit.
        runner_limit = 8
        unit_deadline = now + runner_limit + 30
        deadline = controller.perf_fio_deadline(now, unit_deadline, now + runner_limit)
        with tempfile.TemporaryDirectory() as temporary, \
                mock.patch.object(controller, 'command',
                                  side_effect=AssertionError('fio must not run')):
            evidence = instance.post_measurement_diagnostics(
                {'nvmeof_route': 'live'}, Path(temporary), deadline)
            self.assertEqual(evidence['status'], 'skipped')
            self.assertEqual(evidence['slack_seconds'], runner_limit)
            self.assertLess(evidence['slack_seconds'], controller.PERF_FIO_RESERVE_SECONDS)

    def test_gate_expiry_can_be_the_earliest_bound(self):
        now = 1000.0
        deadline = controller.perf_fio_deadline(now, now + 60, now + 60,
                                                gate_expiry_epoch=1005.0, wall_now=1000.0)
        self.assertEqual(deadline, 1005.0)
        self.assertEqual(controller.perf_fio_deadline(now, now + 60, now + 60,
                                                      gate_expiry_epoch=990.0, wall_now=1000.0),
                         now)

    def test_earliest_bound_allows_fio_when_all_have_slack(self):
        now = 1000.0
        deadline = controller.perf_fio_deadline(now, now + 60, now + 60,
                                                gate_expiry_epoch=1050.0, wall_now=1000.0)
        self.assertEqual(deadline, now + 50)
        instance = object.__new__(controller.Controller)
        instance.config = {'spec': {'perf_diagnostics': True},
                           'repository_root': str(ROOT),
                           'fdb_library_dir': str(ROOT)}
        instance.perf_fio_attempted = False
        instance.clock = lambda: now
        with tempfile.TemporaryDirectory() as temporary:
            evidence = instance.post_measurement_diagnostics(
                {'nvmeof_route': 'live'}, Path(temporary), deadline)
            self.assertIn(evidence['status'], {'completed', 'not_available', 'failed'})


class GuestDispatchTest(unittest.TestCase):
    def test_kill_request_signals_run_owned_state(self):
        with tempfile.TemporaryDirectory() as temporary, \
                mock.patch.object(controller, 'guarded',
                                  side_effect=lambda path, _root, **_: Path(path)):
            root = Path(temporary)
            case = 'pf-00-base-read-8k-c16'
            state = controller.perf_diagnostic_state(root, case, 'nvmet-kill')
            state.mkdir(parents=True)
            sleeper = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],
                                       start_new_session=True, stdout=subprocess.DEVNULL,
                                       stderr=subprocess.DEVNULL)
            try:
                start = int(Path(f'/proc/{sleeper.pid}/stat').read_text().split()[21])
                (state / 'trace.json').write_text(json.dumps(
                    {'pid': sleeper.pid, 'start': start}))
                config = {'spec': {'perf_diagnostics': True},
                          'repository_root': str(ROOT),
                          'fdb_library_dir': str(ROOT),
                          'fleet': {'data_root': str(root),
                                    'nodes': [{'address': '127.0.0.1'}]}}
                local = mock.Mock()
                local.identity.return_value = {}
                result = controller.guest_operation(
                    config, {'index': 0, 'action': 'perf_diagnostic', 'case_id': case,
                             'mode': 'nvmet-kill', 'params': {}, 'timeout': 30},
                    {}, local_mode=local)
                self.assertEqual(result['status'], 'stopped', result)
                self.assertTrue(result['confirmed'])
                self.assertEqual(sleeper.wait(timeout=10), -15)
            finally:
                if sleeper.poll() is None:
                    sleeper.kill()
                    sleeper.wait(timeout=10)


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
