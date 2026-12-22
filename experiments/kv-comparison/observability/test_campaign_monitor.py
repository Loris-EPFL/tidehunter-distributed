"""Lifecycle boundaries only; integration must separately exercise real Docker/APIs."""
import copy
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import socket
import sys
import tarfile
import tempfile
import time
import unittest
from unittest.mock import patch

import campaign_exporter
import campaign_monitor as monitor


class CampaignMonitorBoundaries(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='kv-monitor-test-')
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.results = self.root / 'results'
        self.results.mkdir()
        self.spec = {'schema_version': 1, 'run_id': 'th-unit-boundary',
                     'state_dir': str(self.root / 'session'), 'results_root': str(self.results),
                     'deadline_utc': datetime.fromtimestamp(time.time() + 300, timezone.utc).isoformat(),
                     'hosts': [{'index': -1, 'role': 'coordinator', 'address': '127.0.0.1'}],
                     'ports': {'prometheus': 19090, 'grafana': 13000, 'benchmark': 19899, 'node': 19100, 'host': 19898},
                     'allow_loopback_hosts': True}
        self.job = {'case_id': 'case-01', 'backend': 'native', 'profile': 'read',
                    'cohort': 'warm', 'value_size': 64, 'repeat': 0}

    def initialize_selection(self):
        state, owner = monitor.state_for(self.spec, create=True)
        (state / 'benchmark').mkdir()
        (state / 'host--1').mkdir()
        monitor.atomic_json(state / 'benchmark/selection.json', {'job': None, 'results': None, 'terminal': None})
        monitor.atomic_json(state / 'session.json', {'started_timestamp_seconds': time.time() - 10,
                            'expected_case_ids': [], 'selected_case_ids': [], 'seen_case_ids': [], 'terminal_observations': []})
        case = self.results / 'cases' / self.job['case_id']
        case.mkdir(parents=True)
        return state, owner, case / 'result'

    def test_spec_requires_exact_cloud_fleet_and_rejects_public_targets(self):
        spec = copy.deepcopy(self.spec)
        spec['allow_loopback_hosts'] = False
        spec['state_dir'] = '/var/lib/tidehunter-observation/' + spec['run_id']
        with self.assertRaises(ValueError):
            monitor.validate_spec(spec)
        spec['hosts'] = [{'index': index, 'role': 'coordinator' if index == -1 else f'storage-{index}',
                          'address': f'10.7.0.{index + 3}'} for index in range(-1, 5)]
        self.assertEqual(monitor.validate_spec(spec), spec)
        spec['hosts'][0]['address'] = '8.8.8.8'
        with self.assertRaises(ValueError):
            monitor.validate_spec(spec)
    def test_cloud_fleet_requires_admitted_owner_host_count(self):
        spec = copy.deepcopy(self.spec)
        spec['allow_loopback_hosts'] = False
        spec['state_dir'] = '/var/lib/tidehunter-observation/' + spec['run_id']
        hosts = [{'index': i, 'role': 'coordinator' if i == -1 else f'storage-{i}',
                  'address': f'10.7.0.{i + 3}'} for i in range(-1, 5)]
        for count in (2, 3, 5, 6):
            self.assertEqual(monitor.validate_spec(spec | {'hosts': hosts[:count]})['hosts'], hosts[:count])
        for count in (0, 1, 4):
            with self.subTest(count=count), self.assertRaises(ValueError):
                monitor.validate_spec(spec | {'hosts': hosts[:count]})
        bad = copy.deepcopy(hosts[:2])
        bad[1]['index'] = 1
        bad[1]['role'] = 'storage-1'
        with self.assertRaises(ValueError):
            monitor.validate_spec(spec | {'hosts': bad})


    def test_native_twin_cloud_spec_admits_one_host(self):
        spec = copy.deepcopy(self.spec)
        spec['allow_loopback_hosts'] = False
        spec['state_dir'] = '/var/lib/tidehunter-observation/' + spec['run_id']
        hosts = [{'index': -1, 'role': 'coordinator', 'address': '10.7.0.3'}]
        with self.assertRaises(ValueError):
            monitor.validate_spec(spec | {'hosts': hosts})
        self.assertEqual(monitor.validate_spec(
            spec | {'hosts': hosts, 'native_twin': True})['hosts'], hosts)
        for value in ('yes', 1, None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                monitor.validate_spec(spec | {'hosts': hosts, 'native_twin': value})

    def test_gcp_run_identity_and_six_host_contract(self):
        run = 'bench-b35a62e24b47faaf'
        spec = copy.deepcopy(self.spec)
        spec.update(run_id=run, allow_loopback_hosts=False,
                    state_dir='/var/lib/tidehunter-observation/' + run,
                    hosts=[{'index': index, 'role': 'coordinator' if index == -1 else f'storage-{index}',
                            'address': f'10.7.0.{index + 3}'} for index in range(-1, 5)])
        self.assertEqual(monitor.validate_spec(spec), spec)
        for identity in ('bench-b35a62e24b47faa', 'bench-b35a62e24b47faaf0',
                         'bench-B35a62e24b47faaf', 'bench-b35a62e24b47faa/',
                         'bench-b35a62e24b47faag', '../bench-b35a62e24b47faaf'):
            with self.subTest(identity=identity), self.assertRaises(ValueError):
                monitor.validate_spec(spec | {'run_id': identity})
        with self.assertRaises(ValueError):
            monitor.validate_spec(spec | {'state_dir': '/var/lib/tidehunter-observation/bench-0000000000000000'})

    def test_gcp_session_cannot_be_adopted_by_another_run(self):
        spec = self.spec | {'run_id': 'bench-b35a62e24b47faaf'}
        state, owner = monitor.state_for(spec, create=True)
        self.assertEqual(owner['run_id'], spec['run_id'])
        self.assertEqual(state.stat().st_mode & 0o777, 0o700)
        with self.assertRaisesRegex(ValueError, 'not owned'):
            monitor.state_for(spec | {'run_id': 'bench-0000000000000000'})
        with self.assertRaisesRegex(ValueError, 'not owned'):
            monitor.stop_collector(spec | {'run_id': 'bench-0000000000000000'})

    def test_spec_does_not_require_remote_controller_results_to_exist(self):
        self.spec['results_root'] = str(self.root / 'absent-controller-results')
        self.assertEqual(monitor.validate_spec(self.spec), self.spec)

    def test_spec_version_must_not_accept_boolean_or_unknown_fields(self):
        for changes in ({'schema_version': True}, {'schema_version': '1'}, {'extra': 'unadmitted'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                monitor.validate_spec(self.spec | changes)
        with self.assertRaises(ValueError):
            monitor.validate_spec(list(self.spec.items()))

    def test_six_loopback_hosts_are_explicit_logical_targets_not_a_cloud_fleet(self):
        spec = copy.deepcopy(self.spec)
        spec['hosts'] = [{'index': index, 'role': 'coordinator' if index == -1 else f'storage-{index}',
                          'address': f'127.0.0.{index + 2}'} for index in range(-1, 5)]
        self.assertEqual(len(monitor.validate_spec(spec)['hosts']), 6)
        spec['hosts'][2]['address'] = spec['hosts'][1]['address']
        with self.assertRaises(ValueError):
            monitor.validate_spec(spec)

    def test_private_state_is_bound_to_entire_spec(self):
        state, owner = monitor.state_for(self.spec, create=True)
        self.assertEqual(state.stat().st_mode & 0o777, 0o700)
        changed = copy.deepcopy(self.spec)
        changed['ports']['node'] += 1
        with self.assertRaises(ValueError):
            monitor.state_for(changed)
        state.chmod(0o755)
        with self.assertRaises(ValueError):
            monitor.state_for(self.spec)
        self.assertEqual(owner['run_id'], self.spec['run_id'])

    def test_existing_unowned_state_is_never_adopted(self):
        state = Path(self.spec['state_dir'])
        state.mkdir()
        with self.assertRaises(ValueError):
            monitor.state_for(self.spec, create=True)

    def test_state_cannot_use_source_results_or_symlink(self):
        for state in (str(self.results / 'mutable'), str(monitor.ROOT / 'mutable')):
            with self.subTest(state=state):
                spec = self.spec | {'state_dir': state}
                with self.assertRaises(ValueError):
                    monitor.validate_spec(spec)
        (self.root / 'link').symlink_to(self.results, target_is_directory=True)
        with self.assertRaises(ValueError):
            monitor.validate_spec(self.spec | {'state_dir': str(self.root / 'link' / 'mutable')})

    def test_select_cannot_cross_case_or_overwrite_unobserved_terminal(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        other = self.job | {'case_id': 'case-02'}
        (self.results / 'cases/case-02').mkdir()
        with self.assertRaises(ValueError):
            monitor.select_case(self.spec, other, result)
        with self.assertRaises(ValueError):
            monitor.select_case(self.spec, other, self.results / 'cases/case-02/result')
        self.assertEqual(monitor.load_json(state / 'benchmark/selection.json')['job'], self.job)

    def test_explicit_host_selection_rejects_scans_and_duplicate_roles(self):
        state, _, _ = self.initialize_selection()
        monitor.select_host(self.spec, -1, self.job, [])
        self.assertEqual(monitor.load_json(state / 'host--1/selection.json')['processes'], [])
        for cgroup in ('/', '/proc', '/system.slice/../proc', '/system.slice', '/user.slice/a', '/kvowners.slice/x'):
            with self.subTest(cgroup=cgroup), self.assertRaises(ValueError):
                monitor.select_host(self.spec, -1, self.job, [{'role': 'worker', 'cgroup': cgroup}])
        process = {'role': 'worker', 'cgroup': '/system.slice/exact-owned.service'}
        with self.assertRaises(ValueError):
            monitor.select_host(self.spec, -1, self.job, [process, process])
        answer = monitor.select_host(self.spec, -1, self.job, [process])
        self.assertTrue(answer['complete'])
        owners = [{'role': f'storage-{i}', 'cgroup':
                   '/kvowners' + 'a' * 24 + f'.slice/kvcloud-case-storage-{i}.service'}
                  for i in range(16)]
        self.assertTrue(monitor.select_host(self.spec, -1, self.job, owners)['complete'])
        import campaign_exporter
        selected = {'job': self.job, 'processes': owners}
        self.assertLess(len(json.dumps(selected).encode()), campaign_exporter.MAX_SELECTION)
        self.assertEqual(monitor.load_json(state / 'host--1/selection.json'), selected)

    def test_industry_info_targets_require_selected_owned_node_role(self):
        self.spec['hosts'] = [{'index': index, 'role': 'coordinator' if index == -1 else f'storage-{index}',
                               'address': f'127.0.0.{index + 2}'} for index in range(-1, 5)]
        state, _ = monitor.state_for(self.spec, create=True)
        (state / 'host-0').mkdir()
        for engine in ('garnet', 'kvrocks'):
            job = self.job | {'backend': engine}
            process = {'role': engine + '0', 'cgroup': '/system.slice/exact-owned.service'}
            monitor.select_host(self.spec, 0, job, [process])
            selected = monitor.load_json(state / 'host-0/selection.json')
            self.assertEqual(selected['info'], {'engine': engine, 'address': '127.0.0.2', 'port': 6379})
            monitor.select_host(self.spec, 0, job, [])
            self.assertNotIn('info', monitor.load_json(state / 'host-0/selection.json'))
        monitor.select_host(self.spec, 0, self.job | {'backend': 'valkey_rdma'},
                            [{'role': 'valkey0', 'cgroup': '/system.slice/exact-owned.service'}])
        self.assertNotIn('info', monitor.load_json(state / 'host-0/selection.json'))

    def test_terminal_barrier_requires_fresh_scrape_and_explicit_status(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        expressions = []
        resource = {'schema_version': 1, 'scope': 'measurement_boundary_interval', 'processes': [
            {'host_index': -1, 'process_role': 'client', 'available': False, 'reason': 'counter reset'}]}
        def observed(spec, expression, **kwargs):
            expressions.append(expression)
            return {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        with patch.object(monitor, 'query', side_effect=observed):
            answer = monitor.finish_case(self.spec, self.job, result, status='failed',
                                         write_profile_enabled=False, read_evidence={'owner_io': {'available': False}},
                                         resource_evidence=resource)
        self.assertTrue(answer['complete'])
        self.assertIn('kv_observer_case_terminal', expressions[0])
        self.assertIn('status="failed"', expressions[0])
        self.assertIn('timestamp(kv_observer_case_terminal', expressions[0])
        terminal = monitor.load_json(state / 'benchmark/selection.json')['terminal']
        self.assertEqual(terminal['write_profile_enabled'], False)
        self.assertEqual(terminal['read_evidence'], {'owner_io': {'available': False}})
        self.assertEqual(terminal['resource_evidence'], resource)
        self.assertIsNone(terminal['metrics'])
        self.assertIn(self.job['case_id'], monitor.load_json(state / 'session.json')['seen_case_ids'])

    def test_block_sizes_reach_the_published_selection_and_scrape(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        artifact = {"schema_version": 1, "scope": "fleet_readiness", "hosts": [
            {"name": "h0", "index": 0, "role": "coordinator", "available": True,
             "source": "sysfs_read_only", "devices": [
                 {"name": "nvme0n1", "kind": "local", "transport": "pcie",
                  "logical_block_size": 4096, "physical_block_size": 4096,
                  "minimum_io_size": 4096, "optimal_io_size": 0, "max_hw_sectors_kb": 1024,
                  "model": "Local SSD", "firmware_rev": "fw", "lba_formats": None}]}]}
        with patch.object(monitor, 'query', return_value={
                'resultType': 'vector', 'result': [{'metric': {},
                 'value': [time.time(), '1']}]}):
            answer = monitor.finish_case(self.spec, self.job, result, status='completed',
                                         block_sizes=artifact)
        self.assertTrue(answer['complete'])
        selection = monitor.load_json(state / 'benchmark/selection.json')
        self.assertEqual(selection['terminal']['block_sizes'], artifact)
        payload = campaign_exporter.benchmark_payload(
            {'run_id': self.spec['run_id'], 'stale_seconds': 60}, selection).decode()
        self.assertIn('kv_case_nvme_device_available{', payload)
        self.assertIn('kv_case_nvme_block_bytes{', payload)
        self.assertIn('property="logical_block_size"} 4096', payload)
        self.assertIn('device="nvme0n1"', payload)
        with self.assertRaisesRegex(ValueError, "admitted fleet artifact"):
            monitor.finish_case(self.spec, self.job, result, status='completed', block_sizes=[])

    def capacity_verdict(self, **changes):
        verdict = {'operation': 'read', 'offered_operations': 16_000_000,
                   'completed_terminal_operations': 10_410_915, 'succeeded_operations': 383_892,
                   'rejected_arrivals': 5_593_693, 'timeouts_or_unknown_mutations': 10_027_023,
                   'errors_or_wrong_values': 0,
                   'completed_fraction': 10_410_915 / 16_000_000, 'sustained': False,
                   'reasons': ['completed_fraction_below_99_percent', 'rejected_arrivals',
                               'timeouts_or_unknown_outcomes'],
                   'rule': 'reviewed rule text',
                   'series_criterion': 'api_p99_at_most_4x_c1 is applied when the series is analysed'}
        return {**verdict, **changes}

    def test_published_selection_carries_an_unsustained_capacity_step(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        verdict = self.capacity_verdict()
        with patch.object(monitor, 'query', return_value={
                'resultType': 'vector', 'result': [{'metric': {},
                 'value': [time.time(), '1']}]}):
            answer = monitor.finish_case(self.spec, self.job, result, status='completed',
                                         capacity_step=verdict)
        self.assertTrue(answer['complete'])
        selection = monitor.load_json(state / 'benchmark/selection.json')
        self.assertEqual(selection['terminal']['capacity_step'], verdict)
        # The published scrape renders the step from that selection, so the
        # unsustained verdict reaches monitoring instead of only the file report.
        config = {'run_id': self.spec['run_id'], 'stale_seconds': 60}
        payload = campaign_exporter.benchmark_payload(config, selection).decode()
        self.assertIn('kv_case_capacity_step_sustained{', payload)
        sustained = [line for line in payload.splitlines()
                     if line.startswith('kv_case_capacity_step_sustained{')]
        self.assertEqual(len(sustained), 1)
        self.assertTrue(sustained[0].endswith('} 0'), sustained[0])
        self.assertIn('step_operation="read"', sustained[0])
        self.assertIn('kv_case_capacity_step_timeout_calls{', payload)
        self.assertIn('} 10027023', payload)
        self.assertIn('reason="timeouts_or_unknown_outcomes"} 1', payload)

    def terminal_metrics_fixture(self):
        return {"measurement_rows_complete": True, "elapsed_seconds": 1,
                "offered_calls": 10, "success_calls": 10,
                "success_calls_per_second": 10, "success_logical_keys_per_second": 10,
                "success_value_mib_per_second": 0.01,
                "populations": [{"operation": "read", "outcome": "success", "count": 10,
                                 "api_ns": {"sample_count": 10, "p50": 2000, "p95": 2000,
                                            "p99": 2000, "p999": 2000, "max": 2000},
                                 "response_ns": {"sample_count": 10, "p50": 8000, "p95": 8000,
                                                 "p99": 8000, "p999": 8000, "max": 8000},
                                 "scheduling_ns": {"sample_count": 10, "p50": 6000, "p95": 6000,
                                                   "p99": 6000, "p999": 6000, "max": 6000}}],
                "measurement_timeline": {"completion_windows": [{"completed_calls": 5},
                                                                {"completed_calls": 5}],
                                         "largest_completion_gap_ns": 100_000_000}}

    def counter_delta_fixture(self):
        return {"schema_version": 1, "hosts": [
            {"host_index": -1, "boot_id": "b", "available": True,
             "nic": {"schema_version": 1, "available": True, "interfaces": [
                 {"interface": "eth0", "peers": ["10.0.0.2"], "available": True,
                  "tx_bytes": 10_000, "rx_bytes": 20_000, "tx_packets": 10, "rx_packets": 20}]},
             "rdma": {"schema_version": 1, "ports": []},
             "context_switches": {"schema_version": 1, "processes": [
                 {"process_role": "client", "cgroup": "/system.slice/c.service",
                  "available": True, "pids": [1], "voluntary": 50, "nonvoluntary": 5}]}}]}

    def test_published_selection_carries_measurement_counter_deltas(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        evidence = self.counter_delta_fixture()
        with patch.object(monitor, 'query', return_value={
                'resultType': 'vector', 'result': [{'metric': {},
                 'value': [time.time(), '1']}]}):
            answer = monitor.finish_case(self.spec, self.job, result, status='completed',
                                         metrics=self.terminal_metrics_fixture(),
                                         measurement_counter_deltas=evidence)
        self.assertTrue(answer['complete'])
        selection = monitor.load_json(state / 'benchmark/selection.json')
        self.assertEqual(selection['terminal']['measurement_counter_deltas'], evidence)
        config = {'run_id': self.spec['run_id'], 'stale_seconds': 60}
        payload = campaign_exporter.benchmark_payload(config, selection).decode()
        self.assertIn('kv_case_nic_bytes_per_call{', payload)
        self.assertIn('direction="transmit"} 1000.0', payload)
        self.assertIn('kv_case_context_switches_per_call{', payload)
        self.assertIn('kind="voluntary"} 5.0', payload)
        self.assertIn('kv_case_timeline_completion_cv{', payload)
        self.assertIn('kv_case_timeline_largest_completion_gap_seconds{', payload)

    def test_malformed_counter_deltas_are_refused_before_publication(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        with patch.object(monitor, 'query', return_value={
                'resultType': 'vector', 'result': [{'metric': {},
                 'value': [time.time(), '1']}]}):
            with self.assertRaisesRegex(ValueError, 'invalid measurement counter deltas'):
                monitor.finish_case(self.spec, self.job, result, status='completed',
                                    metrics=self.terminal_metrics_fixture(),
                                    measurement_counter_deltas={'hosts': []})
        self.assertIsNone(monitor.load_json(state / 'benchmark/selection.json')['terminal'])

    def test_cli_finish_case_accepts_the_admitted_verdict_file(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        verdict = self.capacity_verdict()
        verdict_file = self.root / 'capacity-step.json'
        verdict_file.write_text(json.dumps(verdict))
        spec_file = self.root / 'spec.json'
        job_file = self.root / 'job.json'
        spec_file.write_text(json.dumps(self.spec))
        job_file.write_text(json.dumps(self.job))
        with patch.object(sys, 'argv', ['campaign_monitor', '--spec', str(spec_file),
                                        'finish-case', '--job', str(job_file),
                                        '--result-dir', str(result),
                                        '--capacity-step', str(verdict_file)]), \
                patch.object(monitor, 'query', return_value={
                    'resultType': 'vector', 'result': [{'metric': {},
                     'value': [time.time(), '1']}]}):
            status = monitor.main()
        self.assertEqual(status, 0)
        terminal = monitor.load_json(state / 'benchmark/selection.json')['terminal']
        self.assertEqual(terminal['capacity_step'], verdict)

    def test_malformed_capacity_verdict_is_refused_before_publication(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        with patch.object(monitor, 'query', return_value={
                'resultType': 'vector', 'result': [{'metric': {},
                 'value': [time.time(), '1']}]}):
            with self.assertRaisesRegex(ValueError, 'capacity step verdict and reasons disagree'):
                monitor.finish_case(self.spec, self.job, result, status='completed',
                                    capacity_step=self.capacity_verdict(sustained=True))
        self.assertIsNone(monitor.load_json(state / 'benchmark/selection.json')['terminal'])

    def test_selection_publication_projects_raw_route_snapshots(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        route = {'host_nqn': 'nqn', 'namespace_identity': {'nqn': 'ns'},
                 'writer': None, 'payload': 'x' * 4096}
        raw = {'schema_version': 1, 'scope': 'measurement_boundary',
               'measurement_attempted': True, 'measurement_drained': True,
               'retired_groups': ['owner_executor'],
               'start': {'live_nvmeof': {'routes': [route] * 300}},
               'end': {'live_nvmeof': {'routes': [route] * 300}},
               'live_nvmeof': {'available': False, 'routes': [route] * 300, 'fences': []},
               'deltas': {'coordinator': {'available': True, 'counters': {'hits': 0}}}}
        lifetime = {'live_nvmeof': {'available': False, 'routes': [route] * 300}}
        self.assertGreater(len(json.dumps(raw, indent=2).encode()), campaign_exporter.MAX_SELECTION)
        with patch.object(monitor, 'query', return_value={
                'resultType': 'vector', 'result': [{'metric': {},
                 'value': [time.time(), '1']}]}):
            answer = monitor.finish_case(self.spec, self.job, result, status='completed',
                                         measurement_read_evidence=raw, read_evidence=lifetime)
        self.assertTrue(answer['complete'])
        selection_file = state / 'benchmark/selection.json'
        self.assertLessEqual(selection_file.stat().st_size, campaign_exporter.MAX_SELECTION)
        terminal = monitor.load_json(selection_file)['terminal']
        self.assertNotIn('start', terminal['measurement_read_evidence'])
        self.assertNotIn('end', terminal['measurement_read_evidence'])
        self.assertNotIn('routes', terminal['read_evidence']['live_nvmeof'])
        self.assertEqual(terminal['measurement_read_evidence']['deltas'], raw['deltas'])

    def test_standalone_case_is_observed_through_its_terminal_record_and_a_kv_case_still_needs_its_snapshot(self):
        state, _, result = self.initialize_selection()
        expressions = []
        def observed(spec, expression, **kwargs):
            expressions.append(expression)
            return {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        fio = self.job | {'case_kind': 'fio_floor'}
        monitor.select_case(self.spec, fio, result)
        with patch.object(monitor, 'query', side_effect=observed):
            answer = monitor.finish_case(self.spec, fio, result, status='completed')
        self.assertTrue(answer['complete'])
        self.assertIn('kv_observer_case_terminal', expressions[0])
        self.assertNotIn('kv_observer_snapshot_final', expressions[0])
        self.assertIn('status="completed"', expressions[0])
        self.assertIn(fio['case_id'], monitor.load_json(state / 'session.json')['seen_case_ids'])
        for index, kind in enumerate(('net_floor', 'ssd_floor', 'ssd_write_floor', 'paper_case',
                                      'nvmeof_floor', 'nvmeof_stage_trace'), start=3):
            case = self.job | {'case_id': f'case-{index:02}', 'case_kind': kind}
            (self.results / f'cases/case-{index:02}').mkdir()
            case_result = self.results / f'cases/case-{index:02}/result'
            monitor.select_case(self.spec, case, case_result)
            with patch.object(monitor, 'query', side_effect=observed):
                answer = monitor.finish_case(self.spec, case, case_result, status='completed')
            self.assertTrue(answer['complete'])
            self.assertIn('kv_observer_case_terminal', expressions[-1])
            self.assertNotIn('kv_observer_snapshot_final', expressions[-1])
        # The next case may be selected because the standalone case is recorded as observed.
        kv = self.job | {'case_id': 'case-02'}
        (self.results / 'cases/case-02').mkdir()
        monitor.select_case(self.spec, kv, self.results / 'cases/case-02/result')
        with patch.object(monitor, 'query', side_effect=observed):
            monitor.finish_case(self.spec, kv, self.results / 'cases/case-02/result', status='completed')
        self.assertIn('kv_observer_snapshot_final', expressions[-1])

    def test_stage_measurements_require_kv_final_snapshots(self):
        state, _, result = self.initialize_selection()
        expressions = []
        def observed(spec, expression, **kwargs):
            expressions.append(expression)
            return {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        for index, kind in enumerate(('native_op', 'native_media_read', 'hybrid_put'), start=1):
            case_id = f'case-0{index}'
            job = self.job | {'case_id': case_id, 'case_kind': kind}
            if kind == 'hybrid_put':
                job.update(backend='tidehunter_nvme_rdma', cohort='primary_rf1',
                           nvmeof_route='sealed_read', nvmeof_target='kernel')
            if index != 1:
                (self.results / 'cases' / case_id).mkdir()
            case_result = self.results / 'cases' / case_id / 'result'
            monitor.select_case(self.spec, job, case_result)
            with patch.object(monitor, 'query', side_effect=observed):
                answer = monitor.finish_case(self.spec, job, case_result, status='completed')
            self.assertTrue(answer['complete'])
            self.assertIn('kv_observer_snapshot_final', expressions[-1])
            self.assertIn(case_id, monitor.load_json(state / 'session.json')['seen_case_ids'])

    def test_malformed_terminal_metrics_cannot_poison_active_selection(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        selection = (state / 'benchmark/selection.json').read_bytes()
        session = (state / 'session.json').read_bytes()
        for metrics in ({'measurement_rows_complete': False},
                        {'measurement_rows_complete': True, 'offered_calls': 4,
                         'success_calls': 5, 'populations': []}):
            with self.subTest(metrics=metrics), self.assertRaises(ValueError):
                monitor.finish_case(self.spec, self.job, result, metrics=metrics)
            self.assertEqual((state / 'benchmark/selection.json').read_bytes(), selection)
            self.assertEqual((state / 'session.json').read_bytes(), session)

    def test_terminal_read_diagnostics_validate_before_publication(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        evidence = {'schema_version': 1, 'backend': 'tidehunter_tcp', 'phase': 'measurement',
                    'phase_attempted': True, 'runtime_enabled': True,
                    'runtime_observation_mode': 'bounded_remote_read_requests',
                    'selection': {'requested_limit': 2, 'selected_operations': 2, 'completed_operations': 1,
                                  'selection_policy': 'first measurement reads',
                                  'phase_exclusions': ['warmup', 'preload']},
                    'clock_scope': 'local accumulated clocks', 'overlap_semantics': 'overlapping totals',
                    'unsupported_stages': [], 'error': None,
                    'profile': {'stages': {'server_async': {'available': True, 'sum_ns': 500,
                                'count': 1, 'max_ns': None, 'unavailable_reason': None}}, 'counters': {}}}
        before = (state / 'benchmark/selection.json').read_bytes()
        with self.assertRaises(ValueError):
            monitor.finish_case(self.spec, self.job, result, read_diagnostics=evidence | {'phase': 'preload'})
        self.assertEqual((state / 'benchmark/selection.json').read_bytes(), before)
        observed = {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        with patch.object(monitor, 'query', return_value=observed):
            answer = monitor.finish_case(self.spec, self.job, result, read_diagnostics=evidence,
                                         read_profile_enabled=True)
        self.assertTrue(answer['complete'])
        terminal = monitor.load_json(state / 'benchmark/selection.json')['terminal']
        self.assertEqual(terminal['read_diagnostics'], evidence)
        self.assertIs(terminal['read_profile_enabled'], True)

    def test_rich_terminal_selection_is_admitted_and_oversize_is_atomic(self):
        import campaign_exporter
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        stats = {f"resident_read_counter_{index}": 123456789012345 for index in range(32)}
        lane_group = {"available": True, "partitions": {
            str(owner): {"lanes": {str(lane): {"session_present": True, "stats": stats}
                                   for lane in range(8)}} for owner in range(5)}}
        snapshot = {"available": True, "client_resident_lanes": lane_group}
        boundary = {"scope": "measurement_boundary", "start": snapshot, "end": snapshot,
                    "deltas": {"available": False, "error": "not observed"}}
        diagnostics = {'schema_version': 1, 'backend': 'tidehunter_tcp', 'phase': 'measurement',
                       'phase_attempted': True, 'runtime_enabled': True,
                       'runtime_observation_mode': 'bounded_remote_read_requests',
                       'selection': {'requested_limit': 2, 'selected_operations': 0, 'completed_operations': 0,
                                     'selection_policy': 'first remote flights', 'phase_exclusions': []},
                       'clock_scope': 'local clocks', 'overlap_semantics': 'not additive',
                       'unsupported_stages': [], 'error': None,
                       'profile': {'stages': {}, 'counters': {}, 'read_evidence': boundary}}
        before = (state / 'benchmark/selection.json').read_bytes()
        oversized = boundary | {"extra": "x" * campaign_exporter.MAX_SELECTION}
        with self.assertRaises(ValueError):
            monitor.finish_case(self.spec, self.job, result, measurement_read_evidence=oversized,
                                read_diagnostics=diagnostics)
        self.assertEqual((state / 'benchmark/selection.json').read_bytes(), before)
        observed = {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        with patch.object(monitor, 'query', return_value=observed):
            answer = monitor.finish_case(self.spec, self.job, result, measurement_read_evidence=boundary,
                                         read_diagnostics=diagnostics,
                                         metrics={'measurement_rows_complete': True, 'offered_calls': 0,
                                                  'success_calls': 0, 'populations': [],
                                                  'elapsed_seconds': 1, 'success_calls_per_second': 0,
                                                  'success_logical_keys_per_second': 0,
                                                  'success_value_mib_per_second': 0,
                                                  'filler': 'x' * (300 * 1024)})
        self.assertTrue(answer['complete'])
        selection_path = state / 'benchmark/selection.json'
        self.assertGreater(selection_path.stat().st_size, 256 * 1024)
        self.assertLessEqual(selection_path.stat().st_size, campaign_exporter.MAX_SELECTION)
        selection = campaign_exporter.read_json(selection_path)
        before = selection_path.read_bytes()
        with self.assertRaises(ValueError):
            monitor.atomic_json(selection_path, selection | {"extra": "x" * campaign_exporter.MAX_SELECTION},
                                max_bytes=campaign_exporter.MAX_SELECTION)
        self.assertEqual(selection_path.read_bytes(), before)
        oversized_path = self.root / 'oversized-selection.json'
        oversized_path.write_bytes(b' ' * (campaign_exporter.MAX_SELECTION + 1))
        with self.assertRaises(ValueError):
            campaign_exporter.read_json(oversized_path)

    def test_effective_cache_receipt_validated_before_terminal_publication(self):
        requested = {'coordinator_cache_bytes': 0, 'page_cache_policy': 'not_dropped',
                     'warmup_operations': 10, 'read_lanes': 1, 'concurrency': 1}
        self.job['read_tier'] = {'requested': requested, 'effective': None}
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        before = (state / 'benchmark/selection.json').read_bytes()
        with self.assertRaises(ValueError):
            monitor.finish_case(self.spec, self.job, result,
                                read_tier_effective=requested | {'page_cache_policy': 'invalid'})
        self.assertEqual((state / 'benchmark/selection.json').read_bytes(), before)
        observed = {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        effective = requested | {'page_cache_policy': None}
        with patch.object(monitor, 'query', return_value=observed):
            monitor.finish_case(self.spec, self.job, result, read_tier_effective=effective)
        selection = monitor.load_json(state / 'benchmark/selection.json')
        self.assertEqual(selection['job'], self.job)
        self.assertEqual(selection['terminal']['read_tier_effective'], effective)

    def test_cold_device_evidence_rejected_before_publication_then_recorded(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        before = (state / 'benchmark/selection.json').read_bytes()
        with self.assertRaises(ValueError):
            monitor.finish_case(self.spec, self.job, result, cold_device_evidence=[
                {'host_index': 0, 'evidence': {'available': False, 'raw_events': []}}])
        self.assertEqual((state / 'benchmark/selection.json').read_bytes(), before)
        evidence = [{'host_index': 0, 'evidence': {'available': False, 'reason': 'unavailable'}}]
        observed = {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        with patch.object(monitor, 'query', return_value=observed):
            monitor.finish_case(self.spec, self.job, result, cold_device_evidence=evidence)
        terminal = monitor.load_json(state / 'benchmark/selection.json')['terminal']
        self.assertEqual(terminal['cold_device_evidence'], evidence)

    def test_target_interval_evidence_is_validated_and_retained(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        before = (state / 'benchmark/selection.json').read_bytes()
        with self.assertRaises(ValueError):
            monitor.finish_case(self.spec, self.job, result, nvmeof_target_evidence={'version': 0})
        self.assertEqual((state / 'benchmark/selection.json').read_bytes(), before)
        interval = {'start_monotonic_ns': 1, 'end_monotonic_ns': 2, 'delta': {}}
        target = {'version': 1, 'block_device': 'nvme0n1', 'block': interval, 'cpu': interval}
        observed = {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        with patch.object(monitor, 'query', return_value=observed):
            monitor.finish_case(self.spec, self.job, result, nvmeof_target_evidence=target)
        terminal = monitor.load_json(state / 'benchmark/selection.json')['terminal']
        self.assertEqual(terminal['nvmeof_target_evidence'], target)
        self.assertNotIn('nvmeof_trace_evidence', terminal)

    def test_terminal_write_diagnostics_are_validated_before_atomic_publication(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        evidence = {'schema_version': 1, 'backend': 'native', 'phase': 'measurement',
                    'phase_attempted': True, 'runtime_enabled': True, 'runtime_observation_mode': 'sampled_prefix',
                    'selection': {'requested_limit': 2, 'observed_samples': 2,
                                  'selection_policy': 'first N accepted scalar measurement writes',
                                  'phase_exclusions': ['warmup', 'preload']},
                    'clock_scope': 'local accumulated clocks', 'overlap_semantics': 'overlapping totals',
                    'unsupported_stages': [], 'error': None,
                    'profile': {'stages': {'wal_append_ns': 500, 'wal_append_errors': 0}}}
        before = (state / 'benchmark/selection.json').read_bytes()
        with self.assertRaises(ValueError):
            monitor.finish_case(self.spec, self.job, result, write_diagnostics=evidence | {'phase': 'preload'})
        self.assertEqual((state / 'benchmark/selection.json').read_bytes(), before)
        observed = {'resultType': 'vector', 'result': [{'metric': {}, 'value': [time.time(), '1']}]}
        with patch.object(monitor, 'query', return_value=observed):
            answer = monitor.finish_case(self.spec, self.job, result, write_diagnostics=evidence)
        self.assertTrue(answer['complete'])
        terminal = monitor.load_json(state / 'benchmark/selection.json')['terminal']
        self.assertEqual(terminal['write_diagnostics'], evidence)

    def test_unavailable_terminal_does_not_claim_observed_or_release_next_case(self):
        state, _, result = self.initialize_selection()
        monitor.select_case(self.spec, self.job, result)
        with patch.object(monitor, 'query', side_effect=OSError('not listening')):
            # The operation bound also covers the work before the observation
            # loop, so it must not decide the result on a slow host.
            answer = monitor.finish_case(self.spec, self.job, result, status='failed', timeout_seconds=120)
        self.assertFalse(answer['complete'])
        self.assertFalse(answer['final_observed'])
        self.assertTrue(answer['gaps'])
        self.assertEqual(monitor.load_json(state / 'session.json')['seen_case_ids'], [])

    def test_offline_config_has_no_targets_and_retains_recorded_time(self):
        state, _ = monitor.state_for(self.spec, create=True)
        dashboard = {'uid': monitor.DASHBOARD, 'panels': [], 'refresh': '5s'}
        config = monitor.configure_collector(self.spec, state, offline=True, dashboard=dashboard,
                                             time_range={'start': 1600000000, 'end': 1600000030})
        self.assertEqual(config['scrape_configs'], [])
        copied = monitor.load_json(state / 'config/dashboards/campaign.json')
        self.assertEqual(copied['refresh'], '')
        self.assertEqual(datetime.fromisoformat(copied['time']['from']).timestamp(), 1600000000)
        self.assertEqual(datetime.fromisoformat(copied['time']['to']).timestamp(), 1600000030)

    def test_captured_query_hash_binds_samples_and_timestamps_not_result_order(self):
        first = {'resultType': 'matrix', 'result': [
            {'metric': {'case_id': 'b'}, 'values': [[1600000001, '1']]},
            {'metric': {'case_id': 'a'}, 'values': [[1600000002, '2']]}]}
        second = copy.deepcopy(first)
        second['result'].reverse()
        self.assertEqual(monitor.query_digest(first), monitor.query_digest(second))
        second['result'][0]['values'][0][0] += 1
        self.assertNotEqual(monitor.query_digest(first), monitor.query_digest(second))

    def test_capture_inventory_preserves_missing_signals_and_legacy_replay(self):
        state, _ = monitor.state_for(self.spec, create=True)
        window = {'start': 1600000000, 'end': 1600000001}
        empty = {'resultType': 'matrix', 'result': []}
        with patch.object(monitor, 'query', return_value=empty):
            captured, _ = monitor.collect_query_evidence(self.spec, state, window)
            self.assertEqual(captured['schema_version'], 3)
            metrics = {page['metric'] for page in captured['pages']}
            self.assertEqual(metrics, set(monitor.QUERY_METRICS))
            self.assertIn('kv_client_pool_evidence_available', metrics)
            self.assertIn('kv_live_nvmeof_lifetime_peak', metrics)
            self.assertIn('kv_case_native_wal_registered_files', metrics)
            self.assertTrue(all(monitor.load_json(state / 'query-evidence' / page['file'])['result'] == []
                                for page in captured['pages']))
            legacy = {'schema_version': 2, 'page_interval': '(start,end]',
                      'pages': [page for page in captured['pages'] if page['metric'] in monitor.LEGACY_QUERY_METRICS]}
            replayed, _ = monitor.collect_query_evidence(self.spec, state, window, legacy)
            self.assertEqual(replayed, legacy)
            incomplete = copy.deepcopy(captured)
            incomplete['pages'].pop()
            with self.assertRaises(ValueError):
                monitor.validate_query_evidence(incomplete, window)

    def test_full_matrix_pages_retain_samples_without_monolithic_json(self):
        state, _ = monitor.state_for(self.spec, create=True)
        window = {'start': 1600000000, 'end': 1600000300}
        calls = []
        def observed(spec, expression, timestamp=None):
            calls.append((expression, timestamp))
            return {'resultType': 'matrix', 'result': [
                {'metric': {'case_id': 'case-' + str(index), 'identity': 'x' * 600,
                            'source_metric': expression.split('{', 1)[0]},
                 'values': [[1600000001 + offset, '1'] for offset in range(60)]}
                for index in range(684)]}
        with patch.object(monitor, 'query', side_effect=observed):
            captured, seen = monitor.collect_query_evidence(self.spec, state, window)
            replayed, replay_seen = monitor.collect_query_evidence(self.spec, state, window, captured)
        self.assertEqual(captured, replayed)
        self.assertEqual(seen, replay_seen)
        self.assertEqual(len(seen), 684)
        self.assertGreater(sum(page['bytes'] for page in captured['pages']), monitor.MAX_JSON)
        self.assertTrue(all(page['bytes'] <= monitor.MAX_JSON for page in captured['pages']))
        self.assertTrue(all('[' in expression and timestamp == window['end'] for expression, timestamp in calls))
        monitor.atomic_json(state / 'bounded-receipt.json', {'query_evidence': captured})
        for page in captured['pages']:
            payload = monitor.load_json(state / 'query-evidence' / page['file'])
            self.assertEqual(payload['result'][0]['values'], [[1600000001 + offset, '1'] for offset in range(60)])
            self.assertEqual(monitor.query_digest(payload), page['query_sha256'])

    def test_query_pages_split_oversized_response_and_replay_exact_boundaries(self):
        state, _ = monitor.state_for(self.spec, create=True)
        window = {'start': 1600000000, 'end': 1600000301}
        calls = []
        def observed(spec, expression, timestamp=None):
            duration = float(expression.rsplit('[', 1)[1][:-2])
            calls.append((duration, timestamp))
            if duration > 150:
                raise monitor.ResponseTooLarge('test response bound')
            return {'resultType': 'matrix', 'result': [
                {'metric': {'case_id': 'last'}, 'values': [[timestamp, '1']]}]}
        with patch.object(monitor, 'query', side_effect=observed):
            captured, seen = monitor.collect_query_evidence(self.spec, state, window)
            calls.clear()
            replayed, _ = monitor.collect_query_evidence(self.spec, state, window, captured)
        self.assertEqual(captured, replayed)
        self.assertEqual(seen, {'last'})
        self.assertTrue(all(duration <= 150 for duration, _ in calls))
        for change in ('missing-page', 'overlap', 'wrong-hash', 'oversized-file'):
            broken = copy.deepcopy(captured)
            if change == 'missing-page':
                broken['pages'].pop()
            elif change == 'overlap':
                broken['pages'][1]['start'] -= 1
            elif change == 'wrong-hash':
                broken['pages'][0]['sha256'] = 'not-a-hash'
            else:
                broken['pages'][0]['bytes'] = monitor.MAX_JSON + 1
            with self.subTest(change=change), self.assertRaises(ValueError):
                monitor.validate_query_evidence(broken, window)

    def test_query_page_preserves_one_sample_and_detects_changed_historical_value(self):
        state, _ = monitor.state_for(self.spec, create=True)
        window = {'start': 1600000000, 'end': 1600000001}
        one = {'resultType': 'matrix', 'result': [
            {'metric': {'case_id': 'short'}, 'values': [[1600000001, '1']]}]}
        with patch.object(monitor, 'query', return_value=one):
            captured, seen = monitor.collect_query_evidence(self.spec, state, window)
        changed = copy.deepcopy(one)
        changed['result'][0]['values'][0][1] = '0'
        with patch.object(monitor, 'query', return_value=changed):
            replayed, replay_seen = monitor.collect_query_evidence(self.spec, state, window, captured)
        self.assertNotEqual(captured, replayed)
        self.assertEqual(seen, {'short'})
        self.assertEqual(replay_seen, set())
        with patch.object(monitor, 'query', side_effect=monitor.ResponseTooLarge('single-second too large')):
            with self.assertRaises(monitor.ResponseTooLarge):
                monitor.collect_query_evidence(self.spec, state, window)

    def test_warned_query_cannot_silently_accept_truncated_evidence(self):
        with patch.object(monitor, 'http', return_value={'status': 'success', 'warnings': ['truncated'],
                                                        'data': {'resultType': 'matrix', 'result': []}}):
            with self.assertRaisesRegex(ValueError, 'warned'):
                monitor.query(self.spec, 'metric[1s]', timestamp=1600000001)

    def test_capture_pages_are_manifest_bound(self):
        state, _, _ = self.initialize_selection()
        window = {'start': 1600000000, 'end': 1600000300}
        with patch.object(monitor, 'query', return_value={'resultType': 'matrix', 'result': []}):
            pages, _ = monitor.collect_query_evidence(self.spec, state, window)
        snapshot = state / 'prometheus/snapshots/unit-snapshot/block'
        snapshot.mkdir(parents=True)
        monitor.atomic_json(snapshot / 'meta.json', {'minTime': 1600000000000, 'maxTime': 1600000300001})
        verification = {'complete': True, 'gaps': [], 'time_range': window, 'evidence': {'query_evidence': pages}}
        destination = self.root / 'paged.tar.gz'
        with patch.object(monitor, 'verify', return_value=verification), \
                patch.object(monitor, 'http', return_value={'status': 'success', 'data': {'name': 'unit-snapshot'}}):
            exported = monitor.export_session(self.spec, destination)
        self.assertTrue(exported['complete'])
        restored = self.root / 'restored'
        restored.mkdir()
        capture = monitor.unpack_archive(destination, restored)
        self.assertEqual(capture['query_evidence'], pages)
        manifest = monitor.load_json(restored / 'manifest.json')
        for page in pages['pages']:
            entry = manifest['files']['evidence/query-evidence/' + page['file']]
            self.assertEqual(entry['sha256'], page['sha256'])
            self.assertEqual(entry['bytes'], page['bytes'])
        # A self-consistent container manifest cannot override the semantic query
        # index: keep the capture's historical hashes and substitute one raw page.
        page_name = 'evidence/query-evidence/' + pages['pages'][0]['file']
        monitor.atomic_json(restored / page_name, {'resultType': 'matrix', 'result': [
            {'metric': {'case_id': 'substituted'}, 'values': [[1600000001, '1']]}]}, compact=True)
        manifest['files'][page_name] = {'sha256': monitor.digest(restored / page_name),
                                       'bytes': (restored / page_name).stat().st_size}
        monitor.atomic_json(restored / 'manifest.json', manifest)
        forged = self.root / 'substituted.tar.gz'
        with tarfile.open(forged, 'w:gz') as archive:
            for path in monitor.regular_files(restored):
                archive.add(path, arcname=str(path.relative_to(restored)))
        monitor.atomic_json(str(forged) + '.receipt.json', {
            'sha256': monitor.digest(forged), 'manifest_sha256': monitor.digest(restored / 'manifest.json')})
        fresh = self.root / 'reject-substitution'
        fresh.mkdir()
        with self.assertRaisesRegex(ValueError, 'query page does not match'):
            monitor.unpack_archive(forged, fresh)

    def test_verify_preserves_legacy_missing_hash_gap_and_checks_authenticated_grafana(self):
        state, _, _ = self.initialize_selection()
        historical = {'time_range': {'start': 1600000000, 'end': 1600000300},
                      'seen_case_ids': [], 'expected_case_ids': ['missing-case'], 'query_sha256': {},
                      'source_capture': {'gaps': ['historic missing receipt']}}
        monitor.atomic_json(state / 'replay.json', historical)
        requests = []
        def endpoint(spec, service, path, payload=None, authenticated=False, **kwargs):
            requests.append((service, path, authenticated))
            if path == '/api/v1/targets':
                return {'data': {'activeTargets': []}}
            if path.endswith('/health'):
                return {'status': 'OK'}
            if path.startswith('/api/datasources/uid/'):
                return {'type': 'prometheus', 'url': f'http://127.0.0.1:{self.spec["ports"]["prometheus"]}'}
            if path.startswith('/api/dashboards/uid/'):
                return {'dashboard': {'uid': monitor.DASHBOARD, 'panels': [
                    {'id': 1, 'datasource': {'type': 'prometheus', 'uid': monitor.DATASOURCE},
                     'targets': [{'refId': 'A', 'expr': 'up'}]}]}}
            if path == '/api/ds/query':
                return {'results': {'A': {'status': 200, 'frames': []}}}
            self.fail('unexpected endpoint')
        with patch.object(monitor, 'http', side_effect=endpoint), \
                patch.object(monitor, 'query', return_value={'resultType': 'matrix', 'result': []}):
            result = monitor.verify(self.spec)
        self.assertFalse(result['complete'])
        self.assertTrue(any('historic missing receipt' in gap for gap in result['gaps']))
        self.assertTrue(any('historical samples differ' in gap for gap in result['gaps']))
        self.assertTrue(any('missing-case' in gap for gap in result['gaps']))
        self.assertTrue(all(authenticated for service, _, authenticated in requests if service == 'grafana'))
        self.assertEqual(monitor.load_json(state / 'replay.json'), historical)

    def test_interpolation_keeps_one_case_and_original_window(self):
        text = monitor.interpolate('last_over_time(x{run_id="$run_id",case_id="$case_id",outcome="$outcome"}[$__range])',
                                   self.spec, 'case-01', 31.2)
        self.assertIn('case_id="case-01"', text)
        self.assertIn('outcome="success"', text)
        self.assertIn('[32s]', text)
        with self.assertRaises(ValueError):
            monitor.interpolate('$unexpected', self.spec, 'case-01', 30)

    def test_promql_capture_replacements_and_anchors_survive_interpolation(self):
        for replacement in ('$1', '${1}'):
            expression = ('label_replace(x{run_id="$run_id",name=~"value$"}, '
                          '"metric", "' + replacement + '", "__name__", "(.*)")')
            rendered = monitor.interpolate(expression, self.spec, 'case-01', 30)
            self.assertIn('run_id="' + self.spec['run_id'] + '"', rendered)
            self.assertIn('"metric", "' + replacement + '"', rendered)
            self.assertIn('name=~"value$"', rendered)
        with self.assertRaises(ValueError):
            monitor.interpolate('${unexpected}', self.spec, 'case-01', 30)

    def make_archive(self, members):
        archive = self.root / 'capture.tar.gz'
        with tarfile.open(archive, 'w:gz') as output:
            for name, data, kind in members:
                item = tarfile.TarInfo(name)
                item.type = kind
                item.size = len(data) if kind == tarfile.REGTYPE else 0
                item.linkname = '/etc/passwd' if kind == tarfile.SYMTYPE else ''
                output.addfile(item, io.BytesIO(data) if item.size else None)
        monitor.atomic_json(str(archive) + '.receipt.json', {'sha256': monitor.digest(archive), 'manifest_sha256': 'not-reached'})
        target = self.root / 'unpack'
        target.mkdir()
        return archive, target

    def test_archive_rejects_traversal_symlinks_duplicates_and_extra_members(self):
        for member in ('../escape', '/absolute', 'snapshot/../escape', 'unexpected/secret'):
            with self.subTest(member=member), tempfile.TemporaryDirectory(dir=self.root) as temporary:
                old_root = self.root
                self.root = Path(temporary)
                try:
                    archive, target = self.make_archive([(member, b'bad', tarfile.REGTYPE)])
                    with self.assertRaises(ValueError):
                        monitor.unpack_archive(archive, target)
                finally:
                    self.root = old_root
        with tempfile.TemporaryDirectory(dir=self.root) as temporary:
            old_root = self.root
            self.root = Path(temporary)
            try:
                archive, target = self.make_archive([('snapshot/link', b'', tarfile.SYMTYPE)])
                with self.assertRaises(ValueError):
                    monitor.unpack_archive(archive, target)
            finally:
                self.root = old_root
        with tempfile.TemporaryDirectory(dir=self.root) as temporary:
            old_root = self.root
            self.root = Path(temporary)
            try:
                archive, target = self.make_archive([('snapshot/duplicate', b'one', tarfile.REGTYPE),
                                                     ('snapshot/duplicate', b'two', tarfile.REGTYPE)])
                with self.assertRaises(ValueError):
                    monitor.unpack_archive(archive, target)
            finally:
                self.root = old_root

    def test_archive_detects_external_hash_tampering_before_extracting(self):
        archive, target = self.make_archive([('evidence/capture.json', b'{}', tarfile.REGTYPE)])
        with archive.open('ab') as stream:
            stream.write(b'tampering')
        with self.assertRaises(ValueError):
            monitor.unpack_archive(archive, target)
        self.assertEqual(list(target.iterdir()), [])

    def test_regular_file_walk_and_member_byte_caps_reject_unsafe_data(self):
        data = self.root / 'bounded'
        data.mkdir()
        (data / 'one').write_bytes(b'12345')
        with patch.object(monitor, 'MAX_BYTES', 4), self.assertRaises(ValueError):
            monitor.regular_files(data)
        (data / 'link').symlink_to(data / 'one')
        with self.assertRaises(ValueError):
            monitor.regular_files(data)

    def test_stop_refuses_other_owners_and_removes_by_inspected_id(self):
        _, owner = monitor.state_for(self.spec, create=True)
        calls = []
        def docker(spec, *args, **kwargs):
            calls.append(args)
            if args[0] == 'ps':
                return 'exact-id'
            if args[0] == 'inspect':
                labels = {monitor.LABEL: spec['run_id'], monitor.LABEL + '.owner': owner['token']}
                return json.dumps([{'Id': 'exact-id', 'Config': {'Labels': labels}}])
            return ''
        with patch.object(monitor, 'docker', side_effect=docker):
            answer = monitor.stop_collector(self.spec)
        self.assertTrue(answer['complete'])
        self.assertTrue(all(call[2] == 'exact-id' for call in calls if call[0] == 'rm'))
        with patch.object(monitor, 'docker', side_effect=lambda spec, *args, **kwargs:
                          'other-id' if args[0] == 'ps' else json.dumps([{'Id': 'other-id', 'Config': {'Labels': {}}}])):
            answer = monitor.stop_collector(self.spec)
        self.assertFalse(answer['complete'])
        self.assertEqual(answer['removed'], [])

    def test_expired_campaign_still_permits_bounded_exact_cleanup(self):
        expired = self.spec | {'deadline_utc': '2020-01-01T00:00:00+00:00'}
        with self.assertRaises(TimeoutError):
            monitor.budget(expired)
        self.assertEqual(monitor.budget(expired, maximum=2, cleanup=True), 2)
        with monitor.operation_scope(0.001):
            time.sleep(0.002)
            with self.assertRaises(TimeoutError):
                monitor.budget(expired, cleanup=True)

    def test_missing_cached_image_never_attempts_registry_or_run(self):
        state, owner = monitor.state_for(self.spec, create=True)
        with patch.object(monitor, 'docker', side_effect=RuntimeError('cached pin missing')) as docker:
            with self.assertRaises(RuntimeError):
                monitor.run_container(self.spec, state, owner, 'benchmark', monitor.images()['library/python'], [])
        self.assertEqual(docker.call_args.args[1:3], ('image', 'inspect'))
        self.assertEqual(docker.call_count, 1)

    def test_failed_snapshot_exports_gap_evidence_without_secret_or_grafana_database(self):
        state, _, _ = self.initialize_selection()
        (state / 'grafana_admin_password').write_text('never-archive-this-secret')
        (state / 'grafana').mkdir()
        (state / 'grafana/grafana.db').write_bytes(b'private-user-database')
        destination = self.root / 'capture.tar.gz'
        with patch.object(monitor, 'verify', side_effect=ValueError('service unavailable')), \
                patch.object(monitor, 'http', side_effect=OSError('snapshot endpoint unavailable')) as endpoint:
            result = monitor.export_session(self.spec, destination)
        self.assertFalse(result['complete'])
        self.assertFalse(result['snapshot']['complete'])
        self.assertTrue(result['gaps'])
        self.assertIn('skip_head=false', endpoint.call_args.args[2])
        restored = self.root / 'verified-archive'
        restored.mkdir()
        capture = monitor.unpack_archive(destination, restored)
        self.assertFalse(capture['complete'])
        self.assertFalse((restored / 'snapshot').exists())
        self.assertNotIn(b'never-archive-this-secret', b''.join(path.read_bytes() for path in restored.rglob('*') if path.is_file()))
        self.assertFalse(any('grafana.db' in str(path) or 'password' in str(path) for path in restored.rglob('*')))

    def test_export_never_overwrites_existing_archive_or_receipt(self):
        self.initialize_selection()
        destination = self.root / 'capture.tar.gz'
        destination.write_bytes(b'immutable')
        with self.assertRaises(ValueError):
            monitor.export_session(self.spec, destination)
        self.assertEqual(destination.read_bytes(), b'immutable')
        destination.unlink()
        sidecar = Path(str(destination) + '.receipt.json')
        sidecar.write_bytes(b'older-receipt')
        with self.assertRaises(ValueError):
            monitor.export_session(self.spec, destination)
        self.assertEqual(sidecar.read_bytes(), b'older-receipt')

    def test_occupied_prometheus_port_rejects_collector_before_any_partial_start(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as foreign:
            foreign.bind(('127.0.0.1', 0))
            foreign.listen(1)
            self.spec['ports']['prometheus'] = foreign.getsockname()[1]
            with patch.object(monitor, 'run_container') as create, patch.object(monitor, 'http') as endpoint:
                with self.assertRaisesRegex(RuntimeError, 'listen address is unavailable'):
                    monitor.start_collector(self.spec, timeout_seconds=2)
            create.assert_not_called()
            endpoint.assert_not_called()
            self.assertFalse(Path(self.spec['state_dir']).exists())
            # The foreign listener is still the same open socket, not stopped.
            self.assertEqual(foreign.getsockname()[1], self.spec['ports']['prometheus'])

    def test_owned_container_running_image_and_labels_are_checked_not_http_alone(self):
        _, owner = monitor.state_for(self.spec, create=True)
        expected = {'name': 'exact-name', 'container_id': 'exact-id', 'image': monitor.images()['prom/prometheus'],
                    'image_id': 'sha256:exact-image'}
        detail = {'Id': 'exact-id', 'Image': expected['image_id'], 'State': {'Running': True},
                  'Config': {'Image': expected['image'], 'Labels': {
                      monitor.LABEL: self.spec['run_id'], monitor.LABEL + '.owner': owner['token']}}}
        for mutation in ('exited', 'wrong-image', 'wrong-pin', 'wrong-owner', 'wrong-id'):
            changed = copy.deepcopy(detail)
            if mutation == 'exited':
                changed['State']['Running'] = False
            elif mutation == 'wrong-image':
                changed['Image'] = 'sha256:foreign'
            elif mutation == 'wrong-pin':
                changed['Config']['Image'] = 'prom/prometheus:latest'
            elif mutation == 'wrong-owner':
                changed['Config']['Labels'][monitor.LABEL + '.owner'] = 'foreign'
            else:
                changed['Id'] = 'foreign-id'
            with self.subTest(mutation=mutation), patch.object(monitor, 'docker', return_value=json.dumps([changed])):
                with self.assertRaises(RuntimeError):
                    monitor.assert_owned_running(self.spec, owner, [expected])

    def test_foreign_prometheus_effective_config_cannot_pass_session_identity(self):
        _, owner = monitor.state_for(self.spec, create=True)
        for quote in ('', "'", '"'):
            correct = ('global:\n  external_labels:\n    campaign_observer_run_id: ' + quote + self.spec['run_id'] + quote
                       + '\n    campaign_observer_session: ' + quote + owner['identity'] + quote + '\n')
            with self.subTest(quote=quote), patch.object(monitor, 'http', return_value={'status': 'success', 'data': {'yaml': correct}}):
                self.assertEqual(monitor.assert_prometheus_identity(self.spec)['session_identity'], owner['identity'])
        foreign = correct.replace(owner['identity'], 'f' * 64)
        with patch.object(monitor, 'http', return_value={'status': 'success', 'data': {'yaml': foreign}}):
            with self.assertRaisesRegex(ValueError, 'another session'):
                monitor.assert_prometheus_identity(self.spec)

    def test_exited_new_container_is_automatically_removed_by_id_without_readiness_probe(self):
        state, owner = monitor.state_for(self.spec, create=True)
        image = monitor.images()['library/python']
        launched, removed = [], []
        detail = {'Id': 'new-id', 'Image': 'sha256:cached-image', 'State': {'Running': False},
                  'Config': {'Image': image, 'Labels': {
                      monitor.LABEL: self.spec['run_id'], monitor.LABEL + '.owner': owner['token']}}}
        def docker(spec, *args, **kwargs):
            if args[:2] == ('image', 'inspect'):
                return json.dumps([{'Id': 'sha256:cached-image', 'RepoDigests': [image]}])
            if args[0] == 'ps':
                return 'new-id' if launched else ''
            if args[0] == 'run':
                launched.append('new-id')
                return 'new-id'
            if args[0] == 'inspect':
                return json.dumps([detail])
            if args[0] == 'rm':
                removed.append(args[-1])
                return ''
            self.fail('unexpected Docker operation')
        @monitor.startup_guard
        def startup():
            monitor.run_container(self.spec, state, owner, 'benchmark', image, [])
        with patch.object(monitor, 'docker', side_effect=docker), patch.object(monitor, 'http') as endpoint:
            with self.assertRaisesRegex(RuntimeError, 'not running'):
                startup()
        self.assertEqual(removed, ['new-id'])
        endpoint.assert_not_called()
        self.assertTrue((state / 'startup-failure-benchmark.json').is_file())

    def test_nested_start_failure_rolls_back_new_hosts_even_after_operation_deadline(self):
        monitor.state_for(self.spec, create=True)
        @monitor.startup_guard
        def child():
            monitor.STARTUP_RESOURCES.get().append((self.spec, 'benchmark'))
            raise RuntimeError('collector failed after host creation')
        @monitor.startup_guard
        @monitor.bounded(0.001)
        def local_start():
            monitor.STARTUP_RESOURCES.get().append((self.spec, 'node--1'))
            time.sleep(0.002)
            child()
        cleaned = []
        def stop(spec, services):
            self.assertGreater(monitor.budget(spec, maximum=1, cleanup=True), 0)
            cleaned.extend(services)
            return {'complete': True}
        with patch.object(monitor, 'stop_services', side_effect=stop):
            with self.assertRaisesRegex(RuntimeError, 'collector failed'):
                local_start()
        self.assertEqual(cleaned, ['benchmark', 'node--1'])
        self.assertIsNone(monitor.STARTUP_RESOURCES.get())

    def test_existing_named_container_never_becomes_a_startup_rollback_target(self):
        state, owner = monitor.state_for(self.spec, create=True)
        def docker(spec, *args, **kwargs):
            if args[:2] == ('image', 'inspect'):
                return '[]'
            if args[0] == 'ps':
                return 'previous-owned-container'
            self.fail('must not run or remove existing container')
        @monitor.startup_guard
        def startup():
            monitor.run_container(self.spec, state, owner, 'benchmark', monitor.images()['library/python'], [])
        with patch.object(monitor, 'docker', side_effect=docker), patch.object(monitor, 'stop_services') as stop:
            with self.assertRaisesRegex(ValueError, 'existing observer container'):
                startup()
        stop.assert_not_called()


if __name__ == '__main__':
    unittest.main()
