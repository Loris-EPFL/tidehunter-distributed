#!/usr/bin/env python3
"""Unit tests for the live-validator benchmark plan and harness.

No cloud import and no cloud call: every case runs the pure half of
`validator_bench.py`, plus the dry-run printer with a captured stdout.
"""
import contextlib
import hashlib
import io
import json
import math
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import validator_bench as bench
import gcp_budget


class PhasePlan(unittest.TestCase):
    def test_three_phases_in_order(self):
        plan = bench.phase_plan()
        self.assertEqual([row['id'] for row in plan], ['P1', 'P2', 'P3'])
        self.assertEqual([row['distributed'] for row in plan], [False, True, True])
        self.assertEqual([row['binary'] for row in plan],
                         ['sui-node-native', 'sui-node-remote', 'sui-node-remote'])

    def test_only_p1_exports_the_schema_and_runs_the_ramp(self):
        plan = bench.phase_plan()
        self.assertTrue(plan[0]['schema_export'])
        self.assertTrue(plan[0]['ramp'])
        self.assertFalse(plan[1]['schema_export'] or plan[1]['ramp'])
        self.assertFalse(plan[2]['schema_export'] or plan[2]['ramp'])

    def test_cache_settings(self):
        plan = {row['id']: row for row in bench.phase_plan()}
        self.assertEqual(plan['P1']['read_cache_mib'], 0)
        self.assertEqual(plan['P1']['value_cache_env'], None)
        self.assertEqual(plan['P2']['read_cache_mib'], 0)
        self.assertEqual(plan['P2']['value_cache_env'], '0')
        self.assertEqual(plan['P3']['read_cache_mib'], 1024)
        self.assertEqual(plan['P3']['value_cache_env'], None)

    def test_steps_include_owners_only_when_distributed(self):
        plan = {row['id']: row for row in bench.phase_plan()}
        self.assertNotIn('prepare_owners', plan['P1']['steps'])
        self.assertNotIn('stop_owners', plan['P1']['steps'])
        self.assertIn('prepare_owners', plan['P2']['steps'])
        self.assertIn('stop_owners', plan['P3']['steps'])
        self.assertEqual(plan['P1']['steps'][-1], 'collect')

    def test_planned_minutes_are_the_sum_of_the_steps(self):
        plan = bench.phase_plan()
        for row in plan:
            self.assertEqual(row['planned_seconds'],
                             sum(row['step_seconds'].values()))
            self.assertEqual(row['planned_minutes'],
                             math.ceil(row['planned_seconds'] / 60))
        self.assertEqual([row['planned_minutes'] for row in plan], [57, 60, 60])
        self.assertEqual(bench.plan_minutes(plan), 177)

    def test_a_replay_plan_uses_the_same_levels_and_no_ramp(self):
        plan = bench.phase_plan(levels=(500, 750))
        self.assertEqual([row['levels'] for row in plan], [[500, 750]] * 3)
        self.assertFalse(any(row['ramp'] for row in plan))
        self.assertNotIn('ramp', plan[0]['steps'])

    def test_levels_must_increase(self):
        for value in ((0, 100), (100, 100), (200, 100), (100,), 'x'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                bench.phase_plan(levels=value)


class Levels(unittest.TestCase):
    def stats(self, success, errors, seconds):
        return {'duration': {'secs': seconds, 'nanos': 0},
                'num_success_txes': success, 'num_error_txes': errors}

    def test_rate_and_error_rate(self):
        row = bench.level_summary(self.stats(950, 5, 10), 100)
        self.assertEqual(row['target_qps'], 100)
        self.assertEqual(row['duration_seconds'], 10.0)
        self.assertAlmostEqual(row['achieved_tps'], 95.0)
        self.assertAlmostEqual(row['rate_fraction'], 0.95)
        self.assertEqual(row['error_rate'], round(5 / 955, 6))
        self.assertTrue(row['passed'])

    def test_a_low_rate_or_high_error_fails(self):
        self.assertFalse(bench.level_summary(self.stats(900, 0, 10), 100)['passed'])
        self.assertFalse(bench.level_summary(self.stats(1000, 20, 10), 100)['passed'])

    def test_exact_threshold_passes(self):
        row = bench.level_summary(self.stats(950, 0, 10), 100)
        self.assertTrue(row['passed'])

    def test_bad_statistics_fail_closed(self):
        with self.assertRaises(ValueError):
            bench.level_summary({'num_success_txes': 1}, 100)
        with self.assertRaises(ValueError):
            bench.level_summary(self.stats(1, 0, 0), 100)
        with self.assertRaises(ValueError):
            bench.level_summary(self.stats(1, 0, 10), 0)

    def ramp(self, *rows):
        probes = [dict(target_qps=rate, passed=ok) for rate, ok in rows]
        return bench.ramp_levels(probes)

    def test_ramp_takes_the_highest_passing_rate(self):
        self.assertEqual(self.ramp((250, True), (500, True), (750, False),
                                   (1000, False)), (200, 500))

    def test_ramp_rounds_the_moderate_level_down(self):
        self.assertEqual(self.ramp((250, True), (500, True), (750, True),
                                   (1000, False)), (300, 750))
        self.assertEqual(self.ramp((250, True), (500, True), (750, True),
                                   (1000, True)), (400, 1000))

    def test_ramp_refuses_a_dead_run(self):
        with self.assertRaises(ValueError):
            self.ramp((250, False))
        with self.assertRaises(ValueError):
            bench.ramp_levels([])

    def test_ramp_keeps_the_moderate_level_below_the_top(self):
        l1, l2 = self.ramp((250, True))
        self.assertEqual(l2, 250)
        self.assertLess(l1, l2)


class Genesis(unittest.TestCase):
    def test_argv_is_exact(self):
        argv = bench.genesis_argv(Path('/r/bin/sui'), Path('/r/genesis'),
                                  ['10.0.0.2', '10.0.0.9', '10.0.0.9', '10.0.0.9'])
        self.assertEqual(argv, [
            '/r/bin/sui', 'genesis', '--working-dir', '/r/genesis', '--force',
            '--committee-size', '4',
            '--benchmark-ips', '10.0.0.2,10.0.0.9,10.0.0.9,10.0.0.9',
            '--epoch-duration-ms', '3600000'])

    def test_committee_order_is_measured_then_three_references(self):
        self.assertEqual(bench.genesis_ips({'A': '10.0.0.2', 'O1': '10.0.0.3',
                                            'O2': '10.0.0.4', 'N': '10.0.0.9'}),
                         ['10.0.0.2', '10.0.0.9', '10.0.0.9', '10.0.0.9'])

    def test_wrong_committee_or_address_fails(self):
        with self.assertRaises(ValueError):
            bench.genesis_argv('sui', '/r', ['10.0.0.2'])
        with self.assertRaises(ValueError):
            bench.genesis_argv('sui', '/r', ['::1'] * 4)
        with self.assertRaises(ValueError):
            bench.genesis_argv('sui', '/r', ['10.0.0.2'] * 4, epoch_ms=60_000)

    def test_config_paths(self):
        self.assertEqual(bench.validator_config('/r/genesis', 3),
                         Path('/r/genesis/validator-config-3.yaml'))
        with self.assertRaises(ValueError):
            bench.validator_config('/r/genesis', 4)
        names = [path.name for path in bench.genesis_files('/r/genesis')]
        self.assertEqual(names[:2], ['network.yaml', 'genesis.blob'])
        self.assertIn('fullnode.yaml', names)
        self.assertIn('benchmark.keystore', names)
        self.assertEqual(len([name for name in names if name.startswith('validator-config-')]),
                         4)


SAMPLE = '''db-path: /r/genesis/authorities_db/key
network-address: /ip4/10.0.0.2/tcp/2000/https
json-rpc-address: 127.0.0.1:45123
metrics-address: 0.0.0.0:2002
admin-interface-port: 43210
p2p-config:
  listen-address: 0.0.0.0:2001
  external-address: /ip4/10.0.0.2/udp/2001/https
  seed-peers: []
genesis-file-location: /r/genesis/genesis.blob
'''


class ConfigPatch(unittest.TestCase):
    def test_patch_replaces_only_the_named_fields(self):
        text = bench.patch_node_config(SAMPLE, json_rpc='0.0.0.0:2100',
                                       metrics='0.0.0.0:2002',
                                       admin_port='2200',
                                       p2p_listen='0.0.0.0:2501')
        self.assertIn('json-rpc-address: 0.0.0.0:2100', text)
        self.assertIn('metrics-address: 0.0.0.0:2002', text)
        self.assertIn('admin-interface-port: 2200', text)
        self.assertIn('  listen-address: 0.0.0.0:2501', text)
        self.assertIn('  external-address: /ip4/10.0.0.2/udp/2001/https', text)
        self.assertIn('db-path: /r/genesis/authorities_db/key', text)
        self.assertIn('genesis-file-location: /r/genesis/genesis.blob', text)
        self.assertEqual(text.count('listen-address'), 1)

    def test_nested_patch_does_not_touch_a_top_level_key(self):
        text = bench.patch_node_config(SAMPLE, json_rpc='0.0.0.0:2100',
                                       p2p_listen='0.0.0.0:2501')
        self.assertIn('  external-address: /ip4/10.0.0.2/udp/2001/https', text)

    def test_missing_key_fails_closed(self):
        with self.assertRaises(ValueError):
            bench.patch_node_config('db-path: /r\n', json_rpc='0.0.0.0:2100')
        with self.assertRaises(ValueError):
            bench.patch_node_config('json-rpc-address: 1.1.1.1:1\n',
                                    json_rpc='0.0.0.0:2100',
                                    p2p_listen='0.0.0.0:1')
        with self.assertRaises(ValueError):
            bench.patch_node_config(SAMPLE.replace('p2p-config:', 'peer-config:'),
                                    json_rpc='0.0.0.0:2100',
                                    p2p_listen='0.0.0.0:2501')

    def test_empty_value_fails(self):
        with self.assertRaises(ValueError):
            bench.patch_node_config(SAMPLE, json_rpc='')

    def test_patch_plan_covers_the_committee_and_the_fullnode(self):
        rows = bench.config_patches('/r/genesis')
        self.assertEqual(len(rows), 5)
        self.assertEqual([row['path'].name for row in rows[:4]],
                         [f'validator-config-{index}.yaml' for index in range(4)])
        self.assertEqual(rows[4]['path'].name, 'fullnode.yaml')
        self.assertEqual(rows[0]['json_rpc'], '0.0.0.0:2100')
        self.assertEqual(rows[3]['json_rpc'], '0.0.0.0:2130')
        self.assertEqual(rows[3]['admin_port'], '2230')
        self.assertEqual(rows[4]['json_rpc'], '127.0.0.1:9000')
        self.assertEqual(rows[4]['p2p_listen'], '0.0.0.0:2501')

    def test_validator_ports_do_not_overlap(self):
        ports = [bench.validator_ports(index) for index in range(4)]
        values = [value for row in ports for value in row.values()]
        self.assertEqual(len(values), len(set(values)))
        with self.assertRaises(ValueError):
            bench.validator_ports(4)


class Distributed(unittest.TestCase):
    def argv(self, **override):
        values = dict(python='/usr/bin/python3', script='/r/prepare_external.py',
                      schema_dir='/r/schema', build_dir='/r/build',
                      output_dir='/r/out', db_root='/r/genesis',
                      guest_root='/r/owners', hosts=['10.0.0.3', '10.0.0.4'],
                      live_hosts=['10.0.1.3', '10.0.1.4'], read_cache_mib=0)
        values.update(override)
        return bench.prepare_argv(**values)

    def test_argv_pins_the_reviewed_choices(self):
        argv = self.argv(read_cache_mib=1024)
        self.assertIn('--transport', argv)
        self.assertEqual(argv[argv.index('--transport') + 1], 'tcp')
        self.assertEqual(argv[argv.index('--live-transport') + 1], 'rdma')
        self.assertEqual(argv[argv.index('--durability-tier') + 1], 'native')
        self.assertEqual(argv[argv.index('--owner-wal') + 1], 'harness')
        self.assertEqual(argv[argv.index('--owners') + 1], '2')
        self.assertEqual(argv[argv.index('--shard-cache-mib') + 1], '0')
        self.assertEqual(argv[argv.index('--coordinator-cache-mib') + 1], '1024')
        self.assertEqual(argv[argv.index('--hosts') + 1], '10.0.0.3,10.0.0.4')
        self.assertEqual(argv[argv.index('--live-hosts') + 1], '10.0.1.3,10.0.1.4')

    def test_relative_paths_and_wrong_owner_count_fail(self):
        with self.assertRaises(ValueError):
            self.argv(db_root='genesis')
        with self.assertRaises(ValueError):
            self.argv(hosts=['10.0.0.3'])
        with self.assertRaises(ValueError):
            self.argv(hosts=['10.0.0.3', '10.0.0.3'])
        with self.assertRaises(ValueError):
            self.argv(read_cache_mib=2048)

    def test_node_environment_per_phase(self):
        root = Path('/r')
        native = bench.node_env('P1', root, schema_dir=Path('/r/schema'))
        self.assertEqual(native['SUI_SHARDED_WAL_ROOT'], '/r/genesis')
        self.assertEqual(native['SUI_SHARDED_WAL_SCHEMA_OUTPUT'], '/r/schema')
        self.assertNotIn('SUI_SHARDED_WAL_CONFIG', native)
        self.assertNotIn('TH_VALUE_CACHE_SIZE', native)
        off = bench.node_env('P2', root, distributed_config=Path('/r/c.json'))
        self.assertEqual(off['SUI_SHARDED_WAL_CONFIG'], '/r/c.json')
        self.assertEqual(off['TH_VALUE_CACHE_SIZE'], '0')
        self.assertNotIn('SUI_SHARDED_WAL_ROOT', off)
        on = bench.node_env('P3', root, distributed_config=Path('/r/c.json'))
        self.assertEqual(on['SUI_SHARDED_WAL_CONFIG'], '/r/c.json')
        self.assertNotIn('TH_VALUE_CACHE_SIZE', on)
        for env in (native, off, on):
            self.assertNotIn('TH_SYNC_WRITES', env)
        with self.assertRaises(ValueError):
            bench.node_env('P2', root)

    def test_stress_argv(self):
        argv = bench.stress_argv('/r/bin/stress', '/r/genesis.blob',
                                 '/r/benchmark.keystore', '0xabc', 750,
                                 '/r/stats.json')
        self.assertEqual(argv[argv.index('--target-qps') + 1], '750')
        self.assertEqual(argv[argv.index('--in-flight-ratio') + 1], '4')
        self.assertEqual(argv[argv.index('--shared-counter') + 1], '50')
        self.assertEqual(argv[argv.index('--transfer-object') + 1], '50')
        self.assertEqual(argv[argv.index('--run-duration') + 1], '900s')
        self.assertEqual(argv[argv.index('--fullnode-rpc-addresses') + 1],
                         'http://127.0.0.1:9000')
        self.assertIn('--use-fullnode-for-execution=true', argv)


class Gate(unittest.TestCase):
    def test_the_planned_window_is_refused_at_the_true_spend(self):
        result = bench.gate_from_inputs(window_hours=8, spent_usd=371.63,
                                        budget=gcp_budget.load())
        gate = result['gate']
        self.assertFalse(gate['admitted'])
        self.assertEqual(gate['total_cents'], 50052)
        self.assertEqual(gate['limit_cents'], 49500)
        self.assertEqual(gate['deficit_cents'], 552)
        self.assertEqual(gate['required_limit_usd'], 500.52)
        self.assertIn('500.52', gate['refusal'])
        self.assertEqual(result['budget']['file_spent_usd'], 76.4)
        self.assertEqual(result['budget']['spent_source'], 'operator override')

    def test_the_launcher_window_admits(self):
        result = bench.gate_from_inputs(window_hours=6, spent_usd=371.63,
                                        budget=gcp_budget.load())
        self.assertTrue(result['gate']['admitted'])
        self.assertEqual(result['gate']['total_cents'], 46830)
        self.assertEqual(result['gate']['headroom_cents'], 2670)
        self.assertEqual(result['alternative']['window_hours'], 6)

    def test_equality_admits(self):
        result = bench.campaign_gate(spent_usd=371.63, cap_usd=500.52,
                                     stop_usd=500.52, ceiling_cents=12889)
        self.assertTrue(result['admitted'])
        self.assertEqual(result['headroom_cents'], 0)

    def test_the_lower_limit_wins(self):
        result = bench.campaign_gate(spent_usd=10, cap_usd=495, stop_usd=495,
                                     ceiling_cents=100)
        self.assertTrue(result['admitted'])
        result = bench.campaign_gate(spent_usd=494.01, cap_usd=500, stop_usd=495,
                                     ceiling_cents=100)
        self.assertFalse(result['admitted'])
        self.assertEqual(result['limit_cents'], 49500)

    def test_negative_inputs_fail(self):
        for values in (dict(spent_usd=-1, cap_usd=500, stop_usd=495, ceiling_cents=1),
                       dict(spent_usd=1, cap_usd=-1, stop_usd=495, ceiling_cents=1),
                       dict(spent_usd=1, cap_usd=500, stop_usd=495, ceiling_cents=-1)):
            with self.subTest(values=values), self.assertRaises(ValueError):
                bench.campaign_gate(**values)

    def test_ceiling_matches_the_campaign_price_model(self):
        for hours in (1, 2, 5, 6, 7, 8):
            with self.subTest(hours=hours):
                self.assertEqual(bench.cost(hours)['ceiling_cents'],
                                 gcp_budget.fleet_ceiling_cents(hours, 4))
        with self.assertRaises(ValueError):
            bench.cost(0)
        with self.assertRaises(ValueError):
            bench.cost(bench.MAX_WINDOW_HOURS + 1)


class Deadline(unittest.TestCase):
    def test_the_deadline_rounds_up_to_the_window(self):
        import datetime as dt
        now = dt.datetime(2026, 11, 29, 12, 0, tzinfo=dt.timezone.utc)
        for hours in (1, 2, 6, 8):
            with self.subTest(hours=hours):
                text = bench.fleet_deadline(hours, now=now)
                end = dt.datetime.fromisoformat(text.replace('Z', '+00:00'))
                remaining = (end - now).total_seconds()
                self.assertEqual(math.ceil(remaining / 3600 - 1e-6), hours)
        with self.assertRaises(ValueError):
            bench.fleet_deadline(0)


class BuildGate(unittest.TestCase):
    NAMES = ('sui', 'stress', 'sui-node-native', 'sui-node-remote', 'storage-node')

    def write(self, root, *, consensus=True, reason='the source admits consensus',
              missing=(), corrupt=()):
        (root / 'binaries').mkdir(parents=True)
        binaries = {}
        for name in self.NAMES:
            if name in missing:
                continue
            path = root / 'binaries' / name
            path.write_bytes(b'x')
            binaries[name] = ('0' * 64 if name in corrupt
                              else hashlib.sha256(b'x').hexdigest())
        (root / 'build-manifest.json').write_text(json.dumps(
            dict(binaries=binaries, consensus=consensus,
                 consensus_reason=reason)))
        return root

    def test_a_capable_complete_build_is_launchable(self):
        with TemporaryDirectory() as temp:
            root = self.write(Path(temp))
            row = bench.build_status(root, verify_files=True)
            self.assertTrue(row['launchable'])
            self.assertIsNone(row['refusal'])
            self.assertTrue(row['consensus'])
            self.assertEqual(row['missing'], [])
            self.assertEqual(bench.admit_validator_build(root, verify_files=True)['build'],
                             str(root))

    def test_the_consensus_refusal_is_the_hard_blocker(self):
        with TemporaryDirectory() as temp:
            reason = ('crates/typed-store/src/lib.rs rejects runs_consensus under '
                      'sharded-wal; crates/sui-node/src/lib.rs calls it at startup')
            root = self.write(Path(temp), consensus=False, reason=reason)
            row = bench.build_status(root)
            self.assertFalse(row['launchable'])
            self.assertIn('rejects a live consensus node', row['refusal'])
            self.assertIn('runs_consensus', row['refusal'])
            with self.assertRaisesRegex(ValueError, 'before any cloud call'):
                bench.admit_validator_build(root)

    def test_a_missing_load_binary_is_refused(self):
        with TemporaryDirectory() as temp:
            root = self.write(Path(temp), missing=('stress',))
            row = bench.build_status(root)
            self.assertFalse(row['launchable'])
            self.assertEqual(row['missing'], ['stress'])
            self.assertIn('stress', row['refusal'])

    def test_a_corrupt_binary_is_refused(self):
        with TemporaryDirectory() as temp:
            root = self.write(Path(temp), corrupt=('sui',))
            self.assertFalse(bench.build_status(root, verify_files=True)['launchable'])
            self.assertTrue(bench.build_status(root, verify_files=False)['launchable'])

    def test_an_absent_manifest_is_refused(self):
        with TemporaryDirectory() as temp:
            row = bench.build_status(Path(temp))
            self.assertFalse(row['launchable'])
            self.assertIn('no manifest', row['refusal'])

    def test_the_source_check_reads_the_role_handshake(self):
        import build
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / 'crates/typed-store/src/lib.rs'
            path.parent.mkdir(parents=True)
            path.write_text('''pub fn validate_distributed_node_role(
    runs_consensus: bool,
) -> std::io::Result<()> {
    if cfg!(feature = "sharded-wal") && (runs_consensus || !bounded) {
        return Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "no"));
    }
    Ok(())
}
''')
            capable, reason = build.consensus_role(root)
            self.assertFalse(capable)
            self.assertIn('rejects runs_consensus', reason)
            path.write_text('''pub fn validate_distributed_node_role(
    runs_consensus: bool,
) -> std::io::Result<()> {
    Ok(())
}
''')
            self.assertTrue(build.consensus_role(root)[0])
            path.unlink()
            self.assertFalse(build.consensus_role(root)[0])


class FiveOwnerGate(unittest.TestCase):
    def gate(self, error=None, spent=371.63):
        class Fake:
            def __init__(self):
                self.calls = []

            def admit_campaign_cap(self, ceiling, *, value=None, watch_stop_usd=None):
                self.calls.append((ceiling, value['campaign']['spent_usd'], watch_stop_usd))
                if error:
                    raise ValueError(error)
                return {}

        module = Fake()
        row = bench.five_owner_gate(ceiling_cents=12889, budget=gcp_budget.load(),
                                    stop_usd=495.0, spent_usd=spent, module=module)
        return row, module

    def test_a_present_gate_is_the_decision(self):
        row, module = self.gate(error='campaign cap: refused')
        self.assertEqual(row, dict(admitted=False, refusal='campaign cap: refused'))
        self.assertEqual(module.calls, [(12889, 371.63, 495.0)])

    def test_a_present_gate_admits_and_receives_the_override(self):
        row, module = self.gate()
        self.assertTrue(row['admitted'])
        self.assertEqual(module.calls[0][1], 371.63)

    def test_an_absent_gate_falls_back_to_the_local_rule(self):
        class Fake:
            pass

        self.assertIsNone(bench.five_owner_gate(
            ceiling_cents=12889, budget=gcp_budget.load(), stop_usd=495.0,
            module=Fake()))

    def test_the_report_names_the_local_mirror_today(self):
        result = bench.gate_from_inputs(window_hours=8, spent_usd=371.63,
                                        budget=gcp_budget.load())
        self.assertEqual(result['gate']['source'],
                         'local mirror of manual_campaign.admit_campaign_cap')


class DryRun(unittest.TestCase):
    def run_main(self, argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = bench.main(argv)
        return code, json.loads(out.getvalue())

    def build(self, root, *, consensus=True):
        (root / 'binaries').mkdir(parents=True)
        binaries = {}
        for name in BuildGate.NAMES:
            path = root / 'binaries' / name
            path.write_bytes(b'x')
            binaries[name] = hashlib.sha256(b'x').hexdigest()
        (root / 'build-manifest.json').write_text(json.dumps(
            dict(binaries=binaries, consensus=consensus,
                 consensus_reason=('the role handshake rejects runs_consensus'
                                   if not consensus else 'the role handshake admits a consensus node'))))
        return root

    def test_the_default_window_is_refused_by_both_gates(self):
        with TemporaryDirectory() as temp:
            build = self.build(Path(temp), consensus=False)
            code, out = self.run_main(['--dry-run', '--spent-usd', '371.63',
                                       '--window-hours', '8', '--build', str(build)])
        self.assertEqual(code, 1)
        self.assertFalse(out['gate']['admitted'])
        self.assertEqual(out['window']['ceiling_usd'], 128.89)
        self.assertEqual(out['gate']['required_limit_usd'], 500.52)
        self.assertEqual(out['alternative']['window_hours'], 6)
        self.assertEqual(out['planned_minutes'], 177)
        self.assertEqual([row['id'] for row in out['phases']], ['P1', 'P2', 'P3'])
        self.assertFalse(out['build']['launchable'])
        self.assertEqual(len(out['refusals']), 2)

    def test_the_six_hour_window_passes_the_gate_but_the_build_blocks(self):
        with TemporaryDirectory() as temp:
            build = self.build(Path(temp), consensus=False)
            code, out = self.run_main(['--dry-run', '--spent-usd', '371.63',
                                       '--window-hours', '6', '--build', str(build)])
        self.assertEqual(code, 1)
        self.assertTrue(out['gate']['admitted'])
        self.assertEqual(out['gate']['headroom_usd'], 26.7)
        self.assertEqual(len(out['refusals']), 1)
        self.assertIn('consensus', out['refusals'][0])

    def test_a_capable_build_and_the_six_hour_window_exit_zero(self):
        with TemporaryDirectory() as temp:
            build = self.build(Path(temp))
            code, out = self.run_main(['--dry-run', '--spent-usd', '371.63',
                                       '--window-hours', '6', '--build', str(build)])
        self.assertEqual(code, 0)
        self.assertTrue(out['build']['launchable'])
        self.assertEqual(out['refusals'], [])

    def test_a_capable_build_and_the_eight_hour_window_still_refuses_money(self):
        with TemporaryDirectory() as temp:
            build = self.build(Path(temp))
            code, out = self.run_main(['--dry-run', '--spent-usd', '371.63',
                                       '--window-hours', '8', '--build', str(build)])
        self.assertEqual(code, 1)
        self.assertTrue(out['build']['launchable'])
        self.assertFalse(out['gate']['admitted'])
        self.assertEqual(len(out['refusals']), 1)

    def test_the_file_spend_is_reported_when_no_override_is_given(self):
        with TemporaryDirectory() as temp:
            build = self.build(Path(temp))
            code, out = self.run_main(['--dry-run', '--window-hours', '8',
                                       '--build', str(build)])
        self.assertEqual(out['budget']['spent_source'], 'budget.json')
        self.assertEqual(out['budget']['spent_usd'], 76.4)
        self.assertTrue(out['gate']['admitted'])
        self.assertEqual(code, 0)


if __name__ == '__main__':
    unittest.main()

