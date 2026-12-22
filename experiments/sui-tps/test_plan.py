"""Config-generation and phase-plan tests; no process, no filesystem race."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import plan


VALIDATOR_CONFIG = """\
protocol-key-pair:
  value: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=
db-path: /genesis/authorities_db/abc
network-address: /ip4/127.0.0.1/tcp/39093/https
json-rpc-address: 127.0.0.1:39091
metrics-address: 127.0.0.1:39089
admin-interface-port: 45561
consensus-config:
  db-path: /genesis/consensus_db/abc
  db-retention-epochs: 0
  parameters:
    db-path: untouched
p2p-config:
  listen-address: 127.0.0.1:39095
  external-address: /ip4/127.0.0.1/tcp/39095
  state-sync:
    checkpoint-content-timeout-ms: 10000
"""

FULLNODE_CONFIG = """\
db-path: /genesis/full_node_db/def
network-address: /ip4/127.0.0.1/tcp/39193/https
json-rpc-address: 0.0.0.0:9000
metrics-address: 127.0.0.1:39189
admin-interface-port: 45571
p2p-config:
  listen-address: 0.0.0.0:8084
  external-address: /ip4/127.0.0.1/tcp/39195
"""


def mixed_plan(tmp):
    return plan.build_plan(
        'mixed', workdir=str(tmp), bin_dir=str(tmp),
        sui_node=tmp / 'sui-node', sui=tmp / 'sui', stress=tmp / 'stress',
        storage_node=tmp / 'storage-node', targets=(100, 250, 500),
        seconds=300, mix='transfer', epoch_ms=3_600_000)


class Genesis(unittest.TestCase):
    def test_argv_pins_committee_epoch_and_directory(self):
        argv = plan.genesis_argv('/bin/sui', '/run/genesis', epoch_ms=1000)
        self.assertEqual(argv[:4], ['/bin/sui', 'genesis', '--force',
                                    '--committee-size'])
        self.assertIn('4', argv)
        self.assertEqual(argv[argv.index('--working-dir') + 1], '/run/genesis')
        self.assertEqual(argv[argv.index('--epoch-duration-ms') + 1], '1000')

    def test_rejects_bad_epoch(self):
        with self.assertRaises(ValueError):
            plan.genesis_argv('sui', '/x', epoch_ms=0)


class NodeConfigPatch(unittest.TestCase):
    def test_replaces_only_pinned_fields(self):
        patched = plan.patch_node_config(
            VALIDATOR_CONFIG, db_path='/run/validator-0',
            json_rpc='127.0.0.1:29510', metrics='127.0.0.1:29310',
            admin_port='29410', consensus_db_path='/run/consensus-0')
        self.assertIn('db-path: /run/validator-0', patched)
        self.assertIn('json-rpc-address: 127.0.0.1:29510', patched)
        self.assertIn('metrics-address: 127.0.0.1:29310', patched)
        self.assertIn('admin-interface-port: 29410', patched)
        # The consensus store is the nested one; its parameters keep their keys.
        self.assertIn('  db-path: /run/consensus-0', patched)
        self.assertIn('    db-path: untouched', patched)
        # Untouched fields survive verbatim.
        self.assertIn('network-address: /ip4/127.0.0.1/tcp/39093/https', patched)
        self.assertIn('checkpoint-content-timeout-ms: 10000', patched)

    def test_fullnode_patch_keeps_consensus_absent(self):
        patched = plan.patch_node_config(
            FULLNODE_CONFIG, db_path='/run/fullnode', json_rpc='127.0.0.1:29600',
            metrics='127.0.0.1:29300', admin_port='29400',
            p2p_listen='127.0.0.1:29700')
        self.assertIn('db-path: /run/fullnode', patched)
        self.assertIn('listen-address: 127.0.0.1:29700', patched)
        self.assertNotIn('consensus-config', patched)

    def test_missing_top_level_field_fails_closed(self):
        with self.assertRaises(ValueError):
            plan.patch_node_config(FULLNODE_CONFIG.replace('db-path:', 'x-db-path:'),
                                   db_path='/run/fullnode')

    def test_missing_consensus_section_fails_closed(self):
        with self.assertRaises(ValueError):
            plan.patch_node_config(FULLNODE_CONFIG, consensus_db_path='/run/c')


class Placement(unittest.TestCase):
    def test_native_document_lists_no_database(self):
        document = plan.distributed_config('native', '/run/live')
        self.assertEqual(document, {'root': '/run/live', 'databases': {}})
        env = plan.validator_env('native', '/run/config.json')
        self.assertEqual(env['SUI_SHARDED_WAL_CONFIG'], '/run/config.json')
        self.assertEqual(env['TH_SYNC_WRITES'], 'false')
        self.assertEqual(plan.remote_namespaces('native'), [])

    def test_mixed_names_the_two_unbounded_namespaces(self):
        document = plan.distributed_config('mixed', '/run/live')
        self.assertEqual(document['root'], '/run/live')
        self.assertEqual(document['databases'], ['store/perpetual', 'checkpoints'])
        env = plan.validator_env('mixed', '/run/config.json')
        self.assertEqual(env['SUI_SHARDED_WAL_CONFIG'], '/run/config.json')
        self.assertEqual(plan.remote_namespaces('mixed'),
                         ['store/perpetual', 'checkpoints'])

    def test_every_mode_needs_a_config_document(self):
        with self.assertRaises(ValueError):
            plan.validator_env('native', None)

    def test_plan_per_validator_configs_and_env(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            built = mixed_plan(tmp)
            plan.validate(built)
            self.assertEqual(len(built['validators']), 4)
            configs = {row['config'] for row in built['validators']}
            self.assertEqual(len(configs), 4)
            for row in built['validators']:
                self.assertEqual(row['remote_namespaces'],
                                 ['store/perpetual', 'checkpoints'])
                self.assertEqual(row['distributed_config'],
                                 {'root': row['live'],
                                  'databases': ['store/perpetual', 'checkpoints']})
                self.assertEqual(row['env']['SUI_SHARDED_WAL_CONFIG'],
                                 row['remote_config'])
                self.assertTrue(row['remote_config'].endswith('config.json'))
                self.assertEqual(len(row['owners']), 1)

    def test_owner_assignment_is_disjoint_and_covers_both_namespaces(self):
        with tempfile.TemporaryDirectory() as tmp:
            built = mixed_plan(Path(tmp))
            controls = []
            addresses = set()
            for row in built['validators']:
                self.assertEqual([slot['slot'] for slot in row['owners']], [0])
                for slot in row['owners']:
                    addresses.add(slot['address'])
                    namespaces = [process['namespace']
                                  for process in slot['owner_processes']]
                    self.assertEqual(namespaces, ['store/perpetual', 'checkpoints'])
                    controls += [process['control'] for process in slot['owner_processes']]
            self.assertEqual(len(controls), len(set(controls)))
            self.assertEqual(len(controls), 8)
            self.assertEqual(len(addresses), 4)
            self.assertEqual(built['placement']['owner_processes'], 8)

    def test_native_plan_has_no_owner_processes(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            built = plan.build_plan(
                'native', workdir=str(tmp), bin_dir=str(tmp),
                sui_node=tmp / 'sui-node', sui=tmp / 'sui', stress=tmp / 'stress')
            plan.validate(built)
            self.assertEqual(built['placement']['owner_processes'], 0)
            self.assertTrue(all(row['owners'] == [] for row in built['validators']))
            self.assertEqual(built['placement']['remote_namespaces'], [])
            self.assertEqual(built['fullnode']['distributed_config'],
                             {'root': built['fullnode']['live'], 'databases': {}})
            self.assertTrue(built['fullnode']['remote_config'].endswith('config.json'))
            for row in built['validators']:
                self.assertEqual(row['distributed_config'],
                                 {'root': row['live'], 'databases': {}})
                self.assertTrue(row['remote_config'].endswith('config.json'))

    def test_colliding_ports_fail_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            built = mixed_plan(Path(tmp))
            built['validators'][1]['ports']['metrics'] = \
                built['validators'][0]['ports']['metrics']
            with self.assertRaises(ValueError):
                plan.validate(built)


class PaperProfile(unittest.TestCase):
    def test_local_base_keeps_the_paper_ratio(self):
        self.assertEqual(plan.paper_targets(120), (120, 170))
        self.assertEqual(plan.paper_targets(6000), (6000, 8500))
        self.assertEqual(plan.DEFAULT_TARGETS, (120, 170))
        self.assertAlmostEqual(plan.PHASE_RATIO, 8500 / 6000, places=6)

    def test_profile_is_recorded_in_the_plan(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            built = plan.build_plan(
                'native', workdir=str(tmp), bin_dir=str(tmp),
                sui_node=tmp / 'sui-node', sui=tmp / 'sui', stress=tmp / 'stress',
                target_base=120, seconds=300, workers=7, client_threads=6,
                server_threads=5, sui_commit='deadbeef',
                engine_snapshot='cafebabe', machine=dict(hostname='h'))
            profile = built['load']['profile']
            self.assertEqual(profile['targets'], [120, 170])
            self.assertEqual(profile['client_processes'], 1)
            self.assertEqual(profile['target_qps_per_client'], [120, 170])
            self.assertEqual(profile['in_flight_ratio'], 4)
            self.assertEqual(profile['workers'], 7)
            self.assertEqual(profile['transfer_accounts'], 5)
            self.assertEqual(profile['mix_weights']['p1'],
                             dict(shared_counter=0, transfer_object=100))
            self.assertEqual(built['provenance']['sui_commit'], 'deadbeef')
            self.assertEqual(built['provenance']['engine_snapshot'], 'cafebabe')
            text = plan.plan_text(built)
            self.assertIn('load profile', text)
            self.assertIn('ratio=1.416667', text)

    def test_bad_base_fails(self):
        for base in (0, -1, 1.5, '120'):
            with self.subTest(base=base), self.assertRaises(ValueError):
                plan.paper_targets(base)


class Phases(unittest.TestCase):
    def test_three_scaled_phases(self):
        phases = plan.phase_plan('native', (100, 250, 500), 300, 'transfer')
        self.assertEqual(phases['phase_count'], 3)
        self.assertEqual(phases['total_seconds'], 900)
        self.assertEqual([row['target_qps'] for row in phases['phases']],
                         [100, 250, 500])
        for row in phases['phases']:
            self.assertEqual(row['duration'], '300s')
            self.assertEqual(row['transfer_object'], 100)
            self.assertEqual(row['shared_counter'], 0)

    def test_shared_counter_mix_is_fifty_fifty(self):
        phases = plan.phase_plan('mixed', (100,), 60, 'shared-counter')
        row = phases['phases'][0]
        self.assertEqual((row['shared_counter'], row['transfer_object']), (50, 50))

    def test_bad_targets_fail(self):
        for targets in ((), (0,), (100, 100), ('100',)):
            with self.subTest(targets=targets), self.assertRaises(ValueError):
                plan.phase_plan('native', targets, 60, 'transfer')
        with self.assertRaises(ValueError):
            plan.phase_plan('native', (100,), 0, 'transfer')
        with self.assertRaises(ValueError):
            plan.phase_plan('native', (100,), 60, 'unknown')


class StressArgument(unittest.TestCase):
    def test_phase_arguments_include_stats_and_mix(self):
        phase = dict(target_qps=250, duration='300s', shared_counter=0,
                     transfer_object=100)
        argv = plan.stress_argv('/bin/stress', '/g/genesis.blob', '/g/sui.keystore',
                                '0xabc', 'http://127.0.0.1:29600', phase,
                                stats_path='/run/p2-stats.json')
        self.assertEqual(argv[0], '/bin/stress')
        for flag in ('--target-qps', '--in-flight-ratio', '--num-workers',
                     '--benchmark-stats-path', '--run-duration'):
            self.assertIn(flag, argv)
        self.assertEqual(argv[argv.index('--target-qps') + 1], '250')
        self.assertEqual(argv[argv.index('--run-duration') + 1], '300s')
        self.assertEqual(argv[argv.index('--shared-counter') + 1], '0')
        self.assertEqual(argv[argv.index('--transfer-object') + 1], '100')
        self.assertEqual(argv[argv.index('bench') + 1], '--target-qps')
        self.assertEqual(argv[argv.index('--num-transfer-accounts') + 1], '5')

    def test_bad_phase_fails(self):
        with self.assertRaises(ValueError):
            plan.stress_argv('stress', 'g', 'k', '0x1', 'http://x',
                             dict(target_qps=0, duration='1s'))


class DryRun(unittest.TestCase):
    """The acceptance dry run: the full plan, no genesis and no process."""

    def test_text_and_json_plans(self):
        with tempfile.TemporaryDirectory() as tmp:
            command = [sys.executable, str(HERE / 'run.py'), '--mode', 'mixed',
                       '--dry-run', '--bin-dir', tmp, '--workdir', tmp,
                       '--targets', '100,250,500', '--phase-seconds', '300']
            text = subprocess.run(command, capture_output=True, text=True, timeout=120)
            self.assertEqual(text.returncode, 0, text.stderr)
            for needle in ('LOCAL mixed plan', 'genesis', 'store/perpetual',
                           'checkpoints', 'owner slot 0',
                           'fullnode', 'databases={}',
                           'phase p1', 'phase p3', 'target=500 TPS', 'duration=300s',
                           'SUI_SHARDED_WAL_CONFIG',
                           "databases=['store/perpetual', 'checkpoints']", 'sui-node'):
                self.assertIn(needle, text.stdout)
            machine = subprocess.run(command + ['--json'], capture_output=True,
                                     text=True, timeout=120)
            self.assertEqual(machine.returncode, 0, machine.stderr)
            built = json.loads(machine.stdout)
            self.assertEqual(built['mode'], 'mixed')
            self.assertEqual(len(built['validators']), 4)
            self.assertEqual(built['placement']['owner_processes'], 8)
            self.assertEqual(built['timing']['total_seconds'], 900)




class OneValidatorVariant(unittest.TestCase):
    """The one-validator local net: one validator, two owners, same layout."""

    def test_single_validator_plan_has_one_validator_and_two_owners(self):
        with tempfile.TemporaryDirectory() as tmp:
            built = plan.build_plan(
                'mixed', workdir=tmp, bin_dir=tmp,
                sui_node=Path(tmp) / 'sui-node', sui=Path(tmp) / 'sui',
                stress=Path(tmp) / 'stress', committee=1)
            plan.validate(built)
            self.assertEqual(built['committee'], 1)
            self.assertEqual(len(built['validators']), 1)
            self.assertEqual(built['placement']['owner_processes'], 2)
            self.assertEqual(built['genesis']['validators'],
                             [f'{tmp}/data/genesis/validator-config-0.yaml'])
            self.assertEqual(built['genesis']['argv'][built['genesis']['argv'].index(
                '--committee-size') + 1], '1')

    def test_committee_outside_the_local_range_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            for committee in (0, 5):
                with self.assertRaises(ValueError):
                    plan.build_plan(
                        'native', workdir=tmp, bin_dir=tmp,
                        sui_node=Path(tmp) / 'sui-node', sui=Path(tmp) / 'sui',
                        stress=Path(tmp) / 'stress', committee=committee)


class ContractModes(unittest.TestCase):
    def test_native_defaults_and_opt_in_arm_are_recorded(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            native = mixed_plan(root)
            self.assertEqual(native['contract']['visibility'], 'native')
            self.assertEqual(native['contract']['recovery'], 'native')
            opted = plan.build_plan(
                'mixed', workdir=str(root), bin_dir=str(root),
                sui_node=root / 'sui-node', sui=root / 'sui',
                stress=root / 'stress', storage_node=root / 'storage-node',
                targets=(100,), seconds=1, mix='transfer',
                epoch_ms=3_600_000, visibility='global_prefix',
                recovery='committed_witness')
            self.assertEqual(opted['contract']['visibility'], 'global_prefix')
            self.assertEqual(opted['contract']['recovery'], 'committed_witness')
            with self.assertRaises(ValueError):
                plan.build_plan(
                    'native', workdir=str(root), bin_dir=str(root),
                    sui_node=root / 'sui-node', sui=root / 'sui',
                    stress=root / 'stress', visibility='owner_prefix')
            with self.assertRaisesRegex(ValueError, 'no remote database'):
                plan.build_plan(
                    'native', workdir=str(root), bin_dir=str(root),
                    sui_node=root / 'sui-node', sui=root / 'sui',
                    stress=root / 'stress', visibility='global_prefix')
            native = plan.build_plan(
                'native', workdir=str(root), bin_dir=str(root),
                sui_node=root / 'sui-node', sui=root / 'sui',
                stress=root / 'stress')
            self.assertIsNone(native['contract']['visibility'],
                              'the native arm has no coordinator contract')
            self.assertIsNone(native['contract']['recovery'])


if __name__ == '__main__':
    unittest.main()
