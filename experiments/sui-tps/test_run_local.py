"""Process lifecycle, genesis naming and native config documents.

These pieces are outside the dry plan: they need a real process or a real
directory, but not a Sui binary or a network.
"""
from pathlib import Path
import json
import sys
import tempfile
import time
import unittest

import yaml

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import plan
import run as harness

# The provisioning protocol lives in the checkpoint harness, exactly as the
# runner imports it.
if str(harness.CHECKPOINT) not in sys.path:
    sys.path.insert(0, str(harness.CHECKPOINT))
import deployment


def sleeper(seconds=30, *, ignore_term=False):
    script = 'import signal, sys, time\n'
    if ignore_term:
        script += 'signal.signal(signal.SIGTERM, signal.SIG_IGN)\n'
    script += f'time.sleep({seconds})\n'
    return [sys.executable, '-c', script]


class LocalRun(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def args(self, mode='native'):
        return harness.parse_args(['--mode', mode, '--bin-dir', str(self.root),
                                  '--workdir', str(self.root / 'run')])

    def test_service_starts_and_stops_with_one_signal(self):
        service = harness.Service('sleeper', sleeper(), run=harness.Run(self.args()),
                                  role='test',
                                  log_path=self.root / 'sleeper.log')
        service.start()
        self.assertIsNotNone(service.pid)
        self.assertTrue(service.alive())
        record = service.stop(grace=10)
        self.assertEqual(record['signal'], 'SIGTERM')
        self.assertFalse(record['forced'])
        self.assertFalse(record['still_alive'])
        self.assertFalse(service.alive())

    def test_a_sigterm_ignoring_process_is_forced(self):
        service = harness.Service('stubborn', sleeper(60, ignore_term=True),
                                  run=harness.Run(self.args()), role='test',
                                  log_path=self.root / 'stubborn.log')
        service.start()
        time.sleep(0.5)   # let the child install its SIGTERM handler
        record = service.stop(grace=0.5)
        self.assertTrue(record['forced'])
        self.assertIn('SIGTERM', record['signal'])
        self.assertFalse(record['still_alive'])

    def test_stop_marker_precedes_the_signal(self):
        marker = self.root / 'stop'
        service = harness.Service('marker', sleeper(60), run=harness.Run(self.args()),
                                  role='test', log_path=self.root / 'marker.log')
        service.start()
        record = service.stop(grace=1, stop_file=str(marker))
        self.assertTrue(marker.exists())
        self.assertEqual(record['signal'], 'stop-file+SIGTERM')


class SamplerErrors(unittest.TestCase):
    def test_errors_are_capped_with_a_total(self):
        class DummyRun:
            run_id = 'errors'
        sampler = harness.Sampler(DummyRun(), {}, {})
        for index in range(150):
            sampler._error(node='n', error=f'e{index}')
        self.assertEqual(sampler.error_count, 150)
        self.assertEqual(len(sampler.errors), 100)
        self.assertEqual(sampler.errors[0]['error'], 'e0')


class GenesisNaming(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.run_dir = Path(self.tmp.name) / 'run'
        self.genesis = self.run_dir / 'data' / 'genesis'
        self.genesis.mkdir(parents=True)
        configs = []
        for index in range(4):
            address = f'/ip4/127.0.0.1/tcp/{39090 + 10 * index}/https'
            path = self.genesis / f'127.0.0.1-{39090 + 10 * index}.yaml'
            path.write_text(
                yaml.safe_dump(dict(
                    **{'db-path': f'/genesis/authorities_db/{index}',
                       'network-address': address,
                       'json-rpc-address': f'127.0.0.1:{39091 + 10 * index}',
                       'metrics-address': f'127.0.0.1:{39089 + 10 * index}',
                       'admin-interface-port': str(45000 + index)},
                    **{'consensus-config': {'db-path': f'/genesis/consensus/{index}',
                                            'db-retention-epochs': 0},
                       'p2p-config': {'listen-address': f'127.0.0.1:{39095 + 10 * index}'}}),
                    sort_keys=False))
            configs.append(dict(**{'network-address': address}))
        (self.genesis / 'network.yaml').write_text(
            yaml.safe_dump(dict(validator_configs=configs)))
        (self.genesis / 'fullnode.yaml').write_text(
            yaml.safe_dump(dict(**{'db-path': '/genesis/full_node_db/x',
                                   'json-rpc-address': '0.0.0.0:9000',
                                   'metrics-address': '127.0.0.1:39189',
                                   'admin-interface-port': '45571',
                                   'p2p-config': {'listen-address': '0.0.0.0:8084'}}),
                           sort_keys=False))

    def harness_run(self):
        args = harness.parse_args(['--mode', 'native', '--bin-dir', '/tmp',
                                   '--workdir', str(self.run_dir)])
        return harness.Run(args)

    def test_renames_committee_order_and_patches_paths(self):
        runner = self.harness_run()
        runner.canonicalise_genesis(self.genesis)
        for index in range(4):
            self.assertTrue((self.genesis / f'validator-config-{index}.yaml').is_file())
        self.assertEqual(len(list(self.genesis.glob('127.0.0.1-*.yaml'))), 0)
        runner.patch_configs()
        document = yaml.safe_load(
            (self.genesis / 'validator-config-2.yaml').read_text())
        self.assertEqual(document['db-path'], str(self.run_dir / 'data/validator-2'))
        self.assertEqual(document['consensus-config']['db-path'],
                         str(self.run_dir / 'data/consensus-2'))
        self.assertEqual(document['metrics-address'], '127.0.0.1:29312')
        self.assertEqual(document['json-rpc-address'], '127.0.0.1:29512')
        self.assertEqual(document['admin-interface-port'], 29412)
        # The untouched fields keep the genesis values.
        self.assertEqual(document['network-address'],
                         '/ip4/127.0.0.1/tcp/39110/https')
        fullnode = yaml.safe_load((self.genesis / 'fullnode.yaml').read_text())
        self.assertEqual(fullnode['db-path'], str(self.run_dir / 'data/fullnode'))
        self.assertEqual(fullnode['p2p-config']['listen-address'],
                         '127.0.0.1:29700')

    def test_missing_validator_config_fails_closed(self):
        (self.genesis / '127.0.0.1-39090.yaml').unlink()
        with self.assertRaises(ValueError):
            self.harness_run().canonicalise_genesis(self.genesis)


class Versions(unittest.TestCase):
    def test_git_revision_is_read_from_the_version_string(self):
        self.assertEqual(
            harness.version_commit('sui-node 1.63.0-9d2c6f0b1c'), '9d2c6f0b1c')
        self.assertEqual(
            harness.version_commit('sui-node 1.63.0-9d2c6f0b1c-dirty'), '9d2c6f0b1c')
        self.assertIsNone(harness.version_commit('sui-node 1.63.0'))
        self.assertIsNone(harness.version_commit(None))
        self.assertIsNone(harness.version_commit('garbage'))

    def test_a_binary_without_version_support_is_recorded_as_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'custom'
            path.write_text('#!/bin/sh\nexit 2\n')
            path.chmod(0o755)
            self.assertIsNone(harness.binary_version(path))


class BeginNative(unittest.TestCase):
    def test_begin_records_a_valid_native_plan_with_config_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            for name in ('sui', 'sui-node', 'stress'):
                path = tmp / name
                path.write_text('#!/bin/sh\n')
                path.chmod(0o755)
            args = harness.parse_args(['--mode', 'native', '--bin-dir', str(tmp),
                                       '--workdir', str(tmp / 'run'),
                                       '--target-base', '120',
                                       '--phase-seconds', '300'])
            runner = harness.Run(args)
            runner.prepare_workdir()
            runner.begin()
            plan = runner.plan
            self.assertEqual(plan['mode'], 'native')
            self.assertEqual(plan['load']['profile']['targets'], [120, 170])
            for row in plan['validators']:
                self.assertEqual(row['distributed_config']['databases'], {})
                self.assertEqual(row['env']['SUI_SHARDED_WAL_CONFIG'],
                                 row['remote_config'])
                self.assertTrue(row['remote_config'].endswith('config.json'))
                self.assertIsNone(row['deployment_dir'])
            self.assertEqual(plan['fullnode']['env']['SUI_SHARDED_WAL_CONFIG'],
                             plan['fullnode']['remote_config'])
            self.assertTrue((tmp / 'run/plan.json').is_file())
            self.assertTrue((tmp / 'run/plan.txt').is_file())


class Provisioning(unittest.TestCase):
    """`deployment.prepare` with the exact arguments the mixed run uses."""

    def schema(self, root):
        for namespace in plan.REMOTE_NAMESPACES:
            directory = root / 'schema' / namespace
            directory.mkdir(parents=True)
            (directory / 'shape.json').write_text('{}')
            (directory / 'shape.yaml').write_text('tables: []\n')
            (directory / 'manifest.json').write_text(json.dumps(
                dict(namespace=namespace, path='/x', backend='native')))
        return deployment.schemas(root / 'schema', 'native')

    def test_two_namespaces_two_owners_per_validator(self):
        import json
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            schema = self.schema(root)
            live = root / 'data' / 'validator-0' / 'live'
            (root / 'deploy').mkdir()
            directory = root / 'deploy' / 'validator-0'
            config, nodes = deployment.prepare(
                directory, schema, live,
                shape_yamls={name: (root / 'schema' / name / 'shape.yaml').read_text()
                             for name in plan.REMOTE_NAMESPACES},
                hosts=['127.0.0.110', '127.0.0.111'],
                port=plan.CONTROL_PORT_BASE, transport='tcp',
                coordinator_cache=8 * deployment.MIB, shard_cache=0,
                owners=2, owner_tier='native', live_transport='tcp')
            self.assertEqual(config['root'], str(live))
            self.assertEqual(set(config['databases']), set(plan.REMOTE_NAMESPACES))
            for namespace, database in config['databases'].items():
                self.assertEqual(len(database['endpoints']), 2)
                self.assertEqual(database['live_nvme']['leased_durability'], 'native')
                self.assertEqual(database['read_lanes'], 2)
            self.assertEqual(len(nodes), 4)
            controls = [node['launch'] for node in nodes]
            self.assertEqual(len(controls), len(set(controls)))
            ports = sorted(int(config['databases'][node['namespace']]
                               ['endpoints'][node['partition']]['address'].rsplit(':', 1)[1])
                           for node in nodes)
            self.assertEqual(len(ports), len(set(ports)))
            self.assertEqual(sorted(ports), [24100, 24101, 24102, 24103])
            self.assertTrue(all(node['live_target_pool']['address'].startswith('127.0.0.11')
                                for node in nodes))
            stored = json.loads((directory / 'config.json').read_text())
            self.assertEqual(stored, json.loads(json.dumps(config)))
            self.assertEqual(json.loads((directory / 'nodes.json').read_text()), nodes)


class NativeDocuments(unittest.TestCase):
    def test_empty_database_document_per_validator(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            args = harness.parse_args(['--mode', 'native', '--bin-dir', str(tmp),
                                       '--workdir', str(tmp / 'run')])
            runner = harness.Run(args)
            runner.plan = plan.build_plan(
                'native', workdir=str(tmp / 'run'), bin_dir=str(tmp),
                sui_node=tmp / 'sui-node', sui=tmp / 'sui', stress=tmp / 'stress')
            for row in runner.plan['validators']:
                row['distributed_config'] = plan.distributed_config(
                    'native', row['live'])
            runner.write_native_configs()
            import json
            rows = list(runner.plan['validators']) + [runner.plan['fullnode']]
            for row in rows:
                document = json.loads(Path(row['remote_config']).read_text())
                self.assertEqual(document['root'], row['live'])
                self.assertEqual(document['databases'], {})


if __name__ == '__main__':
    unittest.main()
