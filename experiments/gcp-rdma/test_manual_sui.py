"""The three-host Sui launcher: shape, gcloud argv and the stage handshake.

The launcher runs against a fake gcloud transport that executes each command
locally, a fake five-binary build, and a fake run.py that imports the real
`validate_resources` contract. Owners are real processes with real /proc
sampling; no cloud account, no engine and no nvmet are required.
"""
import hashlib
import json
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

import gcp_api
import gcs_ledger
import host_exec
import manual_sui
from test_gcs_ledger import FakeObjectStore
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
CHECKPOINT = HERE.parent / 'sui-checkpoint'
EXPERIMENTS = HERE.parent


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class LocalGcloud:
    """Executes the `--command` of each gcloud argv on this host.

    Two logical hosts share one filesystem, so the single absolute guest root
    the manifest requires is translated to a per-host directory before
    execution. The launcher still records the manifest root.
    """

    def __init__(self, root, guest_root):
        self.root, self.guest_root = Path(root), Path(guest_root)
        self.calls = []

    def __call__(self, argv, stdin=None):
        self.calls.append(argv)
        command = next((arg.split('=', 1)[1] for arg in argv
                        if arg.startswith('--command=')), None)
        if command is None:
            raise AssertionError(f'not a gcloud ssh command: {argv}')
        host = argv[3]
        translated = command.replace(str(self.guest_root),
                                     str(self.root / 'hosts' / host / 'guest'))
        completed = subprocess.run(['bash', '-c', translated], input=stdin,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   timeout=120)
        return completed.returncode, completed.stdout, completed.stderr


class FakeBuild:
    def __init__(self, root):
        self.root = root
        self.binaries = root / 'binaries'
        self.binaries.mkdir(parents=True)
        sources = root / 'sources/tidehunter-sharded-wal/experiments'
        scripts = sources / 'sui-checkpoint'
        scripts.mkdir(parents=True)
        for name in ('build.py', 'deployment.py', 'prepare_external.py',
                     'checkpoint_support.py', 'disk_collector.py',
                     'campaign_ledger.py'):
            shutil.copy2(CHECKPOINT / name, scripts / name)
        shutil.copy2(EXPERIMENTS / 'resident_config.py', sources / 'resident_config.py')
        shutil.copy2(EXPERIMENTS / 'portable_transport.py', sources / 'portable_transport.py')
        shutil.copy2(EXPERIMENTS / 'read_allowance.py', sources / 'read_allowance.py')
        # Keep the real validator importable for the fake runner.
        shutil.copy2(CHECKPOINT / 'run.py', scripts / 'run_contract.py')
        for name in ('sui-node-native', 'sui-node-remote', 'state-audit', 'rocksdb-audit'):
            (self.binaries / name).write_text('fake\n')
        owner = self.binaries / 'storage-node'
        owner.write_text(textwrap.dedent("""\
            #!/usr/bin/env python3
            import pathlib, sys, time, yaml
            launch = pathlib.Path(sys.argv[2])
            buffer = bytearray(1 << 20)
            stop = launch.parent / 'stop'
            (launch.parent / 'ready').write_text('ready')
            while not stop.exists():
                time.sleep(0.05)
            """))
        owner.chmod(0o755)
        (root / 'source-manifest.json').write_text(json.dumps(
            {'tidehunter-sharded-wal': {'files': {}}, 'sui': {'files': {}}}))
        manifest = {'protocol': 9, 'fabric': True,
                    'source_archive_sha256': 'a' * 64,
                    'source_manifest_sha256': digest(root / 'source-manifest.json'),
                    'binaries': {path.name: digest(path) for path in self.binaries.iterdir()}}
        (root / 'build-manifest.json').write_text(json.dumps(manifest))
        (scripts / 'run.py').write_text(textwrap.dedent("""\
            import argparse, hashlib, json, time
            from pathlib import Path
            import run_contract

            parser = argparse.ArgumentParser()
            for name in ('--build', '--fixture', '--output', '--external-config',
                         '--external-resources', '--external-stage-dir', '--durability-tier'):
                parser.add_argument(name)
            parser.add_argument('--owners', type=int)
            parser.add_argument('--deadline', type=int)
            parser.add_argument('--fragment-mib', type=int)
            parser.add_argument('--disk-sample-seconds', type=int)
            args, _ = parser.parse_known_args()
            config = Path(args.external_config)
            resources = Path(args.external_resources)
            stage = Path(args.external_stage_dir)
            build_root = Path(args.build)
            Path(args.output).mkdir(parents=True, exist_ok=True)
            sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
            binding = dict(config_sha256=sha(config),
                           build_manifest_sha256=sha(build_root / 'build-manifest.json'),
                           checkpoint_digest='EhUPyfwLGDEKH5Ssg3nFbVAHwi4XA87xNKvnFEo3ZJb6')
            stage.mkdir(parents=True, exist_ok=True)
            def publish(name):
                row = dict(binding, stage=name, unix_ns=time.time_ns())
                for file in (name + '.json', 'stage.json'):
                    temporary = stage / (file + '.tmp')
                    temporary.write_text(json.dumps(row))
                    temporary.replace(stage / file)
                return row
            start = publish('remote-starting')
            time.sleep(1.5)
            finish = publish('remote-finished')
            publish('resources-required')
            deadline = time.time() + 30
            while not (stage / 'resources-ready').exists():
                if time.time() > deadline:
                    raise SystemExit(3)
                time.sleep(0.1)
            manifest = json.loads((config.parent / 'external-manifest.json').read_text())
            run_contract.validate_resources(json.loads(resources.read_text()),
                                            manifest, binding, [start, finish])
            (Path(args.output) / 'experiment').mkdir(exist_ok=True)
            (Path(args.output) / 'experiment/results.json').write_text(
                json.dumps(dict(complete=True, audit=dict(all_equal=True))))
            (Path(args.output) / 'receipt.json').write_text(json.dumps(dict(complete=True)))
            (Path(args.output) / 'evidence.tar.gz').write_bytes(b'evidence')
            """))

    def fixture(self, root):
        fixture = root / 'fixture'
        fixture.mkdir()
        (fixture / 'experiment').mkdir()
        (fixture / 'experiment/results.json').write_text('{"frozen": true}\n')
        (fixture / 'distributed.yaml').write_text(
            f'db-path: {fixture}/distributed/full_node_db/94970e38de08\n')
        return fixture

    def schema(self, root):
        schema = root / 'native-schema/live/perpetual'
        schema.mkdir(parents=True)
        (schema / 'manifest.json').write_text(
            json.dumps({'namespace': 'live/perpetual', 'backend': 'native'}))
        (schema / 'shape.json').write_text('{}')
        (schema / 'shape.yaml').write_text('key_spaces: []\n')
        return root / 'native-schema'


INJECTOR_RECORD = {
    'schema': 1, 'kind': 'w1_controller_loss', 'ok': True, 'reason': None,
    'readback_equal': True, 'fail_stop_count': 0, 'reconnect_seconds': 0.2,
    'live_delta': {'available': True, 'errors': 0, 'namespace_connects': 1,
                   'by_counter': {'resume_attempts_total': 2,
                                  'resume_rewrites_total': 1,
                                  'resume_frames_total': 7,
                                  'resume_refused_total': 0}},
}


class MailboxDouble(host_exec.HostExecution):
    """A mailbox-shaped executor: one recorded request per host command.

    Shell commands run locally against a per-host guest root, and the
    controller-loss request is answered with a canned injector record, so no
    sysfs, no JSON-RPC and no engine are needed.
    """

    def __init__(self, root, guest_root, *, record=None, code=0, fleet=None):
        self.root, self.guest_root = Path(root), Path(guest_root)
        self.fleet = fleet
        self.record = dict(INJECTOR_RECORD if record is None else record)
        self.code = code
        self.requests = []

    def execute(self, host, command, *, stdin=None):
        self.requests.append(dict(host=host, command=command))
        if 'fault_inject.py' in command:
            words = shlex.split(command)
            output = Path(words[words.index('--output') + 1])
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(self.record))
            return self.code, json.dumps(dict(ok=self.record.get('ok'))).encode(), b''
        translated = command.replace(str(self.guest_root),
                                     str(self.root / 'hosts' / host / 'guest'))
        completed = subprocess.run(['bash', '-c', translated], input=stdin,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   timeout=120)
        return completed.returncode, completed.stdout, completed.stderr


FLEET = [{'index': index, 'role': 'coordinator' if index == 0 else 'owner',
          'name': 'bench-' + 'a' * 16 + '-' + str(index), 'id': str(500 + index),
          'zone': 'us-central1-a', 'internal_ip': '10.128.0.' + str(4 + index),
          'rdma_ip': '10.20.0.' + str(21 + index)} for index in range(3)]


class FleetAddresses(unittest.TestCase):
    """The control and live-target addresses of one fleet state."""

    def test_tcp_control_uses_the_default_subnet_and_rdma_uses_the_fabric(self):
        control, live = manual_sui.fleet_hosts(
            FLEET, [FLEET[1]['name'], FLEET[2]['name']],
            transport='tcp', live_transport='rdma')
        self.assertEqual(control, ['10.128.0.5', '10.128.0.6'])
        self.assertEqual(live, ['10.20.0.22', '10.20.0.23'])

    def test_a_verbs_control_fabric_binds_the_irdma_address(self):
        control, live = manual_sui.fleet_hosts(
            FLEET, [FLEET[1]['name'], FLEET[2]['name']],
            transport='efa', live_transport='rdma')
        self.assertEqual(control, ['10.20.0.22', '10.20.0.23'])
        self.assertEqual(live, control)

    def test_a_tcp_live_transport_stays_on_the_default_subnet(self):
        control, live = manual_sui.fleet_hosts(
            FLEET, [FLEET[1]['name']], transport='tcp', live_transport='tcp')
        self.assertEqual(control, ['10.128.0.5'])
        self.assertEqual(live, control)

    def test_a_rehearsal_keeps_the_addresses_it_was_given(self):
        self.assertEqual(manual_sui.fleet_hosts(None, ['10.0.0.2'], transport='tcp',
                                                live_transport='rdma'),
                         (['10.0.0.2'], ['10.0.0.2']))

    def test_an_unknown_host_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'not a host of this fleet'):
            manual_sui.fleet_hosts(FLEET, ['owner-x'], transport='tcp',
                                   live_transport='rdma')


class ControllerLossAddresses(unittest.TestCase):
    """The injector must read the config the replay actually runs."""

    def fixture(self, directory, name, value=True):
        root = Path(directory)
        root.mkdir(parents=True, exist_ok=True)
        body = 'json-rpc-address: 127.0.0.1:34765\nmetrics-address: 127.0.0.1:43985\n'
        (root / f'{name}.yaml').write_text(body if value else 'metrics-address: x:1\n')

    def test_the_campaign_fixture_has_only_the_distributed_template(self):
        with tempfile.TemporaryDirectory() as directory:
            self.fixture(directory, 'distributed')
            self.assertFalse((Path(directory) / 'remote.yaml').exists())
            self.assertEqual(manual_sui.controller_loss_addresses(directory),
                             ('127.0.0.1:34765', '127.0.0.1:43985'))

    def test_generated_remote_config_wins_when_present(self):
        with tempfile.TemporaryDirectory() as directory:
            self.fixture(directory, 'distributed')
            self.fixture(directory, 'remote')
            self.assertEqual(manual_sui.controller_loss_addresses(directory),
                             ('127.0.0.1:34765', '127.0.0.1:43985'))

    def test_a_fixture_without_a_config_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, 'no remote or distributed config'):
                manual_sui.controller_loss_addresses(directory)


class LauncherShape(unittest.TestCase):
    def test_one_coordinator_and_two_distinct_owners(self):
        self.assertEqual(manual_sui.plan('h0', ['h1', 'h2']),
                         {'coordinator': 'h0', 'owners': ['h1', 'h2']})
        for owners in (['h1'], ['h1', 'h2', 'h3']):
            with self.subTest(owners=owners), self.assertRaises(ValueError):
                manual_sui.plan('h0', owners)
        for coordinator, owners in (('h1', ['h1', 'h2']), ('h0', ['h1', 'h1']),
                                    ('', ['h1', 'h2'])):
            with self.subTest(coordinator=coordinator, owners=owners), \
                    self.assertRaises(ValueError):
                manual_sui.plan(coordinator, owners)

    def test_gcloud_argv_names_the_host_and_zone(self):
        remote = host_exec.GcloudSsh('us-central1-a')
        self.assertEqual(remote.argv('owner-1', 'true'), [
            'gcloud', 'compute', 'ssh', 'owner-1', '--zone', 'us-central1-a',
            '--quiet', '--command=true'])


class LauncherHandshake(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.build = FakeBuild(self.root / 'build')
        self.fixture = self.build.fixture(self.root)
        self.schema = self.build.schema(self.root)
        self.gcloud = LocalGcloud(self.root, self.root / 'guest')
        self.saved = manual_sui.proc_sampler.SAMPLE_SECONDS
        manual_sui.proc_sampler.SAMPLE_SECONDS = 0.2
        self.addCleanup(setattr, manual_sui.proc_sampler, 'SAMPLE_SECONDS', self.saved)

    def launcher(self, directory='', **overrides):
        base = self.root / directory if directory else self.root
        values = dict(
            remote=host_exec.GcloudSsh('us-central1-a', runner=self.gcloud),
            build_root=self.build.root, fixture=self.fixture,
            output=base / 'run', guest_root=self.root / 'guest',
            stage_dir=base / 'stages', config_dir=base / 'external-config',
            resources=base / 'resources.json', tier='native', owners=2,
            deadline=900, transport='efa', live_transport='rdma', schema=self.schema,
            cleanup_root=self.root / 'nvmet')
        values.update(overrides)
        return manual_sui.SuiLauncher(**values)

    def test_resume_skips_a_passed_cell_and_reruns_a_stale_one(self):
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        hosts = manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3'])
        first = self.launcher(ledger=ledger, allow_local_ledger=True).run(hosts)
        self.assertTrue(first['complete'])
        self.assertEqual(ledger.status('stage1', 'sui-replay'), 'passed')
        self.assertFalse(first['ledger']['uploaded'])
        calls = len(self.gcloud.calls)
        skipped = self.launcher(ledger=ledger, resume=True,
                                allow_local_ledger=True).run(hosts)
        self.assertTrue(skipped['skipped'])
        self.assertEqual(len(self.gcloud.calls), calls)
        # A changed knob hashes differently and reruns in a fresh output.
        stale = self.launcher('stale', ledger=ledger, resume=True, fragment_mib=16,
                              allow_local_ledger=True).run(hosts)
        self.assertTrue(stale['complete'])
        self.assertNotIn('skipped', stale)
        self.assertEqual(ledger.entries[('stage1', 'sui-replay')]['attempts'], 2)

    def test_a_local_pass_needs_the_explicit_rehearsal_escape(self):
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        hosts = manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3'])
        with self.assertRaises(ValueError):
            self.launcher(ledger=ledger).run(hosts)
        self.assertEqual(ledger.status('stage1', 'sui-replay'), 'failed')

    def test_handshake_satisfies_the_runner_resource_contract(self):
        receipt = self.launcher().run(manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertTrue(receipt['complete'])
        self.assertEqual(receipt['owners'], 2)
        self.assertTrue((self.root / 'stages/resources-ready').is_file())
        resources = json.loads((self.root / 'resources.json').read_text())
        self.assertEqual(set(resources['hosts']), {'10.0.0.2', '10.0.0.3'})
        for host in resources['hosts'].values():
            self.assertTrue(host['complete'] and host['cleanup_complete'])
            self.assertTrue(host['all_namespaces_healthy'])
            self.assertTrue(host['namespaces'])
            self.assertTrue(all(row['healthy'] for row in host['samples']
                                if row['unix_ns'] >= min(
                                    r['unix_ns'] for r in host['samples'])))

    def test_prepare_names_the_two_owner_hosts_and_three_external_flags(self):
        launcher = self.launcher()
        launcher.run(manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        prepare = next(command for command in launcher.local_commands
                       if 'prepare_external' in ' '.join(command))
        text = ' '.join(prepare)
        self.assertIn('--hosts 10.0.0.2,10.0.0.3', text)
        self.assertIn('--live-hosts 10.0.0.2,10.0.0.3', text)
        self.assertIn('--port 9400', text)
        self.assertIn('--owners 2', text)
        run = next(command for command in launcher.local_commands
                   if '/run.py' in ' '.join(command))
        text = ' '.join(run)
        self.assertIn('--external-config', text)
        self.assertIn('--external-resources', text)
        self.assertIn('--external-stage-dir', text)
        self.assertIn('--durability-tier native', text)

    def test_the_prepared_launch_listens_on_the_control_port_and_exports_the_fabric(self):
        launcher = self.launcher()
        launcher.run(manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        launches = sorted(launcher.config_dir.glob('*/node-*/launch.yaml'))
        self.assertEqual([path.parent.name for path in launches], ['node-0', 'node-1'])
        # The owner control port is 9400 and each partition adds its index.
        self.assertIn('listen: 10.0.0.2:9400', launches[0].read_text())
        self.assertIn('listen: 10.0.0.3:9401', launches[1].read_text())
        self.assertNotIn('listen: coordinator', launches[0].read_text())

    def test_a_fleet_state_resolves_the_launch_files_to_the_guest_addresses(self):
        remote = MailboxDouble(self.root, self.root / 'guest', fleet=FLEET)
        # The campaign control transport is TCP on the default subnet; the live
        # NVMe-oF target is exported on the falcon-rdma subnet.
        launcher = self.launcher(remote=remote, transport='tcp')
        launcher.run(manual_sui.plan(FLEET[0]['name'],
                                     [FLEET[1]['name'], FLEET[2]['name']]))
        prepare = next(command for command in launcher.local_commands
                       if 'prepare_external' in ' '.join(command))
        text = ' '.join(prepare)
        self.assertIn('--hosts 10.128.0.5,10.128.0.6', text)
        self.assertIn('--live-hosts 10.20.0.22,10.20.0.23', text)
        launches = sorted(launcher.config_dir.glob('*/node-*/launch.yaml'))
        self.assertEqual([path.parent.name for path in launches], ['node-0', 'node-1'])
        self.assertIn('listen: 10.128.0.5:9400', launches[0].read_text())
        self.assertIn('listen: 10.128.0.6:9401', launches[1].read_text())
        self.assertIn('address: 10.20.0.22', launches[0].read_text())
        self.assertIn('address: 10.20.0.23', launches[1].read_text())

    def test_a_verbs_cell_listens_on_the_irdma_address(self):
        remote = MailboxDouble(self.root, self.root / 'guest', fleet=FLEET)
        launcher = self.launcher(remote=remote)
        launcher.run(manual_sui.plan(FLEET[0]['name'],
                                     [FLEET[1]['name'], FLEET[2]['name']]))
        launches = sorted(launcher.config_dir.glob('*/node-*/launch.yaml'))
        self.assertIn('listen: 10.20.0.22:9400', launches[0].read_text())

    def test_run_command_repeats_the_shared_knobs_once_and_matches_the_config(self):
        launcher = self.launcher(coordinator_cache_mib=0, shard_cache_mib=0)
        hosts = manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3'])
        launcher.run(hosts)
        command = next(command for command in launcher.local_commands
                       if '/run.py' in ' '.join(command))
        for flag in ('--coordinator-cache-mib', '--shard-cache-mib'):
            self.assertEqual(command.count(flag), 1, flag)
        argv = launcher.run_command()
        config = json.loads((launcher.config_dir / 'config.json').read_text())
        manifest = json.loads((launcher.config_dir / 'external-manifest.json').read_text())
        read_cache = {row['read_cache_bytes'] for row in config['databases'].values()}
        self.assertEqual(read_cache, {int(argv[argv.index('--coordinator-cache-mib') + 1]) * 1024 * 1024})
        self.assertEqual(manifest['shard_cache_bytes'],
                         int(argv[argv.index('--shard-cache-mib') + 1]) * 1024 * 1024)
        self.assertEqual(read_cache, {0})
        self.assertEqual(manifest['shard_cache_bytes'], 0)

    def test_profiling_and_resident_reads_reach_both_owners_and_the_runner(self):
        policy = self.root / 'resident-reads.json'
        policy.write_text(json.dumps(dict(
            source_bytes=0, source_regions=0, destination_bytes=0,
            destination_slots=0, max_read_bytes=0, max_handles=0,
            require_device_read=False)))
        launcher = self.launcher(write_profile_limit=5, resident_reads=policy)
        hosts = manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3'])
        launcher.run(hosts)
        prepare = next(command for command in launcher.local_commands
                       if 'prepare_external' in ' '.join(command))
        runner = next(command for command in launcher.local_commands
                      if '/run.py' in ' '.join(command))
        for command in (prepare, runner):
            text = ' '.join(command)
            self.assertEqual(text.count('--write-profile-limit'), 1)
            self.assertIn('--write-profile-limit 5', text)
            self.assertEqual(text.count('--resident-reads'), 1)
            self.assertIn(f'--resident-reads {policy.resolve()}', text)
        config = json.loads((launcher.config_dir / 'config.json').read_text())
        manifest = json.loads((launcher.config_dir / 'external-manifest.json').read_text())
        self.assertEqual({row['write_profile_limit'] for row in config['databases'].values()}, {5})
        self.assertEqual(manifest['write_profile_limit'], 5)

    def test_bucket_prefix_passes_only_after_a_verified_upload(self):
        store = FakeObjectStore()
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        launcher = self.launcher(ledger=ledger, store=store,
                                 bucket='mysten-research-bench-artifacts',
                                 prefix='campaign-hybrid-sui-2026-11-25')
        receipt = launcher.run(manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'sui-replay'), 'passed')
        prefix = 'campaign-hybrid-sui-2026-11-25'
        ledger_key = f'{prefix}/campaign-ledger.json'
        self.assertIn(ledger_key, store.objects)
        uploaded = {key for key in store.objects if key != ledger_key}
        self.assertEqual(len(uploaded), len(receipt['upload']['evidence']))
        for key in uploaded:
            self.assertTrue(key.startswith(
                f'{prefix}/stage1/evidence/sui-replay/attempt-1/'), key)
        for row in receipt['upload']['evidence']:
            data, generation = store.objects[row['key']]
            self.assertEqual(hashlib.sha256(data).hexdigest(), row['sha256'])
            self.assertEqual(row['generation'], generation)
        stored, generation = gcs_ledger.ObjectStoreLedger(store).get(ledger_key)
        self.assertEqual(generation, receipt['upload']['ledger']['generation'])
        self.assertEqual(stored, ledger.to_bytes())
        mirror = json.loads((self.root / 'run/upload-receipt.json').read_text())
        self.assertEqual(mirror['ledger']['sha256'], receipt['upload']['ledger']['sha256'])
        self.assertTrue(all(Path(row['path']).is_file() for row in mirror['evidence']))

    def test_failed_upload_never_passes_the_cell(self):
        store = FakeObjectStore()
        store.put = lambda *args, **kwargs: (_ for _ in ()).throw(
            gcp_api.ApiError(503, 'unavailable'))
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        launcher = self.launcher(ledger=ledger, store=store,
                                 bucket='mysten-research-bench-artifacts',
                                 prefix='campaign-hybrid-sui-2026-11-25')
        with self.assertRaises(gcp_api.ApiError):
            launcher.run(manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'sui-replay'), 'failed')
        self.assertIn('unavailable', ledger.entries[('stage1', 'sui-replay')]['failure'])
        self.assertFalse((self.root / 'run/upload-receipt.json').exists())

    def test_existing_stage_marker_is_refused(self):
        stage = self.root / 'stages'
        stage.mkdir()
        (stage / 'remote-starting.json').write_text('{}')
        with self.assertRaisesRegex(ValueError, 'fresh'):
            self.launcher().run(manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))


class ControllerLossCells(unittest.TestCase):
    def test_cell_ids_follow_the_plan_and_refuse_a_mismatch(self):
        self.assertEqual(manual_sui.controller_loss_cell_id(
            'stage1', 'mid-frame', 'native'), 'S1-4-mid-frame-native')
        self.assertEqual(manual_sui.controller_loss_cell_id(
            'stage2', 'during-flush', 'synchronous'), 'M7-during-flush-synchronous')
        self.assertEqual(manual_sui.controller_loss_cell_id(
            'stage2', 'after-adoption', 'native', 'M7-after-adoption-native'),
            'M7-after-adoption-native')
        with self.assertRaises(ValueError):
            manual_sui.controller_loss_cell_id('stage2', 'mid-frame', 'native',
                                               'S1-4-mid-frame-native')
        with self.assertRaises(ValueError):
            manual_sui.controller_loss_cell('stage3', 'mid-frame', 'native')

    def test_live_window_matches_the_prepared_owner_pool(self):
        self.assertEqual(manual_sui.live_window(0), (4420, 4435))
        self.assertEqual(manual_sui.live_window(1), (4484, 4499))
        with self.assertRaises(ValueError):
            manual_sui.live_window(-1)

    def test_the_gate_fires_only_on_its_own_counter_edge(self):
        clock = [0.0]
        state = dict(watermark=2, writes=10, adoptions=0, flushes=0)
        def metrics(url):
            return ('tidehunter_nvmeof_live_completed_write_ops_total %d\n'
                    'tidehunter_nvmeof_live_adoption_async_exchanges_total %d\n'
                    'tidehunter_nvmeof_live_adoption_sync_exchanges_total 0\n'
                    'tidehunter_nvmeof_live_leased_flushes_total %d\n'
                    'tidehunter_nvmeof_live_leased_flush_covered_frames_total 0\n'
                    % (state['writes'], state['adoptions'], state['flushes']))
        cases = {'mid-frame': 'writes', 'after-adoption': 'adoptions',
                 'during-flush': 'flushes'}
        for point, knob in cases.items():
            with self.subTest(point=point):
                state.update(watermark=2, writes=10, adoptions=0, flushes=0)
                gate = manual_sui.ControllerLoss(
                    point=point, host='h0', address='10.0.0.2',
                    service=4420, service_max=4435, transport='rdma',
                    metrics_url='http://127.0.0.1:9000/metrics',
                    rpc_address='127.0.0.1:9000', output=Path('/nonexistent'),
                    at_checkpoints=2,
                    now=lambda: clock[0], latest=lambda address: state['watermark'],
                    metrics=metrics)
                clock[0] = 0.0
                self.assertFalse(gate.poll(None))
                clock[0] = 1.0
                self.assertFalse(gate.poll(None))
                state['watermark'] += 1
                state[knob] += 1
                clock[0] = 2.0
                fired, reason = gate.fires(gate.samples[-2], gate.sample())
                self.assertTrue(fired, reason)

    def test_the_gate_cannot_fire_on_the_real_startup_ramp(self):
        """The fleet-A mid-frame series: the counter edge alone is not a point.

        `fixtures/s1-4-mid-frame-attempt2-gate.json` is the 27-sample gate
        series of `S1-4-mid-frame-native/attempt-2`. The old gate fired on its
        last pair (7 -> 3,611 write ops over 26.1 s of node start-up); with the
        mid-replay aim of 888 checkpoints of 1,776 the same pair is refused.
        """
        series = json.loads((HERE / 'fixtures' / 's1-4-mid-frame-attempt2-gate.json').read_text())
        gate = manual_sui.ControllerLoss(
            point=series['point'], host='h0', address='10.0.0.2',
            service=4420, service_max=4435, transport='rdma', metrics_url='',
            rpc_address='127.0.0.1:9000', output=Path('/nonexistent'),
            at_checkpoints=series['bound'] // 2)
        self.assertEqual(gate.aim, 888)
        verdicts = [gate.fires(previous, current) for previous, current
                    in zip(series['samples'], series['samples'][1:])]
        self.assertFalse(any(fired for fired, _ in verdicts))
        # The old gate's own pair: the previous probe never completed a checkpoint.
        self.assertIn('no completed checkpoint before this sample', verdicts[-1][1])
        # The same edge, with a previous checkpoint, is refused for its position.
        current = dict(series['samples'][-1])
        previous = dict(series['samples'][-2], watermark=147)
        self.assertIn('148 checkpoints done, the point is 888', gate.fires(previous, current)[1])
        self.assertFalse(gate.fires(previous, current)[0])
        # The same pair past the aim is the point.
        gate.aim, gate.bound = 148, series['bound']
        self.assertTrue(gate.fires(previous, current)[0])

    def test_the_gate_reads_the_run_bound_and_needs_progress(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            gate = manual_sui.ControllerLoss(
                point='mid-frame', host='h0', address='10.0.0.2', service=4420,
                service_max=4435, transport='rdma', metrics_url='',
                rpc_address='127.0.0.1:9000', output=output)
            self.assertIsNone(gate.aim_from_run())
            # The frozen Sui form run.py writes before it starts the node.
            (output / 'remote.yaml').write_text(
                'json-rpc-address: 127.0.0.1:34765\nrun-with-range:\n  Checkpoint: 1776\n')
            self.assertEqual(manual_sui.replay_bound(output), 1776)
            self.assertEqual(gate.aim_from_run(), 888)
            # A truncated or non-integer bound is not a stated bound.
            (output / 'remote.yaml').write_text('run-with-range:\n  Checkpoint: 1776\n'
                                                'next: [\n')
            self.assertIsNone(manual_sui.replay_bound(output))
            (output / 'remote.yaml').write_text('run-with-range:\n  Epoch: 2\n')
            self.assertIsNone(manual_sui.replay_bound(output))
            gate = manual_sui.ControllerLoss(
                point='mid-frame', host='h0', address='10.0.0.2', service=4420,
                service_max=4435, transport='rdma', metrics_url='',
                rpc_address='127.0.0.1:9000', output=output, at_checkpoints=10)
            stalled = dict(watermark=20, counters={'completed_write_ops_total': 1.0})
            later = dict(watermark=20, counters={'completed_write_ops_total': 9.0})
            self.assertIn('did not advance', gate.fires(stalled, later)[1])
            earlier = dict(watermark=19, counters={'completed_write_ops_total': 9.0})
            self.assertIn('did not advance', gate.fires(stalled, earlier)[1])
            advancing = dict(watermark=21, counters={'completed_write_ops_total': 9.0})
            self.assertTrue(gate.fires(stalled, advancing)[0])
            first = dict(watermark=None, counters={'completed_write_ops_total': 9.0})
            self.assertIn('no completed checkpoint before this sample',
                          gate.fires(first, advancing)[1])
            boundless = manual_sui.ControllerLoss(
                point='mid-frame', host='h0', address='10.0.0.2', service=4420,
                service_max=4435, transport='rdma', metrics_url='',
                rpc_address='127.0.0.1:9000', output=output / 'absent')
            self.assertIn('the replay bound is not yet stated',
                          boundless.fires(stalled, advancing)[1])
            self.assertIn('one sample', gate.fires(None, advancing)[1])

    def test_the_gate_fails_closed_without_a_completed_checkpoint(self):
        gate = manual_sui.ControllerLoss(
            point='mid-frame', host='h0', address='10.0.0.2', service=4420,
            service_max=4435, transport='rdma', metrics_url='',
            rpc_address='127.0.0.1:9000', output=Path('/nonexistent'),
            now=lambda: 0.0, latest=lambda address: 0,
            metrics=lambda url: '')
        fired, reason = gate.fires(None, gate.sample())
        self.assertFalse(fired)
        self.assertIn('no completed checkpoint', reason)

    def test_a_missing_counter_fails_closed(self):
        watermarks = iter([5, 6])
        gate = manual_sui.ControllerLoss(
            point='during-flush', host='h0', address='10.0.0.2', service=4420,
            service_max=4435, transport='rdma', metrics_url='http://x/metrics',
            rpc_address='127.0.0.1:9000', output=Path('/nonexistent'),
            at_checkpoints=1, now=lambda: 0.0,
            latest=lambda address: next(watermarks),
            metrics=lambda url: 'tidehunter_nvmeof_live_errors_total 0\n')
        previous = gate.sample()
        current = gate.sample()
        fired, reason = gate.fires(previous, current)
        self.assertFalse(fired)
        self.assertIn('absent from the scrape', reason)

    def test_duplicate_counters_are_refused(self):
        text = ('tidehunter_nvmeof_live_completed_write_ops_total 1\n'
                'tidehunter_nvmeof_live_completed_write_ops_total 2\n')
        with self.assertRaises(ValueError):
            manual_sui.live_sample(text, ('completed_write_ops_total',))
        self.assertEqual(manual_sui.live_sample(
            'tidehunter_nvmeof_live_completed_write_ops_total 7\n',
            ('completed_write_ops_total',)), {'completed_write_ops_total': 7.0})

    def test_the_gate_pools_the_per_database_live_family(self):
        clock = [0.0]
        writes = {'checkpoint': 10, 'epoch': 3}
        watermarks = iter([1, 2])
        def metrics(url):
            return ''.join(f'tidehunter_nvmeof_live_completed_write_ops_total{{db="{db}"}} '
                           f'{value}\n' for db, value in writes.items())
        gate = manual_sui.ControllerLoss(
            point='mid-frame', host='h0', address='10.0.0.2', service=4420,
            service_max=4435, transport='rdma', metrics_url='http://x/metrics',
            rpc_address='127.0.0.1:9000', output=Path('/nonexistent'),
            at_checkpoints=1, now=lambda: clock[0],
            latest=lambda address: next(watermarks), metrics=metrics)
        clock[0] = 0.0
        first = gate.sample()
        self.assertEqual(first['counters'], {'completed_write_ops_total': 13.0})
        writes['epoch'] += 1
        clock[0] = 1.0
        second = gate.sample()
        self.assertTrue(gate.fires(first, second)[0])

    def test_the_real_attempt_carries_every_gate_counter(self):
        text = (CHECKPOINT / 'fixtures/attempt2-remote-final.prom').read_text()
        names = {name for counters in manual_sui.CONTROLLER_LOSS_COUNTERS.values()
                 for name in counters}
        sample = manual_sui.live_sample(text, names)
        for name in names:
            with self.subTest(name=name):
                self.assertIsNotNone(sample[name], name)
        for point in ('mid-frame', 'after-adoption'):
            self.assertTrue(any(sample[name] > 0
                                for name in manual_sui.CONTROLLER_LOSS_COUNTERS[point]),
                            point)


class ControllerLossInjection(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.build = FakeBuild(self.root / 'build')
        self.fixture = self.build.fixture(self.root)
        self.schema = self.build.schema(self.root)
        self.saved = manual_sui.proc_sampler.SAMPLE_SECONDS
        manual_sui.proc_sampler.SAMPLE_SECONDS = 0.2
        self.addCleanup(setattr, manual_sui.proc_sampler, 'SAMPLE_SECONDS', self.saved)

    def gate(self, remote, point='mid-frame', output=None, **overrides):
        state = dict(watermark=0, writes=0, adoptions=0, flushes=0)
        def latest(address):
            state['watermark'] += 1
            return state['watermark']
        def metrics(url):
            for knob in ('writes', 'adoptions', 'flushes'):
                state[knob] += 1
            return ('tidehunter_nvmeof_live_completed_write_ops_total %d\n'
                    'tidehunter_nvmeof_live_adoption_async_exchanges_total %d\n'
                    'tidehunter_nvmeof_live_adoption_sync_exchanges_total 0\n'
                    'tidehunter_nvmeof_live_leased_flushes_total %d\n'
                    'tidehunter_nvmeof_live_leased_flush_covered_frames_total 0\n'
                    % (state['writes'], state['adoptions'], state['flushes']))
        values = dict(
            point=point, host='coordinator', address='10.0.0.2',
            service=4420, service_max=4435, transport='rdma',
            metrics_url='http://127.0.0.1:9000/metrics',
            rpc_address='127.0.0.1:9000',
            output=Path(output or self.root / 'run'), gate_timeout=30.0,
            probe_seconds=0.2, at_checkpoints=1,
            now=time.monotonic, latest=latest, metrics=metrics)
        values.update(overrides)
        return manual_sui.ControllerLoss(**values)

    def launcher(self, remote, gate, output=None, **overrides):
        values = dict(
            remote=remote,
            build_root=self.build.root, fixture=self.fixture,
            output=Path(output or self.root / 'run'), guest_root=self.root / 'guest',
            stage_dir=self.root / 'stages', config_dir=self.root / 'external-config',
            resources=self.root / 'resources.json', tier='native', owners=2,
            deadline=900, transport='efa', live_transport='rdma', schema=self.schema,
            controller_loss=gate, cleanup_root=self.root / 'nvmet')
        values.update(overrides)
        return manual_sui.SuiLauncher(**values)

    def test_an_observed_point_injects_and_passes_the_cell(self):
        remote = MailboxDouble(self.root, self.root / 'guest')
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        intents = self.root / 'coordinator-intents'
        gate = self.gate(remote, intents=intents)
        receipt = self.launcher(remote, gate, ledger=ledger, cell_id='S1-4-mid-frame-native',
                                allow_local_ledger=True).run(
            manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertTrue(receipt['complete'])
        self.assertEqual(receipt['controller_loss']['point'], 'mid-frame')
        self.assertTrue(receipt['controller_loss']['injector_ok'])
        self.assertEqual(ledger.status('stage1', 'S1-4-mid-frame-native'), 'passed')
        injector = [row for row in remote.requests if 'fault_inject.py' in row['command']]
        self.assertEqual(len(injector), 1)
        self.assertEqual(injector[0]['host'], 'coordinator')
        words = shlex.split(injector[0]['command'])
        self.assertIn('--service-max', words)
        self.assertEqual(words[words.index('--service-max') + 1], '4435')
        self.assertEqual(words[words.index('--address') + 1], '10.0.0.2')
        self.assertNotIn('--nqn', words)
        self.assertEqual(words[words.index('--intents') + 1], str(intents))
        evidence = json.loads((self.root / 'run/controller-loss/evidence.json').read_text())
        self.assertTrue(evidence['injected'])
        self.assertIn('kernel_log', evidence)
        self.assertEqual(evidence['kernel_log']['host'], 'coordinator')
        self.assertEqual(evidence['intents'], str(intents))
        self.assertGreaterEqual(len(evidence['samples']), 2)
        progress = evidence['progress']
        self.assertEqual((progress['at'], progress['fraction'], progress['bound']),
                         (1, 0.5, None))
        self.assertGreaterEqual(progress['watermark_from_gate'], 1)
        self.assertEqual(evidence['injector']['ok'], True)
        self.assertTrue((self.root / 'run/controller-loss/mid-frame.json').is_file())
        names = {row['name'] for row in self.launcher(remote, gate).artifacts()}
        self.assertIn('controller-loss/evidence.json', names)
        self.assertIn('controller-loss/mid-frame.json', names)

    def test_the_kernel_log_window_labels_udev_probe_lines(self):
        gate = self.gate(MailboxDouble(self.root, self.root / 'guest'))

        class Remote:
            def run(self, host, command, *, stdin=None, check=True):
                self.command = command
                return 0, (
                    b'2026-11-26T10:00:00,000000+00:00 host kernel: nvme nvme1: '
                    b'failed to reconnect\n'
                    b'2026-11-26T10:00:01,000000+00:00 host systemd-udevd[9]: '
                    b'blkid: Buffer I/O error on dev nvme1n1\n'), b''

        remote = Remote()
        window = gate.kernel_log(remote, '2026-11-26T09:59:59Z', '2026-11-26T10:00:02Z')
        self.assertTrue(window['available'])
        self.assertEqual((window['since'], window['until']),
                         ('2026-11-26T09:59:59Z', '2026-11-26T10:00:02Z'))
        self.assertEqual(window['since_dmesg'], '2026-11-26 09:59:59')
        self.assertEqual(window['until_dmesg'], '2026-11-26 10:00:02')
        self.assertIn("--since '2026-11-26 09:59:59'", remote.command)
        self.assertIn("--until '2026-11-26 10:00:02'", remote.command)
        self.assertEqual(len(window['lines']), 2)
        self.assertEqual(len(window['other']), 1)
        self.assertEqual(len(window['udev_probe']), 1)
        self.assertIn('Buffer I/O error', window['udev_probe'][0])

    def test_an_unreadable_kernel_log_is_recorded_without_gating(self):
        gate = self.gate(MailboxDouble(self.root, self.root / 'guest'))

        class Denied:
            def run(self, host, command, *, stdin=None, check=True):
                return 1, b'', b'dmesg: read kernel buffer failed: Operation not permitted'

        window = gate.kernel_log(Denied(), '2026-11-26T09:59:59Z')
        self.assertFalse(window['available'])
        self.assertIn('Operation not permitted', window['reason'])
        self.assertFalse(window['lines'])
        denied = Denied()
        self.assertIsNone(gate.kernel_log(denied, None)['since'])
    def test_the_intent_root_is_derived_from_the_coordinator_root(self):
        launcher = self.launcher(MailboxDouble(self.root, self.root / 'guest'), None)
        root = launcher.remote_root()
        self.assertEqual(root.name, '94970e38de08', "the fixture names the database")
        args = SimpleNamespace(controller_loss_intents=None)
        self.assertEqual(manual_sui.controller_loss_intent_root(args, launcher), root,
                         'the engine registers one intent directory per namespace '
                         'beneath this root')
        override = self.root / 'operator-intents'
        self.assertEqual(
            manual_sui.controller_loss_intent_root(
                SimpleNamespace(controller_loss_intents=override), launcher),
            override, 'an explicit override still wins')

    def test_the_derived_intent_root_reaches_the_injector(self):
        remote = MailboxDouble(self.root, self.root / 'guest')
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        launcher = self.launcher(remote, None)
        derived = manual_sui.controller_loss_intent_root(
            SimpleNamespace(controller_loss_intents=None), launcher)
        gate = self.gate(remote, intents=derived)
        receipt = self.launcher(remote, gate, ledger=ledger,
                                cell_id='S1-4-mid-frame-native',
                                allow_local_ledger=True).run(
            manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertTrue(receipt['complete'])
        injector = [row for row in remote.requests if 'fault_inject.py' in row['command']]
        words = shlex.split(injector[0]['command'])
        self.assertEqual(words[words.index('--intents') + 1], str(derived))
        evidence = json.loads((self.root / 'run/controller-loss/evidence.json').read_text())
        self.assertEqual(evidence['intents'], str(derived))
        self.assertEqual(
            derived, self.root / 'run/remote/full_node_db/94970e38de08',
            'the derived root is the coordinator root the cell prepared')

    def test_a_refused_write_path_preflight_fails_the_cell(self):
        refused = dict(INJECTOR_RECORD, ok=False,
                       reason='no process holds a descriptor on the selected controller namespace',
                       preflight=dict(state='live', devices=['nvme1n1'], holders=[],
                                      sectors_advanced=False, sectors=[]))
        remote = MailboxDouble(self.root, self.root / 'guest', record=refused, code=1)
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        gate = self.gate(remote, intents=self.root / 'coordinator-intents')
        with self.assertRaisesRegex(manual_sui.LaunchError, 'the injector refused'):
            self.launcher(remote, gate, ledger=ledger,
                          cell_id='S1-4-mid-frame-native',
                          allow_local_ledger=True).run(
                manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'S1-4-mid-frame-native'), 'failed')

    def test_an_unobserved_mid_frame_point_fails_the_cell_and_keeps_the_series(self):
        remote = MailboxDouble(self.root, self.root / 'guest')
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        gate = self.gate(remote, gate_timeout=0.2,
                         metrics=lambda url: 'tidehunter_nvmeof_live_completed_write_ops_total 0\n',
                         latest=lambda address: 3)
        with self.assertRaisesRegex(manual_sui.LaunchError, 'was not observed'):
            self.launcher(remote, gate, ledger=ledger,
                          cell_id='S1-4-mid-frame-native',
                          allow_local_ledger=True).run(
                manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'S1-4-mid-frame-native'), 'failed')
        self.assertIn('was not observed',
                      ledger.entries[('stage1', 'S1-4-mid-frame-native')]['failure'])
        evidence = json.loads((self.root / 'run/controller-loss/evidence.json').read_text())
        self.assertFalse(evidence['injected'])
        self.assertTrue(evidence['samples'])
        self.assertTrue(all(not row['counters'].get('completed_write_ops_total')
                            for row in evidence['samples']))
        self.assertFalse([row for row in remote.requests if 'fault_inject.py' in row['command']])

    def test_a_point_the_replay_outruns_keeps_its_gate_series(self):
        """run.py asked for its final evidence while the gate had not fired."""
        remote = MailboxDouble(self.root, self.root / 'guest')
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        gate = self.gate(remote, gate_timeout=600.0,
                         metrics=lambda url: 'tidehunter_nvmeof_live_completed_write_ops_total 0\n',
                         latest=lambda address: 3)
        with self.assertRaisesRegex(manual_sui.LaunchError,
                                    'before the replay requested its final evidence'):
            self.launcher(remote, gate, ledger=ledger,
                          cell_id='S1-4-mid-frame-native',
                          allow_local_ledger=True).run(
                manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'S1-4-mid-frame-native'), 'failed')
        self.assertFalse([row for row in remote.requests if 'fault_inject.py' in row['command']])
        evidence = json.loads((self.root / 'run/controller-loss/evidence.json').read_text())
        self.assertFalse(evidence['injected'])
        self.assertIn('final evidence', evidence['reason'])
        self.assertEqual(evidence['gate_timeout'], 600.0)
        self.assertTrue(evidence['samples'])
        self.assertFalse(any(row['counters'].get('completed_write_ops_total')
                             for row in evidence['samples']))

    def test_a_synchronous_flush_point_that_never_fires_is_not_reached(self):
        remote = MailboxDouble(self.root, self.root / 'guest')
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        gate = self.gate(remote, point='during-flush', gate_timeout=0.2,
                         metrics=lambda url: 'tidehunter_nvmeof_live_leased_flushes_total 0\n',
                         latest=lambda address: 3)
        receipt = self.launcher(remote, gate, ledger=ledger, tier='synchronous',
                                cell_id='S1-4-during-flush-synchronous',
                                allow_local_ledger=True).run(
            manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertTrue(receipt['not_reached'])
        self.assertFalse(receipt['complete'])
        self.assertIn('no flush in replay', receipt['reason'])
        self.assertEqual(ledger.status('stage1', 'S1-4-during-flush-synchronous'),
                         'not_reached')
        self.assertFalse([row for row in remote.requests if 'fault_inject.py' in row['command']])

    def test_the_native_flush_point_is_refused_at_admission(self):
        with self.assertRaisesRegex(ValueError, 'during-flush is unreachable at the native tier'):
            manual_sui.controller_loss_admission('during-flush', 'native')
        manual_sui.controller_loss_admission('during-flush', 'synchronous')
        manual_sui.controller_loss_admission('mid-frame', 'native')
        remote = MailboxDouble(self.root, self.root / 'guest')
        gate = self.gate(remote, point='during-flush')
        with self.assertRaisesRegex(ValueError, 'native tier'):
            self.launcher(remote, gate, allow_local_ledger=True).run(
                manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertFalse(remote.requests)

    def test_the_evidence_carries_the_four_resume_deltas(self):
        remote = MailboxDouble(self.root, self.root / 'guest')
        gate = self.gate(remote)
        receipt = self.launcher(remote, gate, cell_id='S1-4-mid-frame-native',
                                allow_local_ledger=True).run(
            manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(receipt['controller_loss']['point'], 'mid-frame')
        evidence = json.loads((self.root / 'run/controller-loss/evidence.json').read_text())
        self.assertEqual(evidence['resume'], {'resume_attempts_total': 2,
                                              'resume_rewrites_total': 1,
                                              'resume_frames_total': 7,
                                              'resume_refused_total': 0})
        missing = dict(INJECTOR_RECORD, live_delta={'available': True, 'errors': 0,
                                                    'namespace_connects': 1})
        failures = manual_sui.controller_loss_verdict(
            dict(point='mid-frame', injected=True, exit_code=0,
                 injector=missing, resume={}))
        self.assertTrue(any('write-resume counters' in item for item in failures))

    def test_a_failed_injector_record_fails_the_cell(self):
        record = dict(INJECTOR_RECORD, ok=False, reason='owner controller did not reconnect',
                      live_delta={'available': True, 'errors': 0, 'namespace_connects': 0})
        remote = MailboxDouble(self.root, self.root / 'guest', record=record, code=1)
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        with self.assertRaisesRegex(manual_sui.LaunchError, 'did not reconnect'):
            self.launcher(remote, self.gate(remote), ledger=ledger,
                          cell_id='S1-4-mid-frame-native',
                          allow_local_ledger=True).run(
                manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'S1-4-mid-frame-native'), 'failed')

    def test_a_new_connection_is_required_after_the_loss(self):
        record = dict(INJECTOR_RECORD,
                      live_delta={'available': True, 'errors': 0, 'namespace_connects': 0})
        remote = MailboxDouble(self.root, self.root / 'guest', record=record)
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        with self.assertRaisesRegex(manual_sui.LaunchError, 'no new verified controller'):
            self.launcher(remote, self.gate(remote), ledger=ledger,
                          cell_id='S1-4-mid-frame-native',
                          allow_local_ledger=True).run(
                manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'S1-4-mid-frame-native'), 'failed')

    def test_a_changed_point_invalidates_a_passed_cell(self):
        remote = MailboxDouble(self.root, self.root / 'guest')
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        hosts = manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3'])
        self.launcher(remote, self.gate(remote), ledger=ledger,
                      cell_id='S1-4-mid-frame-native',
                      allow_local_ledger=True).run(hosts)
        skipped = self.launcher(remote, self.gate(remote), ledger=ledger, resume=True,
                                cell_id='S1-4-mid-frame-native',
                                allow_local_ledger=True).run(hosts)
        self.assertTrue(skipped['skipped'])
        # A different injection target hashes differently, so the same cell
        # reruns in a fresh output instead of being skipped.
        changed = self.launcher(remote, self.gate(
                                    remote,
                                    nqn='nqn.2014-08.org.nvmexpress:uuid:'
                                        '00000000-0000-0000-0000-000000000001',
                                    output=self.root / 'run2'),
                                output=self.root / 'run2', ledger=ledger, resume=True,
                                stage_dir=self.root / 'stages2',
                                config_dir=self.root / 'external-config2',
                                resources=self.root / 'resources2.json',
                                cell_id='S1-4-mid-frame-native',
                                allow_local_ledger=True).run(hosts)
        self.assertNotIn('skipped', changed)
        self.assertEqual(ledger.entries[('stage1', 'S1-4-mid-frame-native')]['attempts'], 2)


class ReviewedCellRows(unittest.TestCase):
    """The reviewed table drives the launcher refusal (F8, F25)."""

    def args(self, **overrides):
        values = dict(stage='stage1', durability_tier='native', fragment_mib=1024,
                      coordinator_cache_mib=0, hold_seconds=0)
        values.update(overrides)
        return SimpleNamespace(**values)

    def test_a_reviewed_row_admits_its_own_geometry(self):
        manual_sui.cell_row_checks(manual_sui.ledger_module.cell('S1-1-native'),
                                   self.args())
        manual_sui.cell_row_checks(
            manual_sui.ledger_module.cell('M3-synchronous'),
            self.args(stage='stage2', durability_tier='synchronous',
                      fragment_mib=64))
        manual_sui.cell_row_checks(manual_sui.ledger_module.cell('M5-hold'),
                                   self.args(stage='stage2', hold_seconds=1800))

    def test_a_reviewed_row_refuses_an_off_plan_geometry(self):
        for cell_id, knobs, needle in (
                ('S1-1-native', dict(fragment_mib=8), '1024'),
                ('S1-1-native', dict(coordinator_cache_mib=8), 'coordinator-cache-mib'),
                ('M3-native', dict(stage='stage2', fragment_mib=1024), '64'),
                ('M5-hold', dict(stage='stage2', hold_seconds=0), 'hold-seconds'),
                ('S1-1-native', dict(durability_tier='synchronous'), 'native cell')):
            with self.subTest(cell=cell_id, knob=needle):
                with self.assertRaisesRegex(SystemExit, needle):
                    manual_sui.cell_row_checks(
                        manual_sui.ledger_module.cell(cell_id), self.args(**knobs))

    def test_the_list_option_prints_the_reviewed_table_without_a_build(self):
        command = [sys.executable, str(HERE / 'manual_sui.py'), '--list', 'stage2']
        completed = subprocess.run(command, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, timeout=60, text=True)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        table = json.loads(completed.stdout)
        ids = {row['id'] for row in table['cells']}
        self.assertIn('M5-hold', ids)
        self.assertIn('M2-cache0-native', ids)
        self.assertNotIn('S1-1-native', ids)
        self.assertEqual(table['count'], len(table['cells']))


class AttemptOutputs(unittest.TestCase):
    """A retry derives its own attempt-scoped output tree (F20)."""

    def test_the_first_attempt_keeps_the_operator_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(manual_sui.attempt_output(Path(tmp) / 'run', 1),
                             Path(tmp) / 'run')

    def test_a_retry_takes_the_next_free_attempt_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / 'run'
            base.mkdir()
            self.assertEqual(manual_sui.attempt_output(base, 1),
                             Path(tmp) / 'run-attempt-2')
            (Path(tmp) / 'run-attempt-2').mkdir()
            self.assertEqual(manual_sui.attempt_output(base, 2),
                             Path(tmp) / 'run-attempt-3')
            self.assertEqual(manual_sui.attempt_output(base, 4),
                             Path(tmp) / 'run-attempt-4')


class HandshakeBounds(unittest.TestCase):
    """The launcher's own wait covers the replays, audits and hold (F26)."""

    def test_the_cap_covers_two_replays_and_eight_audits(self):
        self.assertEqual(manual_sui.handshake_cap(900),
                         2 * 900 + 8 * 600 + 900)
        self.assertEqual(manual_sui.handshake_cap(900, lifecycle=True),
                         3 * 900 + 8 * 600 + 900)
        self.assertEqual(manual_sui.handshake_cap(900, hold_seconds=1800),
                         2 * 900 + 1800 + 8 * 600 + 900)

    def test_an_invalid_bound_is_refused(self):
        with self.assertRaises(ValueError):
            manual_sui.handshake_cap(10)
        with self.assertRaises(ValueError):
            manual_sui.handshake_cap(900, hold_seconds=-1)


class ControlTransport(unittest.TestCase):
    """The campaign topology fixes the control plane; the CLI cannot deviate."""

    def argv(self, transport=None):
        values = ['manual_sui.py', '--build', '/b', '--fixture', '/f', '--schema', '/s',
                  '--output', '/o', '--guest-root', '/g', '--coordinator', 'h0',
                  '--owners', 'h1,h2']
        return values + ([] if transport is None else ['--transport', transport])

    def test_the_default_control_transport_is_the_manifest_topology(self):
        with mock.patch.object(sys, 'argv', self.argv()), \
             mock.patch.object(manual_sui.deployment, 'canonical_transport',
                               return_value={'fabric': {'backend': 'tcp'}}), \
             mock.patch.object(manual_sui.mailbox_exec, 'dispatch',
                               return_value=0) as dispatch:
            self.assertEqual(manual_sui.main(), 0)
        self.assertEqual(dispatch.call_args.args[0].transport, 'tcp')

    def test_a_coordinator_output_outside_the_ssd_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / 'fleet.json'
            state.write_text(json.dumps({'run_id': 'bench-' + 'a' * 16}))
            data = manual_sui.gcp_runtime.run_data_root('bench-' + 'a' * 16)
            argv = ['manual_sui.py', '--build', '/b', '--fixture', '/f',
                    '--schema', '/s', '--output', '/tmp/boot-cell',
                    '--guest-root', str(data / 'guest'),
                    '--coordinator', 'h0', '--owners', 'h1,h2',
                    '--on-coordinator', '--allow-local-ledger',
                    '--fleet-state', str(state)]
            with mock.patch.object(manual_sui, 'kernel_gate'), \
                    mock.patch.object(manual_sui.mailbox_exec.gcp_api,
                                      'rehearsal_endpoint', return_value=None), \
                    mock.patch.object(sys, 'argv', argv), \
                    self.assertRaisesRegex(SystemExit, 'outside the run data root'):
                manual_sui.main()

    def test_a_control_transport_outside_the_topology_is_refused(self):
        with mock.patch.object(sys, 'argv', self.argv('efa')), \
             mock.patch.object(manual_sui.mailbox_exec, 'dispatch') as dispatch, \
             self.assertRaisesRegex(SystemExit, 'differs from the campaign topology'):
            manual_sui.main()
        dispatch.assert_not_called()


class OwnerLogs(unittest.TestCase):
    """A failure copies each owner's log before the boot disk is deleted."""

    GUEST = '/mnt/tidehunter/sui-run'

    class Remote:
        def __init__(self, files):
            self.files, self.reads = files, []

        def run(self, host, command, stdin=None, check=True):
            path = next((token.strip("'") for token in command.split()
                         if token.strip("'").startswith('/') and '/owner-' in token), '')
            name = path.rsplit('/', 1)[-1]
            if command.startswith('ls -1 '):
                rows = [f'{OwnerLogs.GUEST}/{name}' for name in self.files.get(host, {})]
                return 0, ('\n'.join(rows) + ('\n' if rows else '')).encode(), b''
            data = self.files[host][name]
            if command.startswith('stat -c %s '):
                return 0, str(len(data)).encode(), b''
            self.reads.append((host, name, command.split(' ', 1)[0]))
            if command.startswith('tail -c '):
                limit = int(command.split(' ', 3)[2])
                return 0, data[-limit:], b''
            return 0, data, b''

    def launcher(self, files):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        launcher = object.__new__(manual_sui.SuiLauncher)
        launcher.remote = self.Remote(files)
        launcher.output = root / 'out'
        launcher.guest_root = Path(self.GUEST)
        launcher.external = {'hosts': [{'host': 'h1'}, {'host': 'h2'}]}
        launcher.stage, launcher.cell_id, launcher.tier = 'stage1', 'sui-replay', 'native'
        launcher.owners = 2
        return launcher, root

    def test_each_owner_log_lands_bounded_under_owner_logs(self):
        launcher, root = self.launcher({
            'h1': {'owner-0-0.log': b'alpha', 'owner-0-1.log': b'0123456789'},
            'h2': {'owner-1-0.log': b'bravo'}})
        with mock.patch.object(manual_sui, 'OWNER_LOG_LIMIT', 5):
            rows = launcher.collect_owner_logs()
        self.assertEqual([row['name'] for row in rows],
                         ['owner-0-0.log', 'owner-0-1.log', 'owner-1-0.log'])
        self.assertEqual((root / 'out/owner-logs/h1/owner-0-0.log').read_bytes(), b'alpha')
        self.assertEqual((root / 'out/owner-logs/h1/owner-0-1.log').read_bytes(), b'56789')
        self.assertTrue(rows[1]['truncated'])
        self.assertFalse(rows[0]['truncated'])
        index = json.loads((root / 'out/owner-logs/index.json').read_text())
        self.assertEqual(index['limit'], 5)
        self.assertIn(('h1', 'owner-0-1.log', 'tail'), launcher.remote.reads)

    def test_a_failed_cell_collects_the_logs_before_the_upload(self):
        launcher, _root = self.launcher({'h1': {}, 'h2': {}})
        launcher.namespaces = {'h1': []}
        launcher.started = False
        launcher.execute = mock.Mock(side_effect=manual_sui.LaunchError('owner readiness expired'))
        launcher.admit = mock.Mock()
        launcher.identity = mock.Mock(return_value='h')
        launcher.ledger = manual_sui.ledger_module.Ledger(Path(tempfile.mkdtemp()) / 'ledger.json')
        calls = []
        launcher.collect_owner_logs = mock.Mock(side_effect=lambda: calls.append('logs'))
        launcher.record_failure = mock.Mock(side_effect=lambda *_: calls.append('upload'))
        with self.assertRaisesRegex(manual_sui.LaunchError, 'owner readiness expired'):
            launcher.run(manual_sui.plan('h0', ['h1', 'h2']))
        self.assertEqual(calls, ['logs', 'upload'])


class FailureEvidence(unittest.TestCase):
    """A failed attempt uploads its evidence and ledger before the fleet dies."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_persist_failure_uploads_what_exists_and_saves_the_ledger(self):
        store = FakeObjectStore()
        prefix = 'campaign-hybrid-sui-2026-11-25'
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        entry = ledger.begin(stage='stage1', cell_id='S1-1-native',
                             config_hash='h')
        present = self.root / 'results.json'
        present.write_text('{"failure": "boom"}')
        row = manual_sui.upload_module.artifact(present, 'experiment/results.json')
        missing = dict(path=str(self.root / 'absent.json'), name='absent.json',
                       size=0, sha256='0' * 64)
        evidence = manual_sui.upload_module.Evidence(store, prefix)
        result = evidence.persist_failure(entry, [row, missing],
                                          RuntimeError('boom'), ledger=ledger)
        self.assertEqual(result['errors'], [])
        self.assertEqual(entry['status'], 'failed')
        self.assertEqual(entry['failure'], 'boom')
        self.assertEqual(entry['attempts'], 1)
        self.assertEqual([item['key'].split('/attempt-1/', 1)[1]
                          for item in result['uploaded']],
                         ['experiment/results.json'])
        key = (f'{prefix}/stage1/evidence/S1-1-native/attempt-1/'
               'experiment/results.json')
        self.assertIn(key, store.objects)
        stored, _ = gcs_ledger.ObjectStoreLedger(store).get(
            f'{prefix}/campaign-ledger.json')
        recovered = manual_sui.ledger_module.Ledger.from_bytes(stored)
        self.assertEqual(recovered.status('stage1', 'S1-1-native'), 'failed')
        self.assertEqual(recovered.entries[('stage1', 'S1-1-native')]['failure'],
                         'boom')
        self.assertEqual(ledger.entries[('stage1', 'S1-1-native')]['status'], 'failed')

    def test_persist_failure_never_raises_over_the_original_error(self):
        store = FakeObjectStore()
        store.put = lambda *args, **kwargs: (_ for _ in ()).throw(
            gcp_api.ApiError(503, 'unavailable'))
        store.head = lambda *args, **kwargs: (_ for _ in ()).throw(
            gcp_api.ApiError(503, 'unavailable'))
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        entry = ledger.begin(stage='stage1', cell_id='S1-1-native', config_hash='h')
        present = self.root / 'results.json'
        present.write_text('{}')
        row = manual_sui.upload_module.artifact(present, 'experiment/results.json')
        evidence = manual_sui.upload_module.Evidence(store, 'prefix')
        result = evidence.persist_failure(entry, [row], RuntimeError('boom'),
                                          ledger=ledger)
        self.assertTrue(result['errors'])
        self.assertTrue(any('unavailable' in item for item in result['errors']))
        self.assertEqual(entry['status'], 'failed')

    def test_the_launcher_failure_path_uploads_results_and_the_ledger(self):
        build = FakeBuild(self.root / 'build')
        fixture = build.fixture(self.root)
        schema = build.schema(self.root)
        store = FakeObjectStore()
        ledger = manual_sui.ledger_module.Ledger(self.root / 'ledger.json')
        prefix = 'campaign-hybrid-sui-2026-11-25'
        launcher = manual_sui.SuiLauncher(
            remote=host_exec.GcloudSsh('us-central1-a'), build_root=build.root,
            fixture=fixture, output=self.root / 'run', guest_root=self.root / 'guest',
            stage_dir=self.root / 'stages', config_dir=self.root / 'external-config',
            resources=self.root / 'resources.json', tier='native', owners=2,
            deadline=900, transport='efa', live_transport='rdma', schema=schema,
            cleanup_root=self.root / 'nvmet',
            ledger=ledger, cell_id='S1-1-native', store=store,
            bucket='mysten-research-bench-artifacts', prefix=prefix,
            allow_local_ledger=False)
        def execute(hosts):
            (launcher.output / 'experiment').mkdir(parents=True)
            (launcher.output / 'experiment/results.json').write_text(
                '{"failure": "audit differs"}')
            (launcher.output / 'experiment/remote-shutdown-stacks.txt').write_text(
                '# forced kill\n')
            raise manual_sui.LaunchError('audit differs')
        with mock.patch.object(launcher, 'execute', execute):
            with self.assertRaisesRegex(manual_sui.LaunchError, 'audit differs'):
                launcher.run(manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3']))
        self.assertEqual(ledger.status('stage1', 'S1-1-native'), 'failed')
        uploaded = [key for key in store.objects if '/attempt-1/' in key]
        self.assertTrue(any(key.endswith('experiment/results.json')
                            for key in uploaded))
        self.assertTrue(any(key.endswith('experiment/remote-shutdown-stacks.txt')
                            for key in uploaded))
        stored, _ = gcs_ledger.ObjectStoreLedger(store).get(
            f'{prefix}/campaign-ledger.json')
        self.assertEqual(
            manual_sui.ledger_module.Ledger.from_bytes(stored).status(
                'stage1', 'S1-1-native'), 'failed')

    def test_owner_archives_and_oversized_files_stay_out_of_the_upload(self):
        build = FakeBuild(self.root / 'build')
        fixture = build.fixture(self.root)
        schema = build.schema(self.root)
        launcher = manual_sui.SuiLauncher(
            remote=host_exec.GcloudSsh('us-central1-a'), build_root=build.root,
            fixture=fixture, output=self.root / 'run', guest_root=self.root / 'guest',
            stage_dir=self.root / 'stages', config_dir=self.root / 'external-config',
            resources=self.root / 'resources.json', tier='native', owners=2,
            deadline=900, transport='efa', live_transport='rdma', schema=schema,
            cleanup_root=self.root / 'nvmet')
        launcher.config_dir.mkdir(parents=True)
        (launcher.config_dir / 'host-0.tar.gz').write_bytes(b'archive')
        names = {row['name'] for row in launcher.failure_artifacts()}
        self.assertNotIn('external/host-0.tar.gz', names)
        self.assertEqual(launcher.failure_skipped[0]['reason'],
                         'rebuildable owner archive')


class NotReachedIsTerminal(unittest.TestCase):
    """A second unreached point is invalid, and a required cell exits non-zero."""

    def test_the_second_not_reached_attempt_is_terminal_and_never_reruns(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        build = FakeBuild(root / 'build')
        fixture = build.fixture(root)
        schema = build.schema(root)
        ledger = manual_sui.ledger_module.Ledger(root / 'ledger.json')
        saved = manual_sui.proc_sampler.SAMPLE_SECONDS
        manual_sui.proc_sampler.SAMPLE_SECONDS = 0.2
        self.addCleanup(setattr, manual_sui.proc_sampler, 'SAMPLE_SECONDS', saved)
        def gate(remote, output):
            state = dict(watermark=0)
            def latest(address):
                state['watermark'] += 1
                return state['watermark']
            return manual_sui.ControllerLoss(
                point='during-flush', host='coordinator', address='10.0.0.2',
                service=4420, service_max=4435, transport='rdma',
                metrics_url='http://127.0.0.1:9000/metrics',
                rpc_address='127.0.0.1:9000', output=output, gate_timeout=0.2,
                probe_seconds=0.2, at_checkpoints=1, now=time.monotonic, latest=latest,
                metrics=lambda url: 'tidehunter_nvmeof_live_leased_flushes_total 0\n',
                not_reached=True)
        def launcher(directory, remote):
            return manual_sui.SuiLauncher(
                remote=remote, build_root=build.root, fixture=fixture,
                output=root / directory, guest_root=root / 'guest',
                stage_dir=root / (directory + '-stages'),
                config_dir=root / (directory + '-config'),
                resources=root / (directory + '-resources.json'),
                tier='synchronous', owners=2, deadline=900, transport='efa',
                live_transport='rdma', schema=schema,
                cleanup_root=root / 'nvmet',
                controller_loss=gate(remote, root / directory), ledger=ledger,
                cell_id='S1-4-during-flush-synchronous',
                allow_local_ledger=True)
        hosts = manual_sui.plan('coordinator', ['10.0.0.2', '10.0.0.3'])
        first = launcher('run1', MailboxDouble(root, root / 'guest')).run(hosts)
        self.assertEqual(first['status'], 'not_reached')
        self.assertFalse(first['terminal'])
        self.assertEqual(ledger.status('stage1', 'S1-4-during-flush-synchronous'),
                         'not_reached')
        second = launcher('run2', MailboxDouble(root, root / 'guest')).run(hosts)
        self.assertTrue(second['terminal'])
        self.assertEqual(ledger.status('stage1', 'S1-4-during-flush-synchronous'),
                         'invalid')
        remote = MailboxDouble(root, root / 'guest')
        third = launcher('run3', remote).run(hosts)
        self.assertTrue(third['skipped'])
        self.assertEqual(third['status'], 'invalid')
        self.assertFalse(remote.requests)


class OwnerCloseGate(unittest.TestCase):
    """manual_sui uses the marker first and refuses a cell after a failed gate."""

    class Remote:
        def __init__(self, *, leave_on_marker=False):
            self.alive = {42}
            self.calls = []
            self.leave_on_marker = leave_on_marker

        def shell(self, host, command, *, stdin=None, check=True):
            self.calls.append(command)
            if command.startswith('# tidehunter-owner-cleanup'):
                return 0, b'', b''
            if command.startswith('touch /guest/stop') and not self.leave_on_marker:
                self.alive.clear()
            if command.startswith('kill -TERM'):
                self.alive.clear()
            if command.startswith('kill -KILL'):
                self.alive.clear()
            return 0, b'', b''

        def exists(self, host, path):
            return str(path) == '/proc/42' and 42 in self.alive

    def launcher(self, remote, root):
        launcher = manual_sui.SuiLauncher.__new__(manual_sui.SuiLauncher)
        launcher.remote = remote
        launcher.output = Path(root) / 'run'
        launcher.config_dir = Path(root) / 'external'
        launcher.cleanup_root = Path(root) / 'nvmet'
        launcher.external = {'hosts': [
            dict(host='H1', partition=0, commands=[['owner']],
                 ready_files=['/guest/ready'], stop_files=['/guest/stop'])]}
        launcher.namespaces = {'H1': [dict(partition=0, pid=42, process_group=42,
                                           stopped=False, stop='/guest/stop')]}
        launcher.stops = []
        launcher.cleanups = []
        launcher.started = True
        launcher.sample_stop = threading.Event()
        launcher.sample_thread = None
        return launcher

    def test_stop_touches_the_marker_before_any_signal_and_records_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            remote = self.Remote()
            launcher = self.launcher(remote, tmp)
            launcher.stop()
            self.assertEqual(launcher.stops[0]['signal'], 'stop-file')
            self.assertFalse(launcher.stops[0]['forced'])
            self.assertFalse(any(command.startswith('kill -')
                                 for command in remote.calls))
            self.assertIn('touch /guest/stop', remote.calls)
            owners = launcher.lifecycle_root()
            self.assertTrue((owners / 'owner-stops.json').is_file())
            self.assertTrue((owners / 'owner-cleanup.json').is_file())
            self.assertEqual(launcher.evidence_name(owners / 'owner-stops.json'),
                             'owners/owner-stops.json')

    def test_the_cleanup_gate_leaves_the_run_output_for_run_py_to_create(self):
        # run.py refuses an existing output root; the first gate runs before it.
        with tempfile.TemporaryDirectory() as tmp:
            remote = self.Remote()
            launcher = self.launcher(remote, tmp)
            launcher.cleanup_owners()
            self.assertFalse(launcher.output.exists())
            self.assertTrue((launcher.lifecycle_root() / 'owner-cleanup.json').is_file())

    def test_a_failed_cleanup_blocks_the_next_owner_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            remote = self.Remote()
            launcher = self.launcher(remote, tmp)
            failed = dict(host='H1', complete=False, error='failed')
            with mock.patch.object(manual_sui.owner_lifecycle, 'cleanup_hosts',
                                   return_value=[failed]):
                with self.assertRaisesRegex(manual_sui.LaunchError, 'cleanup failed'):
                    launcher.start()
            self.assertFalse(any('setsid' in command for command in remote.calls))


if __name__ == '__main__':
    unittest.main()
