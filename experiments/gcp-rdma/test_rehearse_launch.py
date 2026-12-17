import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from unittest import mock

import gcp_api
import gcp_campaign
import gcp_image
import gcp_manual_compute
import manual_campaign
import rehearse_fakes
import rehearse_launch
import rehearse_systemd


ROOT = Path(__file__).resolve().parent
BASE_IMAGE = 'projects/mysten-research/global/images/bench-img-rehearsal'
CANDIDATE = {'zone': 'us-central1-a',
             'ordinary_subnet': 'projects/mysten-research/regions/us-central1/subnetworks/default',
             'rdma_subnet': 'projects/mysten-research/regions/us-central1/subnetworks/falcon-rdma-us-central1-a',
             'network_profile': 'projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon'}


def config():
    return {'project_id': 'mysten-research', 'service_account': rehearse_fakes.SERVICE_ACCOUNT,
            'machine_type': 'z4m-highmem-16', 'image': BASE_IMAGE,
            'max_distance': 3, 'candidates': [CANDIDATE]}


def state():
    return {'run_id': 'bench-' + 'a' * 16, 'campaign': 'rehearsal',
            'source_sha256': 'b' * 64, 'owner_nonce': 'c' * 32,
            'deadline': gcp_manual_compute.fleet_deadline(1),
            'host_count': 6, 'instances': [],
            'policy': {'name': 'bench-' + 'a' * 16 + '-placement'}}


class FakeCloudTests(unittest.TestCase):
    def setUp(self):
        self.started = []
        self.stopped = []
        self.cloud = rehearse_fakes.FakeCloud(
            start_guest=lambda **kw: self.started.append(kw),
            stop_guest=lambda **kw: self.stopped.append(kw),
            image=BASE_IMAGE, image_id=rehearse_fakes.SCENARIO_IMAGE_ID)
        self.state = state()
        self.cloud.create_policy(self.state['policy']['name'], '{}', 'us-central1')

    def test_dict_flag_roundtrip(self):
        values = {'startup-script': 'line one\nline two ^ caret\nkey=value',
                  'bench-run': 'bench-' + 'a' * 16,
                  'collision': 'TIDEHUNTER-DICT-DELIMITER inside'}
        encoded = gcp_manual_compute._dict_flag(values)
        self.assertEqual(rehearse_fakes._dict_flag(encoded), values)

    def test_create_describe_and_ownership(self):
        command, body = gcp_manual_compute.launch_spec(
            config(), CANDIDATE, self.state, 0, BASE_IMAGE, 'startup\nscript',
            'd' * 32, self.state['policy']['name'])
        response = self.cloud.execute(command)
        self.assertEqual(response['exit_code'], 0, response['stderr'])
        name = self.state['run_id'] + '-0'
        instance = self.cloud.describe_instance(name)
        record = {'id': instance['id'], 'name': name}
        self.assertTrue(gcp_campaign.owned_instance(instance, self.state, record))
        self.assertTrue(gcp_campaign.has_delete_expiry(instance, self.state['deadline']))
        self.assertEqual([nic['nicType'] for nic in instance['networkInterfaces']],
                         ['GVNIC', 'IRDMA'])
        self.assertEqual(len([disk for disk in instance['disks'] if disk.get('type') == 'SCRATCH']), 1)
        self.assertEqual(body['metadata']['items'][0]['key'], 'startup-script')
        self.assertEqual(self.started[0]['name'], name)
        self.assertEqual(self.started[0]['control_ip'], '198.18.0.10')
        self.assertEqual(self.started[0]['rdma_ip'], '198.19.0.10')
        disk = self.cloud.describe_disk(name)
        self.assertTrue(gcp_campaign.owned_disk(disk, self.state,
                                                {'name': name, 'disk_token': body['disks'][0]
                                                 ['initializeParams']['description']
                                                 and json.loads(body['disks'][0]['initializeParams']['description'])['token']}))

    def test_describe_list_delete(self):
        name = self.state['run_id'] + '-1'
        command, _ = gcp_manual_compute.launch_spec(
            config(), CANDIDATE, self.state, 1, BASE_IMAGE, 'start', 'e' * 32,
            self.state['policy']['name'])
        self.assertEqual(self.cloud.execute(command)['exit_code'], 0)
        listed = self.cloud.execute(['compute', 'instances', 'list',
                                     '--filter=name=' + name, '--zones=us-central1-a',
                                     '--project=mysten-research', '--format=json'])
        self.assertEqual(json.loads(listed['stdout'])[0]['name'], name)
        self.assertEqual(self.cloud.execute(['compute', 'instances', 'delete', name,
                                             '--zone=us-central1-a'])['exit_code'], 0)
        self.assertEqual(self.stopped[0]['name'], name)
        missing = self.cloud.execute(['compute', 'instances', 'describe', name,
                                      '--zone=us-central1-a'])
        self.assertEqual(missing['exit_code'], 1)

    def test_native_address_prefix_is_rfc1918(self):
        cloud = rehearse_fakes.FakeCloud(
            start_guest=lambda **kw: None, stop_guest=lambda **kw: None,
            image=BASE_IMAGE, image_id=rehearse_fakes.SCENARIO_IMAGE_ID,
            control_prefix='10.128', rdma_prefix='10.129')
        self.assertEqual(cloud.addresses(0), ('10.128.0.10', '10.129.0.10'))
        self.assertEqual(cloud.addresses(5), ('10.128.0.15', '10.129.0.15'))
        cloud.same_ip = True
        self.assertEqual(cloud.addresses(0), ('10.128.0.10', '10.128.0.10'))

    def test_preflight_views(self):
        image = self.cloud.execute(['compute', 'images', 'describe', 'bench-img-rehearsal',
                                    '--project=mysten-research', '--format=json'])
        value = json.loads(image['stdout'])
        self.assertEqual(value['status'], 'READY')
        self.assertTrue(value['selfLink'].endswith('/' + BASE_IMAGE))
        subnet = json.loads(self.cloud.execute(
            ['compute', 'networks', 'subnets', 'describe', 'default',
             '--region=us-central1', '--format=json'])['stdout'])
        self.assertIs(subnet['privateIpGoogleAccess'], True)
        rdma = json.loads(self.cloud.execute(
            ['compute', 'networks', 'subnets', 'describe',
             'falcon-rdma-us-central1-a', '--region=us-central1',
             '--format=json'])['stdout'])
        self.assertTrue(rdma['network'].endswith(
            '/projects/mysten-research/global/networks/falcon-rdma-us-central1'))
        network = json.loads(self.cloud.execute(
            ['compute', 'networks', 'describe', 'falcon-rdma-us-central1',
             '--format=json'])['stdout'])
        self.assertTrue(network['networkProfile'].endswith(
            '/projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon'))
        region = json.loads(self.cloud.execute(
            ['compute', 'regions', 'describe', 'us-central1', '--format=json'])['stdout'])
        self.assertEqual(region['name'], 'us-central1')
        # The driver probes a policy by name before creating it; `list` has no
        # positional name and must not index one.
        missing = self.cloud.execute(
            ['compute', 'resource-policies', 'list', '--filter=name=absent',
             '--region=us-central1', '--format=json'])
        self.assertEqual(missing['exit_code'], 0)
        self.assertEqual(json.loads(missing['stdout']), [])
        created = self.cloud.execute(
            ['beta', 'compute', 'resource-policies', 'create', 'group-placement',
             'grp', '--region=us-central1', '--collocation=collocated',
             '--max-distance=3', '--description={}'])
        self.assertEqual(created['exit_code'], 0)
        described = json.loads(self.cloud.execute(
            ['beta', 'compute', 'resource-policies', 'describe', 'grp',
             '--region=us-central1', '--format=json'])['stdout'])
        self.assertEqual(described['name'], 'grp')
        self.assertEqual(described['groupPlacementPolicy']['maxDistance'], 3)
        self.cloud.execute(['compute', 'resource-policies', 'delete', 'grp',
                            '--region=us-central1'])


class ControlPlaneTests(unittest.TestCase):
    def test_http_compute_iam_and_storage(self):
        cloud = rehearse_fakes.FakeCloud(start_guest=lambda **kw: None,
                                         stop_guest=lambda **kw: None,
                                         image=BASE_IMAGE,
                                         image_id=rehearse_fakes.SCENARIO_IMAGE_ID)
        cloud.create_policy('policy', '{}', 'us-central1')
        old_store = os.environ.get(gcp_api.REHEARSAL_ENDPOINT)
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = 'http://127.0.0.1:1'
        try:
            with rehearse_fakes.ControlPlane(cloud) as plane:
                os.environ[gcp_api.REHEARSAL_API] = plane.endpoint
                try:
                    api = gcp_api.GoogleApi('mysten-research',
                                            token_provider=lambda: 'rehearsal')
                    image = api.request('GET', 'global/images/bench-img-rehearsal')
                    self.assertEqual(image['status'], 'READY')
                    policy = api.request('GET', 'regions/us-central1/resourcePolicies/policy')
                    self.assertEqual(policy['groupPlacementPolicy']['collocation'], 'COLLOCATED')
                    self.assertEqual(api.project_permissions(['a', 'b']), ['a', 'b'])
                    self.assertEqual(api.service_account_permissions(
                        rehearse_fakes.SERVICE_ACCOUNT, ['x']), ['x'])
                    self.assertEqual(api.bucket_permissions(
                        'mysten-research-bench-artifacts', ['storage.objects.get']),
                        ['storage.objects.get'])
                    token, expire = gcp_api.mint_delegated_token(
                        api, rehearse_fakes.SERVICE_ACCOUNT)
                    self.assertEqual(token, 'rehearsal-delegated')
                    self.assertTrue(expire.endswith('Z'))
                finally:
                    os.environ.pop(gcp_api.REHEARSAL_API, None)
        finally:
            if old_store is None:
                os.environ.pop(gcp_api.REHEARSAL_ENDPOINT, None)
            else:
                os.environ[gcp_api.REHEARSAL_ENDPOINT] = old_store


class RehearsalEndpointTests(unittest.TestCase):
    def test_unset_endpoints_stay_on_cloud_urls(self):
        captured = []

        def request(self, method, url, body=None, headers=None, read_retries=3, **_retry):
            captured.append(url)
            return b'{}'

        self.assertEqual(gcp_api.rehearsal_api(), None)
        with mock.patch.object(gcp_api.GoogleApi, '_request', request):
            api = gcp_api.GoogleApi('mysten-research', token_provider=lambda: 't',
                                    endpoint='https://storage.googleapis.com')
            api.request('GET', 'zones/us-central1-a/instances/x')
            api.project_permissions(['p'])
            api.service_account_permissions('a', ['p'])
            api.bucket_permissions('b', ['p'])
        self.assertTrue(captured[0].startswith('https://compute.googleapis.com/compute/v1/'))
        self.assertTrue(captured[1].startswith('https://cloudresourcemanager.googleapis.com/v1/'))
        self.assertTrue(captured[2].startswith('https://iam.googleapis.com/v1/'))
        self.assertTrue(captured[3].startswith('https://storage.googleapis.com/storage/v1/'))

    def test_rehearsal_endpoint_refuses_public_host(self):
        old = os.environ.get(gcp_api.REHEARSAL_API)
        os.environ[gcp_api.REHEARSAL_API] = 'http://8.8.8.8:1'
        try:
            with self.assertRaises(ValueError):
                gcp_api.rehearsal_api()
        finally:
            if old is None:
                os.environ.pop(gcp_api.REHEARSAL_API, None)
            else:
                os.environ[gcp_api.REHEARSAL_API] = old


class RehearsalAnnotationTests(unittest.TestCase):
    def test_annotation_is_exact(self):
        annotation = gcp_image.rehearsal_annotation('D4BE96343C142F2DC876061')
        record = {'rehearsal': annotation}
        self.assertEqual(gcp_image.rehearsal_annotation_problems(record), [])
        self.assertEqual(set(annotation['gaps']), set(gcp_image.REHEARSAL_GAPS))

    def test_tampered_gap_is_refused(self):
        annotation = gcp_image.rehearsal_annotation('D4BE96343C142F2DC876061')
        broken = copy.deepcopy(annotation)
        broken['gaps']['local_ssd']['reproduced'] = True
        self.assertTrue(gcp_image.rehearsal_annotation_problems({'rehearsal': broken}))
        missing = copy.deepcopy(annotation)
        missing['gaps'].pop('systemd')
        self.assertTrue(gcp_image.rehearsal_annotation_problems({'rehearsal': missing}))
        wrong_gate = copy.deepcopy(annotation)
        wrong_gate['gaps']['systemd']['gate'] = 'gate_image_boot'
        self.assertTrue(gcp_image.rehearsal_annotation_problems({'rehearsal': wrong_gate}))


class SystemdShimTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(prefix='rehearse-unit-'))
        for name in ('systemd-run', 'systemctl', 'journalctl'):
            path = self.directory / name
            shutil.copy2(rehearse_systemd.__file__, path)
            path.chmod(0o755)
        self.environment = dict(os.environ,
                                TIDEHUNTER_REHEARSAL_UNITS=str(self.directory / 'state'))

    def tearDown(self):
        shutil.rmtree(self.directory)

    def show(self, name, properties):
        result = subprocess.run(
            [str(self.directory / 'systemctl'), 'show', name,
             '--property=' + properties], text=True, capture_output=True,
            env=self.environment, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        return dict(line.split('=', 1) for line in result.stdout.splitlines() if '=' in line)

    def test_transient_unit_observes_exit_and_nofile(self):
        # The campaign proves 524288. A host hard limit below it must fail the
        # unit instead of silently lowering the limit.
        _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        allows_production_limit = hard == resource.RLIM_INFINITY or hard >= 524288
        result = subprocess.run(
            [str(self.directory / 'systemd-run'), '--unit=probe',
             '--property=RemainAfterExit=yes', '--property=LimitNOFILE=524288',
             '--', '/bin/true'], text=True, capture_output=True,
            env=self.environment, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        deadline = time.monotonic() + 5
        while True:
            values = self.show(
                'probe',
                'ActiveState,SubState,MainPID,LimitNOFILE,Result,RehearsalFailure')
            if (values['ActiveState'] != 'active'
                    or values['SubState'] == 'exited'
                    or time.monotonic() > deadline):
                break
            time.sleep(0.05)
        if allows_production_limit:
            self.assertEqual(values['ActiveState'], 'active')
            self.assertEqual(values['SubState'], 'exited')
            self.assertEqual(values['MainPID'], '0')
            self.assertEqual(values['LimitNOFILE'], '524288')
        else:
            self.assertEqual(values['ActiveState'], 'failed')
            self.assertEqual(values['SubState'], 'failed')
            self.assertEqual(values['Result'], 'resources')
            self.assertIn('LimitNOFILE=524288 exceeds the hard limit',
                          values['RehearsalFailure'])
        subprocess.run([str(self.directory / 'systemctl'), 'stop', 'probe'],
                       env=self.environment, timeout=10, check=True)
        values = self.show('probe', 'ActiveState,SubState')
        self.assertEqual(values['ActiveState'], 'inactive')

    def test_finished_unit_keeps_its_last_counters(self):
        result = subprocess.run(
            [str(self.directory / 'systemd-run'), '--unit=sampled',
             '--', '/bin/sh', '-c', 'sleep 0.3'],
            text=True, capture_output=True, env=self.environment, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        deadline = time.monotonic() + 5
        record = None
        while time.monotonic() < deadline:
            path = self.directory / 'state' / 'sampled.json'
            if path.is_file():
                record = json.loads(path.read_text())
                if record.get('active') is False:
                    break
            time.sleep(0.05)
        self.assertIsNotNone(record)
        sample = record.get('sampled')
        self.assertIsInstance(sample, dict)
        for key in ('monotonic_ns', 'usage_usec', 'read_bytes',
                    'write_bytes', 'vmhwm_kb'):
            self.assertIn(key, sample)

    def test_journalctl_serves_the_unit_output(self):
        result = subprocess.run(
            [str(self.directory / 'systemd-run'), '--unit=logged',
             '--', '/bin/sh', '-c', 'echo hello-out; echo hello-err >&2'],
            text=True, capture_output=True, env=self.environment, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            values = self.show('logged', 'ActiveState')
            if values['ActiveState'] != 'active':
                break
            time.sleep(0.05)
        logs = subprocess.run(
            [str(self.directory / 'journalctl'), '--no-pager', '--unit', 'logged'],
            text=True, capture_output=True, env=self.environment, timeout=10)
        self.assertEqual(logs.returncode, 0, logs.stderr)
        self.assertIn('hello-out', logs.stdout)
        self.assertIn('hello-err', logs.stdout)

    def test_detached_unit_returns_before_the_unit_finishes(self):
        started = time.monotonic()
        result = subprocess.run(
            [str(self.directory / 'systemd-run'), '--unit=detached',
             '--property=RuntimeMaxSec=600', '--', '/bin/sh', '-c', 'sleep 30'],
            text=True, capture_output=True, env=self.environment, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertLess(time.monotonic() - started, 5)
        subprocess.run([str(self.directory / 'systemctl'), 'stop', 'detached'],
                       env=self.environment, timeout=10, check=True)

    def test_wait_unit_returns_its_exit_code(self):
        result = subprocess.run(
            [str(self.directory / 'systemd-run'), '--wait', '--unit=waited',
             '--', '/bin/sh', '-c', 'exit 7'],
            text=True, capture_output=True, env=self.environment, timeout=10)
        self.assertEqual(result.returncode, 7, result.stderr)
    def test_unraisable_nofile_records_a_failed_unit(self):
        # The campaign proves the production LimitNOFILE, so the shim must fail
        # the unit loudly instead of silently lowering the requested limit.
        result = subprocess.run(
            ['/bin/sh', '-c', 'ulimit -Sn 1024; ulimit -Hn 8192; exec "$@"', 'sh',
             str(self.directory / 'systemd-run'), '--unit=limited',
             '--property=LimitNOFILE=524288', '--', '/bin/true'],
            text=True, capture_output=True, env=self.environment, timeout=30)
        # A created unit that fails at start is submitted, like real systemd.
        self.assertEqual(result.returncode, 0, result.stderr)
        values = self.show(
            'limited', 'ActiveState,SubState,Result,MainPID,RehearsalFailure')
        self.assertEqual(values['ActiveState'], 'failed')
        self.assertEqual(values['SubState'], 'failed')
        self.assertEqual(values['Result'], 'resources')
        self.assertEqual(values['MainPID'], '0')
        self.assertIn('LimitNOFILE=524288 exceeds the hard limit 8192',
                      values['RehearsalFailure'])
        log = (self.directory / 'state' / 'limited.log').read_text()
        self.assertIn('LimitNOFILE=524288 exceeds the hard limit 8192', log)

    def test_runtime_bound_kills_unit(self):
        result = subprocess.run(
            [str(self.directory / 'systemd-run'), '--unit=bounded',
             '--property=RuntimeMaxSec=1', '--', '/bin/sh', '-c', 'sleep 30'],
            text=True, capture_output=True, env=self.environment, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            values = self.show('bounded', 'ActiveState,Result')
            if values['ActiveState'] != 'active':
                break
            time.sleep(0.1)
        self.assertNotEqual(values['ActiveState'], 'active')

    def test_poweroff_is_refused(self):
        result = subprocess.run([str(self.directory / 'systemctl'), 'poweroff'],
                                text=True, capture_output=True,
                                env=self.environment, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('refuses host', result.stderr)


class SiteCustomizeGuardTests(unittest.TestCase):
    """The guest guard must terminate, not raise, and must block egress."""

    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(prefix='rehearse-guard-'))
        self.addCleanup(shutil.rmtree, self.directory)
        identity = self.directory / 'identity.json'
        identity.write_text(json.dumps({
            'index': 0, 'name': 'bench-' + 'a' * 16 + '-0', 'id': '9100',
            'zone': 'us-central1-a', 'internal_ip': '10.128.0.10',
            'rdma_ip': '10.129.0.10', 'project_id': 'mysten-research',
            'project_number': '514867804006',
            'bucket': 'mysten-research-bench-artifacts',
            'service_account': 'bench-guest@mysten-research.iam.gserviceaccount.com',
            'machine_type': 'z4m-highmem-16', 'rdma_device': 'none',
            'nvmet_srcversion': 'X', 'nvmet_build_id': '00',
            'metadata_ip': '127.0.0.60', 'host_observation_root': str(self.directory),
            'host_mnt_root': str(self.directory), 'host_data_root': str(self.directory),
            'owner_nonce': 'abc', 'run_id': 'bench-' + 'a' * 16,
            'source_sha256': 'c' * 64, 'deadline_utc': '2030-01-01T00:00:00Z'}))
        self.environment = dict(
            os.environ, PYTHONPATH=str(ROOT / 'rehearsal-harness'),
            TIDEHUNTER_REHEARSAL='1',
            TIDEHUNTER_REHEARSAL_SOURCE=str(ROOT),
            TIDEHUNTER_REHEARSAL_GUEST=str(identity),
            TIDEHUNTER_REHEARSAL_API='http://127.0.0.1:9',
            TIDEHUNTER_REHEARSAL_STORE='http://127.0.0.1:9',
            PYTHONDONTWRITEBYTECODE='1')

    def run_python(self, code, environment=None):
        return subprocess.run([sys.executable, '-c', code], cwd=self.directory,
                              env=environment or self.environment,
                              capture_output=True, text=True, timeout=60)

    def test_valid_environment_loads_the_patches(self):
        result = self.run_python('print("patched")')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), 'patched')

    def test_a_missing_endpoint_terminates_the_process(self):
        environment = dict(self.environment)
        environment.pop('TIDEHUNTER_REHEARSAL_API')
        result = self.run_python('print("should not run")', environment)
        self.assertEqual(result.returncode, 97, result.stderr)
        self.assertNotIn('should not run', result.stdout)
        self.assertIn('rehearsal API or store endpoint is not set', result.stderr)

    def test_https_egress_is_blocked(self):
        result = self.run_python(
            'import urllib.request\n'
            'urllib.request.urlopen("https://example.com", timeout=1)')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('rehearsal egress blocked', result.stderr)

    def test_public_http_egress_is_blocked(self):
        result = self.run_python(
            'import urllib.request\n'
            'urllib.request.urlopen("http://93.184.216.34/", timeout=1)')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('rehearsal egress blocked', result.stderr)

    def test_loopback_http_is_not_egress_blocked(self):
        result = self.run_python(
            'import urllib.request\n'
            'urllib.request.urlopen("http://127.0.0.1:9/", timeout=1)')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('rehearsal egress blocked', result.stderr)
        self.assertIn('Connection refused', result.stderr)

    def test_verbs_probe_records_the_compiled_out_provider(self):
        # The seal carries the CI software prefix, which has no verbs provider.
        # The rehearsal substitutes a marked body that still names the provider
        # the receipt validates, after capturing the probe's own debug reason.
        binary = self.directory / 'bin'
        binary.mkdir()
        calls = self.directory / 'fi-info-calls'
        fake = binary / 'fi_info'
        fake.write_text(
            '#!/bin/sh\n'
            'echo "$@" >> ' + str(calls) + '\n'
            'case "$1 $2" in\n'
            '  "-p verbs"*)\n'
            '    echo "libfabric:1::core:core:ofi_register_provider():526<info> '
            'registering provider: ofi_rxm (206.0)" >&2\n'
            '    echo "libfabric:1::core:core:ofi_register_provider():526<info> '
            'registering provider: tcp (206.0)" >&2\n'
            '    echo "libfabric:1:ofi_rxm:core:core:ofi_layering_ok():1263<info> '
            'Provider ofi_rxm is excluded" >&2\n'
            '    echo "fi_getinfo: -61 (No data available)" >&2\n'
            '    exit 1 ;;\n'
            'esac\n'
            'echo "fi_info: 2.6.0"\n'
            'echo "libfabric: 2.6.0"\n')
        fake.chmod(0o755)
        environment = dict(self.environment)
        environment['PATH'] = str(binary) + ':' + environment['PATH']
        result = self.run_python(
            'import gcp_image_qualify\n'
            'print(gcp_image_qualify.command(["fi_info", "-p", "verbs;ofi_rxm"]))',
            environment)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('provider: verbs;ofi_rxm', result.stdout)
        self.assertIn('rehearsal-substitution:', result.stdout)
        self.assertIn('Provider ofi_rxm is excluded', result.stdout)
        self.assertIn('-61 (No data available)', result.stdout)
        invoked = calls.read_text()
        self.assertIn('-p verbs;ofi_rxm', invoked)
        self.assertIn('-p verbs\n', invoked)


class RouteEvidenceTests(unittest.TestCase):
    """The guest fallback must keep `_route(peer, source, ...)` argument roles."""

    def test_fallback_names_the_peer_and_the_source(self):
        directory = Path(tempfile.mkdtemp(prefix='rehearse-route-'))
        self.addCleanup(shutil.rmtree, directory, True)
        binary = directory / 'bin'
        binary.mkdir()
        fake = binary / 'ip'
        fake.write_text(
            '#!/bin/sh\n'
            'if [ "$1" = "-j" ] && [ "$2" = "route" ]; then\n'
            '  echo \'[{"dev":"eth9","prefsrc":"198.18.99.10","type":"unicast"}]\'\n'
            'elif [ "$1" = "-j" ] && [ "$2" = "address" ]; then\n'
            '  echo \'[{"ifname":"eth9","addr_info":[{"local":"198.18.99.10"}]}]\'\n'
            'else\n'
            '  exit 1\n'
            'fi\n')
        fake.chmod(0o755)
        identity = directory / 'identity.json'
        identity.write_text(json.dumps({
            'index': 0, 'name': 'bench-' + 'a' * 16 + '-0', 'id': '9100',
            'zone': 'us-central1-a', 'internal_ip': '198.18.99.10',
            'rdma_ip': '198.18.99.10', 'project_id': 'mysten-research',
            'project_number': '514867804006',
            'bucket': 'mysten-research-bench-artifacts',
            'service_account': 'bench-guest@mysten-research.iam.gserviceaccount.com',
            'machine_type': 'z4m-highmem-16', 'rdma_device': 'rxe0',
            'nvmet_srcversion': 'X', 'nvmet_build_id': '00',
            'metadata_ip': '127.0.0.60', 'host_observation_root': str(directory),
            'host_mnt_root': str(directory), 'host_data_root': str(directory),
            'owner_nonce': 'abc', 'run_id': 'bench-' + 'a' * 16,
            'source_sha256': 'c' * 64, 'deadline_utc': '2030-01-01T00:00:00Z'}))
        environment = dict(
            os.environ, PYTHONPATH=str(ROOT / 'rehearsal-harness'),
            TIDEHUNTER_REHEARSAL='1',
            TIDEHUNTER_REHEARSAL_SOURCE=str(ROOT),
            TIDEHUNTER_REHEARSAL_GUEST=str(identity),
            TIDEHUNTER_REHEARSAL_API='http://127.0.0.1:9',
            TIDEHUNTER_REHEARSAL_STORE='http://127.0.0.1:9',
            PYTHONDONTWRITEBYTECODE='1',
            PATH=str(binary) + ':' + os.environ['PATH'])
        result = subprocess.run(
            [sys.executable, '-c',
             'import json,time\n'
             'import gcp_live_qualification as q\n'
             'print(json.dumps(q._route("198.18.99.11", "198.18.99.10", '
             '"tcp", "rxe0", time.time() + 60)))'],
            cwd=directory, env=environment, capture_output=True, text=True,
            timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr)
        row = json.loads(result.stdout)
        self.assertEqual(row['source'], '198.18.99.10')
        self.assertEqual(row['peer'], '198.18.99.11')
        self.assertEqual(row['transport'], 'tcp')
        self.assertEqual(row['port_identity'], [0, 0])
        series = subprocess.run(
            [sys.executable, '-c',
             'import json,time\n'
             'import gcp_live_qualification as q\n'
             'rows = [q._route("198.18.99.11", "198.18.99.10", "tcp", '
             '"rxe0", time.time() + 60) for _ in range(4)]\n'
             'print(json.dumps([(r["counter_samples"]["netdev_bytes"]["tx"], '
             'r["counter_samples"]["netdev_bytes"]["rx"]) for r in rows]))'],
            cwd=directory, env=environment, capture_output=True, text=True,
            timeout=60)
        self.assertEqual(series.returncode, 0, series.stderr)
        values = json.loads(series.stdout)
        self.assertTrue(all(tx == rx for tx, rx in values))
        for first, last in zip(values, values[1:]):
            self.assertGreater(last[0], first[0])
            self.assertGreater(last[1], first[1])


class LaunchPlanTests(unittest.TestCase):
    def test_scope_covers_both_transports(self):
        scope = rehearse_launch.LaunchScope(
            'tag', Path('/tmp/work'),
            [f'198.18.0.{10 + i}' for i in range(6)],
            [f'198.19.0.{10 + i}' for i in range(6)])
        ports = scope.ports()
        self.assertEqual(set(scope.port_ids()), set(range(1000, 1010)) | {19001})
        self.assertIn((1000, '198.18.0.11', 4420), ports)
        self.assertIn((1000, '198.19.0.11', 4420), ports)
        self.assertEqual(len(scope.containers()), 6)

    def test_live_path_is_marked_non_runnable(self):
        self.assertIn('NON-RUNNABLE', rehearse_launch.NON_RUNNABLE)
        with self.assertRaises(rehearse_launch.RehearsalError):
            rehearse_launch.outer(['--tag', 'x'])
        self.assertIn('NON-RUNNABLE', rehearse_launch.NATIVE_NON_RUNNABLE)
        with self.assertRaises(rehearse_launch.RehearsalError):
            rehearse_launch.outer(['--campaign', 'native-twin', '--tag', 'x'])

    def test_solo_bootstrap_accepts_one_instance(self):
        import importlib
        import tempfile
        identity = {'index': 0, 'name': 'bench-' + 'a' * 16 + '-0',
                    'id': '9100', 'zone': 'us-central1-a'}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'identity.json'
            path.write_text(json.dumps(identity))
            with mock.patch.dict(os.environ, {'TIDEHUNTER_REHEARSAL_GUEST': str(path)}):
                import rehearse_launch_guest
                guest = importlib.reload(rehearse_launch_guest)

                class Api:
                    def __init__(self, count):
                        self.count = count
                    def request(self, method, path):
                        return [{'name': f'bench-{"a" * 16}-{i}', 'id': str(9100 + i),
                                 'networkInterfaces': [{'nicType': 'IRDMA',
                                                        'networkIP': f'198.19.0.{10 + i}'}]}
                                for i in range(self.count)]

                self.assertEqual(len(guest.fleet_members(Api(1))), 1)
                self.assertEqual(len(guest.fleet_members(Api(6))), 6)
                with self.assertRaises(ValueError):
                    guest.fleet_members(Api(5))

    def test_guest_gate_accepts_the_production_fleet_bootstrap(self):
        import gcp_qualify_bootstrap
        import rehearse_guest
        run = 'bench-' + 'a' * 16
        identity = {'run_id': run, 'source_sha256': 'c' * 64,
                    'id': '9100', 'deadline_utc': '2030-01-01T00:00:00Z'}
        script = gcp_qualify_bootstrap.fleet_startup_script(
            rehearse_launch.BUCKET, run, identity['source_sha256'],
            identity['deadline_utc'], 'd' * 64, 'e' * 64,
            members=[{'index': 0, 'role': 'coordinator', 'name': run + '-0',
                      'id': '9100', 'zone': 'us-central1-a',
                      'internal_ip': '198.18.0.10', 'rdma_ip': '198.19.0.10'}],
            rdma_device='none', machine_type='z4m-highmem-16', lifetime_seconds=21600,
            live_transports=[])
        gate = {'run_id': run, 'source_sha256': identity['source_sha256'],
                'instance_id': '9100', 'deadline_utc': identity['deadline_utc'],
                'script': script,
                'sha256': hashlib.sha256(script.encode()).hexdigest()}

        class Store:
            def head(self, key):
                return {'generation': '1'}
            def get(self, key, generation=None, max_bytes=None):
                return json.dumps(gate).encode()

        import time
        self.assertEqual(rehearse_guest.wait_gate(
            Store(), 'runs/' + run + '/qualification/' + run + '-0/',
            identity, time.time() + 5)['script'], script)

    def test_plan_declares_the_five_owner_matrix(self):
        args = rehearse_launch.parse_args(['--dry-run'])
        # 860.00 recorded spend plus the two-and-a-half-hour fleet ceiling
        # 60.42 fits the 1120.00 watch stop, so the plan is exercised against the repository budget.
        document = rehearse_launch.plan(args, 'f' * 40)
        self.assertEqual(document['spec']['cells'], 110)
        self.assertEqual(document['spec']['matrix_sha256'],
                         '901970a0e921694d10adcf8e2cf72be37d4206d2e47bf6cec27b4114ecb42e15')
        self.assertEqual(document['spec']['modeled_minutes'], 122.0)
        self.assertEqual(document['fleet'], 6)
        self.assertTrue(document['root_steps'])

    def test_native_twin_plan_is_solo_and_needs_no_rdma(self):
        args = rehearse_launch.parse_args(['--dry-run', '--campaign', 'native-twin'])
        # The paired gate bundles the two-and-a-half-hour five-owner ceiling with
        # the twin: 860.00 + 60.42 + 16.12 = 936.54 fits the 1120.00 watch stop, so the plan is
        # exercised against the repository budget.
        budget = manual_campaign.gcp_budget.load()['campaign']
        with patch.object(manual_campaign.gcp_budget, 'load',
                          return_value={'campaign': dict(budget)}):
            document = rehearse_launch.plan(args, 'f' * 40)
        self.assertEqual(document['campaign'], 'native-twin')
        self.assertEqual(document['cells'], 98)
        self.assertEqual(document['matrix_sha256'],
                         '3fe25d630c93f741c5aa4915c8ee3e0d440a0e06f9854314f4abf43f2f9c3810')
        self.assertEqual(document['ceiling_cents'], 1612)
        self.assertEqual(document['root_steps'], [])
        self.assertIn('no kernel module', document['root_note'])


class StageReceiptTests(unittest.TestCase):
    def test_receipts_reuse_only_unchanged_inputs(self):
        import tempfile
        import rehearse_stages
        with tempfile.TemporaryDirectory() as directory:
            receipts = rehearse_stages.Receipts(Path(directory) / 'receipts.json')
            first = rehearse_stages.digest({'a': 1})
            changed = rehearse_stages.digest({'a': 2})
            self.assertFalse(receipts.passed('S1', first))
            receipts.record('S1', first, 'passed', {'x': 1})
            self.assertTrue(receipts.passed('S1', first))
            self.assertFalse(receipts.passed('S1', changed))
            receipts.record('S2', first, 'failed', error='boom')
            self.assertFalse(receipts.passed('S2', first))

    def test_run_reuses_passed_and_stops_on_failure(self):
        import tempfile
        import rehearse_stages
        calls = []
        with tempfile.TemporaryDirectory() as directory:
            args = type('Args', (), {'work': Path(directory), 'from_stage': None,
                                     'only': None, 'dry_run': False, 'force': False})()
            inputs = lambda stage: {'stage': stage, 'v': 1}

            def ok(_digest):
                calls.append('S1')
                return {'ok': True}

            def fail(_digest):
                calls.append('S2')
                raise rehearse_stages.StageFailure('S2', 'expected')

            self.assertEqual(rehearse_stages.run(
                args, inputs=inputs,
                handlers={'S1': ok, 'S2': fail, 'S3': ok}), 1)
            self.assertEqual(calls, ['S1', 'S2'])
            # Re-running with the same inputs reuses S1 and fails S2 again,
            # without rerunning S1.
            calls.clear()
            args.from_stage = 'S1'
            self.assertEqual(rehearse_stages.run(
                args, inputs=inputs,
                handlers={'S1': ok, 'S2': fail, 'S3': ok}), 1)
            self.assertEqual(calls, ['S2'])


class SealToolingTests(unittest.TestCase):
    def test_tracked_seal_is_present(self):
        self.assertTrue((ROOT / 'seal' / 'seal.sh').is_file())
        self.assertTrue((ROOT / 'Dockerfile.launch-rehearsal').is_file())
        seal = (ROOT / 'seal' / 'seal.sh').read_text()
        plan = (ROOT / 'seal' / 'seal_plan.py').read_text()
        # The shell seal selects its campaigns and plans them through the shared
        # module, so one implementation names the specs, stage keys and gates.
        self.assertIn('SEAL_CAMPAIGNS', seal)
        self.assertIn('import seal_plan', seal)
        self.assertIn('SEAL_NATIVE_SURCHARGE_CENTS', seal)
        self.assertIn("('five-owner', 'perf', 'native-twin', 'b-w1', 'b-w2', 'b-twin',\n"
                      "             'b-w3', 'b-w3-rehearsal', 'b-w4-k', 'b-w4-k-rehearsal',\n"
                      "             'b-w4-k-twin', 'b-w4-k-twin-k3', 'b-w4-paper-native',\n"
                      "             'b-w4-paper-dist', 'b-w4-paper-rehearsal')", plan)
        self.assertIn('manual_campaign.native_twin_spec()', plan)
        self.assertIn("name + '-' + stage_date", plan)

    def _seal(self, campaign_set=None):
        import tempfile
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        seal = Path(directory.name)
        if campaign_set is not None:
            (seal / 'campaign-manifest.json').write_text(
                json.dumps({'campaign_set': campaign_set}))
        return seal

    def test_seal_must_cover_the_launched_campaign(self):
        seal = self._seal(['five-owner', 'native-twin'])
        rehearse_launch.require_sealed_campaign(seal, 'five-owner')
        with self.assertRaisesRegex(rehearse_launch.RehearsalError, 'do not cover'):
            rehearse_launch.require_sealed_campaign(seal, 'perf')

    def test_perf_only_seal_is_refused_for_a_five_owner_rehearsal(self):
        seal = self._seal(['perf'])
        with self.assertRaisesRegex(rehearse_launch.RehearsalError,
                                    'do not cover the five-owner launch'):
            rehearse_launch.require_sealed_campaign(seal, 'five-owner')

    def test_twin_rehearsal_runs_on_a_seal_that_covers_the_twin(self):
        rehearse_launch.require_sealed_campaign(self._seal(['b-w1', 'b-twin']), 'b-twin-rehearsal')
        with self.assertRaisesRegex(rehearse_launch.RehearsalError,
                                    'do not cover the b-twin-rehearsal launch'):
            rehearse_launch.require_sealed_campaign(self._seal(['b-w1']), 'b-twin-rehearsal')

    def test_seal_without_a_campaign_manifest_is_refused(self):
        with self.assertRaisesRegex(rehearse_launch.RehearsalError,
                                    'no campaign manifest'):
            rehearse_launch.require_sealed_campaign(self._seal(), 'five-owner')

    def test_stage_s1_gates_the_final_manifest_for_fresh_and_reused_seals(self):
        # The coverage gate lives in stage_s1, after the final seal manifest is
        # written, so the reused-seal early return in seal_package cannot skip it.
        import inspect
        source = inspect.getsource(rehearse_launch.stage_s1)
        self.assertIn('require_sealed_campaign(seal_dir, args.campaign)', source)
        packages = inspect.getsource(rehearse_launch.seal_package)
        self.assertNotIn('require_sealed_campaign', packages)


class KernelSessionBlockSizesTests(unittest.TestCase):
    def test_kernel_session_uploads_the_fleet_artifact_where_the_controller_reads(self):
        import mailbox_exec
        import rehearse_launch

        class Objects:
            def __init__(self):
                self.puts = []

            def put(self, key, data, *, content_type=None):
                self.puts.append((key, data, content_type))

        objects = Objects()
        session = rehearse_launch.KernelSession.__new__(rehearse_launch.KernelSession)
        session.clients = {'objects': objects}
        session.config = {'prefix': 'reh-test-tag'}
        local = {'schema_version': 1, 'source': 'sysfs_read_only', 'devices': []}
        with mock.patch.object(mailbox_exec, 'local_block_sizes', return_value=local):
            artifact = session._upload_block_sizes()
        self.assertEqual(len(objects.puts), 1)
        key, data, content_type = objects.puts[0]
        self.assertEqual(key, 'reh-test-tag/block-sizes.json')
        self.assertEqual(content_type, 'application/json')
        stored = json.loads(data)
        self.assertEqual(stored, artifact)
        self.assertEqual(stored['scope'], 'fleet_readiness')
        self.assertEqual(stored['hosts'][0]['role'], 'coordinator')
        self.assertEqual(stored['hosts'][0]['devices'], [])
        self.assertEqual(len(stored['limitations']), 2)


class NativeStageTests(unittest.TestCase):
    def setUp(self):
        import manual_campaign
        self.spec = manual_campaign.native_twin_spec()
        self.jobs = manual_campaign._reviewed_jobs(self.spec)
        # Unit tests must not read the host nvmet module identity.
        nvmet = mock.patch.object(
            rehearse_launch, 'local_nvmet',
            return_value={'nvmet_srcversion': 'REHEARSALTEST',
                          'nvmet_build_id': '0' * 40})
        nvmet.start()
        self.addCleanup(nvmet.stop)

    def test_native_risk_order_puts_64k_write_and_cold_os_first(self):
        ordered = rehearse_launch.native_cell_order(self.jobs)
        self.assertEqual(len(ordered), len(self.jobs))
        self.assertEqual(set(ordered), {job['case_id'] for job in self.jobs})
        by_id = {job['case_id']: job for job in self.jobs}
        first = by_id[ordered[0]]
        self.assertEqual((first['profile'], first['value_size'],
                          first['native_durability']),
                         ('write-concurrent', 65536, 'value_wal_group_barrier'))
        # Three 64 KiB writes lead (the legacy write and the dispatch series'
        # two tiers); the cold cell is a pure read, so only its native-tier
        # copy remains and it follows them directly.
        cold = [case for case in ordered[3:4]]
        self.assertEqual({by_id[case]['profile'] for case in cold}, {'cold-os-large'})
        self.assertTrue(all(by_id[case]['cohort'] == 'cold_os_cache'
                            for case in ordered[3:4]))

    def test_native_prerequisites_do_not_require_the_five_owner_receipt(self):
        import rehearse_stages
        self.assertEqual(rehearse_stages.PREREQUISITES['N1'], ('S1',))
        self.assertEqual(rehearse_stages.PREREQUISITES['N2'], ('N1',))
        self.assertEqual(rehearse_stages.PREREQUISITES['N3'], ('N2',))

    def test_stage_receipts_invalidate_dependents(self):
        import rehearse_stages
        with tempfile.TemporaryDirectory() as directory:
            receipts = rehearse_stages.Receipts(Path(directory) / 'stage-receipts.json')
            n1 = rehearse_stages.digest({'stage': 'N1', 'v': 1})
            receipts.record('N1', n1, 'passed', {'run_id': 'bench-' + 'a' * 16})
            self.assertIsNotNone(rehearse_launch._receipt_inputs(directory, 'N1'))
            self.assertIsNone(rehearse_launch._receipt_inputs(directory, 'N2'))
            n2 = rehearse_stages.digest({'stage': 'N2', 'n1': n1})
            receipts.record('N2', n2, 'failed', error='boom')
            self.assertIsNone(rehearse_launch._receipt_inputs(directory, 'N2'))
            self.assertFalse(receipts.passed('N2', n2))
            receipts.record('N2', n2, 'passed', {'output': '/tmp/n2'})
            self.assertTrue(receipts.passed('N2', n2))
            self.assertEqual(rehearse_launch._stage_outputs(directory, 'N2'),
                             {'output': '/tmp/n2'})

    def test_solo_receipt_declares_the_rehearsal_profile(self):
        import gcp_image_receipt
        document = gcp_image_receipt.make_solo_rehearsal_receipt(
            image={'path': BASE_IMAGE, 'id': '900000000000000001'},
            runtime_sha256='b' * 64, reason='no pair evidence',
            nvmet_srcversion='ABC123', run_id='bench-' + 'a' * 16)
        self.assertEqual(document['qualification_profile'], 'rehearsal-solo')
        self.assertIs(document['admissible_as_cloud_receipt'], False)
        self.assertIs(document['cloud_receipt'], False)
        self.assertEqual(document['admission'], 'not_attempted')
        self.assertEqual(document['evidence'], [])
        self.assertEqual(document['runtime_sha256'], 'b' * 64)
        self.assertEqual(set(document['rehearsal_gaps']), set(gcp_image.REHEARSAL_GAPS))

    def test_solo_receipt_is_pinned_and_admitted_only_in_rehearsal(self):
        import gcp_image_receipt
        import rehearse_store
        abi = {'needed': ['libc.so.6'],
               'version_requirements': {'CXXABI': [], 'GLIBC': [],
                                        'GLIBCXX': [], 'OPENSSL': []}}
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            server = rehearse_store.Server(work / 'store', rehearse_launch.BUCKET,
                                           host='127.0.0.1', port=0)
            with server:
                api = gcp_api.GoogleApi(rehearse_launch.PROJECT,
                                        token_provider=lambda: 'rehearsal',
                                        endpoint=f'http://127.0.0.1:{server.port}')
                store = api.objects(rehearse_launch.BUCKET)
                receipt = {'manifest_sha256': 'b' * 64,
                           'source_revision': 'c' * 40, 'abi': abi}
                result = rehearse_launch.native_image_receipt(
                    work=work, seal_dir=work / 'seal', receipt=receipt,
                    run='bench-' + 'a' * 16, base_image=BASE_IMAGE,
                    image_id='900000000000000001', store=store, api=api,
                    image_info={})
                self.assertEqual(result['source'], 'solo')
                self.assertFalse(result['admitted'])
                self.assertEqual(result['profile'], 'rehearsal-solo')
                config = {'project_id': rehearse_launch.PROJECT,
                          'bucket': rehearse_launch.BUCKET, 'image': BASE_IMAGE,
                          'image_qualification': result['reference'],
                          'service_account': rehearse_fakes.SERVICE_ACCOUNT,
                          'qualification_profile': 'rehearsal-solo'}
                image_info = {'id': '900000000000000001', 'status': 'READY',
                              'selfLink': 'https://www.googleapis.com/compute/v1/' + BASE_IMAGE}
                previous = os.environ.get(gcp_api.REHEARSAL_API)
                os.environ[gcp_api.REHEARSAL_API] = 'http://127.0.0.1:1'
                try:
                    admitted = gcp_image.admit_image(api, config, image_info)
                    self.assertEqual(admitted['_records'], [])
                    self.assertEqual(admitted['qualification_profile'], 'rehearsal-solo')
                    gcp_image.admit_abi(admitted, abi)
                finally:
                    if previous is None:
                        os.environ.pop(gcp_api.REHEARSAL_API, None)
                    else:
                        os.environ[gcp_api.REHEARSAL_API] = previous
                with mock.patch.dict(os.environ, {}, clear=False):
                    os.environ.pop(gcp_api.REHEARSAL_API, None)
                    with self.assertRaisesRegex(ValueError, 'requires ' + gcp_api.REHEARSAL_API):
                        gcp_image.admit_image(api, config, image_info)

    def test_n2_rebinds_the_solo_receipt_into_its_own_store(self):
        import rehearse_store
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            n1_store = work / 'N1' / 'store'
            first = rehearse_store.Server(n1_store, rehearse_launch.BUCKET,
                                          host='127.0.0.1', port=0)
            with first:
                api = gcp_api.GoogleApi(rehearse_launch.PROJECT,
                                        token_provider=lambda: 'rehearsal',
                                        endpoint=f'http://127.0.0.1:{first.port}')
                store = api.objects(rehearse_launch.BUCKET)
                result = rehearse_launch.native_image_receipt(
                    work=work, seal_dir=work / 'seal',
                    receipt={'manifest_sha256': 'b' * 64,
                             'source_revision': 'c' * 40, 'abi': {}},
                    run='bench-' + 'a' * 16, base_image=BASE_IMAGE,
                    image_id='900000000000000001', store=store, api=api,
                    image_info={})
            second = rehearse_store.Server(work / 'N2' / 'store',
                                           rehearse_launch.BUCKET,
                                           host='127.0.0.1', port=0)
            with second:
                api = gcp_api.GoogleApi(rehearse_launch.PROJECT,
                                        token_provider=lambda: 'rehearsal',
                                        endpoint=f'http://127.0.0.1:{second.port}')
                store = api.objects(rehearse_launch.BUCKET)
                bound = rehearse_launch._bind_native_receipt(
                    {'store': str(n1_store), 'image_receipt': result}, work, store)
                raw = store.get(bound['object'], generation=bound['generation'])
                self.assertEqual(hashlib.sha256(raw).hexdigest(), bound['sha256'])
                document = json.loads(raw)
                self.assertEqual(document['qualification_profile'], 'rehearsal-solo')
                self.assertEqual(document['runtime_sha256'], 'b' * 64)

    def test_s3_receipt_is_admitted_from_its_own_store(self):
        import gcp_image
        import rehearse_stages
        import rehearse_store
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            run = 'bench-' + 'a' * 16
            s3_store = work / 'S3' / 'store'
            head = {'schema_version': 1, 'kind': 'image-receipt',
                    'qualification_profile': 'rehearsal',
                    'image': {'path': BASE_IMAGE, 'id': '900000000000000001'},
                    'runtime_sha256': 'b' * 64, 'recipes': {}, 'evidence': []}
            server = rehearse_store.Server(s3_store, rehearse_launch.BUCKET,
                                           host='127.0.0.1', port=0)
            with server:
                api = gcp_api.GoogleApi(
                    rehearse_launch.PROJECT, token_provider=lambda: 'rehearsal',
                    endpoint=f'http://127.0.0.1:{server.port}')
                store = api.objects(rehearse_launch.BUCKET)
                evidence = []
                for index in range(2):
                    key = f'runs/{run}/qualification/evidence-{index}.json'
                    data = json.dumps({'kind': 'guest-diagnostic', 'n': index}).encode()
                    meta = store.put(key, data, content_type='application/json',
                                     if_generation_match=0)
                    evidence.append({'bucket': rehearse_launch.BUCKET, 'object': key,
                                     'generation': str(meta['generation']),
                                     'sha256': hashlib.sha256(data).hexdigest()})
                head['evidence'] = evidence
                raw = json.dumps(head, sort_keys=True).encode()
                key = f'runs/{run}/qualification/image-receipt.json'
                meta = store.put(key, raw, content_type='application/json',
                                 if_generation_match=0)
                reference = {'bucket': rehearse_launch.BUCKET, 'object': key,
                             'generation': str(meta['generation']),
                             'sha256': hashlib.sha256(raw).hexdigest()}
            receipts = rehearse_stages.Receipts(work / 'stage-receipts.json')
            receipts.record('S3', 'd', 'passed',
                            {'store': str(s3_store), 'image_qualification': reference})
            loaded = []

            def fake_admit(api, config, image_info):
                objects = api.objects(rehearse_launch.BUCKET)
                pinned = config['image_qualification']
                document = json.loads(objects.get(pinned['object'],
                                                  generation=pinned['generation']))
                for ref in document['evidence']:
                    loaded.append(objects.get(ref['object'],
                                              generation=ref['generation']))
                return {'image': document['image'],
                        'runtime_sha256': document['runtime_sha256'], '_records': []}

            with mock.patch.object(gcp_image, 'admit_image',
                                   side_effect=fake_admit) as admitted, \
                    mock.patch.object(gcp_image, 'admit_nvme_transports') as transports, \
                    mock.patch.object(gcp_image, 'admit_abi') as abi:
                result = rehearse_launch.native_image_receipt(
                    work=work, seal_dir=work / 'seal',
                    receipt={'manifest_sha256': 'b' * 64, 'abi': {}}, run=run,
                    base_image=BASE_IMAGE, image_id='900000000000000001',
                    store=None, api=None,
                    image_info={'id': '900000000000000001', 'status': 'READY'})
            self.assertEqual(result['source'], 'S3')
            self.assertTrue(result['admitted'])
            self.assertEqual(result['reference'], reference)
            self.assertEqual(result['source_store'], str(s3_store))
            self.assertEqual(len(loaded), 2)
            admitted.assert_called_once()
            transports.assert_called_once_with(
                {'image': head['image'], 'runtime_sha256': 'b' * 64, '_records': []},
                ['native'], live=False)
            abi.assert_called_once()

    def test_native_no_nvmet_guard_accepts_native_and_rejects_nvme(self):
        import rehearse_pairs
        guard = rehearse_pairs.assert_native_no_nvmet(self.spec, self.jobs)
        self.assertEqual(guard['nvmet_mutators'], 'none')
        self.assertFalse(guard['configfs_read'])
        with self.assertRaises(ValueError):
            rehearse_pairs.assert_native_no_nvmet(
                {**self.spec, 'backends': ['tidehunter_nvme_rdma']}, self.jobs)
        with self.assertRaises(ValueError):
            rehearse_pairs.assert_native_no_nvmet(self.spec, [])

    def test_stage_n3_verifies_the_real_terminal_export(self):
        import manual_campaign
        import rehearse_stages
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            run = 'bench-' + 'a' * 16
            store_dir = work / 'N2' / 'store'
            root = store_dir / rehearse_launch.BUCKET
            (root / 'objects').mkdir(parents=True)
            index = {'objects': {}}

            def add(key, data, generation):
                sha = hashlib.sha256(data).hexdigest()
                (root / 'objects' / sha).write_bytes(data)
                index['objects'][key] = {'generation': str(generation),
                                         'sha256': sha, 'size': len(data)}
                return {'generation': str(generation), 'sha256': sha,
                        'size': len(data)}

            spec = manual_campaign.native_twin_spec()
            jobs = manual_campaign._reviewed_jobs(spec)
            prefix = run + '/results/'
            package_manifest = 'b' * 64
            for number, job in enumerate(jobs, 1):
                archive = add(prefix + 'case-checkpoints/' + job['case_id'] + '.tar.gz',
                              b'archive-' + job['case_id'].encode(), number)
                manifest = {'schema_version': 1, 'case_id': job['case_id'],
                            'status': 'completed',
                            'source_sha256': package_manifest,
                            'archive': {'key': prefix + 'case-checkpoints/'
                                        + job['case_id'] + '.tar.gz',
                                        'sha256': archive['sha256'],
                                        'bytes': archive['size']}}
                add(prefix + 'case-checkpoints/' + job['case_id'] + '.json',
                    json.dumps(manifest).encode(), number + 1000)
            archive = add(prefix + 'controller.tar.gz', b'controller', 3000)
            inventory_doc = {prefix + 'matrix.json': {
                'bytes': 1, 'sha256': 'a' * 64}}
            inventory = add(prefix + 'controller-inventory.json',
                            json.dumps(inventory_doc).encode(), 3001)
            receipt = {'schema_version': 2, 'status': 'completed',
                       'source_sha256': package_manifest,
                       'sha256': archive['sha256'], 'bytes': archive['size'],
                       'inventory': {'key': prefix + 'controller-inventory.json',
                                     'bytes': inventory['size'],
                                     'sha256': inventory['sha256'],
                                     'generation': inventory['generation']}}
            add(prefix + 'receipt.json', json.dumps(receipt).encode(), 3002)
            (root / 'index.json').write_text(json.dumps(index))
            output = work / 'N2' / 'n2-test' / 'output'
            output.mkdir(parents=True)
            teardown = work / 'N2' / 'n2-test' / 'teardown.json'
            teardown.write_text(json.dumps({'empty': True}))
            receipts = rehearse_stages.Receipts(work / 'stage-receipts.json')
            receipts.record('N1', 'd1', 'passed', {
                'run_id': 'bench-' + 'c' * 16,
                'store': str(work / 'N1' / 'store'),
                'guest_names': ['bench-' + 'c' * 16 + '-0'],
                'package_manifest': package_manifest})
            receipts.record('N2', 'd2', 'passed', {
                'complete': True, 'cells': 98, 'run_id': run,
                'store': str(store_dir), 'output': str(output),
                'teardown_path': str(teardown), 'checkpoints': 98})
            seal = work / 'seal'
            seal.mkdir()
            (seal / 'package-receipt.json').write_text(json.dumps(
                {'source_sha256': package_manifest}))
            result = rehearse_launch.stage_n3(
                type('Args', (), {'cells': 'all', 'campaign': 'native-twin',
                                  'skip_case_ids': None})(), work, None, str(seal),
                'c' * 40)
            self.assertEqual(result['cells'], 98)
            self.assertEqual(result['checkpoints'], 98)
            self.assertTrue(result['teardown']['empty'])
            export = Path(result['export'])
            self.assertTrue((export / 'receipt.json').is_file())
            self.assertTrue((export / 'controller-inventory.json').is_file())
            review = json.loads((export / 'review.json').read_text())
            self.assertEqual(review['cells'], 98)
            self.assertEqual(review['checkpoints'], 98)
            self.assertEqual(review['controller_archive']['sha256'],
                             archive['sha256'])

    def test_stage_n3_refuses_a_checkpoint_that_differs_from_its_manifest(self):
        import manual_campaign
        import rehearse_stages
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            run = 'bench-' + 'a' * 16
            store_dir = work / 'N2' / 'store'
            root = store_dir / rehearse_launch.BUCKET
            (root / 'objects').mkdir(parents=True)
            index = {'objects': {}}
            prefix = run + '/results/'
            for number in range(1, manual_campaign.NATIVE_TWIN_LAUNCH_CELLS + 1):
                data = b'archive-' + str(number).encode()
                sha = hashlib.sha256(data).hexdigest()
                (root / 'objects' / sha).write_bytes(data)
                index['objects'][prefix + 'case-checkpoints/c' + str(number) + '.tar.gz'] = {
                    'generation': str(number), 'sha256': sha, 'size': len(data)}
                manifest = {'case_id': 'c' + str(number), 'status': 'completed',
                            'source_sha256': 'b' * 64,
                            'archive': {'key': prefix + 'case-checkpoints/c'
                                        + str(number) + '.tar.gz',
                                        'sha256': '0' * 64, 'bytes': len(data)}}
                raw = json.dumps(manifest).encode()
                msha = hashlib.sha256(raw).hexdigest()
                (root / 'objects' / msha).write_bytes(raw)
                index['objects'][prefix + 'case-checkpoints/c' + str(number) + '.json'] = {
                    'generation': str(number + 100), 'sha256': msha, 'size': len(raw)}
            archive_raw = b'controller'
            asha = hashlib.sha256(archive_raw).hexdigest()
            (root / 'objects' / asha).write_bytes(archive_raw)
            index['objects'][prefix + 'controller.tar.gz'] = {
                'generation': '3000', 'sha256': asha, 'size': len(archive_raw)}
            inv_raw = json.dumps({prefix + 'matrix.json': {
                'bytes': 1, 'sha256': 'a' * 64}}).encode()
            isha = hashlib.sha256(inv_raw).hexdigest()
            (root / 'objects' / isha).write_bytes(inv_raw)
            index['objects'][prefix + 'controller-inventory.json'] = {
                'generation': '3001', 'sha256': isha, 'size': len(inv_raw)}
            receipt = {'schema_version': 2, 'status': 'completed',
                       'source_sha256': 'b' * 64, 'sha256': asha,
                       'bytes': len(archive_raw),
                       'inventory': {'generation': '3001', 'sha256': isha}}
            rraw = json.dumps(receipt).encode()
            rsha = hashlib.sha256(rraw).hexdigest()
            (root / 'objects' / rsha).write_bytes(rraw)
            index['objects'][prefix + 'receipt.json'] = {
                'generation': '3002', 'sha256': rsha, 'size': len(rraw)}
            (root / 'index.json').write_text(json.dumps(index))
            output = work / 'N2' / 'n2-test' / 'output'
            output.mkdir(parents=True)
            receipts = rehearse_stages.Receipts(work / 'stage-receipts.json')
            receipts.record('N1', 'd1', 'passed', {
                'run_id': 'bench-' + 'c' * 16, 'guest_names': [],
                'package_manifest': 'b' * 64})
            receipts.record('N2', 'd2', 'passed', {
                'complete': True, 'cells': 98, 'run_id': run,
                'store': str(store_dir), 'output': str(output),
                'teardown_path': str(work / 'missing-teardown.json')})
            seal = work / 'seal'
            seal.mkdir()
            (seal / 'package-receipt.json').write_text(json.dumps(
                {'source_sha256': 'b' * 64}))
            with self.assertRaisesRegex(rehearse_launch.RehearsalError,
                                        'manifest mismatch'):
                rehearse_launch.stage_n3(
                    type('Args', (), {'cells': 'all', 'campaign': 'native-twin',
                                      'skip_case_ids': None})(), work, None, str(seal),
                    'c' * 40)


if __name__ == '__main__':
    unittest.main()


class KernelStageTests(unittest.TestCase):
    """The S4-S6 port: reviewed matrix order, export proof and block routing."""

    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(prefix='rehearse-kernel-'))
        self.addCleanup(shutil.rmtree, self.directory, True)
        self.seal = self.directory / 'seal'
        root = self.seal / 'campaigns' / 'five-owner' / 'package-root'
        root.mkdir(parents=True)
        self.spec = manual_campaign.two_tier_spec()
        (root / 'spec.json').write_text(json.dumps(self.spec))
        self.args = argparse.Namespace(image='tidehunter-rehearsal:latest',
                                       keep=False)

    def test_kernel_cells_cover_the_risk_ordered_matrix(self):
        session = rehearse_launch.KernelSession(
            self.args, self.directory / 'work', self.seal, 'a' * 40, 'S5')
        cells, order = session._cells()
        jobs = manual_campaign._reviewed_jobs(self.spec)
        self.assertEqual(len(cells), manual_campaign.TWO_TIER_CELLS)
        self.assertEqual(sorted(order['case_ids']),
                         sorted(job['case_id'] for job in jobs))
        self.assertEqual(len({cell['case_id'] for cell in cells}), len(cells))
        self.assertTrue(all(cell['backend'] == 'tidehunter_nvme_rdma'
                            and cell['nvmeof_route'] == 'live' for cell in cells))
        by_id = {job['case_id']: job for job in jobs}
        first = by_id[order['case_ids'][0]]
        self.assertEqual((first.get('profile'), first.get('live_io_queues'),
                          first.get('durability_tier')),
                         ('read-concurrent', 8, 'native'))
        probes = [by_id[case] for case in order['case_ids'][:4]]
        self.assertEqual([(job['profile'], job['value_size'], job['concurrency'],
                           job['live_io_queues']) for job in probes],
                         [('read-concurrent', 8192, 16, 8),
                          ('read-concurrent', 8192, 16, 16),
                          ('read-many32', 8192, 16, 8),
                          ('read-many32', 8192, 16, 16)])
        after_probes = by_id[order['case_ids'][4]]
        self.assertEqual((after_probes['profile'], after_probes['value_size'],
                          after_probes['cohort']),
                         ('write-concurrent', 1024, 'primary_rf1'))
        # The kernel session runs the reviewed RDMA cells unchanged, and the
        # evidence names both the requested and the executed backend.
        self.assertEqual(session.backends['reviewed'], ['tidehunter_nvme_rdma'])
        self.assertEqual(session.backends['executed'], ['tidehunter_nvme_rdma'])
        self.assertEqual(session.backends['requested'], 'rdma')
        self.assertTrue(session.backends['rdma_data_path_exercised'])
        self.assertIsNone(session.backends['substitution'])

    def test_tcp_fallback_names_its_substitution(self):
        session = rehearse_launch.KernelSession(
            self.args, self.directory / 'work', self.seal, 'a' * 40, 'S5',
            backend='tcp')
        cells, _order = session._cells()
        self.assertEqual(session.backends['executed'], ['tidehunter_nvme_tcp'])
        self.assertFalse(session.backends['rdma_data_path_exercised'])
        self.assertIn('fallback', session.backends['substitution'])
        self.assertTrue(all(cell['backend'] == 'tidehunter_nvme_tcp'
                            for cell in cells))

    def test_kernel_scope_maps_each_port_id_once(self):
        scope = rehearse_launch._kernel_scope('ks5abc1234r', self.directory)
        ids = [port for port, _address, _service in scope.ports()]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertIn((1000, '198.18.0.11', 4420), set(scope.ports()))
        self.assertIn((1008, '198.18.0.15', 4428), set(scope.ports()))

    def test_s5_declares_the_inert_monitoring_gap(self):
        class FakeController:
            monitoring_attempted = False
            monitoring_complete = True
            monitoring_events = []

        class FakeMode:
            qualification = {'complete': True, 'binary_sha256': 'b' * 128}

        class FakeSession:
            def __init__(self):
                self.controller = FakeController()
                self.mode = FakeMode()
                self.monitoring_gap = 'container_monitoring: test'
                self.cells = []
                self.work = Path(tempfile.mkdtemp(prefix='rehearse-gap-'))
                self.kv = type('KV', (), {
                    'run_cell': staticmethod(
                        lambda controller, mode, job, progress: None)})()

        session = FakeSession()
        session._ensure_qualification = lambda: None
        session._declare_monitoring_gap = lambda: (
            rehearse_launch.KernelSession._declare_monitoring_gap(session))
        rehearse_launch.KernelSession.run_all(session)
        # Monitoring must stay unattempted: an attempt would enable the real
        # select/export/stop calls without a collector.
        self.assertFalse(session.controller.monitoring_attempted)
        self.assertEqual(session.controller.monitoring_events[0]['rehearsal_gap'],
                         'container_monitoring: test')

    def test_s5_runs_its_own_qualification_before_cells(self):
        calls = []

        class FakeMode:
            qualification = None

        class FakeSession:
            def __init__(self):
                self.mode = FakeMode()
                self.cells = []
                self.kv = type('KV', (), {
                    'run_cell': staticmethod(
                        lambda controller, mode, job, progress: None)})()

            def qualify(self):
                calls.append('qualify')
                return [{'complete': True, 'binary_sha256': 'b' * 128}]

        session = FakeSession()
        proof = rehearse_launch.KernelSession._ensure_qualification(session)
        self.assertEqual(calls, ['qualify'])
        self.assertIs(session.mode.qualification, proof)
        rehearse_launch.KernelSession._ensure_qualification(session)
        self.assertEqual(calls, ['qualify'])

    def test_a_failed_kernel_open_closes_the_half_open_fleet(self):
        events = []

        class FakeSession:
            def __init__(self, *args, **kwargs):
                self.backend = 'rdma'

            def open(self):
                raise RuntimeError('fleet open failed')

            def close(self):
                events.append('close')

        with mock.patch.object(rehearse_launch, 'KernelSession', FakeSession):
            with self.assertRaises(RuntimeError):
                rehearse_launch._kernel_session(
                    self.args, self.directory, self.seal, 'a' * 40, 'S4')
        self.assertEqual(events, ['close'])

    def test_a_failed_tcp_fallback_qualification_closes_the_fleet(self):
        closed = []

        class FakeSession:
            def __init__(self, backend):
                self.backend = backend
                self.backends = {}

            def qualify(self):
                if self.backend == 'rdma':
                    raise RuntimeError('nvme-rdma connect failed')
                raise ValueError('tcp qualification failed')

        rdma = FakeSession('rdma')
        tcp = FakeSession('tcp')

        def close(session, *, suppress=False):
            closed.append(session.backend)

        args = argparse.Namespace()
        import rehearse_kv
        with mock.patch.object(rehearse_launch,
                               '_kernel_session_with_fallback',
                               return_value=(rdma, 'route')), \
             mock.patch.object(rehearse_launch, '_kernel_session',
                               return_value=tcp), \
             mock.patch.object(rehearse_launch, '_close_session', close), \
             mock.patch.object(rehearse_launch, '_stage_work',
                               return_value=(self.directory, self.directory,
                                             self.seal, 'b' * 40)), \
             mock.patch.object(rehearse_kv,
                               'acquire_global_lock', return_value=object()), \
             mock.patch.object(rehearse_kv, 'release_global_lock'), \
             mock.patch.object(rehearse_kv, 'require_root_setup'):
            with self.assertRaises(ValueError):
                rehearse_launch._kernel_stage(args, 'S4')
        self.assertEqual(closed, ['rdma', 'tcp'])

    def test_route_fallback_is_typed_and_s5_never_falls_back(self):
        route = RuntimeError('nvme-rdma connect failed')
        self.assertIn('rdma route', rehearse_launch._rdma_route_error('S4', route))
        self.assertIsNone(rehearse_launch._rdma_route_error('S5', route))
        self.assertIsNone(rehearse_launch._rdma_route_error(
            'S4', ValueError('checkpoint manifest mismatch')))

    def test_s5_uses_the_backend_s4_proved(self):
        work = self.directory / 'receipts'
        work.mkdir(exist_ok=True)
        path = work / 'stage-receipts.json'
        path.write_text(json.dumps({'S4': {
            'status': 'passed', 'inputs_digest': 'a' * 64,
            'outputs': {'backends': {'executed': ['tidehunter_nvme_tcp']}}}}))
        self.assertEqual(rehearse_launch._s4_backend(work), 'tcp')
        path.write_text(json.dumps({'S4': {
            'status': 'passed', 'inputs_digest': 'a' * 64,
            'outputs': {'backends': {'executed': ['tidehunter_nvme_rdma']}}}}))
        self.assertEqual(rehearse_launch._s4_backend(work), 'rdma')

    def test_strict_cleanup_accepts_an_occupied_commissioning_port(self):
        import rehearse_kv
        configfs = self.directory / 'configfs'
        for port_id, address, service in ((1000, '198.18.0.11', 4420),
                                          (1001, '127.0.0.1', 4421)):
            port = configfs / 'ports' / str(port_id)
            (port / 'subsystems').mkdir(parents=True)
            (port / 'addr_traddr').write_text(address + '\n')
            (port / 'addr_trsvcid').write_text(str(service) + '\n')
        for name in ('hosts', 'subsystems'):
            (configfs / name).mkdir(exist_ok=True)
        sysfs = self.directory / 'nvme'
        sysfs.mkdir(exist_ok=True)
        work = self.directory / 'kernel-work'
        work.mkdir(exist_ok=True)
        scope = rehearse_launch._kernel_scope('ks5clean', work)
        plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
        self.assertEqual(sorted(port for port, _links in plan.ports),
                         [1000, 1001])
        # configfs attributes are not real directory entries; drop the
        # simulated files so the rmdir steps see an empty port, as on configfs.
        for port_id in (1000, 1001):
            port = configfs / 'ports' / str(port_id)
            for name in ('addr_traddr', 'addr_trsvcid'):
                (port / name).unlink()
            (port / 'subsystems').rmdir()
        errors = rehearse_kv.apply_cleanup(plan)
        self.assertEqual(errors, [])
        self.assertFalse((configfs / 'ports' / '1000').exists())
        self.assertFalse((configfs / 'ports' / '1001').exists())
        # A foreign commissioning binding is refused, not removed.
        port = configfs / 'ports' / '1001'
        (port / 'subsystems').mkdir(parents=True)
        (port / 'addr_traddr').write_text('198.18.0.99\n')
        (port / 'addr_trsvcid').write_text('4421\n')
        with self.assertRaises(rehearse_kv.RehearsalError):
            rehearse_kv.cleanup_plan(configfs, sysfs, scope)
        shutil.rmtree(configfs / 'ports' / '1001', ignore_errors=True)

    def store(self):
        import rehearse_store
        return rehearse_store.Store(self.directory / 'store', 'bucket')

    def _export_store(self, *, status, observability, error=None):
        import io
        import tarfile
        import rehearse_store
        store = rehearse_store.Store(self.directory / 'gap-store', 'bucket')
        prefix = 'reh-test'
        case = 'case-a'
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode='w:gz') as tar:
            raw = json.dumps(observability).encode()
            info = tarfile.TarInfo('observability/receipt.json')
            info.size = len(raw)
            tar.addfile(info, io.BytesIO(raw))
        data = archive.getvalue()
        head = store.put(prefix + '/results/controller.tar.gz', data)
        store.put(prefix + '/results/receipt.json', json.dumps({
            'status': status, 'error': error, 'bytes': len(data),
            'monitoring_complete': False,
            'sha256': head['metadata']['sha256']}).encode())
        store.put(prefix + '/results/controller-inventory.json', json.dumps(
            {'matrix.json': {'bytes': 1, 'sha256': 'a' * 64}}).encode())
        key = prefix + '/results/case-checkpoints/' + case + '.tar.gz'
        row = store.put(key, b'checkpoint')
        store.put(key.removesuffix('.tar.gz') + '.json', json.dumps({
            'case_id': case, 'status': 'completed',
            'archive': {'key': key, 'bytes': 10,
                        'sha256': row['metadata']['sha256']}}).encode())
        return store, prefix, [case]

    def test_verify_kernel_export_accepts_the_declared_monitoring_gap(self):
        store, prefix, cases = self._export_store(
            status='incomplete',
            observability={'attempted': False, 'complete': False})
        document = rehearse_launch.verify_kernel_export(store, prefix, cases)
        self.assertEqual(document['status'], 'incomplete')
        self.assertIn('container_monitoring', document['monitoring_gap'])
        self.assertEqual(document['cells'], 1)

    def test_verify_kernel_export_refuses_an_attempted_monitoring_gap(self):
        store, prefix, cases = self._export_store(
            status='incomplete',
            observability={'attempted': True, 'complete': False})
        with self.assertRaises(rehearse_launch.RehearsalError):
            rehearse_launch.verify_kernel_export(store, prefix, cases)

    def test_verify_kernel_export_binds_every_checkpoint(self):
        store = self.store()
        prefix = 'reh-test'
        cases = ['case-a', 'case-b']
        archive = b'controller-archive-bytes'
        head = store.put(prefix + '/results/controller.tar.gz', archive)
        store.put(prefix + '/results/receipt.json', json.dumps({
            'status': 'completed', 'key': prefix + '/results/controller.tar.gz',
            'bytes': len(archive),
            'sha256': head['metadata']['sha256']}).encode())
        store.put(prefix + '/results/controller-inventory.json', b'[]')
        for case in cases:
            key = prefix + '/results/case-checkpoints/' + case + '.tar.gz'
            data = ('checkpoint-' + case).encode()
            row = store.put(key, data)
            store.put(key.removesuffix('.tar.gz') + '.json', json.dumps({
                'case_id': case, 'status': 'completed',
                'archive': {'key': key, 'bytes': len(data),
                            'sha256': row['metadata']['sha256']}}).encode())
        document = rehearse_launch.verify_kernel_export(store, prefix, cases)
        self.assertEqual(document['cells'], 2)
        self.assertEqual(len(document['checkpoints']), 2)
        self.assertEqual(document['controller_archive']['bytes'], len(archive))

    def test_verify_kernel_export_refuses_a_tampered_manifest(self):
        store = self.store()
        prefix = 'reh-test'
        case = 'case-a'
        head = store.put(prefix + '/results/controller.tar.gz', b'archive')
        store.put(prefix + '/results/receipt.json', json.dumps({
            'status': 'completed', 'bytes': 7,
            'sha256': head['metadata']['sha256']}).encode())
        store.put(prefix + '/results/controller-inventory.json', b'[]')
        key = prefix + '/results/case-checkpoints/' + case + '.tar.gz'
        store.put(key, b'data')
        store.put(key.removesuffix('.tar.gz') + '.json', json.dumps({
            'case_id': case, 'status': 'completed',
            'archive': {'key': key, 'bytes': 4, 'sha256': '0' * 64}}).encode())
        with self.assertRaises(rehearse_launch.RehearsalError):
            rehearse_launch.verify_kernel_export(store, prefix, [case])

    def staged_args(self, through='S6'):
        return argparse.Namespace(work=self.directory / 'work',
                                  from_stage=None, only=None,
                                  through_stage=through, dry_run=False,
                                  campaign='five-owner',
                                  image='tidehunter-rehearsal:latest',
                                  driver_image=None, build_image='build',
                                  rdma_device='rxe0', cells='all', keep=False,
                                  tag='t')

    def run_staged(self, args):
        import rehearse_stages
        inputs = lambda stage: {'stage': stage}
        with mock.patch.object(rehearse_launch, '_stage_work',
                               return_value=(self.directory / 'work',
                                             self.directory / 'engine',
                                             self.seal, 'b' * 40)), \
             mock.patch.object(rehearse_launch, 'stage_inputs',
                               return_value=inputs), \
             mock.patch.object(rehearse_launch, '_staged_driver',
                               return_value=0) as driver, \
             mock.patch.object(rehearse_stages, 'run', return_value=0) as run:
            code = rehearse_launch.staged(args)
        return code, run, driver

    def test_stage_blocks_run_in_privileged_containers(self):
        # S1 on the host, S2-S3 light (port 80 metadata), S4-S6 kernel; each
        # privileged block is one container so the fleet stays live.
        code, run, driver = self.run_staged(self.staged_args())
        self.assertEqual(code, 0)
        self.assertEqual(run.call_args_list[0].kwargs['stages'], ['S1'])
        blocks = [(c.args[5], c.args[6], c.kwargs['kernel'])
                  for c in driver.call_args_list]
        self.assertEqual(blocks, [('S2', 'S3', False), ('S4', 'S6', True)])

    def test_the_synthetic_runtime_reference_binds_the_pair_run(self):
        ref = rehearse_launch._synthetic_runtime_reference('bench-' + 'a' * 16)
        self.assertEqual(ref['object'].split('/')[1], 'bench-' + 'a' * 16)
        with self.assertRaises(rehearse_launch.RehearsalError):
            rehearse_launch._synthetic_runtime_reference('bench-run')

    def test_the_driver_accepts_the_read_only_git_tree(self):
        argv = rehearse_launch._staged_driver_argv(
            image='image', engine='/e', work='/w', seal='/s1', tag='t',
            inner=['python'], git_dirs=[], kernel=False)
        self.assertIn('GIT_CONFIG_KEY_0=safe.directory', argv)
        self.assertIn('GIT_CONFIG_VALUE_0=*', argv)

    def test_only_the_light_block_when_asked(self):
        code, run, driver = self.run_staged(self.staged_args(through='S3'))
        self.assertEqual(code, 0)
        self.assertEqual(run.call_args_list[0].kwargs['stages'], ['S1'])
        self.assertEqual(driver.call_count, 1)
        self.assertFalse(driver.call_args.kwargs['kernel'])
        self.assertEqual(driver.call_args.args[5:], ('S2', 'S3'))


class SignalRehearsalTests(unittest.TestCase):
    def test_each_signal_point_cleans_up_and_parses_kernel_logs(self):
        import rehearse_signals
        with tempfile.TemporaryDirectory() as tmp:
            for phase in rehearse_signals.PHASES:
                with self.subTest(phase=phase):
                    result = rehearse_signals.run_phase(phase, signal.SIGINT,
                                                        work=Path(tmp), timeout=120)
                    self.assertEqual(result['problems'], [])
                    self.assertEqual(result['exit_code'], 130)
                    self.assertTrue(result['cleanup_verified'])
                    self.assertEqual(result['resources']['instances'], [])
                    self.assertEqual(result['resources']['disks'], [])
                    self.assertEqual(result['resources']['policies'], [])
                    self.assertIs(result['resources']['lease'], False)
                    if phase != 'before-fleet':
                        self.assertEqual(result['kernel_counts']['bad_page'], 1)
                        run = Path(result['work'])
                        self.assertTrue((run / 'out/kernel-logs/launcher-summary.json').is_file())
                        for index in range(1, 7):
                            self.assertTrue(
                                (run / 'out/kernel-logs' / ('launcher-host-%d.json' % index)).is_file())

    def test_sigterm_takes_the_same_path(self):
        import rehearse_signals
        with tempfile.TemporaryDirectory() as tmp:
            result = rehearse_signals.run_phase('before-fleet', signal.SIGTERM,
                                                work=Path(tmp), timeout=120)
            self.assertEqual(result['problems'], [])
            self.assertEqual(result['exit_code'], 143)
            self.assertTrue(result['cleanup_verified'])
            self.assertIs(result['resources']['lease'], False)

    def test_inherited_sigint_ignore_still_cleans_up(self):
        import rehearse_signals
        with tempfile.TemporaryDirectory() as tmp:
            result = rehearse_signals.run_phase('during-case', signal.SIGINT,
                                                work=Path(tmp), timeout=120,
                                                ignore_sigint=True)
            self.assertTrue(result['ignored_sigint'])
            self.assertEqual(result['problems'], [])
            self.assertEqual(result['exit_code'], 130)
            self.assertTrue(result['cleanup_verified'])
            self.assertEqual(result['resources']['instances'], [])
            self.assertIs(result['resources']['lease'], False)
