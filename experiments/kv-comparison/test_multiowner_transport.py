"""Prove that a local owner launch validates against the case it reuses.

The local four-owner proof reuses the reviewed colocated topology of an RDMA
campaign case; its launches must pass the exact launch validation.
"""
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch
import json

import yaml

import cloud_controller as cloud
import local_multiowner_check


def local_config(root, backends=('tidehunter_nvme_tcp',)):
    """Build the config through the builder that local_multiowner_check.main uses."""
    binary = root / 'binary'
    binary.write_bytes(b'')
    libs = root / 'libs'
    libs.mkdir()
    return local_multiowner_check.local_config('th-0123456789abcdef', binary, libs, root, 4, False,
                                               backends=backends)


def owner_launch(config, case, index, transport):
    """One host-schema launch with the exact paths and pool of this case."""
    node = Path(config['fleet']['data_root']) / 'cells' / case / f'node-{index}'
    tls = {'transport': transport, 'server_name': f'tidehunter-node-{index}',
           'ca': str(node / 'tls' / 'ca.der'),
           'cert': str(node / 'tls' / f'tidehunter-node-{index}.der'),
           'key': str(node / 'tls' / f'tidehunter-node-{index}.pk8')}
    return {'partition': index,
            'host': {'root': str(node / 'storage'), 'max_databases': 1,
                     'live_target_pool': cloud.live_target_pool_for_owner(config, case, index, 'tcp'),
                     'wal_prewrite': False},
            'tls': tls, 'limits': {'polling': 'adaptive'},
            'listen': f'127.0.0.1:{9400 + index}',
            'ready_file': str(node / 'ready'), 'stop_file': str(node / 'stop')}


class LocalPlanTests(unittest.TestCase):
    def test_local_functional_launch_passes_against_its_case(self):
        with tempfile.TemporaryDirectory() as temporary:
            config, case, _ = local_config(Path(temporary))
            cloud.validate_launch(config, owner_launch(config, case, 0, {'kind': 'tcp'}), case, 0)
            with self.assertRaisesRegex(cloud.SafetyError,
                    'typed transport differs from the planned leased owner control protocol'):
                cloud.validate_launch(
                    config, owner_launch(config, case, 0, {'kind': 'tcp-trusted'}), case, 0)


class PrepareTideTests(unittest.TestCase):
    def test_prepare_tide_validates_every_owner_launch(self):
        with tempfile.TemporaryDirectory() as temporary:
            config, case, job = local_config(Path(temporary))
            directory = Path(temporary) / 'case'
            directory.mkdir()
            runtime = cloud.Controller.__new__(cloud.Controller)
            runtime.config, runtime.clients = config, {}
            runtime.sequence_lock = threading.Lock()
            runtime.active_tide = None
            runtime.remaining = lambda: 300
            runtime.request = Mock(return_value={'receipt': 'proof'})

            def prepare(_argv, **_kwargs):
                prepared = directory / 'prepared'
                prepared.mkdir()
                (prepared / 'remote.json').write_text(json.dumps({
                    'tls': {}, 'live_nvme': {},
                    'storage': {'fragment_bytes': 4194304, 'wal_file_bytes': 8388608}}))
                for index in range(job['owner_count']):
                    node = prepared / f'node-{index}'
                    node.mkdir()
                    (node / 'tls').mkdir()
                    for name in ('ca.der', f'tidehunter-node-{index}.der',
                                 f'tidehunter-node-{index}.pk8'):
                        (node / 'tls' / name).write_bytes(b'')
                    (node / 'launch.yaml').write_text(yaml.safe_dump(
                        owner_launch(config, case, index, {'kind': 'tcp'})))

            with patch.object(cloud, 'command', side_effect=prepare), \
                 patch.object(cloud, 'validate_launch') as validate, \
                 patch.object(cloud, 'admit_prepared_live_client', return_value='host-nqn'), \
                 patch.object(cloud, 'upload_object'), \
                 patch.object(cloud, 'confirm_owner_durability',
                              side_effect=lambda proof, index, nonce: {'partition': index}):
                runtime.prepare_tide(job, directory)
            self.assertEqual(len(validate.call_args_list), job['owner_count'])


if __name__ == '__main__':
    unittest.main()
