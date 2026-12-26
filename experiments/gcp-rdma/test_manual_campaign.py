import asyncio
from collections import Counter
from contextlib import ExitStack, redirect_stdout
import copy
from decimal import Decimal
import hashlib
import http.client
import io
import json
import os
import shutil
import ssl
import subprocess
from pathlib import Path
import sys
import tempfile
import threading
import time
import urllib.error
import unittest
from unittest.mock import AsyncMock, patch

import gcp_campaign
import gcp_image_receipt
from gcp_api import ApiError
import manual_campaign as manual


CONFIG = {'project_id': 'mysten-research', 'project_number': '514867804006',
          'bucket': 'mysten-research-bench-artifacts',
          'service_account': gcp_campaign.GUEST_SERVICE_ACCOUNT, 'machine_type': 'z4m-highmem-16',
          'max_distance': 3, 'candidates': [{'zone': 'us-central1-a',
          'ordinary_subnet': 'projects/mysten-research/regions/us-central1/subnetworks/default',
          'rdma_subnet': 'projects/mysten-research/regions/us-central1/subnetworks/rdma'}]}

# Projection of the actual F7 v3 regional response, control-log/0008.json.
QUOTAS = [
    {'metric': 'CPUS', 'limit': 5000.0, 'usage': 4.0},
    {'metric': 'IN_USE_ADDRESSES', 'limit': 2300.0, 'usage': 2.0},
    {'metric': 'LOCAL_SSD_TOTAL_GB', 'limit': 9.223372036854776e+18, 'usage': 0.0},
    {'metric': 'INSTANCES', 'limit': 24000.0, 'usage': 3.0},
]

# A trace-capable image advertises the prepare recipe that baked it. Tests that
# exercise later lifecycle phases use this fixture so the trace admission sees
# the image the reviewed campaigns expect.
TRACE_IMAGE_DESCRIPTION = (
    'run=test,disk-id=42,recipe=' + manual.gcp_image.recipe_hashes()['prepare_sha256'])

class Store:
    def __init__(self):
        self.objects = {}
        self.next_generation = 1
        self.downloads = []

    def put(self, key, data, *, if_generation_match=None, **kwargs):
        old = self.objects.get(key)
        if if_generation_match is not None and str(if_generation_match) != str(old[0] if old else 0):
            raise ApiError(412, 'generation mismatch')
        generation = str(self.next_generation)
        self.next_generation += 1
        self.objects[key] = (generation, bytes(data), hashlib.sha256(data).hexdigest())
        return {'generation': generation, 'metadata': {'sha256': self.objects[key][2]}}

    def head(self, key):
        if key not in self.objects:
            raise ApiError(404, 'missing')
        generation, data, sha = self.objects[key]
        return {'name': key, 'generation': generation, 'size': len(data), 'metadata': {'sha256': sha}}

    def get(self, key, *, generation=None, max_bytes=None):
        meta = self.head(key)
        if generation is not None and str(generation) != meta['generation']:
            raise ApiError(404, 'generation missing')
        data = self.objects[key][1]
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError('oversized')
        return data

    def upload(self, key, path, **kwargs):
        return self.put(key, Path(path).read_bytes(), **kwargs)

    def download(self, key, path, *, generation=None, max_bytes=None):
        self.downloads.append((key, str(generation)))
        Path(path).write_bytes(self.get(key, generation=generation, max_bytes=max_bytes))

    def list(self, prefix):
        return iter([self.head(key) for key in sorted(self.objects) if key.startswith(prefix)])

    def delete(self, key, *, if_generation_match):
        if self.head(key)['generation'] != str(if_generation_match):
            raise ApiError(412, 'generation mismatch')
        del self.objects[key]


def parent():
    return {'run_id': 'bench-' + '1' * 16, 'project_id': CONFIG['project_id'],
            'source_sha256': 'a' * 64, 'deadline': manual._utc(time.time() + 20000),
            'children': {}}


def publish_export(store, state, status='incomplete'):
    prefix = state['run_id'] + '/results/'
    archive, inventory = b'partial archive', b'{}'
    store.put(prefix + 'controller.tar.gz', archive)
    meta = store.put(prefix + 'controller-inventory.json', inventory)
    package = {'binary_blake2b512': 'b' * 128, 'manifest_sha256': 'c' * 64}
    receipt = {'schema_version': 2, 'status': status, 'source_sha256': state['source_sha256'],
               'binary_blake2b512': package['binary_blake2b512'],
               'key': prefix + 'controller.tar.gz', 'bytes': len(archive),
               'sha256': hashlib.sha256(archive).hexdigest(),
               'inventory': {'key': prefix + 'controller-inventory.json', 'bytes': len(inventory),
                             'sha256': hashlib.sha256(inventory).hexdigest(),
                             'generation': meta['generation']}}
    store.put(prefix + 'receipt.json', json.dumps(receipt).encode())
    return package


class StalledCoordinatorTest(unittest.TestCase):
    def test_only_a_stale_heartbeat_ends_the_case(self):
        state = {'run_id': 'bench-0123456789abcdef', 'source_sha256': 'a' * 64}
        for age, stalled in ((30, False), (301, True), (None, False)):
            with self.subTest(age=age), patch(
                    'gcp_poweroff.heartbeat_epoch',
                    return_value=None if age is None else time.time() - age):
                check = manual._refuse_stalled_coordinator(object(), state, [{'id': '1'}])
                if stalled:
                    with self.assertRaisesRegex(RuntimeError, 'coordinator stalled'):
                        asyncio.run(check)
                else:
                    asyncio.run(check)


class CampaignLedgerGate(unittest.TestCase):
    def test_resume_requires_a_matching_passed_suite(self):
        receipt = dict(manifest_sha256='a' * 64, source_sha256='b' * 64)
        spec = dict(mode='focused', suite='kv', owner_hosts=2, reservation_hours=6)
        identity = manual.campaign_identity(spec, 'c' * 40, receipt)
        ledger = manual.ledger_module.Ledger()
        entry = ledger.begin(stage='campaign', cell_id='suite', config_hash=identity)
        ledger.mark_passed(entry, [])
        self.assertTrue(manual.should_resume(ledger, identity, True))
        self.assertFalse(manual.should_resume(ledger, identity, False))
        changed = spec | {'reservation_hours': 5}
        self.assertFalse(manual.should_resume(
            ledger, manual.campaign_identity(changed, 'c' * 40, receipt), True))
        self.assertFalse(manual.should_resume(
            ledger, manual.campaign_identity(spec, 'd' * 40, receipt), True))

    def test_output_artifacts_bind_size_and_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'nested/result.json'
            path.parent.mkdir()
            path.write_text('result\n')
            rows = manual.output_artifacts(tmp)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['size'], path.stat().st_size)
            self.assertEqual(rows[0]['sha256'],
                             manual.ledger_module.sha256_file(path))


class ManualCampaignTest(unittest.TestCase):
    def test_larger_reviewed_machine_uses_its_compute_allowance(self):
        config = {**CONFIG, 'machine_type': 'z4m-highmem-32'}
        spec = {**manual.REVIEWED_SPEC, 'machine_type': 'z4m-highmem-32'}
        manual._check_config(config, spec, 2666)
        with self.assertRaisesRegex(ValueError, 'machine type differs'):
            manual._check_config(config, manual.REVIEWED_SPEC, 0)

    def test_perf_spec_refuses_a_machine_that_changed_the_auto_lane_count(self):
        manual._check_config(CONFIG, manual.perf_spec(), 0)
        coordinator = manual.workflow_input.cloud_campaign.PERF_COORDINATOR_MACHINE
        self.assertEqual(coordinator, 'z4m-highmem-16')
        for config, spec in (
                ({**CONFIG, 'machine_type': 'z4m-highmem-32'},
                 {**manual.perf_spec(), 'machine_type': 'z4m-highmem-32'}),
                (CONFIG, {**manual.perf_spec(), 'machine_type': 'z4m-highmem-32'})):
            with self.subTest(spec_machine=spec['machine_type']), \
                    self.assertRaisesRegex(ValueError, 'budgeted for z4m-highmem-16'):
                manual._check_config(config, spec, 0)

    def test_reviewed_contract_spec_exact_admission_and_matrix(self):
        spec = manual.REVIEWED_CONTRACT_SPEC
        self.assertNotIn('valkey_reproduction_profiles', spec)
        self.assertNotIn('spdk_comparison', spec)
        self.assertTrue(spec['native_durability_cohort'])
        jobs = manual._reviewed_jobs(spec)
        self.assertEqual(len(jobs), 130)
        self.assertEqual(hashlib.sha256(json.dumps(jobs, sort_keys=True,
                         separators=(',', ':')).encode()).hexdigest(),
                         '1b13aa0acdd4504f58c8a85cc59e58de15017bfd0b37688024f90ab006ed5a6d')
        self.assertEqual(Counter(job['backend'] for job in jobs), {
            'native': 26, 'tidehunter_nvme_rdma': 26,
            'valkey_tcp': 17, 'valkey_rdma': 35, 'kvrocks': 26})
        for key in spec:
            changed = copy.deepcopy(spec)
            value = changed[key]
            changed[key] = (not value if isinstance(value, bool) else value + 1 if isinstance(value, int)
                            else value + '-changed' if isinstance(value, str) else None)
            with self.subTest(key=key), self.assertRaises(ValueError):
                manual._reviewed_jobs(changed)

    def test_reviewed_contract_mid_spec_exact_admission_and_matrix(self):
        spec = manual.REVIEWED_CONTRACT_MID_SPEC
        jobs = manual._reviewed_jobs(spec)
        self.assertEqual(len(jobs), 130)
        digest = lambda value: hashlib.sha256(json.dumps(
            value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        self.assertEqual(digest(jobs), '73ae155b1209545d5b4001fdd5bf1c21b6306dda535d035b40d313d502ec1f95')
        sealed = {**spec, 'reservation_hours': 2, 'hard_deadline_seconds': 7200,
                  'machine_type': 'z4m-highmem-16'}
        self.assertEqual(manual._reviewed_jobs(sealed), jobs)
        self.assertEqual({key: value for key, value in spec.items()
                          if key not in ('backends', 'arms', 'value_sizes')},
                         {key: value for key, value in manual.REVIEWED_CONTRACT_SPEC.items()
                          if key not in ('backends', 'arms', 'value_sizes')})
        self.assertEqual(spec['backends'], manual.REVIEWED_CONTRACT_SPEC['backends'])
        self.assertEqual(spec['arms'], manual.REVIEWED_CONTRACT_SPEC['arms'])
        self.assertEqual({job['value_size'] for job in jobs}, {512, 4096})
        self.assertEqual({job['concurrency'] for job in jobs}, {1, 16})
        self.assertEqual({job['repeat'] for job in jobs}, {0, 1})
        old_jobs = manual._reviewed_jobs(manual.REVIEWED_CONTRACT_SPEC)
        expected = []
        for old in old_jobs:
            size = {1024: 512, 65536: 4096}[old['value_size']]
            expected.append({**old, 'value_size': size,
                             'case_id': old['case_id'].split('-', 1)[1].replace(
                                 f"-{old['value_size']}-", f"-{size}-")})
        retained = [{**job, 'case_id': job['case_id'].split('-', 1)[1]} for job in jobs]
        self.assertEqual(sorted(map(manual._json, expected)), sorted(map(manual._json, retained)))
        for job in jobs:
            self.assertEqual(job['coordinator_cache_bytes'], 0)
            self.assertEqual(job['keys'], 4096)
        self.assertEqual({job['durability_tier'] for job in jobs
                          if job['backend'] == 'tidehunter_nvme_rdma'}, {'native', 'synchronous'})
        for key in spec:
            changed = copy.deepcopy(spec)
            changed[key] = None
            with self.subTest(key=key), self.assertRaises(ValueError):
                manual._reviewed_jobs(changed)

    def test_contract_mid_reservation_and_export_envelope(self):
        spec = manual.REVIEWED_CONTRACT_MID_SPEC
        self.assertEqual(manual.reservation_quote({**spec, 'reservation_hours': 2},
                                                 'z4m-highmem-16'), (7200, 3945, 4834))
        jobs = manual._reviewed_jobs(spec)
        estimate = sum((job['keys'] + job['warmup_operations'] + job['measurement_operations'])
                       * 256 + 8 * 1024**2 for job in jobs) + 256 * 1024**2
        self.assertEqual(estimate, 2192080896)
        self.assertLessEqual(estimate, 3_000_000_000)

    def test_contract_mid_sizes_require_the_contract_shape(self):
        cloud = manual.workflow_input.cloud_campaign
        base = {key: value for key, value in manual.REVIEWED_CONTRACT_MID_SPEC.items()
                if key != 'suite'}
        for sizes in ([512], [4096, 512], [512, 4096, 4096], [512, 65536]):
            with self.subTest(sizes=sizes), self.assertRaises(ValueError):
                cloud.make_matrix({**base, 'value_sizes': sizes})
        with self.assertRaises(ValueError):
            cloud.make_matrix({key: value for key, value in base.items()
                               if key not in ('shapes', 'arms')})

    def test_nvmeof_path_reviewed_spec_is_bounded(self):
        for selection in manual.NVMEOF_PATH_SELECTIONS:
            if selection == manual.q0_campaign.SELECTION:
                continue  # Q0's digest and budget are pinned in test_q0_campaign.
            expected_count = manual.workflow_input.cloud_campaign.FOCUSED_COUNTS[selection]
            with self.subTest(selection=selection):
                spec = manual.REVIEWED_SPECS[selection]
                self.assertEqual(spec['max_cases'], expected_count)
                self.assertEqual(spec['backends'],
                                 ['tidehunter_nvme_rdma'] if selection in manual.workflow_input.cloud_campaign.M3_SELECTIONS or selection == 'nvmeof_f7_highmem32' else ['native', 'tidehunter_nvme_rdma'])
                self.assertNotIn('spdk_comparison', spec)
                self.assertEqual(spec['matrix_sha256'], manual.FOCUSED_MATRIX_SHA256[selection])
                self.assertEqual(spec['matrix_sha256'], {
                    'nvmeof_path_compact': '8596d2b1c97a6d36bf69aeffc3cf705ff597e7cc169811804d6c4c24180e6cae',
                    'nvmeof_path_core': 'b101ca7a5e39d80fcfc7698759bd4f03500470c248b163d198cb359c5f4ff284',
                    'nvmeof_path_fix': '0dac463ba1d7daf4e5aad28cfd50ab2f9979078b74371c75d6161a73e7c87740',
                    'nvmeof_first_put': 'bc17406e8712b9ad7f49662554bcca316cff7c87774216c39c5cc42aebe1efdc',
                    'nvmeof_contracts_crossing2': 'a51a42c7606fbc98afa436fca1695ce621cce20603f6497b9baa2b75a4af2ea9',
                    'nvmeof_parallel_writes': '64def2342711b6f17b65796ff907fcc6b390c9d7cee9e93ed85d8623c8e32aa4',
                    'nvmeof_single_caller': '294b50957b21d6acafadcf1b682c71d1b424524a144ecd6c2c18e2b1cc40fd4e',
                    'nvmeof_f6': '1186674f1706550f0faaac6d7852dcee711b43dba8c87b22be4dd071d768e8a7',
                    'nvmeof_f6b': 'f5e680e6959f3a74369bae97c21354b6dc2911f0b6e15f048c6e7172e4c823de',
                    'nvmeof_f8': '30e7121a926003ebe18e691425db063c4093a942efdf5528913003720b9d5e1a',
                    'nvmeof_m3_t1': 'df343feef5fc4568d44e98f28ad1486f5882e559ac23d935ea6a4ac4b5a5ac21',
                    'nvmeof_m3_t2_2': '115bc93da0f8bca91cd1c5c09214e9ef5c4d91153f940218f7fef0cf0fff548a',
                    'nvmeof_m3_t2_5': '9ec5b0dcf21131e3e4c1296862561a2660389b30aed0cbac18f548cc18cbf094',
                    'nvmeof_p9_small_put': 'e4c667a6080f8cc19efc3b35ba4ed7120d864a7d20c0eca12b998e753095f176',
                    'nvmeof_p9_write_engine': '7e9089717674ec2980a652984005bf6c210a52a21d94e3ba393e12ed47b275b9',
                    'nvmeof_p13_write_engine': '674cd71e117824550abb4624747e462b739cb9535912b5a6415782e186e03d18',
                    'nvmeof_p16_redrain_ab': '36681e83990a39f3c36e730d805e05f1f58f3ecf5a67bf64b49888e45795e152',
                    'nvmeof_q0': 'ec7b1e585125b53a952b97f8da54b4fb10376c9b54db1f45163c8d442b9a82ec',
                    'nvmeof_f7_highmem32': '25ef27bc334edc0d07a84061427893063e162f16f8f1a986ea99d758ca2c05dd',
                    'nvmeof_reads_geometry': '329fc9c24a1d0cca27dd0368535f294dcd82e266f8415cfc1c00cf66b9cf9b0a',
                    'nvmeof_reads_geometry_rest': 'c2dca3767f92ad198cc2b4529b21a964032829dace6dd432a383ac9c9488305e',
                    'nvmeof_reads_geometry_rest2': '1614f7de371b6127d0691a3141c9bc44bc51b32a56ec6bbd7405ab686d630be7',
                    'nvmeof_contracts_crossing': 'df39156bd7680bb8702a4270f87ea98a68af9321564e2634f54a7d09170db150',
                    'nvmeof_contracts': 'cb960b1bcddd75fe950d5648b79644b217f3243e1fa6e45b3b427c5964ea699a',
                }[selection])

    def test_state_save_retries_transient_with_original_generation(self):
        for status in (429, 500, 502, 503, 504):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as tmp:
                store, state = Store(), parent()
                path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
                calls = []
                def put(key, data, **kwargs):
                    calls.append(kwargs['if_generation_match'])
                    if len(calls) == 1:
                        raise ApiError(status, 'temporary')
                    return Store.put(store, key, data, **kwargs)
                with patch.object(store, 'put', side_effect=put), \
                        patch.object(gcp_campaign.time, 'sleep') as sleep, \
                        patch.object(gcp_campaign.random, 'uniform', return_value=1):
                    gcp_campaign.save(path, state)
                self.assertEqual(calls, [0, 0])
                sleep.assert_called_once_with(1)
                self.assertEqual(json.loads(path.path.read_text()), state)

    def test_state_save_exhaustion_and_conflict_fail_closed(self):
        for status, attempts in ((429, 8), (403, 1), (412, 1)):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as tmp:
                store, state = Store(), parent()
                path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
                with patch.object(store, 'put', side_effect=ApiError(status, 'failure')) as put, \
                        patch.object(gcp_campaign.time, 'sleep'), \
                        patch.object(gcp_campaign.random, 'uniform', return_value=1):
                    with self.assertRaises(ApiError):
                        gcp_campaign.save(path, state)
                self.assertEqual(put.call_count, attempts)
                self.assertTrue(all(call.kwargs['if_generation_match'] == 0 for call in put.call_args_list))
                self.assertEqual(path.generation, 0)
                self.assertFalse(path.path.exists())

    def test_state_save_reconciles_ambiguous_committed_write(self):
        with tempfile.TemporaryDirectory() as tmp:
            store, state = Store(), parent()
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
            def committed_then_failed(key, data, **kwargs):
                Store.put(store, key, data, **kwargs)
                raise ApiError(503, 'response lost')
            with patch.object(store, 'put', side_effect=committed_then_failed) as put, \
                    patch.object(gcp_campaign.time, 'sleep') as sleep:
                gcp_campaign.save(path, state)
            put.assert_called_once()
            sleep.assert_not_called()
            self.assertEqual(path.generation, '1')
            self.assertEqual(json.loads(path.path.read_text()), state)

    def test_module_admission_rejects_other_guests_and_unloaded_candidates(self):
        candidate = {'candidate_srcversion': 'candidate-src', 'candidate_build_id': 'candidate-build'}
        state = dict(parent(), owner_nonce='1' * 32)
        host = {'name': state['run_id'] + '-0', 'id': '123'}
        loaded = {**candidate, 'loaded_nvmet': {'srcversion': 'candidate-src', 'build_id': 'candidate-build'},
                  'guest': {'instance_name': host['name'], 'instance_id': host['id'],
                            'run_id': state['run_id'], 'owner_nonce': state['owner_nonce']}}
        corruptions = [('loaded_nvmet', 'build_id', 'stock-build'),
                       ('loaded_nvmet', 'srcversion', 'stock-src'),
                       ('guest', 'instance_id', '124'), ('guest', 'run_id', 'other-run'),
                       ('guest', 'owner_nonce', '2' * 32)]
        for section, key, wrong in corruptions:
            bad = copy.deepcopy(loaded)
            bad[section][key] = wrong
            with self.subTest(section=section, field=key), self.assertRaisesRegex(ValueError, 'loaded identity'):
                manual._admit_nvmet_proof({'candidate': candidate, 'loaded': bad}, candidate, host, state)
        with self.assertRaisesRegex(ValueError, 'candidate proof'):
            manual._admit_nvmet_proof(None, candidate, host, state)
        with self.assertRaisesRegex(ValueError, 'unrequested'):
            manual._admit_nvmet_proof({'candidate': candidate, 'loaded': loaded}, None, host, state)

    def test_infrastructure_preflight_admits_every_fallback_distance(self):
        import gcp_manual_preflight
        config = {'project_id': 'mysten-research', 'machine_type': 'z4m-highmem-16'}
        for distance in (1, 2, 3):
            gcp_manual_preflight._admit_infrastructure_config(
                dict(config, max_distance=distance))
        for bad in (0, 4, True, '3'):
            with self.assertRaisesRegex(ValueError, 'unreviewed infrastructure'):
                gcp_manual_preflight._admit_infrastructure_config(
                    dict(config, max_distance=bad))

    def test_bounded_quote_and_exact_matrix_are_admitted(self):
        spec = json.loads(json.dumps(manual.REVIEWED_SPEC))
        with patch.object(manual.workflow_input.cloud_campaign, 'make_matrix', return_value=[{}] * 473):
            manual._check_config(CONFIG, spec, manual.CEILING_CENTS - manual.COMPUTE_CENTS)
            with self.assertRaisesRegex(ValueError, 'ceiling'):
                manual._check_config(CONFIG, spec, manual.CEILING_CENTS - manual.COMPUTE_CENTS + 1)
            for distance in (1, 2, 3):
                manual._check_config(dict(CONFIG, max_distance=distance), spec, 0)
            with self.assertRaises(ValueError):
                manual._check_config(dict(CONFIG, max_distance=4), spec, 0)
            with self.assertRaisesRegex(ValueError, 'specification'):
                manual._check_config(CONFIG, dict(spec, backends=['native', 'valkey_rdma']), 0)
        host_seconds = 6 * manual.FLEET_SECONDS
        compute_cents = Decimal("3.287109973") * host_seconds / 3600 * 100
        self.assertGreaterEqual(manual.COMPUTE_CENTS, compute_cents)
        self.assertLess(manual.COMPUTE_CENTS, compute_cents + 1)
        self.assertEqual(manual.COMPUTE_CENTS, 11834)
        self.assertEqual(manual.CEILING_CENTS, 14500)
        self.assertGreaterEqual(manual.CEILING_CENTS - manual.COMPUTE_CENTS, 1000)
        self.assertEqual(manual.FLEET_SECONDS, 6 * 3600)
        self.assertEqual(spec['hard_deadline_seconds'], manual.FLEET_SECONDS)
        self.assertEqual((manual.PREPARATION_SECONDS, manual.PAIR_SECONDS,
                          manual.WORKER_READY_SECONDS, manual.EXPORT_RESERVE_SECONDS),
                         (900, 1200, 180, 900))
        self.assertEqual(manual.PAIR_CLEANUP_SECONDS, 300)
        self.assertEqual(manual.qualify.M3_PAIR_SECONDS + manual.PAIR_CLEANUP_SECONDS, 780)
        with self.assertRaisesRegex(ValueError, 'specification'):
            manual._check_config(CONFIG, dict(spec, hard_deadline_seconds=21601), 0)

    def test_reviewed_spec_generates_complete_real_matrix(self):
        jobs = manual.workflow_input.cloud_campaign.make_matrix(
            {key: value for key, value in manual.REVIEWED_SPEC.items() if key != 'suite'})
        previous_spec = json.loads(json.dumps(manual.REVIEWED_SPEC))
        previous_spec['diagnostics'].pop('valkey_profile_limit')
        previous = manual.workflow_input.cloud_campaign.make_matrix(
            {key: value for key, value in previous_spec.items() if key != 'suite'})
        self.assertEqual(len(jobs) - len(previous), 12)
        self.assertEqual({job['case_id'] for job in previous},
                         {job['case_id'] for job in jobs if job['cohort'] != 'valkey_client_diagnostics'})
        self.assertEqual({job['backend'] for job in jobs}, set(manual.REVIEWED_SPEC['backends']))
        live = [job for job in jobs if job['backend'] in manual.workflow_input.cloud_campaign.NVME_BACKENDS]
        self.assertEqual(len(live), 37)
        self.assertEqual({job.get('nvmeof_target', 'kernel') for job in live}, {'kernel'})
        self.assertEqual({job.get('nvmeof_route') for job in live}, {'live'})
        self.assertEqual({job['durability_tier'] for job in live}, {'native'})
        self.assertEqual(len({job['case_id'] for job in jobs}), len(jobs))

    def test_expansion_preserves_original_jobs_and_external_standard_profiles(self):
        base = json.loads(json.dumps(manual.REVIEWED_SPEC))
        added = {'tikv', 'cassandra', 'foundationdb', 'kvrocks', 'garnet'}
        base['backends'] = [backend for backend in base['backends'] if backend not in added]
        base.pop('native_durability_cohort')
        generate = manual.workflow_input.cloud_campaign.make_matrix
        old = generate({key: value for key, value in base.items() if key != 'suite'})
        new = generate({key: value for key, value in manual.REVIEWED_SPEC.items() if key != 'suite'})
        def identity(job):
            return json.dumps({key: value for key, value in job.items() if key != 'case_id'}, sort_keys=True)
        original = [job for job in new if job['backend'] not in added]
        self.assertEqual(Counter(map(identity, old)), Counter(map(identity, original)))
        external = [job for job in new if job['backend'] in added]
        self.assertEqual(Counter(job['backend'] for job in external), Counter({name: 25 for name in added}))

    def test_pair_rejects_missing_live_proof_before_fleet(self):
        hosts = [{'name': 'pair-a', 'rdma_ip': '10.1.0.1', 'internal_ip': '10.0.0.1'},
                 {'name': 'pair-b', 'rdma_ip': '10.1.0.2', 'internal_ip': '10.0.0.2'}]
        with self.assertRaisesRegex(ValueError, 'qualification proof missing'):
            manual._admit_live_pair([{}, {}], hosts, manual.REVIEWED_SPEC, 'irdma0')

    def test_dirty_snapshot_requires_exact_truthful_full_inventory(self):
        revision = 'a' * 40
        names = ('manual_campaign.py', 'gcp_manual_compute.py', 'gcp_manual_image.py',
                 'gcp_manual_storage.py', 'gcp_manual_preflight.py', 'gcp_campaign.py',
                 'gcp_runtime.py', 'gcp_lease.py', 'gcp_qualify_bootstrap.py', 'gcp_live_qualification.py',
                 'qualify_observer_matrix.py')
        hashes = {'experiments/gcp-rdma/' + name: 'b' * 64 for name in names}
        source = {'revision': revision, 'branch': 'work', 'dirty': True, 'sha256': hashes}

        def git(argv, *, cwd):
            if argv[1] == 'rev-parse':
                return revision
            if argv[1] == 'branch':
                return 'work'
            return ' M source.rs'

        with patch.object(manual.prepare.cloud_package, 'command', side_effect=git), \
             patch.object(manual.prepare.cloud_package, 'inventory', return_value=hashes):
            manual._check_snapshot(source, revision)
            with self.assertRaisesRegex(ValueError, 'checkout'):
                manual._check_snapshot(dict(source, dirty=False), revision)
            with self.assertRaisesRegex(ValueError, 'checkout'):
                manual._check_snapshot(dict(source, sha256={}), revision)
            with self.assertRaisesRegex(ValueError, 'checkout'):
                manual._check_snapshot(dict(source, revision='c' * 40), revision)

    def test_manual_package_checks_directory_archive_and_qualification_identity(self):
        revision = 'a' * 40
        verified = {'source_sha256': 'b' * 64, 'binary_sha256': 'c' * 64,
                    'binary_blake2b512': 'd' * 128, 'manifest_sha256': 'e' * 64, 'abi': {}}
        proof = {'engine_sha': revision, 'binary_sha256': verified['binary_sha256'],
                 'binary_blake2b512': verified['binary_blake2b512']}
        source = {'dirty': True}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'package'
            root.mkdir()
            (root / 'bundle.tar.gz').write_bytes(b'archive')
            files = ('source/experiments/kv-comparison/nvme_campaign_owner.py',
                     'runtime/bin/kv-research', 'runtime/bin/valkey-server',
                     'runtime/bin/valkey-cli',
                     'runtime/bin/valkey-benchmark', 'runtime/valkey-rdma.json',
                     'source/experiments/kv-comparison/valkey_cloud.py',
                     'source/experiments/kv-comparison/valkey_reproduction.py',
                     'source/experiments/kv-comparison/valkey-public-reproduction.json')
            (root / 'manifest.json').write_text(json.dumps({
                'features': ['valkey-rdma', 'tikv', 'cassandra', 'foundationdb', 'garnet', 'kvrocks'],
                'files': dict.fromkeys(files, {})}))
            receipt = {**verified, 'source_revision': revision, 'qualification': proof,
                       'sha256': hashlib.sha256(b'archive').hexdigest()}
            (Path(tmp) / 'package-receipt.json').write_text(json.dumps(receipt))
            package = manual.prepare.cloud_package
            with patch.object(package, 'verify_directory', return_value=verified), \
                 patch.object(package, 'admit_source', return_value=source), \
                 patch.object(package, 'verify_archive', return_value=verified) as archive_check, \
                 patch.object(manual, '_check_snapshot') as snapshot_check, \
                 patch.object(manual.prepare.ci_prepare, 'admit_qualification') as qualify_check:
                admitted, actual_source = manual._admit_package(tmp, revision, manual.REVIEWED_SPEC)
                self.assertEqual(actual_source, source)
                self.assertEqual(admitted['archive_path'], str((root / 'bundle.tar.gz').resolve()))
                self.assertEqual(snapshot_check.call_count, 2)
                archive_check.assert_called_once()
                qualify_check.assert_called_once()
            without_server = {name: {} for name in files
                              if name != 'runtime/bin/valkey-server'}
            (root / 'manifest.json').write_text(json.dumps({
                'features': ['valkey-rdma', 'tikv', 'cassandra', 'foundationdb',
                             'garnet', 'kvrocks'],
                'files': without_server}))
            with patch.object(package, 'verify_directory', return_value=verified), \
                 patch.object(package, 'admit_source', return_value=source), \
                 patch.object(package, 'verify_archive', return_value=verified), \
                 patch.object(manual, '_check_snapshot'), \
                 patch.object(manual.prepare.ci_prepare, 'admit_qualification'):
                with self.assertRaisesRegex(ValueError, 'full-profile runtime'):
                    manual._admit_package(tmp, revision, manual.REVIEWED_SPEC)
            focused_verified = {**verified, 'build_profile': 'focused'}
            with patch.object(package, 'verify_directory', return_value=focused_verified), \
                 patch.object(package, 'admit_source', return_value=source), \
                 patch.object(package, 'verify_archive', return_value=focused_verified), \
                 patch.object(manual, '_check_snapshot'), \
                 patch.object(manual.prepare.ci_prepare, 'admit_qualification'):
                focused_spec = manual.REVIEWED_SPECS['nvmeof_path_core']
                with self.assertRaisesRegex(ValueError, 'must not contain Valkey'):
                    manual._admit_package(tmp, revision, focused_spec)
                focused_files = {name: {} for name in files
                                 if not name.startswith('runtime/bin/valkey-') and name != 'runtime/valkey-rdma.json'}
                (root / 'manifest.json').write_text(json.dumps({'build_profile': 'focused',
                    'features': package.FOCUSED_FEATURES, 'files': focused_files}))
                manual._admit_package(tmp, revision, focused_spec)
                tools_spec = manual.REVIEWED_SPECS['nvmeof_f9_tools']
                with self.assertRaisesRegex(ValueError, 'require sealed runtime/bin/admission-options'):
                    manual._admit_package(tmp, revision, tools_spec)
                focused_files['runtime/bin/admission-options'] = {}
                (root / 'manifest.json').write_text(json.dumps({'build_profile': 'focused',
                    'features': package.FOCUSED_FEATURES, 'files': focused_files}))
                manual._admit_package(tmp, revision, tools_spec)
            with patch.object(package, 'verify_directory', return_value=verified), \
                 patch.object(package, 'admit_source', return_value=source), \
                 patch.object(package, 'verify_archive', return_value=dict(verified, binary_sha256='f' * 64)), \
                 patch.object(manual, '_check_snapshot'):
                with self.assertRaisesRegex(ValueError, 'archive differs'):
                    manual._admit_package(tmp, revision, manual.REVIEWED_SPEC)

    def test_sui_package_admission_requires_native_tool_and_engine_binding(self):
        revision = 'a' * 40
        verified = {'source_sha256': 'b' * 64, 'binary_sha256': 'c' * 64,
                    'binary_blake2b512': 'd' * 128, 'manifest_sha256': 'e' * 64, 'abi': {}}
        proof = {'engine_sha': revision, 'binary_sha256': verified['binary_sha256'],
                 'binary_blake2b512': verified['binary_blake2b512']}
        source = {'dirty': False}
        tool_digest = '1' * 64
        meta = {'embedded_revision': 'cec86c8', 'embedded_commit': '2' * 40,
                'package_revision': revision, 'tree_sha256': '3' * 64,
                'sha256': tool_digest, 'paths': {'tidehunter': '4' * 40}}
        engine = {**meta, 'tools': {'sui-tool-native': meta}}
        files = ('source/experiments/kv-comparison/nvme_campaign_owner.py',
                 'runtime/bin/kv-research', 'runtime/bin/valkey-server',
                 'runtime/bin/valkey-cli', 'runtime/bin/valkey-benchmark',
                 'runtime/valkey-rdma.json', 'runtime/bin/sui-tool-native')
        spec = {'selection': 'fair_sui_restore_native', 'mode': 'standard',
                'backends': ['native'], 'owner_hosts': 0}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'package'
            root.mkdir()
            (root / 'bundle.tar.gz').write_bytes(b'archive')
            manifest = {'revision': revision,
                        'features': ['valkey-rdma', 'tikv', 'cassandra',
                                     'foundationdb', 'garnet', 'kvrocks'],
                        'files': {name: {} for name in files},
                        'sui_tool_engine': engine}
            manifest['files']['runtime/bin/sui-tool-native'] = {'sha256': tool_digest}
            receipt = {**verified, 'source_revision': revision, 'qualification': proof,
                       'sha256': hashlib.sha256(b'archive').hexdigest(),
                       'sui_tool_engine': engine}
            (root / 'manifest.json').write_text(json.dumps(manifest))
            (Path(tmp) / 'package-receipt.json').write_text(json.dumps(receipt))
            package = manual.prepare.cloud_package

            def admit():
                with patch.object(package, 'verify_directory', return_value=verified), \
                     patch.object(package, 'admit_source', return_value=source), \
                     patch.object(package, 'verify_archive', return_value=verified), \
                     patch.object(manual, '_check_snapshot'), \
                     patch.object(manual.prepare.ci_prepare, 'admit_qualification'):
                    return manual._admit_package(tmp, revision, spec)

            self.assertEqual(admit()[0]['sui_tool_engine'], engine)
            missing_tool = json.loads(json.dumps(manifest))
            missing_tool['files'].pop('runtime/bin/sui-tool-native')
            (root / 'manifest.json').write_text(json.dumps(missing_tool))
            with self.assertRaisesRegex(ValueError, 'requires sealed runtime/bin/sui-tool-native'):
                admit()
            no_engine = json.loads(json.dumps(manifest))
            no_engine.pop('sui_tool_engine')
            (root / 'manifest.json').write_text(json.dumps(no_engine))
            with self.assertRaisesRegex(ValueError, 'lacks recorded sui_tool_engine'):
                admit()
            (root / 'manifest.json').write_text(json.dumps(manifest))
            wrong_receipt = dict(receipt, sui_tool_engine=dict(
                engine, tree_sha256='5' * 64))
            (Path(tmp) / 'package-receipt.json').write_text(json.dumps(wrong_receipt))
            with self.assertRaisesRegex(ValueError, 'receipt engine metadata differs'):
                admit()
            (Path(tmp) / 'package-receipt.json').write_text(json.dumps(receipt))
            wrong_digest = json.loads(json.dumps(manifest))
            wrong_digest['files']['runtime/bin/sui-tool-native'] = {'sha256': '6' * 64}
            (root / 'manifest.json').write_text(json.dumps(wrong_digest))
            with self.assertRaisesRegex(ValueError, 'digest does not match engine metadata'):
                admit()

    def test_child_phase_is_durable_with_nonce_and_no_retry(self):
        store, state = Store(), parent()
        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
            gcp_campaign.save(path, state)
            before = int(time.time()) + 0.145358
            with patch.object(manual.time, 'time', return_value=before):
                child, child_path = manual._new_child(state, path, 'bake', 900)
            observed = gcp_campaign.parse_time(child['deadline']).isoformat(timespec='milliseconds')
            vm = {'scheduling': {'terminationTime': observed, 'instanceTerminationAction': 'DELETE'}}
            self.assertTrue(gcp_campaign.has_delete_expiry(vm, child['deadline']))
            self.assertLessEqual(gcp_campaign.parse_time(child['deadline']).timestamp(), before + 900)
            self.assertRegex(child['owner_nonce'], '^[0-9a-f]{32}$')
            self.assertNotEqual(child['run_id'], state['run_id'])
            child['instances'].append({'name': child['run_id'] + '-0', 'uncertain': True})
            gcp_campaign.save(child_path, child)
            durable = json.loads(store.get(path.key))
            self.assertTrue(durable['children']['bake']['instances'][0]['uncertain'])
            self.assertEqual(json.loads((Path(tmp) / 'state.json').read_text()), durable)
            with self.assertRaisesRegex(RuntimeError, 'retry'):
                manual._new_child(state, path, 'bake', 900)

    def test_private_capsule_cleanup_requires_exact_identity_and_generation(self):
        store, child = Store(), parent()
        child['package'] = {'manifest_sha256': 'b' * 64}
        key = 'runs/' + child['run_id'] + '/private-live-rdma.json'
        identity = {'run_id': child['run_id'], 'source_sha256': child['source_sha256'],
                    'deadline_utc': child['deadline'], 'manifest_sha256': 'b' * 64}
        store.put(key, json.dumps({'identity': dict(identity, run_id='foreign')}).encode())
        with self.assertRaisesRegex(ValueError, 'identity mismatch'):
            manual._cleanup_live_capsules(store, child)
        self.assertIn(key, store.objects)
        store.put(key, json.dumps({'identity': identity}).encode())
        manual._cleanup_live_capsules(store, child)
        self.assertNotIn(key, store.objects)

    def test_gate_checks_exact_vm_source_and_deadline_before_execution(self):
        state = parent()
        gate = manual._gate(CONFIG['bucket'], state)
        for fragment in ("meta('instance/id')", "gate.get('instance_id') != instance",
                         "gate.get('source_sha256') != c['source']",
                         "gate.get('deadline_utc') != c['deadline']", 'hashlib.sha256(script',
                         "subprocess.run(['/bin/bash']"):
            self.assertIn(fragment, gate)

    def test_a_stale_gate_is_waited_out_not_raised(self):
        # A re-create under the same deterministic run id meets the previous
        # attempt's gate. The boot script runs once, so aborting would leave a
        # silent, billing host with no worker and no idle guard.
        state = parent()
        gate = manual._gate(CONFIG['bucket'], state)
        body = gate.split("exec /usr/bin/python3 - <<'PY'\n", 1)[1].rsplit('\nPY', 1)[0]
        name, instance = state['run_id'] + '-0', '200'
        fresh = 'echo fresh\n'
        stale = json.dumps({'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
                            'instance_id': '999', 'deadline_utc': state['deadline'],
                            'script': 'echo stale', 'sha256': hashlib.sha256(b'echo stale').hexdigest()})
        current = json.dumps({'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
                              'instance_id': instance, 'deadline_utc': state['deadline'],
                              'script': fresh, 'sha256': hashlib.sha256(fresh.encode()).hexdigest()})
        reads = [stale, stale, current]

        class Response:
            def __init__(self, data=b'', headers=None):
                self.data, self.headers = data, headers or {}

            def read(self, limit=-1):
                return self.data

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        class Opener:
            def open(self, request, timeout=None):
                url = request.full_url if hasattr(request, 'full_url') else request.get_full_url()
                if 'metadata.google.internal' in url:
                    if url.endswith('token'):
                        return Response(json.dumps({'access_token': 'token'}).encode(),
                                        {'Metadata-Flavor': 'Google'})
                    value = {'instance/id': instance, 'instance/name': name,
                             'attributes/bench-run': state['run_id'],
                             'attributes/bench-source': state['source_sha256'],
                             'attributes/bench-expiry': state['deadline']}
                    attribute = next(key for key in value if url.endswith(key))
                    return Response(value[attribute].encode(), {'Metadata-Flavor': 'Google'})
                return Response(reads.pop(0).encode())

        ran, sleeps = [], []
        import urllib.request
        with patch.object(urllib.request, 'build_opener', return_value=Opener()), \
                patch.object(time, 'sleep', side_effect=sleeps.append), \
                patch.object(subprocess, 'run',
                             side_effect=lambda argv, **kw: ran.append(kw['input'])):
            exec(compile(body, 'gate', 'exec'), {'__name__': 'gate'})
        self.assertEqual(ran, [fresh.encode()])
        self.assertEqual(len(sleeps), 2)

    def test_source_bound_staging_pins_archive_and_wheel_generations(self):
        store, state = Store(), parent()
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / 'bundle.tar.gz'
            archive.write_bytes(b'package')
            wheel = Path(tmp) / 'PyYAML-6.0.2-cp311-cp311-manylinux_2_17_x86_64.whl'
            wheel.write_bytes(b'wheel')
            receipt = {'archive_path': str(archive), 'sha256': hashlib.sha256(b'package').hexdigest(),
                       'source_sha256': state['source_sha256']}
            package, prep_sha = manual._stage(store, state, receipt,
                [{'path': str(wheel), 'sha256': hashlib.sha256(b'wheel').hexdigest()}])
            prefix = 'runs/' + state['run_id'] + '/'
            self.assertEqual(store.get(package['object_key'], generation=package['generation']), b'package')
            raw = store.get(prefix + 'preparation.json')
            self.assertEqual(hashlib.sha256(raw).hexdigest(), prep_sha)
            descriptor = json.loads(raw)['wheels'][0]
            self.assertEqual(store.get(descriptor['object_key'], generation=descriptor['generation']), b'wheel')
            with self.assertRaises(ValueError):
                manual._stage(Store(), state, dict(receipt, sha256='f' * 64))

    def test_terminal_export_rejects_foreign_or_unbound_objects(self):
        store, state = Store(), parent()
        package = {'binary_blake2b512': 'b' * 128}
        prefix = state['run_id'] + '/results/'
        archive, inventory = b'archive', b'{}'
        store.put(prefix + 'controller.tar.gz', archive)
        inventory_meta = store.put(prefix + 'controller-inventory.json', inventory)
        receipt = {'schema_version': 2, 'status': 'completed', 'source_sha256': state['source_sha256'],
                   'binary_blake2b512': package['binary_blake2b512'], 'key': prefix + 'controller.tar.gz',
                   'bytes': len(archive), 'sha256': hashlib.sha256(archive).hexdigest(),
                   'inventory': {'key': prefix + 'controller-inventory.json', 'bytes': len(inventory),
                                 'sha256': hashlib.sha256(inventory).hexdigest(),
                                 'generation': inventory_meta['generation']}}
        key = prefix + 'receipt.json'
        store.put(key, json.dumps(receipt).encode())
        pinned = manual._terminal_export(store, state, package)
        self.assertEqual(set(pinned), {key, prefix + 'controller.tar.gz', prefix + 'controller-inventory.json'})
        for field, value in (('source_sha256', 'c' * 64), ('status', 'incomplete'),
                             ('binary_blake2b512', 'd' * 128), ('key', 'foreign/results/controller.tar.gz')):
            changed = dict(receipt, **{field: value})
            store.put(key, json.dumps(changed).encode())
            with self.assertRaisesRegex(ValueError, 'provenance'):
                manual._terminal_export(store, state, package)
        store.put(key, json.dumps(receipt).encode())
        store.put(prefix + 'controller.tar.gz', b'corrupt')
        with self.assertRaisesRegex(ValueError, 'durably bound'):
            manual._terminal_export(store, state, package)

    def test_collection_retains_successful_siblings_after_one_corrupt_object(self):
        store = Store()
        run_id = parent()['run_id']
        prefix = run_id + '/results/'
        for name in ('a-bad', 'b-good', 'c-good', 'd-good'):
            store.put(prefix + name, name.encode())
        original_head = store.head
        def head(key):
            meta = original_head(key)
            if key == prefix + 'a-bad':
                meta['metadata']['sha256'] = '0' * 64
            return meta
        with tempfile.TemporaryDirectory() as tmp, patch.object(store, 'head', side_effect=head):
            with self.assertRaisesRegex(ValueError, 'checksum'):
                manual._collect(store, run_id, tmp, {})
            inventory = manual._restore_inventory(run_id, tmp)
            self.assertEqual(set(inventory), {prefix + name for name in ('b-good', 'c-good', 'd-good')})
            self.assertFalse((Path(tmp) / 'results/a-bad').exists())
            self.assertFalse(list(Path(tmp).rglob('*.part')))

    def test_collection_reserves_inflight_bytes_against_the_aggregate_bound(self):
        store = Store()
        run_id = parent()['run_id']
        prefix = run_id + '/results/'
        store.put(prefix + 'a', b'1234')
        store.put(prefix + 'b', b'5678')
        with tempfile.TemporaryDirectory() as tmp, patch.object(manual.campaign, 'MAX_RESULT_TOTAL_BYTES', 6):
            with self.assertRaisesRegex(ValueError, 'bounds'):
                manual._collect(store, run_id, tmp, {})
            inventory = manual._restore_inventory(run_id, tmp)
            self.assertEqual({key: row['size'] for key, row in inventory.items()}, {prefix + 'a': 4})
            self.assertFalse((Path(tmp) / 'results/b').exists())

    def test_incremental_collection_retains_partial_results_and_rejects_replacement(self):
        store = Store()
        run_id = parent()['run_id']
        key = run_id + '/results/case/receipt.json'
        store.put(key, b'first', if_generation_match=0)
        with tempfile.TemporaryDirectory() as tmp:
            inventory = {}
            manual._collect(store, run_id, tmp, inventory)
            manual._collect(store, run_id, tmp, inventory)
            self.assertEqual(len(store.downloads), 1)
            self.assertEqual((Path(tmp) / 'results/case/receipt.json').read_bytes(), b'first')
            store.put(key, b'replacement')
            with self.assertRaisesRegex(ValueError, 'changed'):
                manual._collect(store, run_id, tmp, inventory)
            self.assertEqual(len(json.loads((Path(tmp) / 'result-inventory.json').read_text())), 1)

    def test_only_named_mutable_results_accept_verified_new_generations(self):
        import cloud_controller
        store, run_id = Store(), parent()['run_id']
        prefix = run_id + '/results/'
        names = ('startup.json', 'progress.json', 'receipt.json',
                 'cases/SUIR-test/time-series.json', 'cases/SUIR-test/phase-events.json')
        with tempfile.TemporaryDirectory() as tmp:
            writer, reader = Path(tmp) / 'writer', Path(tmp) / 'reader'
            writer.mkdir()
            reader.mkdir()
            controller = object.__new__(cloud_controller.Controller)
            controller.root = writer
            controller.config = {'prefix': run_id}
            controller.clients = {'objects': store}
            for name in names:
                controller.persist(name, {'status': 'starting'})
            inventory = {}
            manual._collect(store, run_id, reader, inventory)
            for name in names:
                controller.persist(name, {'status': 'admitted', 'name': name})
            manual._collect(store, run_id, reader, inventory)
            for name in names:
                self.assertEqual(json.loads((reader / 'results' / name).read_text()),
                                 {'status': 'admitted', 'name': name})
                self.assertEqual(inventory[prefix + name]['generation'], store.head(prefix + name)['generation'])

    def test_case_telemetry_mutability_is_limited_to_flat_case_files(self):
        store, run_id = Store(), parent()['run_id']
        prefix = run_id + '/results/'
        mutable = ('cases/SUIR-test/time-series.json',
                   'cases/SUIR-test/phase-events.json')
        immutable = ('cases/SUIR-test/receipt.json',
                     'cases/SUIR-test/nested/time-series.json')
        with tempfile.TemporaryDirectory() as tmp:
            for name in mutable:
                store.put(prefix + name, b'old', if_generation_match=0)
            reader = Path(tmp) / 'reader'
            reader.mkdir()
            manual._collect(store, run_id, reader, {})
            for name in mutable:
                store.put(prefix + name, b'new')
            manual._collect(store, run_id, reader, {})
            for name in mutable:
                self.assertEqual((reader / 'results' / name).read_bytes(), b'new')
        for name in immutable:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                store = Store()
                store.put(prefix + name, b'old', if_generation_match=0)
                inventory = {}
                manual._collect(store, run_id, tmp, inventory)
                store.put(prefix + name, b'new')
                with self.assertRaisesRegex(ValueError, 'changed'):
                    manual._collect(store, run_id, tmp, inventory)

    def test_failed_final_export_preserves_prior_verified_inventory(self):
        store, run_id = Store(), parent()['run_id']
        store.put(run_id + '/results/partial.json', b'partial', if_generation_match=0)
        with tempfile.TemporaryDirectory() as tmp:
            manual._collect(store, run_id, tmp, {})
            saved = manual._restore_inventory(run_id, tmp)
            with patch.object(store, 'list', side_effect=RuntimeError('listing failed')):
                with self.assertRaisesRegex(RuntimeError, 'listing failed'):
                    manual._collect(store, run_id, tmp, saved)
            rows = json.loads((Path(tmp) / 'result-inventory.json').read_text())
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['sha256'], hashlib.sha256(b'partial').hexdigest())

    def test_mutable_result_reconciles_list_to_download_replacement(self):
        class RacingStore(Store):
            def __init__(self):
                super().__init__()
                self.raced = False

            def download(self, key, path, *, generation=None, max_bytes=None):
                if not self.raced:
                    self.raced = True
                    self.put(key, b'new')
                    raise ApiError(404, 'listed generation no longer exists')
                return super().download(key, path, generation=generation, max_bytes=max_bytes)

        store, run_id = RacingStore(), parent()['run_id']
        key = run_id + '/results/progress.json'
        store.put(key, b'old', if_generation_match=0)
        with tempfile.TemporaryDirectory() as tmp:
            inventory = {}
            manual._collect(store, run_id, tmp, inventory)
            self.assertEqual((Path(tmp) / 'results/progress.json').read_bytes(), b'new')
            self.assertEqual(inventory[key]['generation'], '2')

    def test_qualification_collection_keeps_partial_inventory_on_digest_error(self):
        store, state = Store(), parent()
        prefix = 'runs/' + state['run_id'] + '/qualification/bake/'
        store.put(prefix + 'diagnostic.json', b'first', if_generation_match=0)
        store.put(prefix + 'status.json', b'second', if_generation_match=0)
        original_head = store.head

        def head(key):
            result = original_head(key)
            if key.endswith('status.json'):
                result['metadata']['sha256'] = 'f' * 64
            return result

        store.head = head
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, 'checksum'):
                manual._collect_qualification(store, {'bake': state}, tmp)
            inventory = json.loads((Path(tmp) / 'qualification-inventory.json').read_text())
            self.assertEqual(len(inventory), 1)
            self.assertTrue(inventory[0]['sha256_metadata_verified'])
            self.assertEqual(inventory[0]['generation'], '1')

    def test_placeholder_guest_records_never_mint_qualification(self):
        with tempfile.TemporaryDirectory() as tmp:
            entries = []
            for i in range(2):
                path = Path(tmp) / str(i)
                raw = json.dumps({'complete': True}).encode()
                path.write_bytes(raw)
                entries.append({'file': str(path), 'reference': {'bucket': CONFIG['bucket'],
                    'object': 'evidence/' + str(i), 'generation': str(i + 1),
                    'sha256': hashlib.sha256(raw).hexdigest()}})
            with self.assertRaises(ValueError):
                gcp_image_receipt.make_receipt({'image': {'path': 'projects/mysten-research/global/images/test-image', 'id': '123'},
                    'runtime_sha256': 'a' * 64, 'service_account': CONFIG['service_account'], 'evidence': entries})




class CampaignBWindowTest(unittest.TestCase):
    """The reviewed campaign-B specifications, their matrices and dry runs."""

    def test_campaign_b_specs_build_and_bind_their_matrices(self):
        campaign = manual.workflow_input.cloud_campaign
        for which, selection in (('w1', 'campaign_b_w1'), ('w2', 'campaign_b_w2'),
                                 ('twin', 'campaign_b_twin'), ('w3', 'campaign_b_w3'),
                                 ('w3-rehearsal', 'campaign_b_w3_rehearsal')):
            with self.subTest(selection=selection):
                spec = manual.campaign_b_spec(which)
                expected_mode = (campaign.NATIVE_TWIN_MODE if selection == 'campaign_b_twin'
                                 else 'standard-with-live-nvmeof')
                self.assertEqual(spec['mode'], expected_mode)
                jobs = campaign.make_focused_matrix(selection)
                self.assertEqual(len(jobs), spec['job_count'])
                self.assertEqual(manual._digest(manual._json(jobs)), spec['matrix_sha256'])
                self.assertEqual(len(manual._reviewed_jobs(spec)), spec['job_count'])
                if selection == 'campaign_b_twin':
                    self.assertTrue(all(job.get('caller_dispatch') is True
                                        and job['client_shards'] == job['concurrency']
                                        for job in jobs))
                plan = manual.dry_run(spec)
                self.assertEqual(plan['cells'], spec['job_count'])
                self.assertEqual(plan['matrix_sha256'], spec['matrix_sha256'])
                self.assertLessEqual(plan['campaign']['total_cents'],
                                     plan['campaign']['limit_cents'])

    def test_mode_change_reaches_nothing_but_package_admission(self):
        # The spec mode may change the package admission, never the guest-facing
        # config: for every window the reviewed jobs, the live-mode decision,
        # the coordinator case count and the dry run are equal between the new
        # mode and the old focused mode, and the guest controller spec
        # projection may differ only in the mode field itself. make_run_config
        # and external_prepare_input take no mode (same job, same options,
        # same fleet -> same documents); measured 2026-12-09 for stall-64k,
        # L5 and T1.
        import gcp_runtime
        for which, selection in (('w1', 'campaign_b_w1'), ('w2', 'campaign_b_w2'),
                                 ('twin', 'campaign_b_twin')):
            with self.subTest(which=which):
                new = manual.campaign_b_spec(which)
                old = {**new, 'mode': 'focused'}
                jobs_new = manual._reviewed_jobs(new)
                live_new = gcp_runtime.live_mode(new)
                count_new = manual.expected_case_count(new)
                dry_new = {k: v for k, v in manual.dry_run(new).items() if k != 'spec_sha256'}
                saved = dict(manual.REVIEWED_SPECS)
                try:
                    manual.REVIEWED_SPECS[selection] = old
                    self.assertEqual(manual._reviewed_jobs(old), jobs_new)
                    self.assertEqual(gcp_runtime.live_mode(old), live_new)
                    self.assertEqual(manual.expected_case_count(old), count_new)
                    self.assertEqual({k: v for k, v in manual.dry_run(old).items()
                                      if k != 'spec_sha256'}, dry_new)
                finally:
                    manual.REVIEWED_SPECS.clear()
                    manual.REVIEWED_SPECS.update(saved)
                guest_new = gcp_runtime._controller_spec(new)
                guest_old = gcp_runtime._controller_spec(old)
                self.assertEqual(sorted(k for k in set(guest_new) | set(guest_old)
                                        if guest_new.get(k) != guest_old.get(k)), ['mode'])

    def test_w2_dry_run_shows_the_larger_than_memory_dataset(self):
        plan = manual.dry_run(manual.campaign_b_spec('w2'))
        self.assertEqual(set(plan['executed_keys'].values()), {5_242_880})
        self.assertTrue(plan['case_limits'])
        self.assertTrue(all(row['max_bytes'] >= 5_242_880 * 65_536
                            for row in plan['case_limits'].values()))
        self.assertTrue(all(row['max_keys'] >= 5_242_880
                            for row in plan['case_limits'].values()))

    def test_campaign_b_deadline_bound_is_selection_specific(self):
        w2 = manual.campaign_b_spec('w2')
        self.assertEqual(w2['case_deadline_seconds'], 3600)
        self.assertEqual(len(manual._reviewed_jobs(w2)), 6)
        redrain = copy.deepcopy(manual.REVIEWED_SPECS[manual.REDRAIN_AB_SELECTION])
        redrain['case_deadline_seconds'] = 3600
        with self.assertRaises(ValueError):
            manual._reviewed_jobs(redrain)
        w1 = manual.campaign_b_spec('w1')
        w1['case_deadline_seconds'] = 3600
        with self.assertRaises(ValueError):
            manual._reviewed_jobs(w1)

    def test_campaign_b_rehearsal_spec(self):
        campaign = manual.workflow_input.cloud_campaign
        spec = manual.REHEARSAL_SPECS['b-twin-rehearsal']
        self.assertEqual(spec['selection'], campaign.CAMPAIGN_B_REHEARSAL_SELECTION)
        self.assertFalse(spec['host_setup']['apply'])
        self.assertTrue(spec['continue_on_case_failure'])
        self.assertEqual(spec['max_failed_cases'], 3)
        self.assertEqual(spec['job_count'], 5)
        self.assertEqual(spec['case_deadline_seconds'], 600)
        self.assertEqual(len(campaign.make_matrix(spec)), 5)
        jobs = campaign.make_focused_matrix(spec['selection'])
        self.assertEqual(len(jobs), 5)
        self.assertTrue(jobs[0]['case_id'].startswith('CBTR-T1-'))
        self.assertTrue(jobs[1]['case_id'].startswith('CBTR-T0-fail'))
        self.assertEqual(jobs[1]['keys'], campaign.CAMPAIGN_B_REHEARSAL_KEYS)
        self.assertEqual(jobs[1]['measurement_seconds'], 5)
        self.assertEqual(jobs[1]['case_limits']['deadline_seconds'], 1)
        self.assertEqual(jobs[0]['case_limits']['deadline_seconds'], 3600)
        self.assertEqual(manual._digest(manual._json(jobs)), spec['matrix_sha256'])
        self.assertEqual(len(manual._reviewed_jobs(spec)), 5)

    def test_rehearsal_spec_requires_the_rehearsal_flag(self):
        with self.assertRaisesRegex(ValueError,
                'rehearsal specification requires the rehearsal flag'):
            asyncio.run(manual.run(CONFIG, package_dir='package', revision='b' * 40,
                                   spec=manual.REHEARSAL_SPECS['b-twin-rehearsal'], wheels=[],
                                   base_image='projects/mysten-research/global/images/img',
                                   base_image_id='42', rdma_device='irdma0',
                                   output='out', execute=None, surcharge_cents=297))

    def test_w3_frozen_source_binds_the_reviewed_five_owner_matrix(self):
        import campaign_b_w3_source
        self.assertEqual(campaign_b_w3_source.CAMPAIGN_B_W3_SOURCE_MATRIX_SHA256,
                         manual.TWO_TIER_MATRIX_SHA256)

    def test_campaign_b_w3_window_binds_and_quotes(self):
        spec = manual.campaign_b_spec('w3')
        jobs = manual._reviewed_jobs(spec)
        self.assertEqual(len(jobs), 101)
        self.assertTrue(all(job['case_id'].startswith('CB3-') for job in jobs))
        plan = manual.dry_run(spec)
        self.assertEqual(plan['cells'], 101)
        self.assertEqual(plan['matrix_sha256'], spec['matrix_sha256'])
        self.assertEqual(plan['modeled_minutes'], 115.7)
        self.assertEqual(plan['reservation_seconds'], 14400)
        # The run-upper-bound reasoning covers the compute base (the W2
        # pattern): 7890 cents fits the reviewed 9000-cent run bound.
        self.assertLessEqual(plan['compute_cents'], 9000)
        # The reviewed sizing rule: at least 1.3x the modeled cell time plus
        # 30 minutes.
        self.assertGreaterEqual(plan['reservation_seconds'] / 60,
                                1.3 * (plan['modeled_minutes']
                                       - manual.CAMPAIGN_B_FLEET_MINUTES) + 30)

    def test_campaign_b_w3_rehearsal_window_runs_every_cell(self):
        spec = manual.campaign_b_spec('w3-rehearsal')
        jobs = manual._reviewed_jobs(spec)
        self.assertEqual(len(jobs), 33)
        self.assertEqual(spec['max_failed_cases'], 33)
        # The failure bound must equal the cell count so one launch shows
        # every failure; the matrix size derives both.
        self.assertEqual(spec['max_failed_cases'], spec['job_count'])
        self.assertTrue(spec['continue_on_case_failure'])
        self.assertTrue(spec['host_setup']['apply'])
        self.assertIsNone(spec['host_setup']['owner_page_cache_bytes'])
        self.assertEqual(manual.expected_case_count(spec), 33)
        # The rehearsal is a cloud spec: it must never enter REHEARSAL_SPECS,
        # whose entries run() refuses without the local rehearsal flag.
        self.assertIsNone(manual._rehearsal_spec(spec))
        plan = manual.dry_run(spec)
        self.assertEqual(plan['cells'], 33)
        self.assertEqual(plan['reservation_seconds'], 7200)
        self.assertLessEqual(plan['modeled_minutes'], 90)
        self.assertLessEqual(plan['modeled_minutes'], plan['reservation_seconds'] / 60)
        self.assertLessEqual(plan['compute_cents'], 9000)

    def test_campaign_b_surcharge_fits_the_reviewed_fleet_ceiling(self):
        # The GO's six-host surcharge must fit each window's ceiling slack;
        # _check_config refuses a quote above ceiling - compute. The reviewed
        # windows fit the standard 889: W3 leaves 1778 cents (4 h) and the
        # rehearsal exactly 889 (2 h), so no special quote exists.
        w3 = manual.campaign_b_spec('w3')
        manual._check_config(CONFIG, w3, 889)
        _, compute, ceiling = manual.reservation_quote(w3, 'z4m-highmem-16')
        self.assertEqual((compute, ceiling), (7890, 9668))
        rehearsal = manual.campaign_b_spec('w3-rehearsal')
        manual._check_config(CONFIG, rehearsal, 889)
        _, compute, ceiling = manual.reservation_quote(rehearsal, 'z4m-highmem-16')
        self.assertEqual((compute, ceiling), (3945, 4834))
        self.assertEqual(ceiling - compute, 889)
        with self.assertRaisesRegex(ValueError,
                'non-compute quote exceeds the selected fleet ceiling'):
            manual._check_config(CONFIG, rehearsal, ceiling - compute + 1)


class DeadLoginTest(unittest.IsolatedAsyncioTestCase):
    async def run_across(self, tokens, failures, seconds=60):
        """`tokens`: what each login check finds; `failures`: what each attempt
        raises before the one that succeeds."""
        attempts, running = [], []

        async def operation():
            self.assertFalse(running, 'two attempts at once')
            running.append(True)
            try:
                await asyncio.sleep(0)
                attempts.append(True)
                if len(attempts) <= len(failures):
                    raise failures[len(attempts) - 1]
                return 'deleted'
            finally:
                running.pop()

        found = iter(tokens)
        result = await manual._across_login('deletion', operation, time.time() + seconds,
                                            works=lambda: next(found), pause=0)
        return result, len(attempts)

    async def test_it_waits_for_a_new_login_and_tries_again(self):
        # Dead before the first attempt, dies during it, back again.
        result = await self.run_across([False, True, False, False, True],
                                       [RuntimeError('cleanup incomplete')])
        self.assertEqual(result, ('deleted', 2))

    async def test_a_failure_with_a_working_login_is_not_tried_again(self):
        with self.assertRaisesRegex(RuntimeError, 'still present'):
            await self.run_across([True, True], [RuntimeError('still present')])

    async def test_a_login_that_stays_dead_ends_with_the_failure(self):
        with self.assertRaisesRegex(RuntimeError, 'auth'):
            await self.run_across([False] * 4, [RuntimeError('auth')] * 2, seconds=-1)


class AsyncSafetyTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # The gate has its own tests; these cases exercise the run lifecycle.
        self.credentials = patch.object(
            manual.gcp_api, 'require_paid_credentials',
            return_value={'schema_version': 1, 'step': 'campaign', 'issued_epoch': 0})
        self.credentials.start()
        self.addCleanup(self.credentials.stop)
        self.budget = patch.object(
            manual.gcp_budget, 'load',
            return_value={'campaign': {'cap_usd': 500.0, 'spent_usd': 0.0, 'hosts': 3,
                                       'nanodollars_per_host_hour': 3287109973,
                                       'ceiling_numer': 14500, 'ceiling_denom': 11834}})
        self.budget.start()
        self.addCleanup(self.budget.stop)

    async def test_status_poll_retries_credentials_until_success(self):
        state = parent()
        state['deadline'] = manual._utc(time.time() + 300)
        failure = manual.CredentialUnavailable('secret-token')
        with patch.object(manual, '_wait_status_poll', side_effect=[failure, failure, {'complete': True}]), \
                patch.object(manual.asyncio, 'sleep', new_callable=unittest.mock.AsyncMock) as sleep, \
                patch('sys.stderr') as stderr:
            result = await manual._wait_status(Store(), state, 'host', 'a' * 64)
        self.assertEqual(result, {'complete': True})
        self.assertEqual(sleep.call_args_list, [unittest.mock.call(5), unittest.mock.call(10)])
        self.assertNotIn('secret-token', str(stderr.write.call_args_list))

    async def test_status_poll_credential_outage_ends_at_deadline(self):
        state = parent()
        state['deadline'] = manual._utc(220)
        clock, sleeps = [0], []
        async def sleep(seconds):
            sleeps.append(seconds)
            clock[0] += seconds
        with patch.object(manual, '_wait_status_poll',
                          side_effect=manual.CredentialUnavailable('secret')), \
                patch.object(manual.time, 'time', side_effect=lambda: clock[0]), \
                patch.object(manual.asyncio, 'sleep', side_effect=sleep), patch('sys.stderr'):
            with self.assertRaisesRegex(TimeoutError, 'qualification status missing before deadline'):
                await manual._wait_status(Store(), state, 'host', 'a' * 64)
        self.assertEqual(sleeps, [5, 10, 20, 40, 60, 60, 25])
        self.assertEqual(clock[0], 220)

    async def test_cleanup_credential_failure_is_fail_fast(self):
        store, state = Store(), parent()
        execute = unittest.mock.AsyncMock()
        with patch.object(manual, '_lease_owned', side_effect=manual.CredentialUnavailable('unavailable')) as lease:
            with self.assertRaises(manual.CredentialUnavailable):
                await manual._cleanup(CONFIG, state, None, store, execute)
        lease.assert_called_once()
        execute.assert_not_called()

    async def test_cancelled_blocking_write_is_joined_before_return(self):
        import threading
        entered, release, finished = threading.Event(), threading.Event(), threading.Event()

        def write():
            entered.set()
            release.wait(120)
            finished.set()

        task = asyncio.create_task(manual._blocking(write))
        self.assertTrue(await asyncio.to_thread(entered.wait, 120))
        task.cancel()
        await asyncio.sleep(0)
        self.assertFalse(task.done())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(finished.is_set())

    async def test_phase_waiters_join_artifact_io_before_cleanup(self):
        import threading

        for filename in ('preparation.json', 'status.json', 'worker-ready.json'):
            for outcome in ('failure', 'cancel', 'peer-io-failure'):
                with self.subTest(filename=filename, outcome=outcome):
                    entered, release, failed, finished = (threading.Event() for _ in range(4))
                    cleanup = []
                    first = RuntimeError('first qualification failure')
                    io_failure = ValueError('artifact I/O failure')
                    state = parent()

                    class ConcurrentStore(Store):
                        def head(self, key):
                            if '/slow/' in key:
                                entered.set()
                                if not release.wait(120):
                                    raise TimeoutError('test release missing')
                                finished.set()
                                if outcome == 'peer-io-failure':
                                    raise io_failure
                                return {'generation': '1'}
                            if '/bad/' in key:
                                if not entered.wait(120):
                                    raise TimeoutError('test waiter did not enter')
                                failed.set()
                                raise first
                            return super().head(key)

                    store = ConcurrentStore()

                    async def run_phase():
                        try:
                            await manual._joined_waiters(
                                manual._wait_status(store, state, name, 'c' * 64, filename=filename)
                                for name in ('slow', 'bad') if outcome != 'cancel' or name == 'slow')
                        finally:
                            cleanup.append(finished.is_set())

                    task = asyncio.create_task(run_phase())
                    try:
                        self.assertTrue(await asyncio.to_thread(entered.wait, 120))
                        if outcome == 'cancel':
                            task.cancel()
                        else:
                            self.assertTrue(await asyncio.to_thread(failed.wait, 120))
                        with self.assertRaises(TimeoutError):
                            await asyncio.wait_for(asyncio.shield(task), 0.05)
                        self.assertEqual(cleanup, [])
                        if outcome == 'cancel':
                            task.cancel()
                        release.set()
                        if outcome == 'cancel':
                            with self.assertRaises(asyncio.CancelledError):
                                await task
                        elif outcome == 'failure':
                            with self.assertRaises(RuntimeError) as caught:
                                await task
                            self.assertIs(caught.exception, first)
                        else:
                            with self.assertRaises(BaseExceptionGroup) as caught:
                                await task
                            self.assertIs(caught.exception.exceptions[0], first)
                            self.assertIn(io_failure, caught.exception.exceptions[1].exceptions)
                        self.assertEqual(cleanup, [True])
                    finally:
                        release.set()
                        if not task.done():
                            task.cancel()
                            await asyncio.gather(task, return_exceptions=True)

    async def test_cleanup_finishes_when_caller_is_cancelled(self):
        entered, release = asyncio.Event(), asyncio.Event()
        actions = []

        async def teardown(*args):
            actions.append('vm')
            entered.set()
            await release.wait()
            actions.extend(('disk', 'policy', 'image', 'lease'))

        with patch.object(manual, '_cleanup', side_effect=teardown):
            task = asyncio.create_task(manual._cleanup_joined(CONFIG, {}, None, Store(), None))
            await entered.wait()
            task.cancel()
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            task.cancel()
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(actions, ['vm', 'disk', 'policy', 'image', 'lease'])

    async def test_boot_disk_requires_exact_guest_image_and_disk_ids(self):
        state = parent()
        record = {'name': state['run_id'] + '-0', 'disk_token': 'd' * 32, 'disk_id': '123'}
        state['instances'] = [record]
        image = {'path': 'projects/mysten-research/global/images/qualified', 'id': '987'}
        disk = {'name': record['name'], 'id': '123', 'sourceImageId': '987',
                'sourceImage': 'https://www.googleapis.com/compute/v1/' + image['path'],
                'description': json.dumps({'run': state['run_id'], 'source': state['source_sha256'],
                                           'expiry': state['deadline'], 'token': record['disk_token']}, sort_keys=True)}

        class Compute:
            async def _describe(self, kind, name, *, guest=False):
                self.assertion = (kind, name, guest)
                return disk

        compute = Compute()
        await manual._admit_boot_images(compute, state, image)
        self.assertEqual(compute.assertion, ('disk', record['name'], True))
        for field, replacement in (('id', '124'), ('sourceImageId', '988'),
                                   ('sourceImage', image['path'] + '-replacement'),
                                   ('description', '{}')):
            old = disk[field]
            disk[field] = replacement
            with self.assertRaisesRegex(RuntimeError, 'source image identity'):
                await manual._admit_boot_images(compute, state, image)
            disk[field] = old

    async def test_status_rejects_wrong_identity_and_partial_result(self):
        store, state = Store(), parent()
        state['deadline'] = manual._utc(time.time() + 60)
        prefix = 'runs/' + state['run_id'] + '/qualification/bake/status.json'
        status = {'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
                  'manifest_sha256': 'b' * 64, 'deadline_utc': state['deadline'], 'complete': False}
        store.put(prefix, json.dumps(status).encode())
        with self.assertRaisesRegex(RuntimeError, 'qualification failed'):
            await manual._wait_status(store, state, 'bake', 'b' * 64)
        status['complete'] = True
        status['source_sha256'] = 'c' * 64
        store.put(prefix, json.dumps(status).encode())
        with self.assertRaisesRegex(RuntimeError, 'identity'):
            await manual._wait_status(store, state, 'bake', 'b' * 64)

    async def test_bootstrap_error_is_reported_without_waiting_for_expiry(self):
        store, state = Store(), parent()
        state['deadline'] = manual._utc(time.time() + 60)
        key = 'runs/' + state['run_id'] + '/qualification/bake/startup-error.json'
        store.put(key, json.dumps({'complete': False, 'source_sha256': state['source_sha256'],
                                   'error': 'bootstrap failed'}).encode())
        with self.assertRaisesRegex(RuntimeError, 'bootstrap failed'):
            await manual._wait_status(store, state, 'bake', 'b' * 64)

    async def test_late_worker_failure_missing_ready_and_replaced_identity_block_campaign(self):
        fleet = [{'name': f'instance-{i}', 'id': str(100 + i)} for i in range(6)]
        for failure in ('startup-error', 'missing', 'replaced'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                state = parent()
                state['policy'] = {'name': state['run_id'] + '-placement', 'id': '42'}
                state['deadline'] = manual._utc(time.time() + 7200)
                package = {'manifest_sha256': 'b' * 64}
                loop = asyncio.get_running_loop()
                deadline = asyncio.timeout(30)
                release = threading.Event()
                probe_finished = threading.Event()
                missing_key = f'runs/{state["run_id"]}/qualification/{fleet[0]["name"]}/startup-error.json'

                def expire_readiness():
                    # Queue the already-expired deadline before releasing the I/O.
                    deadline.reschedule(loop.time())
                    loop.call_soon(release.set)

                class GuestStore(Store):
                    def head(self, key):
                        if failure == 'missing' and key == missing_key:
                            loop.call_soon_threadsafe(expire_readiness)
                            if not release.wait(5):
                                raise AssertionError('readiness timeout did not release status probe')
                            try:
                                return super().head(key)
                            finally:
                                probe_finished.set()
                        return super().head(key)

                    def put(self, key, data, **kwargs):
                        result = super().put(key, data, **kwargs)
                        if key.endswith('/runtime.json'):
                            for index, host in enumerate(fleet):
                                prefix = f'runs/{state["run_id"]}/qualification/{host["name"]}/'
                                if index == 0 and failure == 'missing':
                                    continue
                                if index == 0 and failure == 'startup-error':
                                    super().put(prefix + 'startup-error.json',
                                                json.dumps({'source_sha256': state['source_sha256'],
                                                            'complete': False, 'error': 'worker unit refused'}).encode())
                                    continue
                                super().put(prefix + 'worker-ready.json',
                                            json.dumps({'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
                                                        'manifest_sha256': package['manifest_sha256'],
                                                        'deadline_utc': state['deadline'], 'instance_name': host['name'],
                                                        'instance_id': '999' if index == 0 else host['id'],
                                                        'complete': True}).encode())
                        return result
                store = GuestStore()
                path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
                with patch.object(manual.gcp_runtime, 'build_runtime_config',
                                  return_value={'package_root': '/package'}) as build_runtime:
                    if failure == 'missing':
                        with self.assertRaises(TimeoutError):
                            async with deadline:
                                await manual._suite(
                                    store, CONFIG, state, path, fleet, package, manual.REVIEWED_SPEC, tmp, 'irdma0')
                        self.assertTrue(deadline.expired())
                        self.assertTrue(probe_finished.is_set())
                    else:
                        message = 'worker unit refused' if failure == 'startup-error' else 'identity mismatch'
                        with self.assertRaisesRegex(RuntimeError, message):
                            await asyncio.wait_for(manual._suite(
                                store, CONFIG, state, path, fleet, package, manual.REVIEWED_SPEC, tmp, 'irdma0'), 30)
                campaign_deadline = build_runtime.call_args.kwargs['campaign_deadline_utc']
                expiry = manual.campaign.parse_time(state['deadline']).timestamp()
                campaign_end = manual.campaign.parse_time(campaign_deadline).timestamp()
                self.assertEqual(campaign_end, expiry - manual.CAMPAIGN_MARGIN_SECONDS)
                self.assertEqual(campaign_end - manual.REVIEWED_SPEC['export_reserve_seconds'],
                                 expiry - manual.CAMPAIGN_MARGIN_SECONDS - 900)
                self.assertNotIn('campaign_submitted', state)
                self.assertFalse(any('/mailbox/' in key for key in store.objects))

    async def test_lease_replacement_never_authorizes_cleanup(self):
        store, state = Store(), parent()
        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
            gcp_campaign.save(path, state)
            import gcp_lease
            lease, generation = gcp_lease.acquire(store, state)
            state['lease_token'] = lease['token']
            gcp_campaign.save(path, state)
            lease['token'] = 'foreign'
            registry = json.loads(store.get(gcp_lease.REGISTRY_KEY))
            registry['runs'][state['run_id']] = lease
            store.put(gcp_lease.REGISTRY_KEY, json.dumps(registry).encode(),
                      if_generation_match=store.head(gcp_lease.REGISTRY_KEY)['generation'])
            async def execute(_):
                self.fail('foreign lease must prevent Compute calls')
            with self.assertRaisesRegex(RuntimeError, 'token changed'):
                await manual._cleanup(CONFIG, state, path, store, execute)

    async def test_cleanup_collects_all_errors_and_retains_lease(self):
        import gcp_lease
        from unittest.mock import AsyncMock
        store, state, visited = Store(), parent(), []
        for index, name in enumerate(('bake', 'pair', 'fleet'), 2):
            state['children'][name] = {'run_id': 'bench-' + str(index) * 16}

        class BrokenCompute:
            def __init__(self, config, child, path, execute):
                self.child = child

            async def cleanup(self):
                visited.append(self.child['run_id'])
                raise RuntimeError('stale resource ID')

        async def execute(_):
            self.fail('fake cleanup does not issue commands')

        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
            gcp_campaign.save(path, state)
            lease, _ = gcp_lease.acquire(store, state)
            state['lease_token'] = lease['token']
            gcp_campaign.save(path, state)
            with patch('gcp_manual_compute.Compute', BrokenCompute), \
                 patch('gcp_manual_image.cleanup_image', new_callable=AsyncMock,
                       side_effect=RuntimeError('foreign image')):
                with self.assertRaisesRegex(RuntimeError, 'cleanup incomplete'):
                    await manual._cleanup(CONFIG, state, path, store, execute)
            self.assertEqual(len(visited), 3)
            self.assertEqual(len(state['cleanup_errors']), 4)
            self.assertFalse(state['cleanup_verified'])
            self.assertIsNotNone(gcp_lease.read(store))

    async def test_expired_phase_does_not_wait_for_status(self):
        state = parent()
        state['deadline'] = manual._utc(time.time() - 1)
        with self.assertRaises(TimeoutError):
            await manual._wait_status(Store(), state, 'bake', 'b' * 64)

    async def test_incomplete_terminal_is_checked_without_bulk_collection(self):
        store, state = Store(), parent()
        state['deadline'] = manual._utc(time.time() + 7200)
        state['policy'] = {'name': state['run_id'] + '-placement', 'id': '42'}
        runtime = {'package_root': '/mnt/tidehunter/' + state['run_id'] + '/package'}
        package = publish_export(store, state)

        class Mailbox:
            def __init__(self, *args):
                pass

            def submit(self, *args, **kwargs):
                return {'request': 'immutable'}

            def wait(self, *args, **kwargs):
                return {'exit_code': 0, 'stdout': json.dumps({'kv': {'complete': False,
                        'planned_cases': 473, 'completed_cases': 11}})}

        def collect(*args):
            self.fail('suite must not download the result prefix')
        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
            gcp_campaign.save(path, state)
            with patch.object(manual.gcp_runtime, 'build_runtime_config', return_value=runtime), \
                 patch.object(manual.gcp_runtime, 'RemoteMailbox', Mailbox), \
                 patch.object(manual, '_headroom', return_value={}), \
                 patch.object(manual, '_collect', side_effect=collect):
                with self.assertRaisesRegex(RuntimeError, 'reviewed combined'):
                    await manual._suite(store, CONFIG, state, path, [], package, manual.REVIEWED_SPEC, tmp, 'irdma0')
            self.assertEqual(store.downloads, [])
            self.assertTrue(json.loads((Path(tmp) / 'state.json').read_text())['campaign_submitted'])
            self.assertTrue((Path(tmp) / 'campaign-receipt.json').exists())

    async def test_guest_token_timeout_reuses_request_and_respects_original_deadline(self):
        retry_spec = dict(manual.REVIEWED_SPEC, valkey_reproduction_profiles=[])
        class DelegatedStore(Store, manual.DelegatedArtifacts):
            def __init__(self, error_kind):
                Store.__init__(self)
                self.executable = 'gcloud'
                self.submissions = 0
                self.timed_out = False
                self.response_heads = 0
                self.error_kind = error_kind

            def put(self, key, data, **kwargs):
                meta = Store.put(self, key, data, **kwargs)
                if key.endswith('/requests/campaign.json'):
                    self.submissions += 1
                    request = json.loads(data)
                    response = {'request_sha256': hashlib.sha256(data).hexdigest(),
                                'instance_id': request['instance_id'], 'operation_id': 'campaign',
                                'source_sha256': request['source_sha256'], 'exit_code': 0, 'stderr': '',
                                'stdout': json.dumps({'kv': {'complete': True, 'planned_cases': 1,
                                                             'completed_cases': 1}})}
                    Store.put(self, key.replace('/requests/', '/responses/'), json.dumps(response).encode())
                return meta

            def head(self, key):
                if '/responses/campaign.json' in key:
                    self.response_heads += 1
                if '/responses/campaign.json' in key and not self.timed_out:
                    self.timed_out = True
                    if self.error_kind == 'network':
                        try:
                            raise urllib.error.URLError(TimeoutError('GET timed out'))
                        except urllib.error.URLError as cause:
                            raise ApiError(None, 'GET timed out') from cause
                    if self.error_kind == 'disconnect':
                        try:
                            raise http.client.RemoteDisconnected('Remote end closed connection without response')
                        except ConnectionError as cause:
                            raise ApiError(None, 'closed') from cause
                    if self.error_kind == 'certificate':
                        try:
                            raise urllib.error.URLError(ssl.SSLCertVerificationError('untrusted certificate'))
                        except urllib.error.URLError as cause:
                            raise ApiError(None, 'TLS failure') from cause
                    if self.error_kind == 'permission':
                        raise ApiError(403, 'denied')
                    if self.error_kind == 'no_cause':
                        raise ApiError(None, 'unproven')
                    raise subprocess.TimeoutExpired(
                        [self.executable, 'auth', 'print-access-token',
                         '--impersonate-service-account=' + manual.ACCOUNT,
                         '--project=' + manual.PROJECT, '--quiet'], 30)
                return Store.head(self, key)

        fleet = [{'index': i, 'role': 'coordinator' if i == 0 else 'owner',
                  'id': str(i + 100), 'name': 'instance-' + str(i), 'zone': 'us-central1-a',
                  'internal_ip': '10.0.0.' + str(i + 1), 'rdma_ip': '10.1.0.' + str(i + 1)}
                 for i in range(6)]
        for error_kind, deadline_expired in (('token', False), ('token', True),
                                             ('network', False), ('network', True), ('disconnect', False),
                                             ('permission', False), ('no_cause', False),
                                             ('certificate', False)):
            with self.subTest(error_kind=error_kind, deadline_expired=deadline_expired), tempfile.TemporaryDirectory() as tmp:
                store, state = DelegatedStore(error_kind), parent()
                state['deadline'] = manual._utc(time.time() + (30 if deadline_expired else 7200))
                state['policy'] = {'name': state['run_id'] + '-placement', 'id': '42'}
                package = publish_export(store, state, status='completed')
                runtime = {'package_root': '/mnt/tidehunter/' + state['run_id'] + '/package'}
                path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
                gcp_campaign.save(path, state)
                for host in fleet:
                    store.put(f'runs/{state["run_id"]}/qualification/{host["name"]}/worker-ready.json',
                              json.dumps({'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
                                          'manifest_sha256': package['manifest_sha256'], 'deadline_utc': state['deadline'],
                                          'instance_name': host['name'], 'instance_id': host['id'], 'complete': True}).encode())
                with patch.object(manual.gcp_runtime, 'build_runtime_config', return_value=runtime), \
                     patch.object(manual.campaign, 'coordinator_timeout', return_value=1), \
                     patch.object(manual, '_headroom', return_value={}), \
                     patch.object(manual.workflow_input.cloud_campaign, 'make_matrix', return_value=[{}]):
                    if error_kind in ('permission', 'no_cause', 'certificate'):
                        with self.assertRaises(ApiError):
                            await manual._suite(store, CONFIG, state, path, fleet, package,
                                                retry_spec, tmp, 'irdma0')
                        self.assertNotIn('terminal_export', state)
                        self.assertEqual(store.response_heads, 1)
                    elif deadline_expired:
                        with self.assertRaisesRegex(TimeoutError, 'outcome unknown'):
                            await manual._suite(store, CONFIG, state, path, fleet, package,
                                                retry_spec, tmp, 'irdma0')
                        self.assertNotIn('terminal_export', state)
                        self.assertFalse((Path(tmp) / 'campaign-receipt.json').exists())
                    else:
                        terminal = await manual._suite(store, CONFIG, state, path, fleet, package,
                                                       retry_spec, tmp, 'irdma0')
                        self.assertEqual(terminal['exit_code'], 0)
                        self.assertIn('terminal_export', state)
                if not deadline_expired:
                    # An expired deadline can end the wait before any poll.
                    self.assertTrue(store.timed_out)
                self.assertEqual(store.submissions, 1)

    async def test_failed_mailbox_terminal_is_not_delayed_by_bulk_download(self):
        store, state = Store(), parent()
        state['deadline'] = manual._utc(time.time() + 7200)
        state['policy'] = {'name': state['run_id'] + '-placement', 'id': '42'}
        runtime = {'package_root': '/mnt/tidehunter/' + state['run_id'] + '/package'}
        package = publish_export(store, state)
        waits = []

        class Mailbox:
            def __init__(self, *args):
                pass

            def submit(self, *args, **kwargs):
                return {'request': 'immutable'}

            def wait(self, *args, **kwargs):
                waits.append(True)
                if len(waits) == 1:
                    raise TimeoutError('terminal response missing')
                return {'exit_code': 1, 'stdout': '', 'stderr': 'controller failed'}

        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, state['run_id'])
            gcp_campaign.save(path, state)
            with patch.object(manual.gcp_runtime, 'build_runtime_config', return_value=runtime), \
                 patch.object(manual.gcp_runtime, 'RemoteMailbox', Mailbox), \
                 patch.object(manual, '_headroom', return_value={}), \
                 patch.object(manual, '_collect', side_effect=AssertionError('bulk collection before terminal')):
                with self.assertRaisesRegex(RuntimeError, 'coordinator failed') as caught:
                    await manual._suite(store, CONFIG, state, path, [], package, manual.REVIEWED_SPEC, tmp, 'irdma0')
            self.assertEqual(json.loads((Path(tmp) / 'campaign-receipt.json').read_text())['stderr'],
                             'controller failed')
            self.assertEqual(len(waits), 2)
            self.assertIn('terminal_export', state)
            owner = parent()
            owner['lease_token'] = 'owner'
            owner['children']['fleet'] = state
            actions = []

            async def cleanup(*args):
                actions.append('cleanup')

            download = store.download
            def guarded_download(*args, **kwargs):
                self.assertEqual(actions, ['cleanup'])
                return download(*args, **kwargs)

            with patch.object(manual, '_cleanup_joined', side_effect=cleanup), \
                 patch.object(store, 'download', side_effect=guarded_download):
                with self.assertRaisesRegex(RuntimeError, 'coordinator failed'):
                    await manual._finish_campaign(CONFIG, owner, path, store, None, tmp, caught.exception)
            self.assertEqual((Path(tmp) / 'results/controller.tar.gz').read_bytes(), b'partial archive')

    async def test_corrupt_terminal_export_uses_partial_collection_before_cleanup(self):
        store, child = Store(), parent()
        child['deadline'] = manual._utc(time.time() + 7200)
        child['policy'] = {'name': child['run_id'] + '-placement', 'id': '42'}
        package = publish_export(store, child)
        store.put(child['run_id'] + '/results/controller.tar.gz', b'corrupt')
        runtime = {'package_root': '/mnt/tidehunter/' + child['run_id'] + '/package'}

        class Mailbox:
            def __init__(self, *args):
                pass

            def submit(self, *args, **kwargs):
                return {'request': 'immutable'}

            def wait(self, *args, **kwargs):
                return {'exit_code': 1, 'stdout': '', 'stderr': 'workload failed'}

        owner = parent()
        owner['lease_token'] = 'owner'
        owner['children']['fleet'] = child
        actions = []

        async def cleanup(*args):
            actions.append('cleanup')

        original_download = store.download
        def download(*args, **kwargs):
            self.assertNotIn('cleanup', actions)
            actions.append('download')
            return original_download(*args, **kwargs)

        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store, child['run_id'])
            gcp_campaign.save(path, child)
            with patch.object(manual.gcp_runtime, 'build_runtime_config', return_value=runtime), \
                 patch.object(manual.gcp_runtime, 'RemoteMailbox', Mailbox), \
                 patch.object(manual, '_headroom', return_value={}):
                with self.assertRaises(BaseExceptionGroup) as caught:
                    await manual._suite(store, CONFIG, child, path, [], package, manual.REVIEWED_SPEC, tmp, 'irdma0')
            self.assertNotIn('terminal_export', child)
            self.assertIn('coordinator failed', str(caught.exception.exceptions[0]))
            self.assertIn('durably bound', str(caught.exception.exceptions[1]))
            with patch.object(manual, '_cleanup_joined', side_effect=cleanup), \
                 patch.object(store, 'download', side_effect=download):
                with self.assertRaises(BaseExceptionGroup):
                    await manual._finish_campaign(CONFIG, owner, path, store, None, tmp, caught.exception)
            self.assertEqual(actions[-1], 'cleanup')
            self.assertIn('download', actions)

    async def test_finish_tears_down_before_collection_and_preserves_failures(self):
        store, state = Store(), parent()
        state['lease_token'] = 'owner'
        child = parent()
        state['children']['fleet'] = child
        package = publish_export(store, child)
        child['terminal_export'] = manual._terminal_export(store, child, package, require_complete=False)
        store.put(child['run_id'] + '/results/case/data', b'partial')
        actions = []
        original_error = RuntimeError('original workload failure')

        async def cleanup(*args):
            actions.append('cleanup')

        def broken_collection(*args):
            actions.append('collect')
            raise OSError('local download failed')

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(manual, '_cleanup_joined', side_effect=cleanup), \
                 patch.object(manual, '_collect', side_effect=broken_collection):
                with self.assertRaises(BaseExceptionGroup) as caught:
                    await manual._finish_campaign(CONFIG, state, None, store, None, tmp, original_error)
            self.assertEqual(actions, ['cleanup', 'collect'])
            self.assertIs(caught.exception.exceptions[0], original_error)
            self.assertIn('local download failed', str(caught.exception.exceptions[1]))
            self.assertIn(child['run_id'] + '/results/case/data', store.objects)

    async def test_finish_retains_partial_objects_after_cleanup(self):
        store, state = Store(), parent()
        state['lease_token'] = 'owner'
        child = parent()
        state['children']['fleet'] = child
        package = publish_export(store, child)
        child['terminal_export'] = manual._terminal_export(store, child, package, require_complete=False)
        key = child['run_id'] + '/results/case/data'
        store.put(key, b'partial')
        actions = []

        async def cleanup(*args):
            actions.append('cleanup')

        original_download = store.download
        def download(*args, **kwargs):
            self.assertEqual(actions, ['cleanup'])
            return original_download(*args, **kwargs)

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(manual, '_cleanup_joined', side_effect=cleanup), \
                 patch.object(store, 'download', side_effect=download):
                with self.assertRaisesRegex(RuntimeError, 'original failure'):
                    await manual._finish_campaign(CONFIG, state, None, store, None, tmp,
                                                  RuntimeError('original failure'))
            self.assertEqual((Path(tmp) / 'results/case/data').read_bytes(), b'partial')

    async def test_cold_trace_refusal_stops_before_any_vm(self):
        revision = 'b' * 40
        image = 'projects/mysten-research/global/images/base-image'
        receipt = {'source_revision': revision, 'source_sha256': 'a' * 64,
                   'manifest_sha256': 'c' * 64, 'sha256': 'd' * 64}
        calls = []

        async def execute(argv):
            calls.append(tuple(argv))
            self.fail('cloud operation reached before the trace admission')

        with tempfile.TemporaryDirectory() as tmp:
            package = Path(tmp) / 'package'
            package.mkdir()
            (package / 'spec.json').write_text(json.dumps(manual.REVIEWED_SPEC))
            with patch.object(manual, '_admit_package',
                              return_value=(receipt, {'tree_sha256': 'f' * 64, 'dirty': True})), \
                 patch.object(manual, '_qualify_observer', return_value={}), \
                 patch.object(manual, '_check_snapshot'), \
                 patch.object(manual.gcp_manual_preflight, 'permission_preflight'), \
                 patch.object(manual.gcp_manual_preflight, 'infrastructure_preflight',
                              new_callable=AsyncMock,
                              return_value={'id': '42', 'status': 'READY',
                                            'selfLink': 'https://example/' + image,
                                            'description': 'run=old,disk-id=1,recipe='
                                            + '0' * 64}):
                with self.assertRaisesRegex(ValueError, 'cold trace'):
                    await manual.run(CONFIG, package_dir=package, revision=revision,
                                     spec=manual.REVIEWED_SPEC, wheels=[], base_image=image,
                                     base_image_id='42', rdma_device='irdma0',
                                     output=Path(tmp) / 'out', execute=execute,
                                     surcharge_cents=0)
            self.assertEqual(calls, [])
            self.assertFalse((Path(tmp) / 'out/state.json').exists())

    async def test_frozen_observer_mismatch_stops_before_preflight_or_allocation(self):
        revision = 'b' * 40
        image = 'projects/mysten-research/global/images/base-image'
        receipt = {'source_revision': revision, 'source_sha256': 'a' * 64, 'manifest_sha256': 'c' * 64}
        with tempfile.TemporaryDirectory() as tmp:
            package_dir = Path(tmp) / 'qualified'
            experiments = package_dir / 'package/source/experiments'
            kv = experiments / 'kv-comparison'
            kv.mkdir(parents=True)
            actual = manual.prepare.ROOT / 'experiments'
            for entry in (actual / 'kv-comparison').iterdir():
                if entry.name != 'observability':
                    (kv / entry.name).symlink_to(entry, target_is_directory=entry.is_dir())
            shutil.copytree(actual / 'kv-comparison/observability', kv / 'observability')
            (experiments / 'nvmeof').symlink_to(actual / 'nvmeof', target_is_directory=True)
            (experiments / 'portable_transport.py').symlink_to(actual / 'portable_transport.py')
            scripts = experiments / 'gcp-rdma'
            scripts.mkdir()
            shutil.copyfile(actual / 'gcp-rdma/qualify_observer_matrix.py', scripts / 'qualify_observer_matrix.py')
            observer = kv / 'observability/campaign_exporter.py'
            text = observer.read_text()
            text = text.replace('def context(run_id, job):', 'def context(run_id, job):\n'
                '    if job is not None and job.get("nvmeof_route") == "live":\n'
                '        raise ValueError("unsupported live NVMe-oF target")', 1)
            observer.write_text(text)
            (package_dir / 'spec.json').write_text(json.dumps(manual.REVIEWED_SPEC))
            async def execute(argv):
                self.fail('cloud operation reached before observer qualification')
            with patch.object(manual, '_admit_package', return_value=(receipt, {})), \
                 patch.object(manual.gcp_manual_preflight, 'permission_preflight') as preflight:
                with self.assertRaisesRegex(ValueError, 'unsupported live NVMe-oF target'):
                    await manual.run(CONFIG, package_dir=package_dir, revision=revision, spec=manual.REVIEWED_SPEC,
                                     wheels=[], base_image=image, base_image_id='42', rdma_device='irdma0',
                                     output=Path(tmp) / 'out', execute=execute, surcharge_cents=0)
                preflight.assert_not_called()
                self.assertFalse((Path(tmp) / 'out').exists())

    async def test_cancelled_create_cleans_child_and_releases_lease(self):
        import gcp_lease
        from unittest.mock import AsyncMock
        store, cleaned = Store(), []
        source, revision = 'a' * 64, 'b' * 40
        image = 'projects/mysten-research/global/images/base-image'

        class CancelCompute:
            def __init__(self, config, state, state_path, execute):
                self.state, self.state_path = state, state_path

            async def create_policy(self):
                self.state['policy'] = {'name': self.state['run_id'] + '-placement', 'uncertain': True}
                gcp_campaign.save(self.state_path, self.state)
                raise asyncio.CancelledError()

            async def cleanup(self):
                cleaned.append(self.state['run_id'])

        async def execute(argv):
            return {'id': '42', 'status': 'READY', 'selfLink': 'https://www.googleapis.com/compute/v1/' + image}

        receipt = {'source_revision': revision, 'source_sha256': source,
                   'manifest_sha256': 'c' * 64, 'sha256': 'd' * 64}
        with tempfile.TemporaryDirectory() as tmp:
            package_dir = Path(tmp) / 'package'
            package_dir.mkdir()
            (package_dir / 'spec.json').write_text(json.dumps(manual.REVIEWED_SPEC))
            with patch.object(manual.workflow_input.cloud_campaign, 'make_matrix', return_value=[{}] * 473), \
                 patch.object(manual, '_admit_package', return_value=(receipt, {'tree_sha256': 'f' * 64, 'dirty': True})), \
                 patch.object(manual, '_qualify_observer', return_value={}), \
                 patch.object(manual, '_check_snapshot'), \
                 patch.object(manual.gcp_manual_preflight, 'permission_preflight'), \
                 patch.object(manual.gcp_manual_preflight, 'quota_preflight', new_callable=AsyncMock, return_value=QUOTAS), \
                 patch.object(manual.gcp_manual_preflight, 'infrastructure_preflight', new_callable=AsyncMock,
                              return_value={'id': '42', 'status': 'READY', 'selfLink': 'https://www.googleapis.com/compute/v1/' + image,
                                            'description': TRACE_IMAGE_DESCRIPTION}), \
                 patch.object(manual.gcp_budget, 'reserve', return_value={}), \
                 patch.object(manual, '_stage', return_value=({}, 'e' * 64)), \
                 patch('gcp_manual_compute.Compute', CancelCompute), \
                 patch('gcp_manual_image.cleanup_image', new_callable=AsyncMock):
                with self.assertRaises(asyncio.CancelledError):
                    await manual.run(CONFIG, package_dir=package_dir, revision=revision,
                                     spec=manual.REVIEWED_SPEC, wheels=[], base_image=image,
                                     base_image_id='42', rdma_device='irdma0', output=Path(tmp) / 'out',
                                     execute=execute, artifacts=store, surcharge_cents=0)
            state = json.loads((Path(tmp) / 'out/state.json').read_text())
            self.assertEqual(cleaned, [state['children']['fleet']['run_id']])
            self.assertTrue(state['cleanup_verified'])
            self.assertIsNone(gcp_lease.read(store))

    async def test_compact_campaign_creates_and_cleans_exact_pair(self):
        from unittest.mock import AsyncMock
        revision, source = 'b' * 40, 'a' * 64
        image = 'projects/mysten-research/global/images/base-image'
        receipt = {'source_revision': revision, 'source_sha256': source,
                   'manifest_sha256': 'c' * 64, 'sha256': 'd' * 64}
        spec = manual.REVIEWED_SPECS['nvmeof_path_core']
        operations = []
        launchable = patch.object(manual.workflow_input.cloud_campaign, 'require_launchable')
        launchable.start()
        self.addCleanup(launchable.stop)

        async def execute(argv):
            operations.append(tuple(argv))
            return {}

        class PairCompute:
            def __init__(self, config, state, state_path, execute):
                self.state, self.path, self.execute = state, state_path, execute

            async def create_policy(self):
                self.state['policy'] = {'name': self.state['run_id'] + '-placement', 'id': '9'}

            async def create_vm(self, index, image, deadline, startup):
                name = self.state['run_id'] + '-' + str(index)
                await self.execute(['create', name])
                host = {'name': name, 'id': str(index + 1), 'index': index,
                        'zone': 'us-central1-a', 'internal_ip': '10.1.0.' + str(index + 1),
                        'rdma_ip': '10.2.0.' + str(index + 1)}
                self.state['instances'].append({'name': name, 'id': host['id'], 'fleet': host})
                gcp_campaign.save(self.path, self.state)
                return host

            async def admit_guests(self):
                return [record['fleet'] for record in self.state['instances']]

            async def cleanup(self):
                for record in self.state['instances']:
                    await self.execute(['delete', record['name']])

        async def stop_after_creation(*args, **kwargs):
            raise RuntimeError('stop after creation')

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            package = root / 'package'
            package.mkdir()
            (package / 'spec.json').write_text(json.dumps(spec))
            with patch.object(manual, '_admit_package', return_value=(receipt, {'tree_sha256': 'f' * 64, 'dirty': True})), \
                 patch.object(manual, '_qualify_observer', return_value={}), \
                 patch.object(manual, '_check_snapshot'), \
                 patch.object(manual.gcp_manual_preflight, 'permission_preflight'), \
                 patch.object(manual.gcp_manual_preflight, 'quota_preflight', new_callable=AsyncMock, return_value=QUOTAS), \
                 patch.object(manual.gcp_manual_preflight, 'infrastructure_preflight', new_callable=AsyncMock,
                              return_value={'id': '42', 'status': 'READY', 'selfLink': 'https://example/' + image,
                                            'description': TRACE_IMAGE_DESCRIPTION}), \
                 patch.object(manual.gcp_budget, 'reserve', return_value={}), \
                 patch.object(manual, '_stage', return_value=({'manifest_sha256': 'c' * 64}, 'e' * 64)), \
                 patch.object(manual, '_admit_boot_images', side_effect=stop_after_creation), \
                 patch('gcp_manual_compute.Compute', PairCompute):
                with self.assertRaises(Exception):
                    await manual.run(CONFIG, package_dir=package, revision=revision, spec=spec, wheels=[],
                                     base_image=image, base_image_id='42', rdma_device='irdma0',
                                     output=root / 'out', execute=execute, artifacts=Store(), surcharge_cents=0)
            state = json.loads((root / 'out/state.json').read_text())['children']['fleet']
            expected = {state['run_id'] + '-0', state['run_id'] + '-1'}
            self.assertEqual(state['host_count'], 2)
            self.assertEqual({name for action, name in operations if action == 'create'}, expected)
            self.assertEqual({name for action, name in operations if action == 'delete'}, expected)

    async def test_single_fleet_failures_never_allocate_replacement_or_start_suite(self):
        import gcp_lease
        from unittest.mock import AsyncMock

        revision, source, manifest = 'a' * 40, 'b' * 64, 'c' * 64
        image = 'projects/mysten-research/global/images/base-image'
        receipt = {'source_revision': revision, 'source_sha256': source, 'manifest_sha256': manifest,
                   'sha256': 'd' * 64}
        frozen = {'tree_sha256': 'e' * 64, 'dirty': True}
        for failure in ('partial-create', 'preparation', 'pair', 'cleanup-proof'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                store, events, phase_errors = Store(), [], []
                package_dir = Path(tmp) / 'package'
                package_dir.mkdir()
                (package_dir / 'spec.json').write_text(json.dumps(manual.REVIEWED_SPEC))

                class Compute:
                    def __init__(self, config, state, state_path, execute):
                        self.state, self.path = state, state_path

                    async def create_policy(self):
                        events.append(('policy',))
                        self.state['policy'] = {'name': self.state['run_id'] + '-placement', 'id': '9'}

                    async def create_vm(self, index, boot_image, deadline, startup):
                        events.append(('create', index, boot_image, deadline))
                        host = {'name': self.state['run_id'] + '-' + str(index), 'id': str(index + 1),
                                'index': index, 'role': 'coordinator' if index == 0 else 'owner',
                                'zone': 'us-central1-a', 'internal_ip': '10.1.0.' + str(index + 1),
                                'rdma_ip': '10.2.0.' + str(index + 1)}
                        self.state['instances'].append({'name': host['name'], 'id': host['id'], 'fleet': host})
                        gcp_campaign.save(self.path, self.state)
                        if failure == 'partial-create' and index == 2:
                            raise RuntimeError('unknown create outcome')
                        return host

                    async def admit_guests(self):
                        return [record['fleet'] for record in self.state['instances']]

                    async def cleanup(self):
                        events.append(('cleanup', tuple(x['id'] for x in self.state['instances'])))

                async def status(store, state, name, manifest_arg, *, filename='status.json', host=None):
                    if ((failure == 'preparation' and filename == 'preparation.json')
                            or (failure == 'pair' and filename == 'status.json')):
                        error = RuntimeError('guest qualification failed')
                        phase_errors.append(error)
                        raise error
                    if filename == 'status.json':
                        return {'cleanup_complete': False, 'pair': host['index'] < 2,
                                '_reference': {'object': name, 'generation': '1', 'sha256': '2' * 64}}
                    return {'proof': {'kind': 'bake-software-diagnostic', 'source_sha256': source,
                                      'manifest_sha256': manifest, 'preparation_sha256': 'f' * 64,
                                      'wheel_sha256': '1' * 64},
                            '_reference': {'object': name, 'generation': '1', 'sha256': '2' * 64}}

                async def execute(argv):
                    return {'id': '42', 'status': 'READY', 'selfLink': 'https://example/' + image}

                with patch.object(manual, '_admit_package', return_value=(receipt, frozen)), \
                     patch.object(manual, '_qualify_observer', return_value={}), \
                     patch.object(manual, '_check_snapshot'), \
                     patch.object(manual.gcp_manual_preflight, 'permission_preflight'), \
                     patch.object(manual.gcp_manual_preflight, 'quota_preflight', new_callable=AsyncMock, return_value=QUOTAS), \
                     patch.object(manual.gcp_manual_preflight, 'infrastructure_preflight', new_callable=AsyncMock,
                                  return_value={'id': '42', 'status': 'READY', 'selfLink': 'https://example/' + image,
                                            'description': TRACE_IMAGE_DESCRIPTION}), \
                     patch.object(manual.gcp_budget, 'reserve', return_value={}), \
                     patch.object(manual, '_stage', return_value=({'manifest_sha256': manifest}, 'f' * 64)), \
                     patch.object(manual, '_fleet_runtime', return_value={'package_root': '/package'}), \
                     patch.object(manual, '_admit_boot_images', new_callable=AsyncMock), \
                     patch.object(manual.qualify, 'fleet_startup_script', return_value='script'), \
                     patch.object(manual, '_wait_status', side_effect=status), \
                     patch.object(manual, '_suite', new_callable=AsyncMock) as suite, \
                     patch('gcp_manual_compute.Compute', Compute):
                    with self.assertRaises(Exception) as caught:
                        await manual.run(CONFIG, package_dir=package_dir, revision=revision,
                                         spec=manual.REVIEWED_SPEC, wheels=[{'sha256': '1' * 64}],
                                         base_image=image, base_image_id='42', rdma_device='irdma0',
                                         output=Path(tmp) / 'out', execute=execute, artifacts=store, surcharge_cents=0)
                root_error = caught.exception
                while isinstance(root_error, BaseExceptionGroup):
                    root_error = root_error.exceptions[0]
                if failure in ('preparation', 'pair'):
                    self.assertIs(root_error, phase_errors[0])
                else:
                    self.assertIsInstance(root_error, ValueError if failure == 'cleanup-proof' else RuntimeError)
                state = json.loads((Path(tmp) / 'out/state.json').read_text())
                self.assertEqual(set(state['children']), {'fleet'})
                creates = [event for event in events if event[0] == 'create']
                self.assertEqual(len(creates), 3 if failure == 'partial-create' else 6)
                self.assertTrue(all(event[2] == image and event[3] == state['deadline'] for event in creates))
                self.assertEqual(len([event for event in events if event[0] == 'policy']), 1)
                self.assertEqual(len([event for event in events if event[0] == 'cleanup']), 1)
                self.assertTrue(state['cleanup_verified'])
                self.assertIsNone(gcp_lease.read(store))
                suite.assert_not_awaited()

    async def test_real_compute_lifecycle_reconciles_failures_without_extra_fleet(self):
        from test_manual_compute import FakeMcp
        import gcp_lease
        from unittest.mock import AsyncMock

        revision, source, manifest = 'a' * 40, 'b' * 64, 'c' * 64
        image = 'projects/mysten-research/global/images/base-image'
        for failure in ('lost-partial-create', 'preparation', 'pair'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                package_dir = root / 'package'
                package_dir.mkdir()
                (package_dir / 'spec.json').write_text(json.dumps(manual.REVIEWED_SPEC))
                archive, wheel = root / 'bundle.tar', root / 'PyYAML-6.0.2-cp311-cp311-manylinux_2_17_x86_64.whl'
                archive.write_bytes(b'package')
                wheel.write_bytes(b'wheel')
                wheel_sha = hashlib.sha256(b'wheel').hexdigest()
                receipt = {'archive_path': str(archive), 'sha256': hashlib.sha256(b'package').hexdigest(),
                           'source_revision': revision, 'source_sha256': source, 'manifest_sha256': manifest}
                frozen = {'tree_sha256': 'd' * 64, 'dirty': True}
                state_path = root / 'out' / 'state.json'

                class GuestStore(Store):
                    def put(self, key, data, **kwargs):
                        result = super().put(key, data, **kwargs)
                        if key.endswith('/gate.json'):
                            state = json.loads(state_path.read_text())['children']['fleet']
                            name = key.split('/')[-2]
                            host = next(rec for rec in state['instances'] if rec['name'] == name)
                            index = int(name.rsplit('-', 1)[1])
                            prefix = 'runs/' + state['run_id'] + '/qualification/' + name + '/'
                            identity = {'run_id': state['run_id'], 'source_sha256': source,
                                        'manifest_sha256': manifest, 'deadline_utc': state['deadline'],
                                        'instance_name': name, 'instance_id': host['id']}
                            if failure == 'preparation' and index == 0:
                                super().put(prefix + 'status.json', json.dumps(
                                    {**identity, 'complete': False, 'error': 'preparation failed'}).encode(),
                                    if_generation_match=0)
                            else:
                                proof = {'kind': 'bake-software-diagnostic', 'source_sha256': source,
                                         'manifest_sha256': manifest, 'preparation_sha256': state['preparation_sha256'],
                                         'wheel_sha256': wheel_sha}
                                super().put(prefix + 'preparation.json', json.dumps(
                                    {**identity, 'complete': True, 'proof': proof}).encode(), if_generation_match=0)
                                super().put(prefix + 'status.json', json.dumps(
                                    {**identity, 'complete': failure != 'pair', 'cleanup_complete': True,
                                     'pair': index < 2, 'error': 'pair failed'}).encode(), if_generation_match=0)
                        return result

                store = GuestStore()
                api = FakeMcp(None, CONFIG, root / 'child-state.json')
                reads, deleted = [], []
                timed_out = False

                async def execute(argv):
                    nonlocal timed_out
                    state = json.loads(state_path.read_text())['children']['fleet']
                    api.path.write_text(json.dumps(state))
                    if argv[:3] == ['compute', 'operations', 'describe']:
                        name = api.operation_target.rsplit('/', 1)[-1]
                        return {'text': json.dumps({'name': api.operation_name, 'status': 'DONE',
                            'zone': 'zones/us-central1-a', 'targetLink': api.operation_target,
                            'targetId': api.resources['instance'][name]['id']})}
                    if argv[:3] == ['compute', 'instances', 'describe'] and not timed_out:
                        timed_out = True
                        reads.append(tuple(argv))
                        raise TimeoutError('transient describe')
                    if argv[:3] == ['compute', 'instances', 'describe'] and len(reads) == 1:
                        reads.append(tuple(argv))
                    is_create = argv[:3] == ['compute', 'instances', 'create']
                    if is_create:
                        index = int(argv[3].rsplit('-', 1)[1])
                        api.lost = 'instance' if failure == 'lost-partial-create' and index == 2 else None
                    if argv[:3] == ['compute', 'instances', 'delete']:
                        record = next(item for item in state['instances'] if item['name'] == argv[3])
                        actual = api.resources['instance'][argv[3]]
                        if record.get('id') != actual['id'] or record.get('delete_requested') is not True:
                            raise AssertionError('delete lacks exact persisted instance identity')
                        deleted.append((argv[3], actual['id']))
                    try:
                        return await api(argv)
                    finally:
                        if is_create and argv[3] in api.resources['instance']:
                            vm = api.resources['instance'][argv[3]]
                            disk = api.resources['disk'][argv[3]]
                            vm['id'] = str(200 + index)
                            vm['networkInterfaces'][0]['networkIP'] = '10.0.0.' + str(index + 2)
                            vm['networkInterfaces'][1]['networkIP'] = '10.1.0.' + str(index + 2)
                            disk['id'] = str(300 + index)
                            disk['sourceImageId'] = '42'
                            if failure == 'lost-partial-create' and index == 2:
                                disk['sourceImage'] = 'projects/mysten-research/global/images/incorrect'

                with patch.object(manual, '_admit_package', return_value=(receipt, frozen)), \
                     patch.object(manual, '_qualify_observer', return_value={}), \
                     patch.object(manual, '_check_snapshot'), \
                     patch.object(manual.gcp_manual_preflight, 'permission_preflight'), \
                     patch.object(manual.gcp_manual_preflight, 'quota_preflight', new_callable=AsyncMock, return_value=QUOTAS), \
                     patch.object(manual.gcp_manual_preflight, 'infrastructure_preflight', new_callable=AsyncMock,
                                  return_value={'id': '42', 'status': 'READY', 'selfLink': 'https://example/' + image,
                                            'description': TRACE_IMAGE_DESCRIPTION}), \
                     patch.object(manual.gcp_budget, 'reserve', return_value={}), \
                     patch.object(manual.qualify, 'fleet_startup_script', return_value='script'), \
                     patch.object(manual, '_suite', new_callable=AsyncMock) as suite:
                    with self.assertRaises(Exception):
                        await manual.run(CONFIG, package_dir=package_dir, revision=revision,
                                         spec=manual.REVIEWED_SPEC, wheels=[{'path': str(wheel), 'sha256': wheel_sha}],
                                         base_image=image, base_image_id='42', rdma_device='irdma0',
                                         output=root / 'out', execute=execute, artifacts=store, surcharge_cents=0)
                parent_state = json.loads(state_path.read_text())
                fleet = parent_state['children']['fleet']
                creates = [item for item in api.mutations if item[:2] == ('instance', 'create')]
                self.assertEqual(len(creates), 3 if failure == 'lost-partial-create' else 6)
                self.assertLessEqual(len(creates), 6)
                self.assertEqual(set(parent_state['children']), {'fleet'})
                self.assertEqual(reads[0], reads[1])
                self.assertEqual(set(deleted), {(rec['name'], rec['id']) for rec in fleet['instances']})
                self.assertTrue(all(rec['deleted'] and rec['disk_deleted'] for rec in fleet['instances']))
                self.assertTrue(fleet['policy']['deleted'])
                self.assertTrue(parent_state['cleanup_verified'])
                self.assertIsNone(gcp_lease.read(store))
                suite.assert_not_awaited()

    async def test_complete_campaign_uses_real_receipt_runtime_and_mailbox_admission(self):
        """Model transport/guests only; exercise production orchestration validators."""
        import gcp_image
        import gcp_lease
        from unittest.mock import AsyncMock

        revision, source, manifest = 'a' * 40, 'b' * 64, 'c' * 64
        expected_cases = len(manual.workflow_input.cloud_campaign.make_matrix(
            {k: v for k, v in manual.REVIEWED_SPEC.items() if k != 'suite'}))
        base_image = 'projects/mysten-research/global/images/base-image'
        captured = {'path': base_image, 'id': '42'}
        definitions = {'GLIBC': ['2.34'], 'GLIBCXX': [], 'CXXABI': [], 'OPENSSL': []}
        abi = {'needed': ['libfabric.so.1'], 'version_requirements': definitions}
        events, states = [], {}

        def proof(own, peer):
            fabric = '/lib/libfabric.so.1'
            resolved = {
                fabric: {'identity': {'sha256': 'a' * 64}, 'soname': 'libfabric.so.1',
                         'version_definitions': definitions},
                '/lib/libfdb_c.so': {'identity': {'sha256': 'a' * 64}, 'soname': 'libfdb_c.so',
                                     'version_definitions': definitions}}
            linkage = {'ldd': 'libfabric.so.1 => /lib/libfabric.so.1', 'resolved': resolved}
            latency = ('rdma_cm QPs : ON\n#bytes #iterations t_min t_max t_typical t_avg t_stdev p99 p999\n'
                       '1024 1000 7.65 11.12 7.72 7.75 0.12 8.00 11.12')
            peer_ip = peer['rdma_ip']
            value = 'f' * 32
            return {'kind': 'guest-diagnostic', 'image': captured, 'recipes': gcp_image.recipe_hashes(),
                    'instance_id': own['id'], 'peer_instance_id': peer['id'],
                    'service_account': CONFIG['service_account'], 'rdma_device': 'irdma0',
                    'scratch_devices': {'local-ssd-0': '/dev/nvme0n1'},
                    'local_rdma': own['rdma_ip'], 'peer': peer_ip,
                    'outputs': {'io_uring': 'io_uring_setup(2) succeeded',
                        'guest_runtime': {'executable': '/opt/tidehunter-python/bin/python3',
                            'python': '3.11.13', 'yaml': '6.0.2', 'nofile_soft': 1024, 'nofile_hard': 524288},
                        'memlock': {'soft': 'infinity', 'hard': 'infinity', 'docker': 'infinity'},
                        'io_uring_workload': {'jobs': [{'error': 0, 'read': {'io_bytes': 4096}}]},
                        'nvme_ioctl': {'local-ssd-0': 'NVMe Identify Controller'},
                        'package': {'manifest_sha256': manifest, 'runtime_checked': True, 'abi': abi,
                            'fabric_library': fabric, 'linkage': linkage,
                            'valkey_runtime_linkage': {'valkey-server': linkage, 'valkey-cli': linkage, 'valkey-benchmark': linkage}},
                        'libfabric_sha256': 'a' * 64, 'fi_info_fabric': fabric,
                        'fi_info_ldd': 'libfabric.so.1 => /lib/libfabric.so.1', 'libfabric_api_version': 65541,
                        'kernel': '6.12', 'installed_rpms': ['kmod-idpf-irdma-0:1-1.x86_64'],
                        'libfabric_version': 'fi_info: 2.6.0',
                        'providers': {'verbs': 'provider: verbs;ofi_rxm', 'tcp': 'provider: tcp;ofi_rxm'},
                        'rdma_links': 'link irdma0/1 state ACTIVE',
                        'nvme_modules': {name: 'filename: module' for name in
                            ('irdma', 'idpf', 'rdma_cm', 'nvme', 'nvmet', 'nvme_fabrics', 'nvme_rdma', 'nvmet_rdma', 'nvme_tcp', 'nvmet_tcp')},
                        'openssl': 'OpenSSL 3.2', 'python': '3.12.0',
                        'containers': {ref: [{'RepoDigests': [ref]}] for ref in gcp_image.required_containers()},
                        'rdma_commands': {op: ['ib_' + op + '_lat', '-R', '-d', 'irdma0', '-p', port,
                                               '-s', '1024', '-n', '1000', peer_ip]
                                          for op, port in (('read', '18515'), ('send', '18516'))},
                        'rdma_read': latency, 'rdma_send': latency,
                        'valkey': {'endpoint': peer_ip + ':6380', 'value': value,
                                   'get': value, 'set': 'OK', 'del': '1'}}}

        class GuestStore(Store):
            def put(self, key, data, **kwargs):
                result = super().put(key, data, **kwargs)
                if key.endswith('/gate.json'):
                    run_id = key.split('/')[1]
                    state = states[run_id]
                    name = key.split('/')[-2]
                    gate = json.loads(data)
                    events.append(('gate', run_id, name))
                    self.assert_gate(state, name, gate)
                    identity = {'run_id': run_id, 'source_sha256': source,
                                'manifest_sha256': manifest, 'deadline_utc': state['deadline']}
                    prefix = 'runs/' + run_id + '/qualification/'
                    raw = self.get('runs/' + run_id + '/preparation.json')
                    preparation = json.loads(raw)
                    own_index = next(i for i, x in enumerate(state['instances']) if x['name'] == name)
                    own = state['instances'][own_index]['fleet']
                    identity.update(instance_name=name, instance_id=own['id'])
                    diag = {'kind': 'bake-software-diagnostic', 'source_sha256': source,
                            'manifest_sha256': manifest, 'preparation_sha256': hashlib.sha256(raw).hexdigest(),
                            'wheel_sha256': preparation['wheels'][0]['sha256']}
                    super().put(prefix + name + '/preparation.json',
                                json.dumps({**identity, 'complete': True, 'proof': diag}).encode(), if_generation_match=0)
                    if own_index < 2:
                        peer = state['instances'][1 - own_index]['fleet']
                        super().put(prefix + name + '/diagnostic.json', json.dumps(proof(own, peer)).encode(), if_generation_match=0)
                    super().put(prefix + name + '/status.json',
                                json.dumps({**identity, 'complete': True, 'cleanup_complete': True,
                                            'pair': own_index < 2}).encode(), if_generation_match=0)
                if key.endswith('/runtime.json'):
                    runtime = json.loads(data)
                    state = states[runtime['run_id']]
                    if [host['id'] for host in runtime['fleet']] != [record['id'] for record in state['instances']]:
                        raise AssertionError('suite fleet differs from prepared and qualified instances')
                    if len(state.get('preparation_evidence', [])) != 6 or len(state.get('cleanup_evidence', [])) != 6:
                        raise AssertionError('suite runtime published before all-host qualification')
                    if [host['id'] for host in runtime['live_qualification']['pair_hosts']] != [
                            state['instances'][0]['id'], state['instances'][1]['id']]:
                        raise AssertionError('physical pair differs from suite fleet')
                    for host in runtime['fleet']:
                        super().put(f'runs/{runtime["run_id"]}/qualification/{host["name"]}/worker-ready.json',
                                    json.dumps({'run_id': runtime['run_id'], 'source_sha256': runtime['source_sha256'],
                                                'manifest_sha256': runtime['package']['manifest_sha256'],
                                                'deadline_utc': runtime['deadline_utc'], 'instance_name': host['name'],
                                                'instance_id': str(host['id']), 'complete': True}).encode(),
                                    if_generation_match=0)
                if '/mailbox/' in key and '/requests/block-sizes-' in key:
                    request = json.loads(data)
                    operation = request['operation_id']
                    events.append(('mailbox', operation))
                    response = {'request_sha256': hashlib.sha256(data).hexdigest(),
                                'instance_id': request['instance_id'], 'operation_id': operation,
                                'source_sha256': source, 'exit_code': 0, 'stderr': '',
                                'stdout': 'device\tnvme0n1\tpcie\t4096\t4096\t4096\t0\t1024\t'
                                          'Local SSD\tfw\n'}
                    super().put(key.replace('/requests/', '/responses/'), json.dumps(response).encode(),
                                if_generation_match=0)
                if '/mailbox/' in key and '/requests/headroom-' in key:
                    request = json.loads(data)
                    operation = request['operation_id']
                    events.append(('mailbox', operation))
                    if operation.startswith('headroom-probe-'):
                        body = {'admitted': True, 'connected': 225, 'cleanup_complete': True,
                                'teardown_started_unix': time.time(), 'samples': []}
                    else:
                        body = {'clean': True}
                    response = {'request_sha256': hashlib.sha256(data).hexdigest(),
                                'instance_id': request['instance_id'], 'operation_id': operation,
                                'source_sha256': source, 'exit_code': 0, 'stderr': '',
                                'stdout': json.dumps(body)}
                    super().put(key.replace('/requests/', '/responses/'), json.dumps(response).encode(),
                                if_generation_match=0)
                if '/mailbox/' in key and key.endswith('/requests/campaign.json'):
                    events.append(('mailbox', 'campaign'))
                    request = json.loads(data)
                    response = {'request_sha256': hashlib.sha256(data).hexdigest(),
                                'instance_id': request['instance_id'], 'operation_id': 'campaign',
                                'source_sha256': source, 'exit_code': 0, 'stderr': '',
                                'stdout': '/mnt/checkpoint-cells/r01/deployment/external-manifest.json\n{\n  "verified": true\n}\n' + json.dumps({'kv': {'complete': True, 'planned_cases': expected_cases,
                                                             'completed_cases': expected_cases,
                                                             'native_valkey_reproduction': {
                                                                 'complete': True, 'planned_cases': 4, 'completed_cases': 4,
                                                                 'cases': [{'profile': p, 'transport': t, 'complete': True,
                                                                            'owned_server_stopped': True}
                                                                           for p in manual.REVIEWED_SPEC['valkey_reproduction_profiles']
                                                                           for t in ('tcp', 'rdma')]}}})}
                    prefix = request['run_id'] + '/results/'
                    archive_data, inventory_data = b'controller archive', b'{}'
                    super().put(prefix + 'controller.tar.gz', archive_data, if_generation_match=0)
                    inventory_meta = super().put(prefix + 'controller-inventory.json', inventory_data, if_generation_match=0)
                    export = {'schema_version': 2, 'status': 'completed', 'source_sha256': source,
                              'binary_blake2b512': 'e' * 128,
                              'key': prefix + 'controller.tar.gz', 'bytes': len(archive_data),
                              'sha256': hashlib.sha256(archive_data).hexdigest(),
                              'inventory': {'key': prefix + 'controller-inventory.json',
                                            'bytes': len(inventory_data),
                                            'sha256': hashlib.sha256(inventory_data).hexdigest(),
                                            'generation': inventory_meta['generation']}}
                    super().put(prefix + 'receipt.json', json.dumps(export).encode(), if_generation_match=0)
                    super().put(key.replace('/requests/', '/responses/'), json.dumps(response).encode(), if_generation_match=0)
                return result

            def assert_gate(self, state, name, gate):
                if not state.get('guest_admitted') or not state.get('image_admitted'):
                    raise AssertionError('gate released before guest and image admission')
                record = next(x for x in state['instances'] if x['name'] == name)
                if gate['instance_id'] != record['id'] or hashlib.sha256(gate['script'].encode()).hexdigest() != gate['sha256']:
                    raise AssertionError('unbound gate')

        class SimulatedCompute:
            counter = 0

            def __init__(self, config, state, state_path, execute):
                self.state, self.state_path = state, state_path
                states[state['run_id']] = state

            async def create_policy(self):
                self.state['policy'] = {'name': self.state['run_id'] + '-placement', 'id': '999'}
                gcp_campaign.save(self.state_path, self.state)

            async def create_vm(self, index, image, deadline, startup):
                SimulatedCompute.counter += 1
                identifier = str(100 + SimulatedCompute.counter)
                name = self.state['run_id'] + '-' + str(index)
                fleet = {'index': index, 'role': 'coordinator' if index == 0 else 'owner',
                         'name': name, 'id': identifier, 'zone': 'us-central1-a',
                         'internal_ip': '10.1.0.' + str(SimulatedCompute.counter),
                         'rdma_ip': '10.2.0.' + str(SimulatedCompute.counter)}
                rec = {'name': name, 'id': identifier, 'disk_id': str(1000 + SimulatedCompute.counter),
                       'disk_token': format(SimulatedCompute.counter, '032x'), 'fleet': fleet,
                       'source_image': image, 'source_image_id': '42' if image == base_image else captured['id']}
                self.state['instances'].append(rec)
                gcp_campaign.save(self.state_path, self.state)
                return fleet

            async def admit_guests(self):
                self.state['guest_admitted'] = True
                return [x['fleet'] for x in self.state['instances']]

            async def _describe(self, kind, name, *, guest=False):
                if kind != 'disk' or not guest:
                    raise AssertionError('boot disk must be guest-described')
                rec = next(x for x in self.state['instances'] if x['name'] == name)
                self.state['image_admitted'] = True
                return {'name': name, 'id': rec['disk_id'], 'sourceImage': rec['source_image'],
                        'sourceImageId': rec['source_image_id'], 'description': json.dumps({
                            'run': self.state['run_id'], 'source': source, 'expiry': self.state['deadline'],
                            'token': rec['disk_token']}, sort_keys=True)}

            async def cleanup(self):
                events.append(('cleanup', self.state['run_id']))



        async def execute(argv):
            return {'id': captured['id'], 'status': 'READY',
                    'selfLink': 'https://www.googleapis.com/compute/v1/' + captured['path']}

        store = GuestStore()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            package_dir = root / 'prepared'
            package_dir.mkdir()
            (package_dir / 'spec.json').write_text(json.dumps(manual.REVIEWED_SPEC))
            archive = root / 'bundle.tar.gz'
            archive.write_bytes(b'sealed archive')
            wheel = root / 'PyYAML-6.0.2-cp311-cp311-manylinux_2_17_x86_64.whl'
            wheel.write_bytes(b'wheel')
            receipt = {'archive_path': str(archive), 'sha256': hashlib.sha256(archive.read_bytes()).hexdigest(),
                       'source_revision': revision, 'source_sha256': source, 'manifest_sha256': manifest,
                       'binary_blake2b512': 'e' * 128, 'abi': abi}
            frozen = {'tree_sha256': 'd' * 64, 'dirty': True}
            with patch.object(manual, '_admit_live_pair'), \
                 patch.object(manual, '_admit_package', return_value=(receipt, frozen)), \
                 patch.object(manual, '_qualify_observer', return_value={}), \
                 patch.object(manual, '_check_snapshot'), \
                 patch.object(manual.gcp_manual_preflight, 'permission_preflight'), \
                 patch.object(manual.gcp_manual_preflight, 'quota_preflight', new_callable=AsyncMock, return_value=QUOTAS), \
                 patch.object(manual.gcp_manual_preflight, 'infrastructure_preflight', new_callable=AsyncMock,
                              return_value={'id': '42', 'status': 'READY',
                                  'selfLink': 'https://www.googleapis.com/compute/v1/' + base_image,
                                  'description': TRACE_IMAGE_DESCRIPTION}), \
                 patch.object(manual.gcp_budget, 'reserve', return_value={}), \
                 patch('gcp_manual_compute.Compute', SimulatedCompute):
                result = await asyncio.wait_for(manual.run(CONFIG, package_dir=package_dir, revision=revision,
                    spec=manual.REVIEWED_SPEC, wheels=[{'path': str(wheel), 'sha256': hashlib.sha256(b'wheel').hexdigest()}],
                    base_image=base_image, base_image_id='42', rdma_device='irdma0',
                    output=root / 'out', execute=execute, artifacts=store, surcharge_cents=0), timeout=30)
            self.assertEqual(set(result['children']), {'fleet'})
            self.assertEqual(len(result['children']['fleet']['instances']), 6)
            self.assertEqual(SimulatedCompute.counter, 6)
            self.assertEqual(sum(event[0] == 'gate' for event in events), 6)
            self.assertEqual(sum(event[0] == 'cleanup' for event in events), 1)
            operations = [event[1] for event in events if event[0] == 'mailbox']
            self.assertLess(operations.index('headroom-probe-0'), operations.index('campaign'))
            self.assertTrue(all(operations.index(f'headroom-cleanup-{i}') < operations.index('campaign')
                                for i in range(1, 6)))
            self.assertEqual(result['terminal']['exit_code'], 0)
            self.assertTrue((root / 'out/results/controller.tar.gz').exists())
            self.assertTrue(json.loads((root / 'out/state.json').read_text())['cleanup_verified'])
            self.assertIsNone(gcp_lease.read(store))




    async def test_qualification_only_stops_after_admitting_the_receipt(self):
        """One fleet qualifies and the receipt is admitted; the suite is optional."""
        from unittest.mock import AsyncMock
        revision, source = 'b' * 40, 'a' * 64
        manifest = 'c' * 64
        image = 'projects/mysten-research/global/images/base-image'
        spec = manual.REVIEWED_SPEC
        store = Store()
        hosts = [{'index': index, 'role': 'coordinator' if index == 0 else 'owner',
                  'name': 'run-' + str(index), 'id': str(500 + index), 'zone': 'us-central1-a',
                  'internal_ip': '10.3.0.' + str(index + 1), 'rdma_ip': '10.4.0.' + str(index + 1)}
                 for index in range(6)]

        class Compute:
            def __init__(self, config, state, state_path, execute):
                self.state, self.path = state, state_path

            async def create_policy(self):
                self.state['policy'] = {'name': self.state['run_id'] + '-placement', 'id': '9'}

            async def create_vm(self, index, boot_image, deadline, startup):
                host = dict(hosts[index], name=self.state['run_id'] + '-' + str(index))
                self.state['instances'].append({'name': host['name'], 'id': host['id'],
                                                'fleet': host, 'startup_sha256': 'e' * 64})
                gcp_campaign.save(self.path, self.state)
                return host

            async def admit_guests(self):
                return [record['fleet'] for record in self.state['instances']]

            async def cleanup(self):
                raise AssertionError('the test never reaches cleanup')

        async def execute(argv):
            return {'id': '42', 'status': 'READY', 'selfLink': 'https://example/' + image}

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            package_dir = root / 'package'
            package_dir.mkdir()
            (package_dir / 'spec.json').write_text(json.dumps(spec))
            archive = root / 'bundle.tar.gz'
            archive.write_bytes(b'sealed')
            wheel = root / 'PyYAML-6.0.2-cp311-cp311-manylinux_2_17_x86_64.whl'
            wheel.write_bytes(b'wheel')
            wheel_sha = hashlib.sha256(b'wheel').hexdigest()
            receipt = {'archive_path': str(archive), 'sha256': hashlib.sha256(b'sealed').hexdigest(),
                       'source_revision': revision, 'source_sha256': source,
                       'manifest_sha256': manifest, 'abi': {}}

            async def status(store_arg, state, name, manifest_arg, *, filename='status.json', host=None):
                if filename == 'status.json':
                    return {'cleanup_complete': True, 'pair': host['index'] < 2,
                            '_reference': {'object': name, 'generation': '1', 'sha256': '2' * 64}}
                return {'proof': {'kind': 'bake-software-diagnostic',
                                  'source_sha256': source, 'manifest_sha256': manifest,
                                  'preparation_sha256': 'e' * 64, 'wheel_sha256': wheel_sha},
                        '_reference': {'object': name, 'generation': '1',
                                       'sha256': '2' * 64}}

            def evidence(store_arg, bucket, state, name, output):
                host = next(item for item in hosts if name.endswith('-' + str(item['index'])))
                peer = hosts[1 - host['index']]
                record = {'instance_id': host['id'], 'peer_instance_id': peer['id'],
                          'local_rdma': host['rdma_ip'], 'peer': peer['rdma_ip']}
                path = Path(output) / (name + '-diagnostic.json')
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(json.dumps(record).encode())
                return {'file': str(path), 'reference': {
                    'bucket': bucket, 'object': 'runs/x/qualification/' + name + '/diagnostic.json',
                    'generation': '1', 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}}

            suite, cleanup = AsyncMock(), AsyncMock()

            def suite_mock(**kwargs):
                return suite

            def cleanup_mock(**kwargs):
                return cleanup

            patches = [
                patch.object(manual, '_admit_package',
                             return_value=(receipt, {'tree_sha256': 'f' * 64, 'dirty': True})),
                patch.object(manual, '_qualify_observer', return_value={}),
                patch.object(manual, '_check_snapshot'),
                patch.object(manual, '_admit_live_pair'),
                patch.object(manual, '_admit_boot_images', new_callable=AsyncMock),
                patch.object(manual, '_stage',
                             return_value=({'manifest_sha256': manifest}, 'e' * 64)),
                patch.object(manual, '_wait_status', side_effect=status),
                patch.object(manual, '_evidence', side_effect=evidence),
                patch.object(manual, '_suite', new_callable=suite_mock),
                patch.object(manual, '_cleanup_joined', new_callable=cleanup_mock),
                patch.object(manual, '_collect_qualification'),
                patch.object(manual, '_collect'),
                patch.object(manual.gcp_manual_preflight, 'permission_preflight'),
                patch.object(manual.gcp_manual_preflight, 'quota_preflight',
                             new_callable=AsyncMock, return_value=QUOTAS),
                patch.object(manual.gcp_manual_preflight, 'infrastructure_preflight',
                             new_callable=AsyncMock,
                             return_value={'id': '42', 'status': 'READY',
                                           'selfLink': 'https://example/' + image,
                                           'description': TRACE_IMAGE_DESCRIPTION}),
                patch.object(manual.gcp_budget, 'reserve', return_value={}),
                patch.object(manual.gcp_image_receipt, 'make_receipt', return_value={
                    'schema_version': 1, 'image': {'path': image, 'id': '42'},
                    'runtime_sha256': manifest, 'service_account': CONFIG['service_account'],
                    'evidence': [], 'recipes': {}}),
                patch.object(manual.gcp_image, 'admit_image', return_value={'_records': []}),
                patch.object(manual.gcp_image, 'admit_nvme_transports'),
                patch.object(manual.gcp_image, 'admit_abi'),
                patch('gcp_manual_compute.Compute', Compute),
            ]
            with ExitStack() as stack:
                for item in patches:
                    stack.enter_context(item)
                result = await manual.run(CONFIG, package_dir=package_dir, revision=revision,
                                          spec=spec,
                                          wheels=[{'path': str(wheel), 'sha256': wheel_sha}],
                                          base_image=image, base_image_id='42',
                                          rdma_device='irdma0', output=root / 'out',
                                          execute=execute, artifacts=store, surcharge_cents=0,
                                          qualification_only=True)
            suite.assert_not_awaited()
            cleanup.assert_awaited_once()   # the fleet is still torn down and released
            suite.assert_not_awaited()
            cleanup.assert_awaited_once()   # the fleet is still torn down and released
            self.assertTrue(result['qualification_only'])
            self.assertIsNone(result['terminal'])
            key = result['image_qualification']['object']
            self.assertRegex(key, r'^runs/bench-[0-9a-f]{16}/qualification/image-receipt\.json$')
            self.assertEqual(store.head(key)['generation'],
                             result['image_qualification']['generation'])
            self.assertTrue((root / 'out/image-receipt.json').is_file())
            state = json.loads((root / 'out/state.json').read_text())
            self.assertEqual(state['phase'], 'qualified')
            self.assertEqual(state['children']['fleet']['qualification_receipt'],
                             {**result['image_qualification'],
                              'bucket': CONFIG['bucket']})
            # Qualification-only admits the reviewed one-hour window, not the
            # four-hour suite reservation.
            window = gcp_campaign.parse_time(state['deadline']).timestamp() - time.time()
            self.assertLessEqual(window, manual.QUALIFICATION_SECONDS + 5)
            self.assertGreater(window, manual.QUALIFICATION_SECONDS - 120)
            self.assertEqual(manual.QUALIFICATION_SECONDS, 3600)


    async def test_verified_fleet_teardown_records_measured_spend(self):
        import gcp_budget
        import gcp_lease
        store, state = Store(), parent()
        child_run = 'bench-' + '2' * 16
        state['budget'] = {'ceiling_cents': 1000}
        state['children']['fleet'] = {
            'run_id': child_run, 'host_count': 2, 'instances': [
                {'name': child_run + '-0', 'deleted': True, 'disk_deleted': True,
                 'created_utc': '2026-12-13T06:00:00Z',
                 'deleted_utc': '2026-12-13T06:10:00Z'},
                {'name': child_run + '-1', 'deleted': True, 'disk_deleted': True,
                 'created_utc': '2026-12-13T06:00:00Z',
                 'deleted_utc': '2026-12-13T06:05:00Z'}]}

        class FleetCompute:
            def __init__(self, config, child, path, execute):
                self.child = child

            async def cleanup(self):
                return {'errors': []}

        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store,
                                          state['run_id'])
            gcp_campaign.save(path, state)
            lease, _ = gcp_lease.acquire(store, state)
            state['lease_token'] = lease['token']
            gcp_campaign.save(path, state)
            with patch('gcp_manual_compute.Compute', FleetCompute), \
                    patch.object(manual, '_collect_kernel_logs', return_value=None), \
                    patch.object(manual, '_cleanup_live_capsules', return_value=None):
                await manual._cleanup(CONFIG, state, path, store, AsyncMock())
        spend = json.loads(store.get('budget/spend/' + state['run_id'] + '/fleet.json'))
        self.assertEqual(spend['host_seconds'], 900)
        self.assertEqual(spend['hosts'], 2)
        self.assertEqual(spend['estimated_cents'], gcp_budget.lifetime_cents(900))
        self.assertEqual(spend['ceiling_cents'], 1000)
        self.assertEqual(state['children']['fleet']['budget_spend']['host_seconds'], 900)
        self.assertTrue(state['cleanup_verified'])

    async def test_empty_fleet_teardown_is_refused(self):
        store, state = Store(), parent()
        state['budget'] = {'ceiling_cents': 1000}
        child = {'run_id': 'bench-' + '4' * 16, 'host_count': 0, 'instances': []}
        with self.assertRaisesRegex(ValueError, 'no instance records'):
            manual._record_verified_spend(store, state, child)
        self.assertFalse(any(key.startswith('budget/spend/') for key in store.objects))

    async def test_teardown_without_instance_times_keeps_the_reservation(self):
        import gcp_lease
        store, state = Store(), parent()
        child_run = 'bench-' + '3' * 16
        state['budget'] = {'ceiling_cents': 1000}
        state['children']['fleet'] = {
            'run_id': child_run, 'host_count': 1, 'instances': [
                {'name': child_run + '-0', 'deleted': True, 'disk_deleted': True}]}

        class FleetCompute:
            def __init__(self, config, child, path, execute):
                self.child = child

            async def cleanup(self):
                return {'errors': []}

        with tempfile.TemporaryDirectory() as tmp:
            path = gcp_campaign.StateFile(Path(tmp) / 'state.json', store,
                                          state['run_id'])
            gcp_campaign.save(path, state)
            lease, _ = gcp_lease.acquire(store, state)
            state['lease_token'] = lease['token']
            gcp_campaign.save(path, state)
            with patch('gcp_manual_compute.Compute', FleetCompute), \
                    patch.object(manual, '_collect_kernel_logs', return_value=None), \
                    patch.object(manual, '_cleanup_live_capsules', return_value=None):
                await manual._cleanup(CONFIG, state, path, store, AsyncMock())
        self.assertNotIn('budget_spend', state['children']['fleet'])
        self.assertIn('verified', state['children']['fleet']['budget_spend_error'])
        self.assertFalse(any(key.startswith('budget/spend/') for key in store.objects))


class ReviewedKvMatrixRegressionTests(unittest.TestCase):
    def test_reviewed_matrix_geometry(self):
        cases = (
            ('nvmeof_parallel_writes', 44),
            ('nvmeof_f6', 42),
            ('nvmeof_f6b', 58),
            ('nvmeof_f8', 36),
            ('nvmeof_reads_geometry', 72),
            ('nvmeof_reads_geometry_rest', 20),
            ('nvmeof_reads_geometry_rest2', 18),
        )
        for name, count in cases:
            with self.subTest(selection=name):
                spec = manual.REVIEWED_SPECS[name]
                self.assertEqual(spec['job_count'], count)
                jobs = manual._reviewed_jobs(spec)
                self.assertEqual(len(jobs), count)
                if name == 'nvmeof_parallel_writes':
                    self.assertEqual({group: sum(job['group'] == group for job in jobs)
                                      for group in ('G23W', 'G23X', 'G23N')},
                                     {'G23W': 32, 'G23X': 6, 'G23N': 6})
                if name in ('nvmeof_f6', 'nvmeof_f6b', 'nvmeof_f8'):
                    self.assertEqual(spec['machine_type'], 'z4m-highmem-16')
                if name == 'nvmeof_f6b':
                    with self.assertRaises(ValueError):
                        manual._reviewed_jobs({**spec, 'machine_type': 'z4m-highmem-32'})
                if name == 'nvmeof_f8':
                    self.assertNotIn('live_leased_sync', spec)
                    self.assertNotIn('live_leased_flush_min_frame_bytes', spec)

    def test_reviewed_spec_has_no_durability_tier(self):
        self.assertNotIn('durability_tier', manual.REVIEWED_SPEC)


class FiveOwnerCampaignTest(unittest.TestCase):
    OPS = {"point-mixed": 8192, "read-concurrent": 8192, "write-concurrent": 4096,
           "read-many32": 2048, "write-batch32": 2048, "offered-1000": 8000,
           "offered-10000": 80000, "offered-50000": 400000, "zipf-read": 8192,
           "cold-os-large": 4096}

    @staticmethod
    def budget(spent):
        return {'weekly_limit_cents': 319300, 'campaign': {
            'cap_usd': 500.0, 'spent_usd': spent, 'hosts': 3,
            'nanodollars_per_host_hour': 3287109973,
            'ceiling_numer': 14500, 'ceiling_denom': 11834}}

    def test_probe_series_never_arm_the_per_flight_read_profile(self):
        """A one-variable probe measures the engine, not the ~56 us traced call."""
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        probes = [job for job in jobs if job.get("series_suffix")]
        self.assertEqual(len(probes), 44)
        diagnostics = [job for job in probes if job.get("diagnostic") == "read_profile"]
        self.assertEqual({job["read_profile"] for job in diagnostics}, {4096})
        self.assertEqual({job["case_id"].rsplit("-diag-", 1)[1] for job in diagnostics},
                         {"c1", "c16"})
        for job in probes:
            if job.get("diagnostic") is not None:
                continue
            self.assertEqual(job.get("read_profile"), "off", job["case_id"])
        # The historical cells keep their unarmed configuration, so their p99
        # stays comparable with past campaigns.
        historical = [job for job in jobs if not job.get("series_suffix")]
        self.assertTrue(historical)
        self.assertTrue(all("read_profile" not in job for job in historical))
        twin = manual._reviewed_jobs(manual.native_twin_spec())
        self.assertTrue(all(job.get("read_profile") == "off"
                            for job in twin if job.get("series_suffix")))
        self.assertTrue(all("read_profile" not in job
                            for job in twin if not job.get("series_suffix")))

    def test_probe_config_states_the_profile_limit_and_history_does_not(self):
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        probe = next(job for job in jobs if job.get('series_suffix')
                     and job.get('diagnostic') is None)
        config = manual.workflow_input.cloud_campaign.make_run_config(
            probe, Path('/tmp/profile-off'), {'path': '/tmp/profile-off'}, None)
        self.assertEqual(config["diagnostics"], {"read_profile_limit": 0})
        historical = next(job for job in jobs if job.get("series_suffix") is None
                          and job["value_size"] == 8192
                          and job["profile"] == "read-concurrent" and job["cohort"] == "primary_rf1")
        config = manual.workflow_input.cloud_campaign.make_run_config(
            historical, Path('/tmp/profile-default'), {'path': '/tmp/profile-default'}, None)
        self.assertNotIn("diagnostics", config)

    def test_capacity_ladder_steps_declare_their_operation(self):
        """A ladder step is explicit data, not a name-parsed case id."""
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        ladder = [job for job in jobs if '-cap-' in job['case_id']]
        self.assertEqual(len(ladder), 4)
        for job in ladder:
            suffix = job['case_id'].split('-cap-')[1]
            expected = 'read' if suffix.startswith('read-') else 'write'
            self.assertEqual(job['capacity_step'], {'operation': expected},
                             job['case_id'])
            self.assertEqual(job['offered_ops_per_second'] * 10,
                             job['measurement_operations'], job['case_id'])
        self.assertEqual({job['capacity_step']['operation'] for job in ladder}, {'read'})
        # The native twin mirrors every step, including its operation.
        twin = manual._reviewed_jobs(manual.native_twin_spec())
        twins = [job for job in twin if '-cap-' in job['case_id']]
        self.assertEqual(len(twins), 4)
        self.assertEqual({job['capacity_step']['operation'] for job in twins}, {'read'})

    def test_capacity_step_reaches_the_run_config(self):
        job = next(job for job in manual._reviewed_jobs(manual.two_tier_spec())
                   if '-cap-read-' in job['case_id'])
        config = manual.workflow_input.cloud_campaign.make_run_config(
            job, Path('/tmp/capacity-step'), {'path': '/tmp/capacity-step'}, None)
        self.assertEqual(config['workload']['capacity_step'], {'operation': 'read'})
        self.assertEqual(config['execution']['mode'], 'open_loop')
        self.assertEqual(config['execution']['offered_ops_per_second'],
                         job['offered_ops_per_second'])

    def test_floors_are_in_the_shared_builder_and_the_controller(self):
        """Planner, controller and reviewed matrix carry the same floor cells."""
        import cloud_controller
        spec = {key: value for key, value in manual.two_tier_spec().items()
                if key not in ('suite', 'reservation_hours')}
        planned = manual.workflow_input.cloud_campaign.make_matrix(spec)
        reviewed = manual._reviewed_jobs(manual.two_tier_spec())
        run = cloud_controller.controller_matrix(spec)
        for jobs in (planned, run):
            self.assertEqual([job['case_id'] for job in jobs],
                             [job['case_id'] for job in reviewed])
            self.assertEqual(manual._digest(manual._json(jobs)),
                             manual.TWO_TIER_MATRIX_SHA256)
            self.assertEqual(len([job for job in jobs if 'case_kind' in job]), 7)
        twin = manual._reviewed_jobs(manual.native_twin_spec())
        twin_run = cloud_controller.controller_matrix(
            {key: value for key, value in manual.native_twin_spec().items()
             if key != 'suite'})
        self.assertEqual([job['case_id'] for job in twin_run],
                         [job['case_id'] for job in twin])
        self.assertEqual(manual._digest(manual._json(twin_run)),
                         manual.NATIVE_TWIN_LAUNCH_SHA256)
        self.assertEqual(len([job for job in twin_run if 'case_kind' in job]), 2)

    def test_every_live_cell_admits_its_engine_recovery_bound(self):
        cloud = manual.workflow_input.cloud_campaign
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        # The builder itself runs the guard; assert it passes on the real matrix.
        cloud.admit_live_inflight(jobs)
        admitted = cloud.admitted_group_batch_bytes()
        batch = [job for job in jobs if 'sui-checkpoint-batch256' in job['case_id']]
        self.assertEqual(len(batch), 8)
        for job in batch:
            self.assertEqual(job['batch_limits']['max_encoded_bytes'], admitted, job['case_id'])
            self.assertEqual(job['batch_limits']['max_operations'], 65536)
            # The corrected limits need fewer requests than the engine default,
            # so the cell carries no redundant override.
            self.assertNotIn('live_max_inflight_requests', job, job['case_id'])
            self.assertLessEqual(
                cloud.required_live_inflight_requests(job['batch_limits']),
                cloud.DEFAULT_LIVE_MAX_INFLIGHT_REQUESTS)
            self.assertGreaterEqual(
                cloud.live_inflight_bytes(cloud.DEFAULT_LIVE_MAX_INFLIGHT_REQUESTS),
                cloud.live_inflight_requirement(job['batch_limits']))

    def test_write_diagnostic_cells_arm_the_stage_profile_without_trace(self):
        import cloud_controller
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        cells = [job for job in jobs if 'write-diag' in job['case_id']]
        self.assertEqual(len(cells), 3)
        self.assertEqual({job['value_size'] for job in cells}, {64, 1024, 65536})
        for job in cells:
            self.assertEqual(job['write_profile_limit'], 2048, job['case_id'])
            self.assertNotIn('diagnostics', job, job['case_id'])
            self.assertEqual((job['durability_tier'], job['caller_dispatch'],
                              job['client_shards'], job['concurrency']),
                             ('native', True, 16, 16))
            self.assertFalse(cloud_controller.requests_cold_trace(job), job['case_id'])
        twin = manual._reviewed_jobs(manual.native_twin_spec())
        self.assertEqual(len([job for job in twin if 'write-diag' in job['case_id']]), 3)

    def test_guard_rejects_a_batch_above_the_prepared_group_cap(self):
        cloud = manual.workflow_input.cloud_campaign
        job = {'case_id': 'candidate', 'backend': 'tidehunter_nvme_rdma',
               'nvmeof_route': 'live',
               'batch_limits': {'max_operations': 65536, 'max_encoded_bytes': 8 * 1024**2}}
        with self.assertRaisesRegex(ValueError, 'does not fit the prepared group bound'):
            cloud.admit_live_inflight([job])
        admitted = cloud.admitted_group_batch_bytes()
        self.assertEqual(admitted, 4 * 1024**2 - 32)
        job['batch_limits']['max_encoded_bytes'] = admitted
        cloud.admit_live_inflight([job])
        job['live_max_inflight_requests'] = 1
        with self.assertRaisesRegex(ValueError, 'recovery/write requirement'):
            cloud.admit_live_inflight([job])
        job['live_max_inflight_requests'] = cloud.required_live_inflight_requests(
            job['batch_limits'])
        self.assertEqual(cloud.admit_live_inflight([job]), [job])

    def test_reviewed_two_tier_matrix_is_exactly_the_reviewed_cells(self):
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        self.assertEqual(len(jobs), manual.TWO_TIER_CELLS)
        digest = hashlib.sha256(json.dumps(jobs, sort_keys=True,
                                 separators=(',', ':')).encode()).hexdigest()
        self.assertEqual(digest, manual.TWO_TIER_MATRIX_SHA256)
        self.assertEqual(len({job['case_id'] for job in jobs}), 108)
        self.assertTrue(all(job['case_id'].startswith('5o-') for job in jobs))
        self.assertEqual(Counter(job['durability_tier'] for job in jobs),
                         {'synchronous': 32, 'native': 76})
        self.assertEqual(Counter(job['cache'] for job in jobs if 'case_kind' not in job), {'off': 101})
        for job in jobs:
            self.assertEqual(job['coordinator_cache_bytes'], 0)
            self.assertNotIn('value_cache_size', job)
        self.assertIn('5o-0310-tidehunter_nvme_rdma-1024-point-mixed-primary_rf1-'
                      'synchronous-r0-legacy-presence', [job['case_id'] for job in jobs])
        self.assertEqual(len([job for job in jobs if job['profile'] == 'write-batch32']), 10)
        self.assertEqual(len([job for job in jobs if job['profile'] == 'cold-os-large']), 0)
        probes = [job for job in jobs if 'live_io_queues' in job]
        self.assertEqual(len(probes), 4)
        self.assertEqual([(job['profile'], job['value_size'], job['concurrency'],
                           job['durability_tier'], job['cohort'], job['live_io_queues'])
                          for job in probes],
                         [('read-concurrent', 8192, 16, 'native', 'primary_rf1', 8),
                          ('read-concurrent', 8192, 16, 'native', 'primary_rf1', 16),
                          ('read-many32', 8192, 16, 'native', 'primary_rf1', 8),
                          ('read-many32', 8192, 16, 'native', 'primary_rf1', 16)])
        for probe in probes:
            source = next(job for job in jobs if job['repeat'] == 0
                          and 'live_io_queues' not in job
                          and (job['profile'], job['value_size'], job['concurrency'],
                               job['durability_tier'], job['cohort'])
                          == (probe['profile'], probe['value_size'], probe['concurrency'],
                              probe['durability_tier'], probe['cohort']))
            self.assertEqual(probe['case_id'],
                             source['case_id'] + f"-q{probe['live_io_queues']}")
            self.assertEqual({key: value for key, value in probe.items()
                              if key not in ('case_id', 'live_io_queues')},
                             {key: value for key, value in source.items()
                              if key not in ('case_id', 'live_io_queues')})

    def test_synchronous_pure_read_cells_are_dropped(self):
        # Every read kind counts, including a get_many-only batch read: no
        # mutation-free cell may keep a synchronous copy, and each surviving pure
        # read carries the tier-independent label.
        kept = [job for job in manual._reviewed_jobs(manual.two_tier_spec())
                if 'case_kind' not in job]
        cloud = manual.workflow_input.cloud_campaign
        spec = {key: value for key, value in manual.TWO_TIER_SPEC.items()
                if key not in ('suite', 'drop_synchronous_reads')}
        spec['max_cases'] = 2000
        undropped = [job for job in cloud.make_matrix(spec) if 'case_kind' not in job]
        kept_ids = {job['case_id'] for job in kept}
        dropped = [job for job in undropped if job['case_id'] not in kept_ids]
        pure_sync = [job for job in undropped if job['durability_tier'] == 'synchronous'
                     and cloud._pure_read(job)
                     and job.get('keep_synchronous_tier') is not True]
        self.assertEqual(len(dropped), 13)
        self.assertEqual({job['case_id'] for job in dropped},
                         {job['case_id'] for job in pure_sync})
        self.assertIn('read-many32', {job['profile'] for job in dropped})
        # The dispatch series asked for both tiers explicitly, so its two pure
        # synchronous read copies survive with the tier-independent label.
        surviving = [job for job in kept if job['durability_tier'] == 'synchronous'
                     and cloud._pure_read(job)]
        self.assertEqual({job['series_suffix'] for job in surviving},
                         {'dispatch-read-1024-c16', 'dispatch-read-65536-c16'})
        self.assertTrue(all(job.get('keep_synchronous_tier') is True for job in surviving))
        self.assertTrue(all(job['read_tier_independent']
                            for job in kept if cloud._pure_read(job)))

    def test_launch_matrix_is_the_source_without_the_cold_cell(self):
        source = manual.workflow_input.cloud_campaign.make_matrix(
            {key: value for key, value in manual.TWO_TIER_SOURCE_SPEC.items()
             if key != 'suite'})
        cold = [job for job in source if job['cohort'] == 'cold_os_cache']
        self.assertEqual(len(source), 109)
        # The cold cell is a pure read, so its synchronous copy is dropped with the
        # other read copies and only the native-tier cold cell remains.
        self.assertEqual(len(cold), 1)
        launch = manual._reviewed_jobs(manual.two_tier_spec())
        kv = [job for job in launch if 'case_kind' not in job]
        self.assertEqual(kv, [job for job in source
                              if job['cohort'] != 'cold_os_cache' and 'case_kind' not in job])
        floors = [job for job in launch if 'case_kind' in job]
        self.assertEqual(len(floors), 7)
        self.assertTrue(all(job['case_id'].startswith('5o-floor-') for job in floors))

    def test_launch_jobs_request_no_cold_trace(self):
        import cloud_controller
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        self.assertEqual(
            [job['case_id'] for job in jobs if cloud_controller.requests_cold_trace(job)], [])

    def test_cold_trace_jobs_require_the_matching_image_recipe(self):
        jobs = manual.workflow_input.cloud_campaign.make_matrix(
            {key: value for key, value in manual.TWO_TIER_SOURCE_SPEC.items()
             if key != 'suite'})
        stale = {'description': 'run=old,disk-id=1,recipe=' + '0' * 64}
        with self.assertRaisesRegex(ValueError, 'cold trace'):
            manual.admit_image_trace(jobs, stale)
        with self.assertRaisesRegex(ValueError, 'cold trace'):
            manual.admit_image_trace(jobs, {})
        expected = manual.gcp_image.recipe_hashes()['prepare_sha256']
        self.assertEqual(
            manual.admit_image_trace(jobs, {'description': 'run=ok,recipe=' + expected}),
            expected)
        # The 90-cell launch matrix requests no cold trace, so any image admits.
        self.assertIsNone(manual.admit_image_trace(
            manual._reviewed_jobs(manual.two_tier_spec()), stale))

    def test_headline_repeats_keep_every_r0_cell_byte_identical(self):
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        r0 = [job for job in jobs if job['repeat'] == 0 and 'live_io_queues' not in job]
        self.assertEqual(len(r0), 98)
        repeats = [job for job in jobs if job['repeat'] != 0]
        # The read repeats keep only their tier-independent native copy.
        self.assertEqual(len(repeats), 6)
        headline = {(job['profile'], job['value_size'], job['concurrency'],
                     job['durability_tier']) for job in repeats}
        self.assertEqual(headline, {('read-concurrent', 8192, 16, 'native'),
                                    ('write-concurrent', 8192, 16, 'synchronous'),
                                    ('write-concurrent', 8192, 16, 'native')})
        self.assertEqual(Counter(job['repeat'] for job in repeats), {1: 3, 2: 3})
        for job in repeats:
            base = (job['profile'], job['value_size'], job['concurrency'],
                    job['durability_tier'], job['cohort'])
            source = next(other for other in r0 if (other['profile'], other['value_size'],
                                                    other['concurrency'], other['durability_tier'],
                                                    other['cohort']) == base)
            self.assertEqual(job['case_id'], source['case_id'][:-3] + f"-r{job['repeat']}")
            self.assertEqual({key: value for key, value in job.items()
                              if key not in ('case_id', 'repeat')},
                             {key: value for key, value in source.items()
                              if key not in ('case_id', 'repeat')})

    # Reviewed one-variable probes: the source 8 KiB read and write cells keep
    # their id and fields, and each suffix names exactly one changed knob.
    # Every added cell is duration-bound; the operation count is only a safety
    # ceiling sized above the fastest arm so the window never ends on it.
    READ_CEILING = 45_000_000
    WRITE_CEILING = 3_000_000
    CAPACITY_READ_RATES = (100_000, 200_000, 400_000, 800_000)
    CAPACITY_WRITE_RATES = ()
    def test_every_series_cell_matches_its_reviewed_entry(self):
        """Each appended probe carries exactly the knobs its reviewed list entry names."""
        jobs = manual._reviewed_jobs(manual.two_tier_spec())
        series = [job for job in jobs if job.get('series_suffix')]
        self.assertEqual(len(series), manual.TWO_TIER_SERIES_CELLS)
        expected = {entry['suffix']: entry for entry in manual.TWO_TIER_CELL_SERIES}
        self.assertEqual({job['series_suffix'] for job in series}, set(expected))
        for job in series:
            entry = expected[job['series_suffix']]
            with self.subTest(case=job['case_id']):
                for key, value in entry['overrides'].items():
                    self.assertEqual(job[key], value)
                if 'read_profile' not in entry['overrides']:
                    self.assertEqual(job['read_profile'], 'off')
                self.assertEqual(job.get('client_shards', 1) != 1,
                                 entry['overrides'].get('client_shards', 1) != 1)
                if 'capacity_step' in entry['overrides']:
                    self.assertIsNone(job.get('measurement_seconds'))
                else:
                    self.assertEqual(job.get('measurement_seconds'), 10)
                self.assertEqual(job['durability_tier'] in ('native', 'synchronous'), True)
                if 'sui-checkpoint-batch' in job['case_id']:
                    # Sui checkpoints submit batches: the scalar write flag must be off.
                    self.assertEqual(job['mix']['put_batch'], 100, job['case_id'])
                    self.assertEqual(job['mix']['put'], 0, job['case_id'])
                if 'capacity_step' in entry['overrides']:
                    self.assertNotIn('caller_dispatch', job, job['case_id'])
                else:
                    # The new Sui probes complete calls on the caller, so the
                    # shard must be single-flight: both keys travel together.
                    self.assertIs(job.get('caller_dispatch'), True, job['case_id'])
                    self.assertEqual(job.get('client_shards'), job['concurrency'], job['case_id'])

    def test_reviewed_window_is_two_and_a_half_hours(self):
        # 93 cells at the reviewed 0.7 min/cell plus the 45 min fleet overhead and
        # the 15 min margin need 110.1 + 15 min, inside 150 min.
        spec = manual.two_tier_spec()
        manual._check_config(CONFIG, spec, 500)
        self.assertEqual(manual.reservation_quote(spec, 'z4m-highmem-16'), (9000, 4931, 6042))
        for hours in (2, 3, 6):
            changed = {**spec, 'reservation_hours': hours}
            with self.subTest(hours=hours), \
                    self.assertRaisesRegex(ValueError, 'two-and-a-half-hour'):
                manual._check_config(CONFIG, changed, 250)

    def test_dry_run_prints_the_reviewed_plan(self):
        plan = manual.dry_run()
        self.assertEqual(plan['cells'], 108)
        self.assertEqual(len(plan['ids']), 108)
        self.assertEqual(plan['ids'][0],
                         '5o-0288-tidehunter_nvme_rdma-1024-offered-50000-primary_rf1-synchronous-r0')
        self.assertIn('5o-0328-tidehunter_nvme_rdma-1024-read-concurrent-primary_rf1-native-r0-sui-cap-read-800000',
                      plan['ids'])
        self.assertEqual(plan['reservation_hours'], 2.5)
        self.assertEqual(plan['reservation_seconds'], 9000)
        self.assertEqual(plan['compute_cents'], 4931)
        self.assertEqual(plan['ceiling_cents'], 6042)
        self.assertEqual(plan['matrix_sha256'], manual.TWO_TIER_MATRIX_SHA256)
        self.assertEqual(plan['modeled_minutes'], 120.6)
        self.assertEqual(plan['spare_minutes'], 29.4)
        self.assertEqual(plan['campaign']['line'], '860.00 + 60.42 = 920.42 <= 1190.00')
        self.assertGreaterEqual(plan['spare_minutes'], manual.TWO_TIER_MARGIN_MINUTES)
        self.assertLessEqual(plan['campaign']['total_cents'], plan['campaign']['limit_cents'])
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(manual.main(['--dry-run']), 0)
        printed = output.getvalue()
        self.assertIn('"cells": 108', printed)
        self.assertIn('"reservation_seconds": 9000', printed)
        self.assertIn('"ceiling_cents": 6042', printed)

    def test_campaign_cap_gate_arithmetic(self):
        admitted = manual.admit_campaign_cap(6042, value=self.budget(408.76))
        self.assertEqual((admitted['total_cents'], admitted['limit_cents']), (46918, 50000))
        for spent in (440.0, 450.0):
            with self.subTest(spent=spent), self.assertRaisesRegex(ValueError, 'campaign cap'):
                manual.admit_campaign_cap(6042, value=self.budget(spent))
        with self.assertRaisesRegex(ValueError, 'watch stop'):
            manual.admit_campaign_cap(6042, value=self.budget(408.76), watch_stop_usd=469.0)

    def test_run_refuses_before_any_write(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        # 440.00 + 60.42 = 500.42 crosses the mocked 500.00 cap before any write.
        with patch.object(manual.gcp_budget, 'load', return_value=self.budget(440.0)):
            with self.assertRaisesRegex(ValueError, 'campaign cap'):
                asyncio.run(manual.run(CONFIG, package_dir=str(root / 'package'), revision='b' * 40,
                                       spec=manual.two_tier_spec(), wheels=[],
                                       base_image='projects/mysten-research/global/images/img',
                                       base_image_id='42', rdma_device='irdma0',
                                       output=root / 'out', execute=None, surcharge_cents=250))
        self.assertEqual(list(root.iterdir()), [])

    def test_run_refuses_a_rehearsal_kwarg_without_the_local_endpoint(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        arguments = dict(package_dir=str(root / 'missing-package'), revision='b' * 40,
                         spec=manual.two_tier_spec(), wheels=[],
                         base_image='projects/mysten-research/global/images/img',
                         base_image_id='42', rdma_device='irdma0',
                         output=root / 'out', execute=None, surcharge_cents=250,
                         rehearsal={'nvmet_srcversion': 'ABC'})
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('TIDEHUNTER_REHEARSAL_API', None)
            with self.assertRaisesRegex(ValueError, 'TIDEHUNTER_REHEARSAL_API'):
                asyncio.run(manual.run(CONFIG, **arguments))
        self.assertEqual(list(root.iterdir()), [])
        # The explicit local endpoint is what admits the kwarg; the run then
        # advances to the package admission and fails on the missing package.
        with patch.dict(os.environ, {'TIDEHUNTER_REHEARSAL_API': 'http://127.0.0.1:8080'}), \
                patch.object(manual.gcp_budget, 'load', return_value=self.budget(408.76)):
            with self.assertRaises(FileNotFoundError):
                asyncio.run(manual.run(CONFIG, **arguments))
        self.assertEqual(list(root.iterdir()), [])

    def test_wrapper_refuses_the_rehearsal_argument_before_any_write(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        repo = Path(manual.__file__).resolve().parents[2]
        for where in ('arguments', 'spec'):
            go = root / ('go-' + where + '.json')
            arguments = {'config': CONFIG, 'spec': manual.two_tier_spec(),
                         'output': str(root / ('out-' + where))}
            if where == 'arguments':
                arguments['rehearsal'] = {'nvmet_srcversion': 'ABC'}
            else:
                arguments['spec'] = {**manual.two_tier_spec(), 'rehearsal': True}
            go.write_text(json.dumps({'execution_status': 'AUTHORIZED', 'repo': str(repo),
                                      'watch_stop_usd': 495.0, 'arguments': arguments}))
            process = subprocess.run(
                [sys.executable, str(repo / 'experiments/gcp-rdma/run-focused-gcp-campaign.py'),
                 '--go', str(go)], capture_output=True, text=True, timeout=120)
            with self.subTest(where=where):
                self.assertNotEqual(process.returncode, 0)
                self.assertIn('rehearsal', process.stderr)
                self.assertNotIn('out-' + where, [path.name for path in root.iterdir()])

    def test_wrapper_refuses_before_creating_any_directory(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        repo = Path(manual.__file__).resolve().parents[2]
        go = root / 'go.json'
        go.write_text(json.dumps({'execution_status': 'AUTHORIZED', 'repo': str(repo),
                                  'watch_stop_usd': 100.0,
                                  'arguments': {'config': CONFIG,
                                                'spec': manual.two_tier_spec(),
                                                'output': str(root / 'out')}}))
        process = subprocess.run(
            [sys.executable, str(repo / 'experiments/gcp-rdma/run-focused-gcp-campaign.py'),
             '--go', str(go)], capture_output=True, text=True, timeout=120)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn('campaign cap', process.stderr)
        self.assertEqual(list(root.iterdir()), [go])


class NativeTwinCampaignTest(unittest.TestCase):
    """The native twin of the five-owner matrix, cell for cell.

    The twin pairs with the two-and-a-half-hour five-owner fleet: 60.42 + 16.12 of
    ceiling against 1190.00 leaves 1113.46 of admissible spend, and the recorded
    spend is 860.00. These tests pin the reviewed arithmetic at the recorded
    spend, not a new admission.
    """

    # The only fields a twin cell may change or add. `durability_tier`,
    # `nvmeof_route` and `owner_read_resident_first` are owner-transport fields
    # the native backend has no use for; `native_durability` and
    # `native_wal_geometry` are the native backend's own fields.
    BACKEND_ONLY = {'backend', 'native_durability', 'native_wal_geometry',
                    'durability_tier', 'nvmeof_route', 'owner_read_resident_first',
                    'owner_wal_geometry', 'live_max_inflight_requests', 'case_id',
                    'caller_dispatch', 'client_shards'}
    DROPPED = {'durability_tier', 'nvmeof_route', 'owner_read_resident_first',
               'owner_wal_geometry', 'live_max_inflight_requests'}
    ADDED = {'native_wal_geometry', 'caller_dispatch', 'client_shards'}

    @staticmethod
    def budget(spent):
        return {'weekly_limit_cents': 319300, 'campaign': {
            'cap_usd': 500.0, 'spent_usd': spent, 'hosts': 3,
            'nanodollars_per_host_hour': 3287109973,
            'ceiling_numer': 14500, 'ceiling_denom': 11834}}

    def test_reviewed_native_matrix_is_the_reviewed_cells(self):
        jobs = manual._reviewed_jobs(manual.native_twin_spec())
        self.assertEqual(len(jobs), manual.NATIVE_TWIN_CELLS + 2)
        digest = hashlib.sha256(json.dumps(jobs, sort_keys=True,
                                 separators=(',', ':')).encode()).hexdigest()
        self.assertEqual(digest, manual.NATIVE_TWIN_LAUNCH_SHA256)
        self.assertEqual(len({job['case_id'] for job in jobs}), 98)
        self.assertEqual({job['backend'] for job in jobs}, {'native'})
        self.assertEqual({job['native_wal_geometry'] for job in jobs
                          if 'case_kind' not in job}, {'native_default'})
        self.assertEqual({job['native_durability'] for job in jobs
                          if 'case_kind' not in job}, {'page_cache', 'value_wal_group_barrier'})
        self.assertEqual(Counter(job['native_durability'] for job in jobs
                                  if 'case_kind' not in job),
                         {'value_wal_group_barrier': 32, 'page_cache': 64})
        self.assertTrue(all(job['case_id'].startswith('5n-') for job in jobs))
        self.assertEqual(jobs[0]['case_id'],
                         '5n-0288-native-1024-offered-50000-primary_rf1-group_barrier-r0')
        self.assertEqual(jobs[-1]['case_id'], '5n-floor-fio-ssd-8192')
        for job in jobs:
            if 'case_kind' in job:
                continue
            self.assertNotIn('durability_tier', job)
            self.assertNotIn('nvmeof_route', job)
            self.assertNotIn('owner_read_resident_first', job)

    def test_every_pair_differs_only_in_the_listed_backend_fields(self):
        # The twin pins the full 72-cell source; the launch matrix drops the two
        # cold cells, so the pairing is checked against the source it derives from.
        distributed = manual.workflow_input.cloud_campaign.make_matrix(
            {key: value for key, value in manual.TWO_TIER_SOURCE_SPEC.items()
             if key != 'suite'})
        native = manual._reviewed_jobs(manual.native_twin_spec())
        probes = [job for job in distributed if 'live_io_queues' in job]
        armed = [job for job in distributed if job.get('read_profile') not in (None, 'off')]
        self.assertEqual(len(probes), 4)
        self.assertEqual(len(armed), 2)
        # The twin mirrors neither the queue-width probes nor the trace-on
        # diagnostics, whose armed profile would distort a one-host comparison.
        floors = [job for job in distributed if job.get('case_kind') in
                  manual.workflow_input.cloud_campaign.FLOOR_CASE_KINDS]
        self.assertEqual(len(distributed),
                         len(native) + len(probes) + len(armed)
                         + len(floors) - len(manual.TWO_TIER_FLOOR_TWIN_CELLS))
        remaining = [job for job in native if 'case_kind' not in job]
        for source in distributed:
            if ('live_io_queues' in source
                    or source.get('read_profile') not in (None, 'off')
                    or source.get('case_kind') in
                    manual.workflow_input.cloud_campaign.FLOOR_CASE_KINDS):
                continue
            tier = source['durability_tier']
            durability = manual.workflow_input.cloud_campaign.NATIVE_TWIN_DURABILITY[tier]
            match = [job for job in remaining
                     if (job['profile'], job['value_size'], job['cohort'], job['repeat'],
                         job['native_durability'], job.get('series_suffix'))
                     == (source['profile'], source['value_size'], source['cohort'],
                         source['repeat'], durability, source.get('series_suffix'))]
            self.assertEqual(len(match), 1, source['case_id'])
            twin = match[0]
            remaining.remove(twin)
            # No field disappears or appears without being named here.
            # Only live-namespace settings may be dropped; a cell that does not
            # carry one simply drops nothing.
            self.assertLessEqual(set(source) - set(twin), self.DROPPED, source['case_id'])
            # A closed-loop twin adds its caller dispatch keys; an open-loop cell
            # keeps the source arrival pacing and adds only the WAL geometry.
            self.assertLessEqual(set(twin) - set(source), self.ADDED, source['case_id'])
            if source.get('offered_ops_per_second') is None:
                self.assertEqual(twin['caller_dispatch'], True)
                self.assertEqual(twin['client_shards'], source['concurrency'])
            for name in set(source) & set(twin):
                if name in ('backend', 'native_durability', 'case_id',
                            'caller_dispatch', 'client_shards'):
                    continue
                self.assertEqual(twin[name], source[name], (source['case_id'], name))
            self.assertEqual(source['backend'], 'tidehunter_nvme_rdma')
            self.assertEqual(twin['backend'], 'native')
            self.assertEqual(twin['native_durability'], durability)
            changed = {name for name in set(source) & set(twin)
                       if source[name] != twin[name]}
            self.assertLessEqual(changed, {'backend', 'native_durability', 'case_id',
                                           'caller_dispatch', 'client_shards'})
            self.assertTrue({'backend', 'native_durability', 'case_id'} <= changed)
            self.assertEqual(self.DROPPED | self.ADDED | changed, self.BACKEND_ONLY)
            number = source['case_id'].split('-')[1]
            label = 'group_barrier' if durability == 'value_wal_group_barrier' else 'page_cache'
            suffix = source.get('series_suffix')
            self.assertEqual(twin['case_id'],
                             f"5n-{number}-native-{twin['value_size']}-{twin['profile']}-"
                             f"{twin['cohort']}-{label}-r{twin['repeat']}"
                             + (f"-{suffix}" if suffix else ""))
        self.assertEqual(remaining, [])

    def test_twin_derives_the_headline_repeats(self):
        text = json.dumps(manual.NATIVE_TWIN_SPEC['native_twin']['source_spec'])
        self.assertIn('headline_repeats', text)
        native = manual._reviewed_jobs(manual.native_twin_spec())
        repeats = [job for job in native if job['repeat'] != 0]
        # A read repeat has one tier-independent copy, so only its page-cache twin
        # remains; the two write repeats keep both durability arms.
        self.assertEqual(Counter(job['repeat'] for job in repeats), {1: 3, 2: 3})
        self.assertEqual({(job['profile'], job['native_durability']) for job in repeats},
                         {('read-concurrent', 'page_cache'),
                          ('write-concurrent', 'page_cache'),
                          ('write-concurrent', 'value_wal_group_barrier')})

    def test_changed_twin_specification_is_refused(self):
        changed = copy.deepcopy(manual.native_twin_spec())
        changed['native_twin']['durability']['synchronous'] = 'value_wal_barrier'
        with self.assertRaises(ValueError):
            manual._reviewed_jobs(changed)
        changed = copy.deepcopy(manual.native_twin_spec())
        changed['native_twin']['case_prefix'] = '5x-'
        with self.assertRaises(ValueError):
            manual._reviewed_jobs(changed)
        changed = copy.deepcopy(manual.native_twin_spec())
        changed['owner_hosts'] = 1
        with self.assertRaises(ValueError):
            manual._reviewed_jobs(changed)
        changed = copy.deepcopy(manual.native_twin_spec())
        changed['native_twin']['source_spec']['headline_repeats']['repeats'] = [1]
        with self.assertRaises(ValueError):
            manual._reviewed_jobs(changed)

    def test_dry_run_prints_twin_ids_digest_reservation_and_gate(self):
        # The paired gate bundles the two-and-a-half-hour five-owner ceiling 60.42
        # with the twin: 860.00 + 60.42 + 16.12 = 936.54 fits 1190.00.
        plan = manual.dry_run(manual.native_twin_spec())
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(manual.main(['--dry-run', '--native-twin']), 0)
        self.assertEqual(plan['cells'], 98)
        self.assertEqual(len(plan['ids']), 98)
        self.assertEqual(plan['matrix_sha256'], manual.NATIVE_TWIN_LAUNCH_SHA256)
        self.assertEqual(plan['topology'], 'one-host-in-process-client')
        self.assertEqual(plan['reservation_hours'], 4)
        self.assertEqual(plan['reservation_seconds'], 14400)
        self.assertEqual(plan['compute_cents'], 1315)
        self.assertEqual(plan['ceiling_cents'], 1612)
        self.assertEqual(plan['modeled_minutes'], 113.6)
        self.assertEqual(plan['spare_minutes'], 126.4)
        self.assertEqual(plan['campaign']['line'],
                         '860.00 + 60.42 + 16.12 = 936.54 <= 1190.00')
        self.assertEqual(plan['campaign']['ceilings_cents'], [6042, 1612])
        printed = output.getvalue()
        self.assertIn('"cells": 98', printed)
        self.assertIn('"topology": "one-host-in-process-client"', printed)
        self.assertIn(manual.NATIVE_TWIN_LAUNCH_SHA256, printed)
        self.assertIn('860.00 + 60.42 + 16.12 = 936.54 <= 1190.00', printed)

    def test_combined_gate_refuses_a_plan_that_crosses_the_cap(self):
        admitted = manual.admit_planned_cap(
            manual.native_twin_spec(), 'z4m-highmem-16', value=self.budget(408.76))
        self.assertEqual(admitted['total_cents'], 48530)
        for spent in (425.0, 430.0, 435.0):
            with self.subTest(spent=spent), \
                    self.assertRaisesRegex(ValueError, 'campaign cap'):
                manual.admit_planned_cap(manual.native_twin_spec(), 'z4m-highmem-16',
                                         value=self.budget(spent))
        with self.assertRaisesRegex(ValueError, 'campaign cap'):
            manual.admit_planned_cap(manual.native_twin_spec(), 'z4m-highmem-16',
                                     value=self.budget(408.76), watch_stop_usd=480.0)

    @staticmethod
    def image_config():
        return {**CONFIG, 'image': 'projects/mysten-research/global/images/img',
                'image_qualification': {
                    'bucket': 'mysten-research-bench-artifacts',
                    'object': 'runs/bench-0000000000000000/qualification/image-receipt.json',
                    'generation': '1', 'sha256': 'a' * 64},
                'qualification_profile': 'full'}

    def test_run_requires_the_pinned_full_profile_receipt(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        cases = ({'image_qualification': None}, {'qualification_profile': 'focused'},
                 {'image': 'projects/mysten-research/global/images/other'})
        for change in cases:
            with self.subTest(change=change), \
                    patch.object(manual.gcp_budget, 'load', return_value=self.budget(355.0)):
                with self.assertRaisesRegex(ValueError, 'pinned full-profile'):
                    asyncio.run(manual.run({**self.image_config(), **change},
                                           package_dir=str(root / 'package'),
                                           revision='b' * 40,
                                           spec=manual.native_twin_spec(), wheels=[],
                                           base_image='projects/mysten-research/global/images/img',
                                           base_image_id='42', rdma_device='irdma0',
                                           output=root / 'out', execute=None,
                                           surcharge_cents=250))
            self.assertEqual(list(root.iterdir()), [])

    def test_pinned_fair_windows_require_the_minting_receipt(self):
        image = 'projects/mysten-research/global/images/img'
        for selection in ('fair_nextfleet_w1b', 'fair_nextfleet_w3a',
                          'fair_nextfleet_w3b'):
            spec = {'suite': 'kv', 'selection': selection,
                    'image_receipt_from': 'fair_nextfleet_w1a'}
            good = self.image_config()
            self.assertEqual(
                manual.pinned_image_receipt(spec, good, image),
                good['image_qualification'])
            bad_configs = (
                {**good, 'image_qualification': None},
                {**good, 'image_qualification': {'bucket': 'wrong'}},
                {**good, 'qualification_profile': 'focused'},
                {**good, 'image': 'projects/mysten-research/global/images/other'},
            )
            for bad in bad_configs:
                with self.subTest(selection=selection, bad=bad), \
                        self.assertRaisesRegex(ValueError, 'pinned full-profile'):
                    manual.pinned_image_receipt(spec, bad, image)
            with self.assertRaisesRegex(ValueError, 'pinned full-profile'):
                manual.pinned_image_receipt(
                    spec, good, 'projects/mysten-research/global/images/other')
            root = Path(tempfile.mkdtemp())
            self.addCleanup(shutil.rmtree, root)
            with self.assertRaisesRegex(ValueError, 'pinned full-profile'):
                asyncio.run(manual.run(
                    {**good, 'image_qualification': None},
                    package_dir=str(root / 'package'), revision='b' * 40,
                    spec=spec, wheels=[], base_image=image,
                    base_image_id='42', rdma_device='irdma0',
                    output=root / 'out', execute=None, surcharge_cents=250))
            self.assertEqual(list(root.iterdir()), [])
            go = {
                'execution_status': 'DRAFT', 'watch_stop_usd': 1250.0,
                'source_tree_sha256': 'f' * 64,
                'qualified_package': {'sha256': 'd' * 64,
                                      'manifest_sha256': 'b' * 64,
                                      'binary_sha256': 'e' * 64,
                                      'source_sha256': 'c' * 64},
                'arguments': {
                    'config': {**good, 'image_qualification': None},
                    'output': str(root / 'out'),
                    'package_dir': str(root / 'package'),
                    'revision': 'b' * 40, 'spec': spec,
                    'surcharge_cents': 250, 'base_image': image,
                    'base_image_id': '42', 'rdma_device': 'irdma0'}}
            with self.assertRaisesRegex(ValueError, 'pinned full-profile'):
                manual.offline_preflight(go)
        qualification = {'runtime_sha256': 'b' * 64,
                         'image': {'path': image, 'id': '42'}}
        manual.validate_pinned_qualification(
            qualification, 'b' * 64, {'path': image, 'id': '42'})
        manual.validate_pinned_window_receipt(
            {'image': {'path': image, 'id': '42'}, 'runtime_sha256': 'b' * 64},
            {'image': {'path': image, 'id': '42'}, 'runtime_sha256': 'b' * 64})
        with self.assertRaisesRegex(ValueError, 'differs from the minted'):
            manual.validate_pinned_window_receipt(
                {'image': {'path': image, 'id': '42'},
                 'runtime_sha256': '0' * 64},
                {'image': {'path': image, 'id': '42'},
                 'runtime_sha256': 'b' * 64})
        with self.assertRaisesRegex(ValueError, 'does not bind the sealed package'):
            manual.validate_pinned_qualification(
                {**qualification, 'runtime_sha256': '0' * 64},
                'b' * 64, {'path': image, 'id': '42'})
        with self.assertRaisesRegex(ValueError, 'does not bind the sealed package'):
            manual.validate_pinned_qualification(
                qualification, 'b' * 64,
                {'path': image, 'id': '43'})

    def test_run_requires_the_rehearsal_flag_for_a_solo_receipt(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        config = {**self.image_config(), 'qualification_profile': 'rehearsal-solo'}
        with patch.object(manual.gcp_budget, 'load', return_value=self.budget(355.0)):
            with self.assertRaisesRegex(ValueError, 'pinned full-profile'):
                asyncio.run(manual.run(config, package_dir=str(root / 'missing-package'),
                                       revision='b' * 40,
                                       spec=manual.native_twin_spec(), wheels=[],
                                       base_image='projects/mysten-research/global/images/img',
                                       base_image_id='42', rdma_device='none',
                                       output=root / 'out', execute=None,
                                       surcharge_cents=250))
        self.assertEqual(list(root.iterdir()), [])

    def test_run_admits_a_solo_receipt_only_under_the_rehearsal_keyword(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        config = {**self.image_config(), 'qualification_profile': 'rehearsal-solo'}
        previous = os.environ.get(manual.gcp_api.REHEARSAL_API)
        os.environ[manual.gcp_api.REHEARSAL_API] = 'http://127.0.0.1:1'
        try:
            with patch.object(manual.gcp_budget, 'load', return_value=self.budget(355.0)):
                # The admission gate accepts the declared solo profile and the
                # run stops at the absent package, not at image qualification.
                with self.assertRaises(FileNotFoundError):
                    asyncio.run(manual.run(config, package_dir=str(root / 'missing-package'),
                                           revision='b' * 40,
                                           spec=manual.native_twin_spec(), wheels=[],
                                           base_image='projects/mysten-research/global/images/img',
                                           base_image_id='42', rdma_device='none',
                                           output=root / 'out', execute=None,
                                           surcharge_cents=250,
                                           rehearsal={'nvmet_srcversion': 'X',
                                                      'nvmet_build_id': '00',
                                                      'rdma_device': 'none',
                                                      'machine_type': 'z4m-highmem-16'}))
        finally:
            if previous is None:
                os.environ.pop(manual.gcp_api.REHEARSAL_API, None)
            else:
                os.environ[manual.gcp_api.REHEARSAL_API] = previous

    def test_run_admits_the_one_host_plan_until_the_package(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        with patch.object(manual.gcp_budget, 'load', return_value=self.budget(408.76)):
            with self.assertRaises(FileNotFoundError):
                asyncio.run(manual.run(self.image_config(),
                                       package_dir=str(root / 'missing-package'),
                                       revision='b' * 40,
                                       spec=manual.native_twin_spec(), wheels=[],
                                       base_image='projects/mysten-research/global/images/img',
                                       base_image_id='42', rdma_device='irdma0',
                                       output=root / 'out', execute=None,
                                       surcharge_cents=250))
        self.assertEqual(list(root.iterdir()), [])

    def test_wrapper_refuses_the_completed_twin_at_the_current_spend(self):
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        repo = Path(manual.__file__).resolve().parents[2]
        go = root / 'go.json'
        go.write_text(json.dumps({'execution_status': 'AUTHORIZED', 'repo': str(repo),
                                  'watch_stop_usd': 700.0,
                                  'arguments': {'config': CONFIG,
                                                'spec': manual.native_twin_spec(),
                                                'package_dir': str(root / 'missing-package'),
                                                'revision': 'b' * 40,
                                                'output': str(root / 'out')}}))
        process = subprocess.run(
            [sys.executable, str(repo / 'experiments/gcp-rdma/run-focused-gcp-campaign.py'),
             '--go', str(go)], capture_output=True, text=True, timeout=120)
        self.assertNotEqual(process.returncode, 0)
        # 860.00 + 60.42 + 16.12 = 936.54 exceeds the 700.00 watch stop, so the
        # wrapper refuses before creating any output directory.
        self.assertIn('campaign cap', process.stderr)
        self.assertNotIn('missing-package', process.stderr)
        self.assertNotIn('out', [path.name for path in root.iterdir() if path.is_dir()])

    def test_native_window_is_four_hours(self):
        spec = manual.native_twin_spec()
        manual._check_config(CONFIG, spec, 250)
        self.assertEqual(manual.reservation_quote(spec, 'z4m-highmem-16'), (14400, 1315, 1612))
        for hours in (3, 5, 6):
            changed = {**spec, 'reservation_hours': hours}
            with self.subTest(hours=hours), self.assertRaisesRegex(ValueError, 'four-hour'):
                manual._check_config(CONFIG, changed, 250)
        self.assertEqual(manual.expected_case_count(spec), 98)


class FiveOwnerFleetEvidenceTest(unittest.TestCase):
    """Replay the 5-owner driver after pair qualification on the recorded run."""

    RUN = 'bench-328ca80343ce475f'
    CAMPAIGN_PATH = ('checkpoint-work/cluster-campaign-2026-11-25/'
                     'five-owner-2026-11-30b')
    SEALED_PATH = 'scratch/SealKV/seal-1430937d-v2'
    BUCKET = 'mysten-research-bench-artifacts'
    DEADLINE = '2099-01-01T02:00:00Z'
    SPEC = {'mode': 'standard-with-live-nvmeof', 'backends': ['tidehunter_nvme_rdma']}
    # The engine draws prepared initiator identities at random; this seed stands
    # for the identities the historical guest used and is bound into the
    # rewritten proofs so the publication and its derivation stay consistent.
    SEED = {'host_id': [7] * 16,
            'host_nqn': 'nqn.2014-08.org.nvmexpress:uuid:07070707-0707-4707-8707-070707070707',
            'owner_identities': {'0': {
                'host_id': [7] * 16,
                'host_nqn': 'nqn.2014-08.org.nvmexpress:uuid:07070707-0707-4707-8707-070707070707'}}}

    @classmethod
    def _evidence_root(cls):
        # A linked worktree lives below the checkout that holds the evidence.
        for candidate in Path(manual.__file__).resolve().parents[2:8]:
            if ((candidate / cls.CAMPAIGN_PATH).is_dir()
                    and (candidate / cls.SEALED_PATH / 'campaign-manifest.json').is_file()):
                return candidate
        return None

    def setUp(self):
        root = self._evidence_root()
        if root is None:
            self.skipTest('five-owner campaign evidence is unavailable')
        self.CAMPAIGN = root / self.CAMPAIGN_PATH
        self.SEALED = root / self.SEALED_PATH

    def diagnostic(self, index):
        return self.CAMPAIGN / 'driver-output' / f'{self.RUN}-{index}-diagnostic.json'

    def records(self):
        """The recorded run, re-bound to the recipe the checkout ships now.

        The 2026-11-30 guests pinned the gcp_worker.py of that day; the replay
        re-derives every locally bound value, so it states the current recipe.
        """
        recipes = manual.gcp_image.recipe_hashes()
        records = [json.loads(self.diagnostic(index).read_text()) for index in range(2)]
        for record in records:
            record['recipes'] = dict(recipes)
        return records

    def hosts(self, records):
        return [{'name': f'{self.RUN}-{index}', 'id': records[index]['instance_id'],
                 'zone': records[index]['zone'], 'internal_ip': f'10.128.0.{30 + index}',
                 'rdma_ip': records[index]['local_rdma']} for index in range(2)]

    def published(self, records):
        """Re-derive the proof identities from one seed and publish that client."""
        import gcp_live_qualification as live
        cloud = manual.workflow_input.cloud_campaign
        derived = copy.deepcopy(records)
        for tier in ('native', 'synchronous'):
            result = derived[0]['live_nvmeof']['rdma'][tier]
            reuse = result['proof']['target_reuse']
            replaced = {}
            for database_key, initiator_key in (('dropped_database', 'dropped_initiators'),
                                                ('database', 'initiators')):
                configured = reuse[initiator_key][0]['host_nqn']
                replaced[configured] = cloud.effective_live_owner(
                    self.SEED, reuse[database_key], 0)
            self.rewrite(result['proof'], replaced)
            result['prepared_live_client'] = live.prepared_live_client(
                {'live_nvme': self.SEED})
        return derived

    @classmethod
    def other_seed(cls):
        other = copy.deepcopy(cls.SEED)
        other['host_id'] = [9] * 16
        other['owner_identities']['0']['host_id'] = [9] * 16
        return other

    @staticmethod
    def rewrite(value, replaced):
        if isinstance(value, dict):
            if value.get('host_nqn') in replaced:
                identity = replaced[value['host_nqn']]
                value.update(host_id=list(identity['host_id']),
                             host_nqn=identity['host_nqn'])
            for member in value.values():
                FiveOwnerFleetEvidenceTest.rewrite(member, replaced)
        elif isinstance(value, list):
            for member in value:
                FiveOwnerFleetEvidenceTest.rewrite(member, replaced)

    def test_real_pair_evidence_readmits_with_published_identities(self):
        records = self.records()
        manual._admit_live_pair(self.published(records), self.hosts(records),
                                self.SPEC, 'irdma0')

    def test_real_pair_evidence_refuses_mismatched_or_missing_identities(self):
        import gcp_live_qualification as live
        records = self.records()
        hosts = self.hosts(records)
        published = self.published(records)
        mutations = [
            ('proof identity', lambda item: item[0]['live_nvmeof']['rdma']['native']['proof']
                ['target_reuse']['initiators'][0].update(host_id=[5] * 16)),
            ('missing publication', lambda item: item[0]['live_nvmeof']['rdma']['native']
                .pop('prepared_live_client')),
            ('altered publication', lambda item: item[0]['live_nvmeof']['rdma']['native']
                ['prepared_live_client']['live_nvme']['owner_identities']['0']
                .update(host_id=[8] * 16)),
            ('other seed', lambda item: item[0]['live_nvmeof']['rdma']['native'].update(
                prepared_live_client=live.prepared_live_client(
                    {'live_nvme': self.other_seed()}))),
            ('missing owner seed', lambda item: item[0]['live_nvmeof']['rdma']['native'].update(
                prepared_live_client=live.prepared_live_client(
                    {'live_nvme': {'host_nqn': self.SEED['host_nqn']}}))),
        ]
        for name, mutate in mutations:
            item = copy.deepcopy(published)
            mutate(item)
            with self.subTest(name), self.assertRaises(ValueError):
                manual._admit_live_pair(item, hosts, self.SPEC, 'irdma0')

    def test_real_pair_evidence_mints_and_admits_the_image_receipt(self):
        records = self.records()
        evidence = []
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        for index in range(2):
            # make_receipt re-reads the stated file, so the replay writes its
            # re-bound record instead of handing over the raw snapshot.
            path = Path(directory.name) / f'{self.RUN}-{index}-diagnostic.json'
            path.write_text(json.dumps(records[index]))
            evidence.append({'file': str(path), 'reference': {
                'bucket': self.BUCKET,
                'object': f'runs/{self.RUN}/qualification/{self.RUN}-{index}/diagnostic.json',
                'generation': '1',
                'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}})
        package = self.SEALED / 'campaigns/five-owner/package-root/package'
        receipt = manual.gcp_image_receipt.make_receipt({
            'image': records[0]['image'],
            'runtime_sha256': hashlib.sha256((package / 'manifest.json').read_bytes()).hexdigest(),
            'service_account': records[0]['service_account'], 'evidence': evidence})
        self.assertEqual(receipt['runtime_sha256'],
                         records[0]['outputs']['package']['manifest_sha256'])
        self.assertEqual(receipt['recipes'], manual.gcp_image.recipe_hashes())
        qualification = {**receipt, '_records': records}
        sealed = json.loads((package.parent / 'package-receipt.json').read_text())
        manual.gcp_image.admit_nvme_transports(
            qualification, ['tidehunter_nvme_rdma'], live=True)
        manual.gcp_image.admit_abi(qualification, sealed['abi'])

    def test_guest_re_admission_accepts_the_published_identities(self):
        import gcp_api
        import gcp_image
        runtime, _ = self.runtime_config()
        records = self.published(self.records())
        api = type('Api', (), {'request': lambda *arguments: {}})()

        def admit(admitted):
            qualification = {'runtime_sha256': runtime['package']['manifest_sha256'],
                             '_records': admitted}
            with patch.object(gcp_api, 'GoogleApi', return_value=api), \
                 patch.object(gcp_image, 'admit_image', return_value=qualification):
                manual.gcp_runtime.admit_live_qualification(runtime)

        admit(records)
        tampered = copy.deepcopy(records)
        tampered[0]['live_nvmeof']['rdma']['native']['prepared_live_client'] \
            ['live_nvme']['owner_identities']['0']['host_id'] = [8] * 16
        with self.assertRaises(ValueError):
            admit(tampered)

    def runtime_config(self):
        """The admitted 6-host runtime the five-owner campaign would carry."""
        root = self.SEALED / 'campaigns/five-owner/package-root'
        manifest = json.loads((root / 'package/manifest.json').read_text())
        sealed = json.loads((root / 'package-receipt.json').read_text())
        spec = json.loads((root / 'spec.json').read_text())
        records = self.records()
        zone = records[0]['zone']
        fleet = [
            {'index': 0, 'role': 'coordinator', 'name': f'{self.RUN}-0',
             'id': records[0]['instance_id'], 'zone': zone,
             'internal_ip': '10.128.0.30', 'rdma_ip': records[0]['local_rdma']},
            {'index': 1, 'role': 'owner', 'name': f'{self.RUN}-1',
             'id': records[1]['instance_id'], 'zone': zone,
             'internal_ip': '10.128.0.31', 'rdma_ip': records[1]['local_rdma']},
        ] + [
            {'index': index, 'role': 'owner', 'name': f'{self.RUN}-{index}',
             'id': str(300 + index), 'zone': zone,
             'internal_ip': f'10.128.0.{30 + index}', 'rdma_ip': f'10.20.15.{220 + index}'}
            for index in range(2, 6)]
        launch = {
            'project_id': 'mysten-research', 'project_number': '514867804006',
            'bucket': self.BUCKET, 'machine_type': 'z4m-highmem-16', 'run_id': self.RUN,
            'live_qualification': {
                'image': records[0]['image']['path'],
                'image_qualification': {
                    'bucket': self.BUCKET,
                    'object': f'runs/{self.RUN}/qualification/image-receipt.json',
                    'generation': '1', 'sha256': 'd' * 64},
                'pair_hosts': [{key: fleet[index][key] for key in
                                ('name', 'id', 'zone', 'internal_ip', 'rdma_ip')}
                               for index in range(2)],
                'rdma_device': 'irdma0',
                'service_account': records[0]['service_account']}}
        package = {'source_sha256': manifest['source_sha256'],
                   'source_revision': manifest['revision'],
                   'manifest_sha256': sealed['manifest_sha256'],
                   'sha256': sealed['sha256'],
                   'object_key': f'runs/{self.RUN}/package.tar', 'generation': '1'}
        return manual.gcp_runtime.build_runtime_config(
            launch, fleet, package, spec, self.DEADLINE), root

    def test_real_five_owner_fleet_builds_the_admitted_controller_config(self):
        import cloud_controller
        runtime, root = self.runtime_config()
        self.assertEqual(len(runtime['fleet']), 6)
        controller = manual.gcp_runtime._controller_config(
            dict(runtime, package_root=str(root / 'package')))
        self.assertEqual(len(controller['fleet']['nodes']), 5)
        self.assertEqual(controller['spec']['mode'], 'standard-with-live-nvmeof')
        # The walk reads the sealed package locally, but the guest config binds
        # the installed path the fleet actually carries.
        installed = '/mnt/tidehunter/' + self.RUN + '/package'
        controller['platform']['runtime']['package_root'] = installed
        controller['repository_root'] = installed + '/source'
        controller['binary'] = installed + '/runtime/bin/kv-research'
        controller['fdb_library_dir'] = installed + '/runtime/lib'
        manual.gcp_runtime.validate_runtime(controller)
        pools = [cloud_controller.live_target_pool_for_owner(
            controller, 'five-owner-case', index, 'rdma') for index in range(5)]
        self.assertEqual([pool['address'] for pool in pools],
                         [runtime['fleet'][index + 1]['rdma_ip'] for index in range(5)])
        self.assertEqual([pool['public_service_base'] for pool in pools],
                         [4420 + 2 * index for index in range(5)])
        self.assertEqual([pool['commissioning_service_base'] for pool in pools],
                         [4421 + 2 * index for index in range(5)])


class SyntheticOwnerHostPairTest(unittest.TestCase):
    """Schema-2 owner-host pair admission without any recorded campaign evidence."""

    SEED = {'host_id': [1] * 16,
            'host_nqn': 'nqn.2014-08.org.nvmexpress:uuid:01010101-0101-4101-8101-010101010101'}
    SPEC = {'mode': 'standard-with-live-nvmeof', 'backends': ['tidehunter_nvme_rdma']}
    HOSTS = [
        {'name': 'pair-0', 'id': '101', 'zone': 'us-central1-a',
         'internal_ip': '10.0.0.1', 'rdma_ip': '10.1.0.1'},
        {'name': 'pair-1', 'id': '102', 'zone': 'us-central1-a',
         'internal_ip': '10.0.0.2', 'rdma_ip': '10.1.0.2'}]

    @staticmethod
    def other_seed():
        return {'host_id': [2] * 16,
                'host_nqn': 'nqn.2014-08.org.nvmexpress:uuid:02020202-0202-4202-8202-020202020202'}

    def records(self, seed=None):
        import gcp_live_qualification as live
        import test_gcp_live_qualification as synthetic
        client = {'live_nvme': copy.deepcopy(self.SEED if seed is None else seed)}
        proof, coordinator, owner, launch, receipt = synthetic.owner_host_evidence()
        tiers = {'native': {'proof': proof, 'owner_launch': launch,
                            'owner_receipt': receipt,
                            'coordinator_counters': coordinator,
                            'owner_counters': owner,
                            'prepared_live_client': live.prepared_live_client(client)}}
        return [{'instance_id': '101', 'peer_instance_id': '102',
                 'local_rdma': '10.1.0.1', 'peer': '10.1.0.2',
                 'live_nvmeof': {'rdma': tiers}},
                {'instance_id': '102', 'peer_instance_id': '101',
                 'local_rdma': '10.1.0.2', 'peer': '10.1.0.1',
                 'live_nvmeof': {'rdma': {}}}]

    def test_published_seed_admits_the_owner_host_proof(self):
        manual._admit_live_pair(self.records(), self.HOSTS, self.SPEC, 'irdma0')

    @staticmethod
    def tamper(records):
        records[0]['live_nvmeof']['rdma']['native']['prepared_live_client'] \
            ['live_nvme']['host_id'][0] = 3
        return records

    @staticmethod
    def withhold(records):
        records[0]['live_nvmeof']['rdma']['native'].pop('prepared_live_client')
        return records

    def test_mismatched_tampered_or_missing_publication_is_refused(self):
        cases = [
            ('foreign seed', lambda: self.records(seed=self.other_seed()),
             'effective initiator'),
            ('tampered publication', lambda: self.tamper(self.records()),
             'missing or altered'),
            ('missing publication', lambda: self.withhold(self.records()),
             'missing or altered'),
        ]
        for name, build, message in cases:
            with self.subTest(name), self.assertRaisesRegex(ValueError, message):
                manual._admit_live_pair(build(), self.HOSTS, self.SPEC, 'irdma0')


class FairCampaignRoute(unittest.TestCase):
    """The fair matrix reaches the one route through its own reviewed windows."""

    @classmethod
    def setUpClass(cls):
        import fair_campaign
        cls.fair = fair_campaign
        cls.plan = fair_campaign.plan("cloud-fit")

    def test_fair_window_spec_is_exact_and_returns_the_fleet(self):
        window = self.plan["windows"][0]
        jobs = manual._reviewed_jobs(window["spec"])
        self.assertEqual(len(jobs), window["spec"]["job_count"])
        tampered = copy.deepcopy(window["spec"])
        tampered["seed"] = 1776
        with self.assertRaisesRegex(ValueError, "exact reviewed"):
            manual._reviewed_jobs(tampered)

    def test_fair_native_window_buys_only_its_own_fleet(self):
        window = next(row for row in self.plan["windows"] if row["native"])
        budget = self.fair.fair_budget_document()
        result = manual.admit_planned_cap(window["spec"], self.fair.FLEET_MACHINE,
                                          value=budget)
        self.assertEqual(result["ceilings_cents"],
                         [self.fair.quote(window)["ceiling_cents"]])

    def test_fair_window_crossing_the_stop_is_refused(self):
        window = self.plan["windows"][-1]
        budget = self.fair.fair_budget_document()
        budget["campaign"]["spent_usd"] = 289.0
        with self.assertRaisesRegex(ValueError, "290.00"):
            manual.admit_campaign_cap(self.fair.quote(window)["ceiling_cents"],
                                      watch_stop_usd=290.0, value=budget)

    def test_fair_native_window_counts_its_fleet(self):
        native = next(row for row in self.plan["windows"] if row["native"])
        self.assertEqual(manual.expected_case_count(native["spec"]),
                         native["spec"]["job_count"])
        self.assertGreaterEqual(len(native["skip_case_ids"]), 0)

    def test_fair_live_mode_is_distributed_only(self):
        import gcp_runtime
        distributed = next(row for row in self.plan["windows"] if not row["native"])
        native = next(row for row in self.plan["windows"] if row["native"])
        self.assertTrue(gcp_runtime.live_mode(distributed["spec"]))
        self.assertFalse(gcp_runtime.live_mode(native["spec"]))


def signal_fleet(count=6):
    return [{'index': index, 'role': 'coordinator' if index == 0 else 'owner',
             'name': 'bench-' + '1' * 16 + '-' + str(index), 'id': str(400 + index),
             'zone': 'us-central1-a', 'internal_ip': '10.9.0.' + str(index + 1),
             'rdma_ip': '10.10.0.' + str(index + 1)} for index in range(count)]


class GracefulStopTests(unittest.IsolatedAsyncioTestCase):
    async def test_inherited_sigint_ignore_is_replaced(self):
        import signal
        loop = asyncio.get_running_loop()
        previous = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        shutdown = manual.Shutdown()
        try:
            shutdown.install()
            shutdown._task = asyncio.create_task(asyncio.sleep(60))
            os.kill(os.getpid(), signal.SIGINT)
            for _ in range(100):
                if shutdown.signum is not None:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(shutdown.signum, signal.SIGINT)
            self.assertTrue(shutdown.cancel.is_set())
            self.assertTrue(shutdown._task.cancelled() or shutdown._task.cancelling())
            error = shutdown.interrupt(asyncio.CancelledError())
            self.assertIsInstance(error, manual.CampaignInterrupted)
            self.assertEqual((error.signum, error.exit_code), (signal.SIGINT, 130))
            self.assertEqual(manual.CampaignInterrupted(signal.SIGTERM).exit_code, 143)
        finally:
            loop.remove_signal_handler(signal.SIGINT)
            loop.remove_signal_handler(signal.SIGTERM)
            signal.signal(signal.SIGINT, previous)
            shutdown._task.cancel()
            try:
                await shutdown._task
            except asyncio.CancelledError:
                pass

    async def test_campaign_mailbox_wait_ends_soon_after_the_stop_flag(self):
        import gcp_runtime
        store, fleet = Store(), signal_fleet()
        mailbox = gcp_runtime.RemoteMailbox(
            manual._StoreApi(store, CONFIG['bucket']), CONFIG['bucket'], parent()['run_id'],
            fleet, 'a' * 64, manual._utc(time.time() + 7200))
        reference = mailbox.submit(0, ['/bin/sh', '-c', 'true'],
                                   operation_id='wait-probe', timeout_seconds=60)
        cancel = threading.Event()
        task = asyncio.create_task(manual._blocking(
            mailbox.wait, reference, timeout_seconds=3600, cancel=cancel))
        await asyncio.sleep(0.3)
        started = time.monotonic()
        cancel.set()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        self.assertLess(time.monotonic() - started, 3.0)

    async def test_operator_stop_waits_for_guest_export_before_teardown(self):
        calls = []

        class Mailbox:
            def wait(self, reference, *, timeout_seconds, cancel=None):
                calls.append((reference, timeout_seconds, cancel))
                return {"exit_code": 1, "stdout": "", "stderr": "stopped"}

        state = {"run_id": parent()["run_id"],
                 "deadline": manual._utc(time.time() + 7200)}
        with tempfile.TemporaryDirectory() as tmp:
            terminal = await manual._await_campaign_stop(
                Mailbox(), {"operation_id": "campaign"}, state, tmp)
            self.assertEqual(terminal["exit_code"], 1)
            self.assertEqual(len(calls), 1)
            self.assertIsNone(calls[0][2])
            self.assertGreater(calls[0][1], 0)
            self.assertLessEqual(calls[0][1], manual.STOP_EXPORT_SECONDS)
            saved = json.loads(Path(tmp, "campaign-stop-receipt.json").read_text())
            self.assertEqual(saved["exit_code"], 1)

    async def test_operator_stop_wait_timeout_is_recorded(self):
        class Mailbox:
            def wait(self, reference, *, timeout_seconds, cancel=None):
                raise TimeoutError("guest did not export")

        state = {"run_id": parent()["run_id"],
                 "deadline": manual._utc(time.time() + 7200)}
        with tempfile.TemporaryDirectory() as tmp:
            terminal = await manual._await_campaign_stop(
                Mailbox(), {"operation_id": "campaign"}, state, tmp)
            self.assertIsNone(terminal)
            saved = json.loads(Path(tmp, "campaign-stop-wait-error.json").read_text())
            self.assertIn("guest did not export", saved["error"])

    async def test_operator_stop_writes_the_next_case_marker(self):
        calls = []

        class Mailbox:
            def submit(self, *args, **kwargs):
                calls.append((args, kwargs))
                return {}

        state = {'run_id': parent()['run_id'], 'deadline': parent()['deadline']}
        await manual._request_campaign_stop(Mailbox(), state)
        self.assertEqual(len(calls), 1)
        args, kwargs = calls[0]
        self.assertEqual(args[0], 0)
        self.assertEqual(args[1][:2], ['/bin/sh', '-c'])
        self.assertIn('results/campaign-stop', args[1][2])
        self.assertEqual(kwargs['operation_id'], 'stop-request')

    async def test_signal_during_export_finishes_collection_before_cleanup(self):
        actions, release = [], threading.Event()
        expected = {'pointer': {'generation': '1', 'size': 0, 'sha256': '0' * 64}}
        state = {'run_id': parent()['run_id'], 'lease_token': 'owner', 'children': {
            'fleet': {'run_id': parent()['run_id'], 'terminal_export': expected}}}

        async def cleanup(*args):
            actions.append('cleanup')

        def qualification(*args):
            actions.append('qualification')

        def collect(*args):
            actions.append('collect-start')
            release.wait(5)
            actions.append('collect-end')

        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(manual, '_cleanup_joined', side_effect=cleanup), \
                 patch.object(manual, '_collect_qualification', side_effect=qualification), \
                 patch.object(manual, '_restore_inventory', return_value=expected), \
                 patch.object(manual, '_collect', side_effect=collect):
                task = asyncio.create_task(manual._finish_campaign(
                    CONFIG, state, None, Store(), None, tmp, None))
                await asyncio.sleep(0.2)
                task.cancel()
                await asyncio.sleep(0.2)
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)
        self.assertEqual(actions, ['cleanup', 'qualification', 'collect-start', 'collect-end'])

    def test_launcher_kernel_logs_are_bounded_counted_and_uploaded(self):
        import gcp_runtime
        store, state = Store(), parent()
        child = {**state, 'campaign_submitted': True, 'source_sha256': 'a' * 64,
                 'instances': [{'fleet': host} for host in signal_fleet()],
                 'package': {'manifest_sha256': 'c' * 64}}
        documents = []
        for index in range(len(child['instances'])):
            text = 'kernel: Bad page state' if index == 0 else 'kernel: clean boot'
            documents.append({'schema_version': 1, 'source': 'journalctl',
                              'text': text, 'counts': {'bad_page': 1 if index == 0 else 0},
                              'errors': [], 'truncated': False})

        class Mailbox:
            def __init__(self, api, bucket, run_id, fleet, source, deadline):
                self.calls = []

            def submit(self, index, argv, **kwargs):
                self.calls.append(index)
                return {'index': index, 'operation_id': kwargs['operation_id']}

            def wait(self, reference, *, timeout_seconds, cancel=None):
                return {'stdout': json.dumps(documents[reference['index']])}

        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(gcp_runtime, 'RemoteMailbox', Mailbox):
            summary = manual._collect_kernel_logs(CONFIG, child, store, tmp)
            self.assertTrue(summary['kernel_errors'])
            self.assertEqual(summary['counts']['bad_page'], 1)
            self.assertEqual(len(summary['hosts']), 6)
            self.assertTrue(all(row['collected'] for row in summary['hosts']))
            for index in range(1, 7):
                self.assertTrue((Path(tmp) / 'kernel-logs' / ('launcher-host-%d.json' % index)).is_file())
            self.assertTrue((Path(tmp) / 'kernel-logs' / 'launcher-summary.json').is_file())
            self.assertIn('runs/' + state['run_id'] + '/results/kernel-logs/launcher-summary.json',
                          store.objects)
        self.assertIs(child['kernel_logs'], summary)


class ParallelWindowQuoteTest(unittest.TestCase):
    """The parallel windows are quoted from their own machine documents."""

    def test_48_window_dry_run_quotes_4834_cents(self):
        import parallel_campaign
        spec = parallel_campaign.cloud_spec(parallel_campaign.NATIVE48)
        document = manual.dry_run(spec)
        self.assertEqual(document['reservation_hours'], 4)
        self.assertEqual(document['ceiling_cents'], 4834)
        self.assertEqual(document['cells'], 23)
        self.assertTrue(document['fits_window'])

    def test_only_the_reviewed_one_hour_window_is_admitted(self):
        import parallel_campaign
        self.assertEqual(manual.reservation_seconds(
            parallel_campaign.cloud_spec(parallel_campaign.REHEARSAL)), 3600)
        with self.assertRaisesRegex(ValueError, '2 to 6'):
            manual.reservation_seconds({'selection': 'campaign_b_w1',
                                        'reservation_hours': 1})

    def test_a_config_machine_differing_from_the_spec_is_refused(self):
        import parallel_campaign
        spec = parallel_campaign.cloud_spec(parallel_campaign.NATIVE48)
        with self.assertRaisesRegex(ValueError, 'machine type differs'):
            manual._check_config({**CONFIG, 'machine_type': 'z4m-highmem-16'}, spec, 0)


class WindowExtensionRuntimeTest(unittest.TestCase):
    def test_configured_max_extension_keeps_base_soft_deadline(self):
        expiry = '2026-12-16T06:00:00+00:00'
        state = {'run_id': 'bench-0123456789abcdef',
                 'deadline': expiry, 'owner_nonce': 'x',
                 'policy': {'name': 'p', 'id': '1'}}
        spec = {'selection': 'fair_device_ra_dist',
                'reservation_hours': 5, 'hard_deadline_seconds': 18000,
                'export_reserve_seconds': 900,
                'max_extension_seconds': 1800}
        with patch.object(manual.gcp_runtime, 'build_runtime_config',
                          return_value={'package_root': '/package'}) as build:
            manual._fleet_runtime(CONFIG, [{'id': '1'}], {'x': 1}, spec, state)
        args = build.call_args
        self.assertEqual(args.args[4], expiry)
        campaign_deadline = manual.campaign.parse_time(
            args.kwargs['campaign_deadline_utc']).timestamp()
        expected = (manual.campaign.parse_time(expiry).timestamp()
                    - 1800 - manual.CAMPAIGN_MARGIN_SECONDS)
        self.assertEqual(campaign_deadline, expected)

    def test_extension_seconds_are_bounded(self):
        self.assertEqual(manual._max_extension_seconds({'max_extension_seconds': 1800}),
                         1800)
        self.assertEqual(manual._max_extension_seconds({}), 0)
        for bad in (-1, 6 * 3600 + 1, '1800'):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                manual._max_extension_seconds({'max_extension_seconds': bad})

    def test_fleet_lifetime_includes_extension_and_offline_preflight_checks_guest(self):
        revision = 'a' * 40
        spec = {'suite': 'kv', 'owner_hosts': 0, 'reservation_hours': 6,
                'hard_deadline_seconds': 21600, 'max_extension_seconds': 1800,
                'max_cases': 1, 'job_count': 1}
        self.assertEqual(manual._fleet_lifetime_seconds(spec, 21600), 23400)
        with tempfile.TemporaryDirectory() as tmp:
            package = Path(tmp) / 'package'
            package.mkdir()
            (package / 'spec.json').write_text(json.dumps(spec))
            receipt = {'source_revision': revision, 'manifest_sha256': 'b' * 64,
                       'source_sha256': 'c' * 64, 'sha256': 'd' * 64,
                       'binary_sha256': 'e' * 64}
            source = {'tree_sha256': 'f' * 64}
            go = {
                'execution_status': 'DRAFT',
                'watch_stop_usd': 900.0,
                'source_tree_sha256': 'f' * 64,
                'qualified_package': {key: receipt[key] for key in (
                    'source_sha256', 'binary_sha256', 'manifest_sha256', 'sha256')},
                'arguments': {
                    'config': {'machine_type': 'z4m-highmem-16'},
                    'output': str(Path(tmp) / 'out'),
                    'package_dir': str(package),
                    'revision': revision,
                    'spec': spec,
                    'surcharge_cents': 0,
                    'base_image': 'projects/mysten-research/global/images/test-image',
                    'base_image_id': '1',
                    'rdma_device': 'irdma0',
                },
            }
            def run_preflight(admit_patch):
                with ExitStack() as stack:
                    for item in (
                        patch.object(manual, '_admit_package',
                                     return_value=(receipt, source)),
                        patch.object(manual, '_reviewed_jobs',
                                     return_value=[{'case_id': 'case'}]),
                        patch.object(manual, 'expected_case_count', return_value=1),
                        patch.object(manual, '_check_config'),
                        patch.object(manual, '_qualify_observer', return_value={}),
                        patch.object(manual, 'admit_image_trace'),
                        patch.object(manual, '_check_snapshot'),
                    ):
                        stack.enter_context(item)
                    stack.enter_context(admit_patch)
                    return manual.offline_preflight(go)

            calls = []
            def fake_admit(*args, **kwargs):
                calls.append((args, kwargs))
                return 23400
            result = run_preflight(patch.object(
                manual.qualify, 'admit_fleet_startup', side_effect=fake_admit))
            self.assertEqual(result['duration_seconds'], 21600)
            self.assertEqual(result['lifetime_seconds'], 23400)
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][0][1], 23400)
            self.assertIn('now', calls[0][1])
            with self.assertRaisesRegex(ValueError, 'lifetime exceeds bound'):
                run_preflight(patch.object(
                    manual.qualify, 'admit_fleet_startup',
                    side_effect=ValueError('qualification lifetime exceeds bound')))


class PlacementRoleTests(unittest.TestCase):
    def test_the_coordinator_gets_a_server_of_its_own_and_owners_spread(self):
        servers = dict(zip('abcdefg', 'xxyyzzw'))
        chosen = manual.choose_roles(servers, 6, 2)
        self.assertEqual(len(set(chosen)), 6)
        home = servers[chosen[0]]
        self.assertTrue(all(servers[name] != home for name in chosen[1:]))
        self.assertTrue(all([servers[n] for n in chosen[1:]].count(s) <= 2 for s in servers.values()))

    def test_strict_owners_need_as_many_servers_as_hosts(self):
        self.assertIsNone(manual.choose_roles(dict(zip('abcd', 'xxyy')), 3, 1))
        self.assertEqual(manual.choose_roles(dict(zip('abcd', 'xxyz')), 3, 1),
                         ['a', 'c', 'd'])

if __name__ == '__main__':
    unittest.main()
