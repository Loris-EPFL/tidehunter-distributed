#!/usr/bin/env python3
"""Desktop rehearsal of the launcher's SIGINT/SIGTERM teardown path.

No cloud call, no container and no kernel object: the GCE boundary is
``rehearse_fakes.FakeCloud`` and the object store is in memory. The real
``manual_campaign.run`` lifecycle, signal handler, mailbox wait, state file,
lease, fake Compute cleanup and kernel-log safety net all run.

Three signal points are exercised:

* ``before-fleet``: after the lease and before the first VM;
* ``during-case``: inside the real cancellable campaign mailbox wait;
* ``during-export``: while the collection is running after cleanup started.

Each phase asserts that the operator signal ends in ``cleanup_verified`` true,
an empty fake fleet/policy registry, a released lease, kernel-log files with
parsed counts, and exit code 130 (SIGINT) or 143 (SIGTERM).
"""
import argparse
import asyncio
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
SRC = HERE.parents[1]
for relative in ('experiments/gcp-rdma', 'experiments/kv-comparison', 'experiments/sui-checkpoint'):
    sys.path.insert(0, str(SRC / relative))
sys.dont_write_bytecode = True

import gcp_api
import gcp_campaign
import gcp_image
import gcp_image_receipt
import gcp_manual_compute
import gcp_manual_preflight
import gcp_runtime
import kernel_logs
import manual_campaign as manual
import rehearse_fakes

IMAGE = 'projects/mysten-research/global/images/bench-img-rehearsal'
IMAGE_ID = rehearse_fakes.SCENARIO_IMAGE_ID
PHASES = ('before-fleet', 'during-case', 'during-export')
SIGNAL_EXIT = {signal.SIGINT: 130, signal.SIGTERM: 143}


class MemoryStore:
    """The object-store surface manual_campaign uses, plus kernel-log answers."""

    def __init__(self):
        self.objects = {}
        self.generation = 0
        self.downloads = []
        self.campaign_requests = {}

    def _write(self, key, data):
        self.generation += 1
        self.objects[key] = (str(self.generation), bytes(data),
                             hashlib.sha256(data).hexdigest())
        return {'generation': self.objects[key][0],
                'metadata': {'sha256': self.objects[key][2]}}

    def put(self, key, data, *, if_generation_match=None, **kwargs):
        old = self.objects.get(key)
        if if_generation_match is not None and str(if_generation_match) != (old[0] if old else '0'):
            from gcp_api import ApiError
            raise ApiError(412, 'generation mismatch')
        meta = self._write(key, data)
        if '/mailbox/' in key and '/requests/' in key and key.endswith('.json'):
            request = json.loads(bytes(data))
            operation = str(request.get('operation_id', ''))
            if operation == 'campaign':
                self.campaign_requests[key] = (bytes(data), request)
            if operation == 'stop-request':
                # The guest stops its running case, checkpoints and exports
                # before the campaign mailbox operation terminates.
                for campaign_key, (raw, campaign_request) in self.campaign_requests.items():
                    response = {
                        'schema_version': 1,
                        'operation_id': campaign_request['operation_id'],
                        'instance_id': campaign_request['instance_id'],
                        'source_sha256': campaign_request['source_sha256'],
                        'request_sha256': hashlib.sha256(raw).hexdigest(),
                        'exit_code': 1, 'stdout': '',
                        'stderr': 'campaign stopped by operator'}
                    self._write(campaign_key.replace('/requests/', '/responses/'),
                                json.dumps(response).encode())
            if operation.startswith('kernel-log-launcher-'):
                text = ('kernel: Bad page state in process kv-research\n'
                        if request.get('index') == 0 else 'kernel: clean boot\n')
                document = {'schema_version': 1, 'source': 'journalctl', 'text': text,
                            'bytes': len(text.encode()), 'captured_bytes': len(text.encode()),
                            'truncated': False, 'errors': [], 'counts': kernel_logs.counts(text)}
                response = {'schema_version': 1,
                            'operation_id': request['operation_id'],
                            'instance_id': request['instance_id'],
                            'source_sha256': request['source_sha256'],
                            'request_sha256': hashlib.sha256(bytes(data)).hexdigest(),
                            'exit_code': 0, 'stdout': json.dumps(document), 'stderr': ''}
                self._write(key.replace('/requests/', '/responses/'),
                            json.dumps(response).encode())
        return meta

    def head(self, key):
        if key not in self.objects:
            from gcp_api import ApiError
            raise ApiError(404, 'missing')
        generation, data, digest = self.objects[key]
        return {'name': key, 'generation': generation, 'size': len(data),
                'metadata': {'sha256': digest}}

    def get(self, key, *, generation=None, max_bytes=None):
        meta = self.head(key)
        if generation is not None and str(generation) != meta['generation']:
            from gcp_api import ApiError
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
            from gcp_api import ApiError
            raise ApiError(412, 'generation mismatch')
        del self.objects[key]


def _marker(work, phase):
    path = Path(work) / ('phase-' + phase)
    path.write_text(phase + '\n')


def _patches(stack, store, cloud, plan):
    """The qualification seams, leaving lifecycle, Compute and cleanup real."""
    receipt = {'archive_path': str(plan['archive']),
               'sha256': hashlib.sha256(plan['archive'].read_bytes()).hexdigest(),
               'source_revision': plan['revision'], 'source_sha256': 'a' * 64,
               'manifest_sha256': 'c' * 64, 'sha256': 'd' * 64,
               'binary_blake2b512': 'e' * 128, 'abi': {}}
    wheel_sha = '1' * 64

    def status(store_arg, state, name, manifest_arg, *, filename='status.json', host=None):
        reference = {'object': name, 'generation': '1', 'sha256': '2' * 64}
        if filename == 'status.json':
            return {'cleanup_complete': True, 'pair': host['index'] < 2,
                    '_reference': reference}
        if filename == 'worker-ready.json':
            return {'nvmet_fix': None, '_reference': reference}
        return {'proof': {'kind': 'bake-software-diagnostic', 'source_sha256': 'a' * 64,
                          'manifest_sha256': 'c' * 64, 'preparation_sha256': 'e' * 64,
                          'wheel_sha256': wheel_sha}, '_reference': reference}

    def evidence(store_arg, bucket, state, name, output):
        hosts = [item['fleet'] for item in state['instances']]
        host = next(item for item in hosts if item['name'] == name)
        peer = hosts[1] if hosts[0] is host else hosts[0]
        record = {'instance_id': str(host['id']), 'peer_instance_id': str(peer['id']),
                  'local_rdma': host['rdma_ip'], 'peer': peer['rdma_ip']}
        path = Path(output) / (name + '-diagnostic.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(json.dumps(record).encode())
        return {'file': str(path), 'reference': {'bucket': bucket, 'object': name,
                                                 'generation': '1',
                                                 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}}

    async def admit_guests(self):
        return [record['fleet'] for record in self.state['instances']]

    async def noop(*args, **kwargs):
        return None

    patches = [
        stack.enter_context(patch_object(manual, '_admit_package',
                                         return_value=(receipt, {'tree_sha256': 'f' * 64, 'dirty': True}))),
        stack.enter_context(patch_object(manual, '_qualify_observer', return_value={})),
        stack.enter_context(patch_object(manual, '_check_snapshot')),
        stack.enter_context(patch_object(manual, '_admit_live_pair')),
        stack.enter_context(patch_object(manual, '_admit_boot_images', new=noop)),
        stack.enter_context(patch_object(manual, '_stage',
                                         return_value=({'manifest_sha256': 'c' * 64}, 'e' * 64))),
        stack.enter_context(patch_object(manual, '_wait_status', side_effect=status)),
        stack.enter_context(patch_object(
            manual, '_fleet_runtime',
            side_effect=lambda config, fleet, package, spec, state: {
                'package_root': '/mnt/tidehunter/' + state['run_id'] + '/package'})),
        stack.enter_context(patch_object(manual, '_headroom', return_value={})),
        stack.enter_context(patch_object(manual, '_evidence', side_effect=evidence)),
        stack.enter_context(patch_object(manual, '_collect_qualification', return_value=None)),
        stack.enter_context(patch_object(manual, 'admit_campaign_cap', return_value={})),
        stack.enter_context(patch_object(manual, 'admit_image_trace')),
        stack.enter_context(patch_object(manual.gcp_api, 'require_paid_credentials',
                                         return_value={'schema_version': 1, 'step': 'campaign',
                                                       'issued_epoch': 0})),
        stack.enter_context(patch_object(manual.gcp_manual_preflight, 'permission_preflight')),
        stack.enter_context(patch_object(manual.gcp_manual_preflight, 'quota_preflight',
                                         new=noop)),
        stack.enter_context(patch_object(manual.gcp_manual_preflight, 'infrastructure_preflight',
                                         new=_async({'id': IMAGE_ID, 'status': 'READY',
                                                     'selfLink': 'https://www.googleapis.com/compute/v1/' + IMAGE,
                                                     'description': 'run=test,disk-id=42,recipe='
                                                     + manual.gcp_image.recipe_hashes()['prepare_sha256']}))),
        stack.enter_context(patch_object(manual.gcp_budget, 'reserve', return_value={})),
        stack.enter_context(patch_object(manual.qualify, 'fleet_startup_script',
                                         return_value='startup')),
        stack.enter_context(patch_object(manual.gcp_image_receipt, 'make_receipt',
                                         return_value={'schema_version': 1,
                                                       'image': {'path': IMAGE, 'id': IMAGE_ID},
                                                       'runtime_sha256': 'c' * 64,
                                                       'service_account': gcp_campaign.GUEST_SERVICE_ACCOUNT,
                                                       'evidence': [], 'recipes': {}})),
        stack.enter_context(patch_object(manual.gcp_image, 'admit_image',
                                         return_value={'_records': []})),
        stack.enter_context(patch_object(manual.gcp_image, 'admit_nvme_transports')),
        stack.enter_context(patch_object(manual.gcp_image, 'admit_abi')),
        stack.enter_context(patch_object(manual.workflow_input.cloud_campaign, 'make_matrix',
                                         return_value=[{}] * 473)),
        stack.enter_context(patch_object(gcp_manual_compute.Compute, 'admit_guests', new=admit_guests)),
    ]
    return patches


def patch_object(target, name, *, new=None, **kwargs):
    from unittest.mock import patch
    if new is not None:
        return patch.object(target, name, new=new)
    return patch.object(target, name, **kwargs)


def _async(value):
    async def function(*args, **kwargs):
        return value
    return function


def _suite_for(phase, work, shutdown):
    """The campaign phase under test; case and export points stay real enough."""
    import gcp_runtime

    async def suite(store, config, state, path, fleet, package, spec, output, rdma_device,
                    expected_cases=None, **kwargs):
        state['campaign_submitted'] = True
        await manual._blocking(gcp_campaign.save, path, state)
        if phase == 'during-case':
            _marker(work, phase)
            mailbox = gcp_runtime.RemoteMailbox(
                manual._StoreApi(store, config['bucket']), config['bucket'], state['run_id'],
                fleet, state['source_sha256'], state['deadline'])
            reference = mailbox.submit(0, ['/bin/sh', '-c', 'true'],
                                       operation_id='case-probe', timeout_seconds=3600)
            try:
                await manual._blocking(mailbox.wait, reference, timeout_seconds=3600,
                                       cancel=shutdown.cancel)
            except asyncio.CancelledError:
                await manual._request_campaign_stop(mailbox, state)
                raise
        state['terminal_export'] = {'pointer': {'generation': '1', 'size': 0,
                                                'sha256': '0' * 64}}
        await manual._blocking(gcp_campaign.save, path, state)
        return {'exit_code': 0, 'stdout': json.dumps({'kv': {'complete': True}}), 'stderr': ''}

    return suite


def child(args):
    import gcp_runtime

    work = Path(args.work)
    work.mkdir(parents=True, exist_ok=True)
    out = work / 'out'
    package = work / 'package'
    package.mkdir()
    spec = manual.REVIEWED_SPEC
    (package / 'spec.json').write_text(json.dumps(spec))
    archive = work / 'bundle.tar.gz'
    archive.write_bytes(b'sealed archive')
    plan = {'archive': archive, 'revision': 'b' * 40}
    store = MemoryStore()
    cloud = rehearse_fakes.FakeCloud(start_guest=lambda **kw: None,
                                     stop_guest=lambda **kw: None,
                                     image=IMAGE, image_id=IMAGE_ID)
    shutdown = manual.Shutdown()

    async def execute(argv):
        return await asyncio.to_thread(cloud.execute, argv)

    async def campaign():
        result = await manual.run(
            {'project_id': 'mysten-research', 'project_number': '514867804006',
             'bucket': 'mysten-research-bench-artifacts',
             'service_account': gcp_campaign.GUEST_SERVICE_ACCOUNT,
             'machine_type': 'z4m-highmem-16', 'max_distance': 3,
             'candidates': [{'zone': rehearse_fakes.ZONE,
                             'ordinary_subnet': rehearse_fakes.ORDINARY_SUBNET,
                             'rdma_subnet': rehearse_fakes.RDMA_SUBNET,
                             'network_profile': rehearse_fakes.NETWORK_PROFILE}]},
            package_dir=package, revision=plan['revision'], spec=spec,
            wheels=[{'sha256': '1' * 64}], base_image=IMAGE, base_image_id=IMAGE_ID,
            rdma_device='irdma0', output=out, execute=execute, artifacts=store,
            surcharge_cents=0, shutdown=shutdown)
        return result

    code = 1
    with ExitStack() as stack:
        _patches(stack, store, cloud, plan)
        if args.phase == 'before-fleet':
            class GatedCompute(gcp_manual_compute.Compute):
                async def create_policy(self):
                    _marker(work, args.phase)
                    await asyncio.Event().wait()
                    return await super().create_policy()

            stack.enter_context(patch_object(gcp_manual_compute, 'Compute', new=GatedCompute))
        else:
            if args.phase == 'during-export':
                def collect(store_arg, run_id, output, inventory):
                    _marker(work, args.phase)
                    time.sleep(3)
                    return None
                stack.enter_context(patch_object(manual, '_collect', new=collect))
                stack.enter_context(patch_object(
                    manual, '_restore_inventory',
                    return_value={'pointer': {'generation': '1', 'size': 0,
                                              'sha256': '0' * 64}}))
            if args.phase == 'during-export':
                stack.enter_context(patch_object(
                    manual, '_suite', new=_suite_for(args.phase, work, shutdown)))
            elif args.phase == 'during-case':
                # The real _suite runs; the marker appears when the campaign
                # request is submitted, so the signal lands in its long wait.
                real_submit = gcp_runtime.RemoteMailbox.submit

                def submit(self, index, argv, *, operation_id, **kwargs):
                    result = real_submit(self, index, argv,
                                         operation_id=operation_id, **kwargs)
                    if operation_id == 'campaign':
                        _marker(work, 'during-case')
                    return result

                stack.enter_context(patch_object(
                    gcp_runtime.RemoteMailbox, 'submit', new=submit))
        try:
            asyncio.run(campaign())
        except manual.CampaignInterrupted as error:
            code = error.exit_code
        except BaseException as error:
            (work / 'child-error.json').write_text(json.dumps(
                {'type': type(error).__name__, 'message': str(error)}, indent=2))
            code = 1
    state_path = out / 'state.json'
    state = json.loads(state_path.read_text()) if state_path.is_file() else {}
    (work / 'resources.json').write_text(json.dumps({
        'instances': sorted(cloud.instances), 'disks': sorted(cloud.disks),
        'policies': sorted(cloud.policies),
        'lease': _lease(store, state.get('run_id')), 'code': code}, indent=2))
    return code


def _lease(store, run_id):
    import gcp_lease
    if not run_id:
        return None
    try:
        return gcp_lease.read(store, run_id) is not None
    except BaseException:
        return 'unknown'


def _wait_marker(work, phase, deadline, process):
    path = Path(work) / ('phase-' + phase)
    while time.monotonic() < deadline:
        if path.is_file():
            return True
        if process.poll() is not None:
            error = Path(work) / 'child-error.json'
            raise RuntimeError('child exited before the phase marker: '
                               + (error.read_text() if error.is_file() else str(process.returncode)))
        time.sleep(0.05)
    return False


def run_phase(phase, source=signal.SIGINT, *, work=None, timeout=120, ignore_sigint=False):
    work = Path(work or tempfile.mkdtemp(prefix='rehearse-signals-'))
    run = work / ('run-%s-%d' % (phase, int(source)))
    run.mkdir(parents=True)
    command = [sys.executable, str(Path(__file__).resolve()), '--child',
               '--phase', phase, '--work', str(run)]
    kwargs = {}
    if ignore_sigint:
        kwargs["preexec_fn"] = lambda: signal.signal(signal.SIGINT, signal.SIG_IGN)
    process = subprocess.Popen(command, cwd=str(SRC), **kwargs)
    try:
        if not _wait_marker(run, phase, time.monotonic() + timeout, process):
            raise RuntimeError('phase marker missing: ' + phase)
        process.send_signal(source)
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.send_signal(source)
            code = process.wait(timeout=30)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
    state = json.loads((run / 'out/state.json').read_text())
    resources = json.loads((run / 'resources.json').read_text())
    kernel = state.get('children', {}).get('fleet', {}).get('kernel_logs') or {}
    problems = []
    if code != SIGNAL_EXIT[source]:
        problems.append('exit code %s, expected %s' % (code, SIGNAL_EXIT[source]))
    if state.get('cleanup_verified') is not True or state.get('cleanup_errors'):
        problems.append('cleanup not verified: ' + json.dumps(state.get('cleanup_errors')))
    if resources['instances'] or resources['disks'] or resources['policies']:
        problems.append('resources remain: ' + json.dumps(resources))
    if resources['lease'] is not False:
        problems.append('lease state: ' + json.dumps(resources['lease']))
    if phase != 'before-fleet':
        if kernel.get('kernel_errors') is not True or kernel.get('counts', {}).get('bad_page') != 1:
            problems.append('kernel counts: ' + json.dumps(kernel.get('counts')))
        for index in range(1, 7):
            if not (run / 'out/kernel-logs' / ('launcher-host-%d.json' % index)).is_file():
                problems.append('missing launcher kernel log %d' % index)
        if not (run / 'out/kernel-logs/launcher-summary.json').is_file():
            problems.append('missing launcher kernel summary')
    result = {'phase': phase, 'signal': int(source), 'ignored_sigint': ignore_sigint,
              'exit_code': code,
              'cleanup_verified': state.get('cleanup_verified'),
              'cleanup_errors': state.get('cleanup_errors'),
              'resources': resources, 'kernel_counts': kernel.get('counts'),
              'problems': problems, 'work': str(run)}
    (run / 'receipt.json').write_text(json.dumps(result, indent=2, sort_keys=True))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, default=None)
    parser.add_argument('--phase', choices=PHASES, default=None)
    parser.add_argument('--signal', choices=('SIGINT', 'SIGTERM'), default='SIGINT')
    parser.add_argument('--child', action='store_true')
    parser.add_argument('--ignore-sigint', action='store_true',
                        help='start the child with SIGINT ignored, as an asynchronous '
                             'shell start does')
    args = parser.parse_args(argv)
    if args.child:
        if args.phase is None:
            parser.error('--child requires --phase')
        return child(args)
    phases = [args.phase] if args.phase else list(PHASES)
    work = args.work or Path(tempfile.mkdtemp(prefix='rehearse-signals-'))
    results = [run_phase(phase, getattr(signal, args.signal), work=work,
                         ignore_sigint=args.ignore_sigint) for phase in phases]
    if not args.phase and args.signal == 'SIGINT':
        # The original incident started under an asynchronous shell, where
        # SIGINT is inherited as SIG_IGN.
        results.append(run_phase('during-case', signal.SIGINT, work=work,
                                 ignore_sigint=True))
        # One extra SIGTERM point proves both signals share the same path.
        results.append(run_phase('before-fleet', signal.SIGTERM, work=work))
    print(json.dumps(results, indent=2, sort_keys=True))
    return 0 if all(not row['problems'] for row in results) else 1


if __name__ == '__main__':
    raise SystemExit(main())
