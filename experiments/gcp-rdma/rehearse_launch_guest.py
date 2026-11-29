#!/usr/bin/env python3
"""One launch-rehearsal guest: the real fleet bootstrap, then the real worker.

The cloud guest runs `gcp_qualify_bootstrap.fleet_startup_script`, which waits
for its gate, unpacks the sealed package, runs `gcp_qualify_bootstrap.guest`
(preparation, reciprocal pair, live NVMe-oF for each selected transport and
tier), waits for the admitted runtime and starts `gcp_worker.serve`. A
container cannot run the systemd half of that script, so this entrypoint runs
exactly the same Python steps in the same order and starts the worker directly.
Everything else is the production code path.
"""
import hashlib
import json
import os
from pathlib import Path
import sys
import threading
import time
import traceback

SRC = Path(__file__).resolve().parents[2]
for relative in ('', 'experiments/gcp-rdma', 'experiments/kv-comparison',
                 'experiments/sui-checkpoint'):
    sys.path.insert(0, str(SRC / relative) if relative else str(SRC))
sys.dont_write_bytecode = True

import rehearse_launch_site
import rehearse_guest

identity = json.loads(Path(os.environ['TIDEHUNTER_REHEARSAL_GUEST']).read_text())
rehearse_launch_site.install()

import gcp_api
import gcp_poweroff
import gcp_qualify_bootstrap
import gcp_runtime
import gcp_worker


def store_client():
    endpoint = os.environ['TIDEHUNTER_REHEARSAL_STORE']
    api = gcp_api.GoogleApi(identity['project_id'], token_provider=lambda: 'rehearsal',
                            endpoint=endpoint)
    return api, api.objects(identity['bucket'])


def fleet_members(api):
    rows = api.request('GET', f'zones/{identity["zone"]}/instances')
    # The cloud bootstrap receives its member list in the startup script. The
    # rehearsal lists the admitted fleet instead: one host for the native twin,
    # six for the five-owner campaign, never any other count.
    if not isinstance(rows, list) or len(rows) not in (1, 2, 6):
        raise ValueError('the rehearsal fleet must name one, two or six instances')
    members = []
    for row in sorted(rows, key=lambda item: item['name']):
        addresses = [nic.get('networkIP') for nic in row.get('networkInterfaces', [])
                     if nic.get('nicType') == 'IRDMA']
        if len(addresses) != 1:
            raise ValueError('exactly one IRDMA address per guest is required')
        members.append({'name': row['name'], 'id': str(row['id']),
                        'rdma_ip': addresses[0]})
    return members


def preparation_sha256(store):
    raw = store.get('runs/' + identity['run_id'] + '/preparation.json',
                    max_bytes=65536)
    return hashlib.sha256(raw).hexdigest(), json.loads(raw)


def upload_startup_error(store, error):
    value = {'complete': False, 'source_sha256': identity['source_sha256'],
             'error': error[-32000:]}
    store.put('runs/' + identity['run_id'] + '/qualification/'
              + identity['name'] + '/startup-error.json',
              json.dumps(value, sort_keys=True).encode(),
              content_type='application/json', if_generation_match=0)


def wait_runtime(store, package, deadline):
    key = 'runs/' + identity['run_id'] + '/runtime.json'
    while time.time() < deadline:
        try:
            meta = store.head(key)
            runtime = json.loads(store.get(key, generation=meta['generation'],
                                           max_bytes=4 * 1024 * 1024))
        except gcp_api.ApiError as error:
            if error.status != 404:
                raise
            time.sleep(1)
            continue
        if (runtime.get('run_id') != identity['run_id']
                or runtime.get('source_sha256') != identity['source_sha256']
                or runtime.get('deadline_utc') != identity['deadline_utc']
                or runtime.get('bucket') != identity['bucket']
                or runtime.get('package') != package):
            raise ValueError('admitted runtime/package binding mismatch')
        return runtime
    raise TimeoutError('runtime was not admitted before the deadline')


def recorded_poweroff(reason):
    record = {'schema_version': 1, 'action': 'poweroff', 'reason': reason,
              'instance_id': str(identity['id']), 'instance_name': identity['name'],
              'recorded_epoch': time.time()}
    Path('/rehearsal/work/poweroff.json').write_text(
        json.dumps(record, sort_keys=True) + '\n')
    print('rehearsal guest ' + identity['name'] + ': poweroff ' + reason, flush=True)
    os._exit(0)


def main():
    os.environ['PATH'] = gcp_runtime.GUEST_PATH
    api, store = store_client()
    deadline = gcp_runtime._deadline(identity['deadline_utc'])
    root = Path('/mnt/tidehunter') / identity['run_id']
    root.mkdir(parents=True, exist_ok=True)
    Path('/run/lock').mkdir(parents=True, exist_ok=True)
    if identity.get('create_rxe'):
        import subprocess
        subprocess.run(['ip', 'addr', 'add', identity['rdma_ip'] + '/24',
                        'dev', 'eth0'], check=True)
        subprocess.run(['rdma', 'link', 'add', identity['rdma_device'],
                        'type', 'rxe', 'netdev', 'eth0'], check=True)
    try:
        prefix = 'runs/' + identity['run_id'] + '/qualification/' + identity['name'] + '/'
        rehearse_guest.wait_gate(store, prefix, identity, deadline)
        package = rehearse_guest.unpack_package(store, identity, root)
        package_root = root / 'package'
        manifest_sha = hashlib.sha256(
            (package_root / 'manifest.json').read_bytes()).hexdigest()
        prep_sha, _prep = preparation_sha256(store)
        cfg = {'bucket': identity['bucket'], 'run_id': identity['run_id'],
               'source_sha256': identity['source_sha256'],
               'deadline_utc': identity['deadline_utc'],
               'manifest_sha256': manifest_sha,
               'preparation_sha256': prep_sha, 'mode': 'fleet',
               'members': fleet_members(api),
               'rdma_device': identity['rdma_device'],
               'machine_type': identity['machine_type'],
               'live_transports': identity.get('rehearsal_live_transports', ['rdma']),
               'qualification_profile': 'full'}
        # The production bootstrap runs this exact module in fleet mode after
        # the gate and package install; only systemd-run wraps it there.
        gcp_qualify_bootstrap.guest(cfg, package_root)
        runtime = wait_runtime(store, package, deadline)
        config_path = root / 'runtime.json'
        with config_path.open('x') as output:
            json.dump(runtime, output, sort_keys=True)
        config_path.chmod(0o600)
        print('rehearsal guest ' + identity['name']
              + ': qualification complete, worker starting', flush=True)
        threading.Thread(target=gcp_poweroff.serve_idle,
                         kwargs={'config': runtime, 'host': identity, 'api': api,
                                 'poweroff_action': recorded_poweroff},
                         daemon=True).start()
        gcp_worker.serve(runtime, api=api)
    except BaseException:
        failure = traceback.format_exc()
        print(failure, file=sys.stderr, flush=True)
        try:
            upload_startup_error(store, failure)
        except Exception:
            traceback.print_exc()
        raise


if __name__ == '__main__':
    main()
