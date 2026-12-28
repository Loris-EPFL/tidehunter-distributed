#!/usr/bin/env python3
"""One authorized attempt through the existing bounded single-fleet operator.

This is the reviewed template of the per-campaign wrapper. It refuses before
any output directory, lease or reservation exists when the fleet ceiling would
cross the campaign cap or the watch stop, and it passes the same watch stop to
``manual_campaign.run`` so a direct call cannot bypass the gate.
"""
import argparse
import asyncio
import datetime as dt
import json
import os
from pathlib import Path
import sys
import traceback

p = argparse.ArgumentParser()
p.add_argument('--go', required=True, type=Path)
a = p.parse_args()
go = json.loads(a.go.read_text())
if go.get('execution_status') != 'AUTHORIZED':
    raise ValueError('this authorization is not active')
repo = Path(go['repo']).resolve(strict=True)
sys.path[:0] = [str(repo / 'experiments/gcp-rdma'), str(repo / 'experiments/kv-comparison')]
sys.dont_write_bytecode = True
import gcp_api
import manual_campaign
import cloud_package

args = dict(go['arguments'])
config = args.pop('config')
output = Path(args['output'])
watch_stop_usd = go.get('watch_stop_usd', manual_campaign.CAMPAIGN_CAP_WATCH_STOP_USD)
# A fair window carries its own campaign money (budget.json `fair` block). The
# same two admission functions take it, so the campaign-B block is untouched.
budget_value = (json.loads(Path(go['budget_document']).read_text())
                if go.get('budget_document') else None)
if (isinstance(args['spec'].get('selection'), str)
        and args['spec']['selection'].startswith('fair_')):
    import fair_campaign
    package_receipt = json.loads(
        (Path(args['package_dir']) / 'package-receipt.json').read_text())
    budget_value = {"campaign": fair_campaign.admit_window_budget(
        args['spec'], args.get('skip_case_ids', ()), budget_value, watch_stop_usd,
        resume_from=args.get('resume_from'),
        binary_blake2b512=package_receipt.get('binary_blake2b512'),
        source_tree_sha256=go.get('source_tree_sha256'))}
# The local rehearsal flag never reaches a cloud campaign. The keyword is
# refused both as a GO argument and inside the submitted spec, before any
# output directory, lease or reservation exists.
if 'rehearsal' in args or 'rehearsal' in args['spec']:
    raise ValueError('the local rehearsal flag is not admissible in a cloud campaign')
# Campaign cap gate: the run path reserves against the weekly limit only, so
# this refusal is the one check of the USD cap and the watch stop. Nothing is
# written before it passes.
_, _, ceiling = manual_campaign.reservation_quote(
    args['spec'], config.get('machine_type', 'z4m-highmem-16'))
manual_campaign.admit_campaign_cap(ceiling, watch_stop_usd=watch_stop_usd,
                                   value=budget_value)
# The native twin is bought beside the five-owner fleet it mirrors, so its
# refusal is the combined plan, not only its own one-host ceiling.
if args['spec'].get('native_twin') is not None:
    manual_campaign.admit_planned_cap(
        args['spec'], config.get('machine_type', 'z4m-highmem-16'),
        watch_stop_usd=watch_stop_usd, value=budget_value)
manual_campaign.pinned_image_receipt(
    args['spec'], config, args.get('base_image'))
logs = output.parent / (output.name + '-control-log')
logs.mkdir(exist_ok=False)
sequence = 0


def record(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


async def execute(argv):
    global sequence
    sequence += 1
    started = dt.datetime.now(dt.timezone.utc).isoformat()
    log = logs / f'{sequence:04d}.json'
    data = {'argv': ['gcloud', *argv], 'started_at': started,
            'transport': 'exact-argv local gcloud; MCP tokenizer strips quotes and splits spaces, and no MCP bridge exists outside eval cells'}
    record(log, data)
    give_up = asyncio.get_running_loop().time() + gcp_api.LOGIN_WAIT_SECONDS
    try:
        while True:
            process = await asyncio.create_subprocess_exec('gcloud', *argv,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                env=dict(os.environ, CLOUDSDK_METRICS_REQUEST_ATTRIBUTION='agent-skills/1.0 (skill:gcloud)'))
            stdout, stderr = await process.communicate()
            if (process.returncode == 0 or not gcp_api.login_lapsed(stderr.decode(errors='replace'))
                    or asyncio.get_running_loop().time() >= give_up):
                break
            await asyncio.sleep(gcp_api.LOGIN_RETRY_SECONDS)
    except asyncio.CancelledError:
        if process.returncode is None:
            process.kill()
        stdout, stderr = await process.communicate()
        data.update({'exit_code': process.returncode, 'stdout': stdout.decode(errors='replace'),
                     'stderr': stderr.decode(errors='replace'), 'outcome': 'caller timeout; cloud mutation may remain unknown',
                     'finished_at': dt.datetime.now(dt.timezone.utc).isoformat()})
        record(log, data)
        raise
    data.update({'exit_code': process.returncode, 'stdout': stdout.decode(errors='replace'),
                 'stderr': stderr.decode(errors='replace'),
                 'finished_at': dt.datetime.now(dt.timezone.utc).isoformat()})
    record(log, data)
    return {key: data[key] for key in ('exit_code', 'stdout', 'stderr')}


async def main():
    shutdown = manual_campaign.Shutdown()
    shutdown.install()
    try:
        receipt, source = manual_campaign._admit_package(args['package_dir'], args['revision'], args['spec'])
        for field in ('source_sha256', 'binary_sha256', 'manifest_sha256', 'sha256'):
            if receipt[field] != go['qualified_package'][field]:
                raise ValueError('authorized package differs: ' + field)
        if source['tree_sha256'] != go['source_tree_sha256']:
            raise ValueError('authorized source tree differs')
        result = await manual_campaign.run(config, execute=execute, watch_stop_usd=watch_stop_usd,
                                           budget_value=budget_value, shutdown=shutdown, **args)
    except BaseException as error:
        if isinstance(error, asyncio.CancelledError) and shutdown.signum is not None:
            error = manual_campaign.CampaignInterrupted(shutdown.signum)
        record(logs / 'original-error.json', {'type': type(error).__name__, 'message': str(error),
                                             'traceback': traceback.format_exc()})
        state_path = output / 'state.json'
        if state_path.is_file():
            state = json.loads(state_path.read_text())
            if state.get('lease_token') and not state.get('cleanup_verified'):
                try:
                    await manual_campaign.recover_cleanup(config, run_id=state['run_id'],
                                                          state_path=state_path, execute=execute)
                except BaseException as cleanup_error:
                    record(logs / 'recovery-error.json', {'type': type(cleanup_error).__name__,
                        'message': str(cleanup_error), 'traceback': traceback.format_exc()})
        if shutdown.signum is not None:
            # A bare raise would re-raise the original CancelledError or group
            # and the wrapper would exit 1 with a traceback.
            raise manual_campaign.CampaignInterrupted(shutdown.signum) from None
        raise
    record(output / 'full-result.json', result)
    print(json.dumps({'complete': True, 'parent_run_id': result['parent_run_id'],
                      'output': str(output)}, sort_keys=True), flush=True)


def entry():
    try:
        asyncio.run(main())
    except manual_campaign.CampaignInterrupted as error:
        print(json.dumps({'complete': False, 'interrupted': error.signum,
                          'exit_code': error.exit_code}, sort_keys=True),
              file=sys.stderr, flush=True)
        return error.exit_code
    return 0


if __name__ == '__main__':
    raise SystemExit(entry())
