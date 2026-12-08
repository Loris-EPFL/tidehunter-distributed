"""Extract the 2026-11-30 per-cell results used by brief v4 from the exported
controller tarballs. Read-only on checkpoint-work; writes data/new-campaign-cells.json.

Cell selection is exact: backend, cohort, profile, value size, 16 callers,
coordinator cache 0, completed status, base case (no -q8/-q16 geometry variants).
Repeats are kept as separate runs; nothing is pooled or interpolated.
"""
from pathlib import Path
import hashlib
import json
import tarfile

HERE = Path(__file__).resolve().parent
BRIEF = HERE.parent
W = HERE.parents[4]
OUT = BRIEF / 'data' / 'new-campaign-cells.json'
CAMPAIGNS = [
    {
        'label': 'five-owner',
        'tar': W / 'checkpoint-work/cluster-campaign-2026-11-25/final-2026-11-30e/five-owner-driver/results/controller.tar.gz',
        'state': W / 'checkpoint-work/cluster-campaign-2026-11-25/final-2026-11-30e/five-owner-driver/state.json',
        'fleet_id': 'bench-75fce0a4830d4a5e',
        'run_id': 'bench-0963c110e1cd45d3',
        'storage_machines': 5,
        'backend': 'tidehunter_nvme_rdma',
    },
    {
        'label': 'native-twin',
        'tar': W / 'checkpoint-work/cluster-campaign-2026-11-25/final-2026-11-30d/native-twin-driver/results/controller.tar.gz',
        'state': W / 'checkpoint-work/cluster-campaign-2026-11-25/final-2026-11-30d/native-twin-driver/state.json',
        'fleet_id': 'bench-64c50a2044ae4b8c',
        'run_id': 'bench-64c50a2044ae4b8c',
        'storage_machines': 1,
        'backend': 'native',
    },
]
SIZES = {64, 256, 1024, 4096, 8192, 65536}
PROFILES = {'write-concurrent', 'read-concurrent'}


def revision(state_path):
    state = json.loads(state_path.read_text())
    return state['package']['source_revision']


def tier_of(case, campaign):
    if campaign['backend'] == 'tidehunter_nvme_rdma':
        return case['job']['durability_tier']
    durability = case['backend']['configuration']['durability']
    return {'page_cache': 'page_cache', 'value_wal_group_barrier': 'group_barrier'}[durability]


def main():
    out = {'schema_version': 1,
           'selection': ('exported comparison.json cells with cohort primary_rf1, profile '
                         'write-concurrent or read-concurrent, 16 callers, coordinator cache 0, '
                         'completed status, base case id (no -q8/-q16 variants)'),
           'metric_definitions': {
               'rate': 'metrics.success_calls_per_second (successful scalar calls / original measurement span)',
               'p50_us': 'success population api_ns.p50 / 1000',
               'p99_us': 'success population api_ns.p99 / 1000',
               'mean_inflight': 'measurement_timeline.api_time_sum_ns / 1e9 / elapsed_seconds',
           },
           'campaigns': [], 'cells': []}
    for campaign in CAMPAIGNS:
        tar_path = campaign['tar']
        with tarfile.open(tar_path) as tar:
            member = tar.extractfile('comparison.json').read()
        comparison = json.loads(member)
        campaign_out = {k: campaign[k] for k in
                        ['label', 'fleet_id', 'run_id', 'storage_machines', 'backend']}
        campaign_out.update({'controller_tar': str(tar_path.relative_to(W)),
                             'controller_tar_sha256': hashlib.sha256(tar_path.read_bytes()).hexdigest(),
                             'comparison_member_sha256': hashlib.sha256(member).hexdigest(),
                             'revision': revision(campaign['state']),
                             'cases_in_export': len(comparison['cases'])})
        out['campaigns'].append(campaign_out)
        for case in comparison['cases']:
            job = case['job']
            if case['status'] != 'completed':
                continue
            if job['backend'] != campaign['backend'] or job['cohort'] != 'primary_rf1':
                continue
            if job['profile'] not in PROFILES or job['concurrency'] != 16:
                continue
            if job['value_size'] not in SIZES:
                continue
            if job['coordinator_cache_bytes'] != 0 or job['cache'] != 'off':
                continue
            if job['case_id'].endswith(('-q8', '-q16')):
                continue
            if job['profile'].startswith('write') and job['mix']['put'] != 100:
                continue
            if job['profile'].startswith('read') and job['mix']['read'] != 100:
                continue
            populations = [p for p in case['metrics']['populations'] if p['outcome'] == 'success']
            assert len(populations) == 1, case['case_id']
            population = populations[0]
            timeline = case['metrics']['measurement_timeline']
            out['cells'].append({
                'campaign': campaign['label'],
                'case_id': job['case_id'],
                'backend': job['backend'],
                'cohort': job['cohort'],
                'profile': job['profile'],
                'operation': population['operation'],
                'size': job['value_size'],
                'concurrency': job['concurrency'],
                'tier': tier_of(case, campaign),
                'repeat': job['repeat'],
                'coordinator_cache_bytes': job['coordinator_cache_bytes'],
                'measurement_operations': job['measurement_operations'],
                'rate': case['metrics']['success_calls_per_second'],
                'p50_us': population['api_ns']['p50'] / 1000.0,
                'p99_us': population['api_ns']['p99'] / 1000.0,
                'mean_inflight': (timeline['api_time_sum_ns'] / 1e9
                                  / case['metrics']['elapsed_seconds']),
                'elapsed_seconds': case['metrics']['elapsed_seconds'],
            })
    out['cells'].sort(key=lambda c: (c['backend'], c['profile'], c['size'], c['tier'], c['repeat']))
    OUT.write_text(json.dumps(out, indent=2) + '\n')
    print(f"Wrote {OUT.relative_to(BRIEF)}: {len(out['cells'])} cells")
    for campaign in out['campaigns']:
        print(campaign['label'], campaign['revision'], campaign['controller_tar_sha256'],
              campaign['comparison_member_sha256'])


if __name__ == '__main__':
    main()
