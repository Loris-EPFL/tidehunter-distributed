#!/usr/bin/env python3
"""Reviewed replay client memory peaks for the fair and parallel campaigns.

The replay memory admission (`replay_memory.admit`) admits one peak per replay
memory shape. A shape is the set of job fields that scale the client cgroup:
the fixture manifest, the backend, the key count, the value size, the batch
size, the client shard count, the repetition count and the native WAL geometry.
The pipeline depth, the caller count, the owner count and the case identity are
not part of the shape; every measured peak below varies by less than 1% across
them.

A reviewed peak is the largest measured peak of the shape among the cited
evidence. The admission rule then needs at least 25% headroom between that peak
and the 32 GiB client cap (`gcp_runtime.REPLAY_CLIENT_TARGET_MIB`). Every entry
below keeps at least 3.2x headroom.

Measured evidence (GCP `z4m-highmem-16`, cgroup client samples):
- 4,096 repetitions, native, peak 7,072,100,352 B: `fair_cloudfit_mem_native`
  (out15) `q6-replay-k2-o1-native-r0`; the other eleven native 4,096 cells
  measured 7,062,392,832-7,072,100,352 B.
- 4,096 repetitions, distributed, peak 7,096,778,752 B:
  `fair_cloudfit_mem_5` (W3) `q6-replay-k4-o5`; W2 `k8-o2` measured
  7,056,588,800 B and W3 `k8-o5` 7,095,140,352 B.
- 6,144 repetitions, native, peak 10,560,966,656 B:
  `04-fair_nextreduced_mem_native` (tail2) `q6-replay-k4-c1-o1` repeats 0-2
  measured 10,560,966,656, 10,504,167,424 and 10,504,376,320 B.
- 6,144 repetitions, distributed, peak 8,959,832,064 B:
  `out-parallel2/02-fair_parallel_dist` `PARRD-replay-k16-c64-r0`; the other
  parallel cells measured 8,949,317,632-8,959,832,064 B, and tail2
  `q6-replay-k4-c{1,8}-o1` (including its maximum, c8 r1) measured
  8,900,612,096-8,905,457,664 B.

Every cited file is a reviewed envelope `{case_id, window, job, artifact}`:
`job` is the measured campaign job, `artifact` is the controller's compact
`cgroup-memory.json`. `admit` recomputes the full workload digest, the memory
shape digest and the peak from those bytes, so a stale or misfiled envelope
fails admission.
"""
import argparse
import hashlib
import json
from pathlib import Path

import replay_memory


EVIDENCE = 'experiments/kv-comparison/replay-evidence/'
SHAPE = {'keys': 4096, 'value_size': 1024, 'batch_size': 32,
         'client_shards': 1, 'native_wal_geometry': 'small'}
NATIVE = 'native'
DISTRIBUTED = 'tidehunter_nvme_rdma'
# (backend, repetitions) -> reviewed peak and its evidence envelopes.
REVIEWED = {
    (NATIVE, 4096): {
        'qualified_peak_bytes': 7_072_100_352,
        'evidence': [('r4096-native.json',
                      '418ac432b985a46188eb07723cc17fae63f784c20e052daae141c46d05e97119')],
    },
    (DISTRIBUTED, 4096): {
        'qualified_peak_bytes': 7_096_778_752,
        'evidence': [('r4096-dist-w3.json',
                      '0f9a0539f3a90f50616ab5311dba36d9886f574fe3da854d66c39b37b83b5dde'),
                     ('r4096-dist-w2.json',
                      'b4e2977f4911cb2a0e0c11d3f57e24a95e4ad15b63e12584e291b596e5d34a10')],
    },
    (NATIVE, 6144): {
        'qualified_peak_bytes': 10_560_966_656,
        'evidence': [('r6144-native-r0.json',
                      '0a90b6f1de2372021d9786a5ba093b975da71cd38c236971314e00865458a189'),
                     ('r6144-native-r1.json',
                      '1014a1915d87380fab52626a9d52eb06d754de55c20182523973f9c27d554a8c'),
                     ('r6144-native-r2.json',
                      '86c1c3a96ccdafb57421efb3f43a3c5af32a815f18e92ba3c8968e3e323e4b90')],
    },
    (DISTRIBUTED, 6144): {
        'qualified_peak_bytes': 8_959_832_064,
        'evidence': [('r6144-dist-par.json',
                      'eaa4ac86e886eb9613ca036205d399cdd251e6793338e976957c6c8d5651cf57'),
                     ('r6144-dist-tail2.json',
                      '2ac04bb015be198540906bbf8d35d3b8de9be21e216c5bf894477dbc133f8af7'),
                     ('r6144-dist-tail2-c8.json',
                      'f1c132a8494794bcb0c8d6523945c77050ad3de4d871782ec185c0edbc54579e')],
    },
}


def source_root():
    return Path(__file__).resolve().parents[2]


def fixture_sha256(source=None):
    root = source_root() if source is None else Path(source).resolve(strict=True)
    return hashlib.sha256(
        (root / 'experiments/sui-mainnet/fixture/manifest.json').read_bytes()).hexdigest()


def reviewed_peak(job, fixture_sha):
    """The reviewed peak of one replay job, or None when its shape is unreviewed."""
    shape = replay_memory.memory_workload(job)
    key = (shape['backend'], shape['repetitions'])
    entry = REVIEWED.get(key)
    if entry is None or {name: shape[name] for name in SHAPE} != SHAPE:
        return None
    return entry['qualified_peak_bytes']


def policy(jobs, fixture_sha=None):
    """The reviewed admission policy of the replay jobs in `jobs`."""
    digest = fixture_sha256() if fixture_sha is None else fixture_sha
    workloads = {}
    for job in jobs:
        if job.get('case_kind') != 'mainnet_replay':
            continue
        peak = reviewed_peak(job, digest)
        if peak is None:
            continue
        shape = replay_memory.memory_workload_sha256(job, digest)
        workloads[shape] = {
            'qualified_peak_bytes': peak,
            'evidence': [{'path': EVIDENCE + name, 'sha256': sha}
                         for name, sha in REVIEWED[(job['backend'],
                                                    job['repetitions'])]['evidence']],
        }
    return {'workloads': workloads} if workloads else {}


def _write_json(path, value):
    path.write_text(json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n')


def requalify(root, source=None):
    """Requalify an extracted archived window against the reviewed table.

    The window must hold `matrix.json` and one extracted `cases/<case_id>/`
    directory per case. The function rewrites only the planned admission of each
    replay artifact and the receipt bindings that point at it. It unwinds the
    bound `case-summary.json` so the report recomputes the row, and adds the
    reviewed policy to the window's specification.
    """
    root = Path(root).resolve(strict=True)
    source = source_root() if source is None else Path(source).resolve(strict=True)
    digest = fixture_sha256(source)
    matrix_path = root / 'matrix.json'
    matrix = json.loads(matrix_path.read_text())
    jobs = matrix.get('jobs', [])
    planned = policy(jobs, digest)
    if not planned:
        raise ValueError('the window has no reviewed replay memory shape')
    matrix.setdefault('spec', {})['replay_memory'] = planned
    requalified = 0
    for job in jobs:
        if job.get('case_kind') != 'mainnet_replay':
            continue
        shape = replay_memory.memory_workload_sha256(job, digest)
        entry = planned['workloads'].get(shape)
        if entry is None:
            continue
        directory = root / 'cases' / job['case_id']
        receipt = json.loads((directory / 'receipt.json').read_text())
        if receipt.get('job') != job or receipt.get('status') != 'completed':
            raise ValueError('replay receipt differs from the matrix or did not complete')
        binding = receipt['cgroup_memory_evidence']
        if binding.get('path') != 'cgroup-memory.json':
            raise ValueError('invalid archived cgroup artifact path')
        path = directory / binding['path']
        artifact = replay_memory.read_artifact(path, binding['sha256'])
        if artifact['admission']['workload_sha256'] != replay_memory.workload_sha256(job, digest):
            raise ValueError('replay artifact differs from the planned workload')
        original = binding['sha256']
        admission = {**artifact['admission'],
                     'memory_workload_sha256': shape,
                     'qualified_peak_bytes': entry['qualified_peak_bytes']}
        artifact = {**artifact, 'admission': admission,
                    'requalified': {'reviewed_peak_bytes': entry['qualified_peak_bytes'],
                                    'source_sha256': original}}
        _write_json(path, artifact)
        binding['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        receipt['cgroup_memory_evidence'] = binding
        receipt['replay_memory'] = replay_memory.assess(artifact, admission)
        summary = directory / 'case-summary.json'
        summary_binding = receipt.get('case_summary')
        if (isinstance(summary_binding, dict)
                and summary_binding.get('path') == 'case-summary.json'
                and summary.exists()):
            # Rewrite the bound row; a trimmed export may lack the samples the
            # full summarizer reads.
            row = json.loads(summary.read_text())
            row['replay_memory'] = receipt['replay_memory']
            row['status'] = 'completed'
            if (row.get('classification') or {}).get('source') == 'replay_memory':
                row.pop('classification', None)
            _write_json(summary, row)
            receipt['case_summary'] = {
                'path': 'case-summary.json',
                'sha256': hashlib.sha256(summary.read_bytes()).hexdigest()}
        else:
            receipt.pop('case_summary', None)
            if summary.exists():
                summary.unlink()
        _write_json(directory / 'receipt.json', receipt)
        requalified += 1
    _write_json(matrix_path, matrix)
    return {'requalified': requalified, 'shapes': len(planned['workloads'])}


def main():
    parser = argparse.ArgumentParser(
        description='Requalify extracted replay windows against the reviewed peak table.')
    parser.add_argument('root', type=Path, help='window root with matrix.json and cases/')
    parser.add_argument('--source', type=Path, default=None,
                        help='sealed source root; defaults to this checkout')
    arguments = parser.parse_args()
    print(json.dumps(requalify(arguments.root, arguments.source), sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
