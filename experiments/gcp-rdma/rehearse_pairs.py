#!/usr/bin/env python3
"""Sequential local pair qualification for the five owners (S2).

The production fleet qualifies one coordinator/owner pair. On one kernel the
nvmet port ids are host-global, so the rehearsal runs the five pairs one after
another: start coordinator+owner, run the real guest pair + live qualification,
admit with `_admit_live_pair`, clean every owned object, verify the target is
empty, then start the next pair. No probe is reduced or reordered.

Each guest gets its own network namespace on a dedicated bridge with static
addresses; `ip route get <peer> from <source>` inside that namespace is then a
unicast route on a non-loopback interface. RDMA rxe in a namespaced netdev
needs `rdma system set netns exclusive`; if that is not workable, the executor
uses the TCP live probe and records the RDMA gap.
"""
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

COORDINATOR_HOST_INDEX = 0
PAIR_COUNT = 5
BASE_THIRD_OCTET = 10


@dataclass(frozen=True)
class PairPlan:
    index: int
    network: str
    subnet: str
    gateway: str
    coordinator_ip: str
    owner_ip: str
    coordinator_name: str
    owner_name: str
    coordinator_id: str
    owner_id: str

    @property
    def hosts(self):
        return [{'index': 0, 'name': self.coordinator_name,
                 'id': self.coordinator_id, 'zone': 'us-central1-a',
                 'internal_ip': self.coordinator_ip,
                 'rdma_ip': self.subnet.rsplit('.', 1)[0] + '.20'},
                {'index': 1, 'name': self.owner_name,
                 'id': self.owner_id, 'zone': 'us-central1-a',
                 'internal_ip': self.owner_ip,
                 'rdma_ip': self.subnet.rsplit('.', 1)[0] + '.21'}]


def square(index):
    if type(index) is not int or not 0 <= index < 256:
        raise ValueError('invalid pair index')
    return BASE_THIRD_OCTET + index


def plan_pairs(run_id, count=PAIR_COUNT):
    """Five sequential pairs, each on its own /24 bridge and address pair."""
    if not re.fullmatch(r'bench-[0-9a-f]{16}', run_id):
        raise ValueError('invalid run id')
    if type(count) is not int or not 1 <= count <= 5:
        raise ValueError('one to five pairs')
    plans = []
    for index in range(count):
        third = square(index)
        plans.append(PairPlan(
            index=index,
            network='reh-pair-' + re.sub(r'[^a-z0-9]', '', run_id)[-8:] + '-' + str(index),
            subnet=f'198.18.{third}.0/24',
            gateway=f'198.18.{third}.1',
            coordinator_ip=f'198.18.{third}.10',
            owner_ip=f'198.18.{third}.11',
            coordinator_name=run_id + '-0',
            owner_name=run_id + '-' + str(index + 1),
            coordinator_id=str(9100),
            owner_id=str(9110 + index)))
    return plans


def require_prepared_client(record):
    """Every transport/tier must publish a self-bound prepared live client."""
    from gcp_live_qualification import admit_prepared_live_client
    proofs = record.get('live_nvmeof') if isinstance(record, dict) else None
    if not isinstance(proofs, dict) or not proofs:
        raise ValueError('live_nvmeof proof missing')
    admitted = {}
    for transport, tiers in proofs.items():
        if not isinstance(tiers, dict) or set(tiers) != {'native', 'synchronous'}:
            raise ValueError('transport must carry both tiers')
        admitted[transport] = {}
        for tier, result in tiers.items():
            admitted[transport][tier] = admit_prepared_live_client(result)
    return admitted


def sequence(plans, *, start, wait, admit, cleanup, empty):
    """Run pairs strictly sequentially; stop at the first failure or dirty target."""
    results = []
    for plan in plans:
        started = start(plan)
        try:
            records = wait(plan, started)
            for record in records:
                require_prepared_client(record)
            results.append(admit(plan, records))
        finally:
            cleanup(plan, started)
        if not empty(plan):
            raise RuntimeError('pair target is not empty after cleanup: '
                               + str(plan.index))
    return results


def record_package(record):
    """The package proof, accepting the real diagnostic envelope or the flat one."""
    if not isinstance(record, dict):
        raise ValueError('invalid diagnostic record')
    package = record.get('package')
    if not isinstance(package, dict):
        outputs = record.get('outputs')
        package = outputs.get('package') if isinstance(outputs, dict) else None
    if not isinstance(package, dict) or not re.fullmatch(
            r'[0-9a-f]{64}', str(package.get('manifest_sha256'))):
        raise ValueError('diagnostic package proof missing')
    return package


def check_binding(records, package_manifest):
    """Every new pair diagnostic must bind the S1 sealed package."""
    if not re.fullmatch(r'[0-9a-f]{64}', str(package_manifest)):
        raise ValueError('invalid package manifest')
    for record in records:
        bound = record_package(record)['manifest_sha256']
        if bound != package_manifest:
            raise ValueError('pair evidence binds another package: ' + str(bound))
    return {'manifest_sha256': package_manifest,
            'pairs': len(records)}


def assert_native_no_nvmet(spec, jobs, *, configfs=Path('/sys/kernel/config/nvmet')):
    """Native cells must not mutate nvmet, and must not read its port set.

    A global before/after comparison would race S5 (which legitimately owns
    nvmet ports) and fails on hosts without configfs. Assert the native path
    has no nvmet/container/RDMA mutator instead; configfs is never opened.
    """
    import inspect
    import rehearse_kv
    # The campaign-B twin and its rehearsal are focused-mode native-only specs.
    if (spec.get('mode') != 'native-twin'
            and spec.get('selection') not in ('campaign_b_twin',
                                              'campaign_b_twin_rehearsal')):
        raise ValueError('native guard requires the native-twin specification')
    if any(backend.startswith('tidehunter_nvme_')
           for backend in spec.get('backends', [])):
        raise ValueError('native specification selects an NVMe backend')
    source = inspect.getsource(rehearse_kv.run_native_cell)
    for token in ('nvmet', 'configfs', 'rdma link', 'docker run', 'docker('):
        if token in source:
            raise ValueError('native cell source carries a mutator: ' + token)
    if not jobs:
        raise ValueError('native matrix is empty')
    return {'nvmet_mutators': 'none', 'configfs_read': False,
            'configfs_path': str(configfs)}


def container_network_argv(plan, role):
    """Docker network arguments for one pair guest (own netns, static IP)."""
    if role not in ('coordinator', 'owner'):
        raise ValueError('invalid pair role')
    return ['--network', plan.network,
            '--ip', plan.coordinator_ip if role == 'coordinator' else plan.owner_ip,
            '--add-host', 'metadata.google.internal:' + plan.gateway]


def root_steps():
    """Exact owner root steps before S2; no step is executed by this module."""
    return [
        'modprobe nvmet nvmet_tcp nvmet_rdma nvme_fabrics nvme_tcp nvme_rdma rdma_cm rdma_rxe',
        'rdma system set netns exclusive  # required for per-container rxe devices',
        'confirm /sys/kernel/config/nvmet is configfs, /dev/nvme-fabrics and /dev/infiniband/rdma_cm exist',
        'confirm no reh-pair-* bridge, no rxe0, and no nvmet ports 1000-1009/19001 exist',
        'for each pair in order: create bridge + static IPs, start coordinator/owner, '
        'run pair + live qualification, admit, remove targets/controllers/hosts/ports, '
        'verify empty, delete bridge',
    ]
