#!/usr/bin/env python3
"""Writes the node, storage node and SUI_SHARDED_WAL_CONFIG files of the soak.

Reads the variables of soak.env from the environment; usage: render.py <dir>.
"""
import json
import os
from pathlib import Path
import sys

BATCH_BYTES = 64 << 20

# Mainnet and testnet state-sync peers of docs.sui.io/operators/full-node
# (read 2 January 2027).
SEED_PEERS = {
    'mainnet': [
        ('mel-00.mainnet.sui.io', 'd32b55bdf1737ec415df8c88b3bf91e194b59ee3127e3f38ea46fd88ba2e7849'),
        ('ewr-00.mainnet.sui.io', 'c7bf6cb93ca8fdda655c47ebb85ace28e6931464564332bf63e27e90199c50ee'),
        ('ewr-01.mainnet.sui.io', '3227f8a05f0faa1a197c075d31135a366a1c6f3d4872cb8af66c14dea3e0eb66'),
        ('lhr-00.mainnet.sui.io', 'c619a5e0f8f36eac45118c1f8bda28f0f508e2839042781f1d4a9818043f732c'),
        ('sui-mainnet-ssfn-1.nodeinfra.com', '0c52ca8d2b9f51be4a50eb44ace863c05aadc940a7bd15d4d3f498deb81d7fc6'),
        ('sui-mainnet-ssfn-2.nodeinfra.com', '1dbc28c105aa7eb9d1d3ac07ae663ea638d91f2b99c076a52bbded296bd3ed5c'),
        ('sui-mainnet-ssfn-ashburn-na.overclock.run', '5ff8461ab527a8f241767b268c7aaf24d0312c7b923913dd3c11ee67ef181e45'),
        ('sui-mainnet-ssfn-dallas-na.overclock.run', 'e1a4f40d66f1c89559a195352ba9ff84aec28abab1d3aa1c491901a252acefa6'),
        ('ssn01.mainnet.sui.rpcpool.com', 'fadb7ccb0b7fc99223419176e707f5122fef4ea686eb8e80d1778588bf5a0bcd'),
        ('ssn02.mainnet.sui.rpcpool.com', '13783584a90025b87d4604f1991252221e5fd88cab40001642f4b00111ae9b7e'),
    ],
    'testnet': [
        ('yto-tnt-ssfn-01.testnet.sui.io', '2ed53564d5581ded9b6773970ac2f1c84d39f9edf01308ff5a1ffe09b1add7b3'),
        ('yto-tnt-ssfn-00.testnet.sui.io', '6563732e5ab33b4ae09c73a98fd37499b71b8f03c27b5cc51acc26934974aff2'),
        ('nrt-tnt-ssfn-00.testnet.sui.io', '23a1f7cd901b6277cbedaa986b3fc183f171d800cabba863d48f698f518967e1'),
        ('ewr-tnt-ssfn-00.testnet.sui.io', 'df8a8d128051c249e224f95fcc463f518a0ebed8986bbdcc11ed751181fecd38'),
        ('lax-tnt-ssfn-00.testnet.sui.io', 'f9a72a0a6c17eed09c27898eab389add704777c03e135846da2428f516a0c11d'),
        ('lhr-tnt-ssfn-00.testnet.sui.io', '9393d6056bb9c9d8475a3cf3525c747257f17c6a698a7062cbbd1875bc6ef71e'),
    ],
}


def servers(env):
    return [tuple(item.split('=', 1)) for item in env['STORAGE'].split()]


def sharded_wal(env):
    """`store/perpetual` and `checkpoints` on the storage hosts, everything else local."""
    group_bytes = BATCH_BYTES + 4096
    write_frame = (group_bytes + 8 + 4095) & ~4095
    recovery = 2 * (BATCH_BYTES + 8) + 3 * 4095
    inflight = (max(write_frame + 4095, recovery) + 4095) & ~4095
    port = int(env['CONTROL_PORT'])
    database = {
        'storage': {
            'partitions': list(range(len(servers(env)))),
            'batch_limits': {'max_operations': 200_000, 'max_encoded_bytes': BATCH_BYTES},
            'group_limits': {'max_batches': 8, 'max_encoded_bytes': group_bytes},
            'fragment_bytes': 128 << 20,
            'wal_file_bytes': 1 << 30,
            'max_batches_per_partition': 100_000,
            'max_reference_metadata_bytes': 16 << 20,
        },
        'endpoints': [
            {'partition': index, 'address': f'{address}:{port}', 'server_name': 'owner'}
            for index, (_, address) in enumerate(servers(env))
        ],
        'tls': {'transport': {'kind': 'tcp-trusted'}},
        'timeout': {'secs': 120, 'nanos': 0},
        'max_pending_batches': 64,
        'max_pending_bytes': 256 << 20,
        'live_nvme': {
            'host_nqn': 'nqn.2027-01.local.tidehunter:sui-soak',
            'host_id': [1] * 16,
            'max_inflight_requests': 64,
            'max_inflight_bytes': max(inflight, 256 << 20),
            'connect_timeout_ms': 120_000,
            'io_timeout_ms': 120_000,
        },
    }
    return {
        'root': f"{env['DB']}/live",
        'databases': {'store/perpetual': database, 'checkpoints': database},
    }


def storage_yaml(env, index, address):
    return f"""listen: {address}:{int(env['CONTROL_PORT'])}
tls:
  transport:
    kind: tcp-trusted
host:
  root: /var/lib/th-node/soak
  max_databases: 4
  trusted_coordinator_id: {[1] * 32}
  live_target_pool:
    address: {address}
    transport: {env['TRANSPORT']}
    public_port_base: {201 + 40 * index}
    public_service_base: {4620 + 100 * index}
    commissioning_port_base: {217 + 40 * index}
    commissioning_service_base: {4636 + 100 * index}
"""


def node_yaml(env):
    network = env['NETWORK']
    peers = ''.join(
        f'    - address: /dns/{host}/udp/8084\n      peer-id: {peer}\n'
        for host, peer in SEED_PEERS[network])
    # Retention 0 is what makes a TideHunter build relocate, and needs the RPC
    # indexes off; checkpoint retention 2 is what lets it prune at all.
    return f"""db-path: "{env['DB']}"
network-address: "/dns/localhost/tcp/8080/http"
metrics-address: "127.0.0.1:9184"
rpc:
  http-address: "127.0.0.1:9000"
  enable-indexing: false
p2p-config:
  listen-address: "0.0.0.0:8084"
  seed-peers:
{peers}genesis:
  genesis-file-location: "{env['GENESIS']}"
authority-store-pruning-config:
  num-latest-epoch-dbs-to-retain: 3
  epoch-db-pruning-period-secs: 3600
  num-epochs-to-retain: 0
  num-epochs-to-retain-for-checkpoints: 2
  max-checkpoints-in-batch: 10
  max-transactions-in-batch: 1000
  pruning-run-delay-seconds: 60
expensive-safety-check-config:
  enable-state-consistency-check: true
"""


def render(env, out):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'sharded-wal.json').write_text(json.dumps(sharded_wal(env), indent=2) + '\n')
    (out / 'node.yaml').write_text(node_yaml(env))
    for index, (host, address) in enumerate(servers(env)):
        (out / f'storage-{host}.yaml').write_text(storage_yaml(env, index, address))


if __name__ == '__main__':
    render(os.environ, sys.argv[1])
