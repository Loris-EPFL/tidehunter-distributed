"""End-to-end orchestration against a fake Sui network.

The three binaries are small stand-ins with the same command-line and HTTP
surface: `sui` writes a genesis tree, `sui-node` serves `/metrics` and JSON-RPC
from the patched config, `stress` serves client metrics and prints the final
table. The real binaries are validated separately; this test pins the harness
wiring (genesis naming, config patches, readiness, sampling, phase windows,
report, teardown) without a 30 GB build.
"""
import json
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent

FAKE = r'''#!/usr/bin/env python3
import json
import os
import re
import signal
import socket
import sys
import time
import threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

def port_of(address):
    return int(str(address).rsplit(':', 1)[1])

def host_of(address):
    return str(address).rsplit(':', 1)[0]

class Metrics:
    def __init__(self):
        self.start = time.monotonic()
        self.rate = 0.0
        self.duration = 0.0
        self.kind = 'node'
        self.stop = threading.Event()

    def node_text(self):
        elapsed = time.monotonic() - self.start
        n = max(1, int(elapsed * 20))
        lines = ['# TYPE transaction_driver_settlement_finality_latency histogram']
        for le, fraction in (('0.05', 0.6), ('0.1', 0.9), ('0.5', 0.99), ('+Inf', 1.0)):
            lines.append('transaction_driver_settlement_finality_latency_bucket'
                         '{tx_type="owned",ping="false",le="%s"} %d' % (le, int(n * fraction)))
        lines.append('transaction_driver_settlement_finality_latency_sum'
                     '{tx_type="owned",ping="false"} %.3f' % (n * 0.08))
        lines.append('transaction_driver_settlement_finality_latency_count'
                     '{tx_type="owned",ping="false"} %d' % n)
        lines.append('transaction_driver_total_transactions_submitted'
                     '{tx_type="owned",ping="false"} %d' % n)
        lines.append('last_executed_checkpoint_age_ms{pct="500"} 1200')
        lines.append('last_executed_checkpoint_age_ms{pct="990"} 4000')
        lines.append('last_executed_checkpoint_age_ms_sum 1200')
        lines.append('last_executed_checkpoint_age_ms_count 1')
        lines.append('uptime %.1f' % elapsed)
        lines.append('last_executed_checkpoint %d' % (1 + int(elapsed)))
        lines.append('checkpoint_exec_epoch 0')
        lines.append('tidehunter_adapter{namespace="store/perpetual",stat="cache_hits"} %d'
                     % int(elapsed * 100))
        return '\n'.join(lines) + '\n'

    def client_text(self):
        elapsed = time.monotonic() - self.start
        n = max(1, int(self.rate * elapsed))
        lines = ['# TYPE latency_s histogram']
        for le, fraction in (('0.001', 0.05), ('0.01', 0.55), ('0.05', 0.95),
                             ('0.1', 1.0), ('+Inf', 1.0)):
            lines.append('latency_s_bucket{workload="transfer_object",le="%s"} %d'
                         % (le, int(n * fraction)))
        lines.append('latency_s_sum{workload="transfer_object"} %.4f' % (n * 0.02))
        lines.append('latency_s_count{workload="transfer_object"} %d' % n)
        lines.append('num_success{workload="transfer_object",client_type="local"} %d' % n)
        lines.append('num_error{workload="transfer_object",type="x",client_type="local"} 0')
        lines.append('num_submitted{workload="transfer_object"} %d' % n)
        lines.append('num_in_flight{workload="transfer_object"} 3')
        return '\n'.join(lines) + '\n'


def serve(metrics, metrics_port, rpc_port, stop):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            body = (metrics.client_text() if metrics.kind == 'client'
                    else metrics.node_text()).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'text/plain')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            length = int(self.headers.get('Content-Length', 0))
            self.rfile.read(length)
            body = json.dumps({'jsonrpc': '2.0', 'id': 1,
                               'result': '1'}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(('127.0.0.1', metrics_port), Handler)
    rpc = ThreadingHTTPServer(('127.0.0.1', rpc_port), Handler) if rpc_port else None
    threading.Thread(target=server.serve_forever, daemon=True).start()
    if rpc is not None:
        threading.Thread(target=rpc.serve_forever, daemon=True).start()
    return server, rpc


def sui(argv):
    if argv and argv[0] == 'genesis':
        workdir = Path(argv[argv.index('--working-dir') + 1])
        workdir.mkdir(parents=True, exist_ok=True)
        addresses = []
        configs = []
        for index in range(4):
            network = 39001 + 10 * index
            address = '/ip4/127.0.0.1/tcp/%d/https' % network
            addresses.append(address)
            (workdir / ('127.0.0.1-%d.yaml' % network)).write_text(
                'db-path: %s\n'
                'network-address: %s\n'
                'json-rpc-address: 127.0.0.1:%d\n'
                'metrics-address: 127.0.0.1:%d\n'
                'admin-interface-port: %d\n'
                'consensus-config:\n  db-path: %s\n  db-retention-epochs: 0\n'
                'p2p-config:\n  listen-address: 127.0.0.1:%d\n  external-address: %s\n'
                % (workdir / ('authorities_db/%d' % index), address,
                   39100 + index, 39110 + index, 45100 + index,
                   workdir / ('consensus_db/%d' % index), 39120 + index, address))
            configs.append({'network-address': address})
        (workdir / 'network.yaml').write_text(json.dumps({'validator_configs': configs}))
        (workdir / 'fullnode.yaml').write_text(
            'db-path: %s\njson-rpc-address: 0.0.0.0:9000\n'
            'metrics-address: 127.0.0.1:39130\nadmin-interface-port: 45130\n'
            'p2p-config:\n  listen-address: 0.0.0.0:8084\n'
            % (workdir / 'full_node_db'))
        (workdir / 'genesis.blob').write_bytes(b'fake-genesis')
        (workdir / 'sui.keystore').write_text('[]')
        (workdir / 'client.yaml').write_text('{}')
        return 0
    if argv and argv[0] == 'keytool':
        print(json.dumps({'keys': [{'sui_address': '0x' + '11' * 32}]}))
        return 0
    return 1


def export_shapes():
    """What the fork's SUI_SHARDED_WAL_SCHEMA_OUTPUT writes on a native open."""
    output = os.environ.get('SUI_SHARDED_WAL_SCHEMA_OUTPUT')
    if not output:
        return
    for namespace in ('store/perpetual', 'checkpoints'):
        directory = Path(output) / namespace
        directory.mkdir(parents=True, exist_ok=True)
        (directory / 'shape.json').write_text('{}')
        (directory / 'shape.yaml').write_text('tables: []\n')
        (directory / 'manifest.json').write_text(json.dumps({
            'namespace': namespace, 'path': str(directory), 'backend': 'native'}))


def sui_node(argv):
    import yaml
    config = yaml.safe_load(Path(argv[argv.index('--config-path') + 1]).read_text())
    export_shapes()
    metrics = Metrics()
    # Validators do not expose JSON-RPC: `build_http_servers` returns early for
    # every non-fullnode. Only a fullnode (no consensus-config) serves it.
    rpc_port = (0 if config.get('consensus-config')
                else port_of(config['json-rpc-address']))
    serve(metrics, port_of(config['metrics-address']), rpc_port,
          threading.Event())
    signal.signal(signal.SIGTERM, lambda *args: os._exit(0))
    while True:
        time.sleep(1)


def stress(argv):
    import yaml
    qps = int(argv[argv.index('--target-qps') + 1])
    duration = argv[argv.index('--run-duration') + 1]
    seconds = int(str(duration).rstrip('s'))
    stats_path = (argv[argv.index('--benchmark-stats-path') + 1]
                  if '--benchmark-stats-path' in argv else None)
    client_port = int(argv[argv.index('--client-metric-port') + 1])
    metrics = Metrics()
    metrics.kind = 'client'
    metrics.rate = float(qps)
    serve(metrics, client_port, 0, threading.Event())
    time.sleep(seconds + 0.5)
    n = int(qps * seconds)
    if stats_path:
        Path(stats_path).write_text(json.dumps({
            'duration': {'secs': seconds, 'nanos': 0},
            'num_error_txes': 0, 'num_expected_error_txes': 0,
            'num_success_txes': n, 'num_success_cmds': n, 'total_gas_used': 1000}))
    print('Benchmark Report:')
    print('+--------------+--------+--------+--------+------------------+'
          '----------------+----------------+----------------+')
    print('| duration(s)  | tps    | cps    | error% | latency (min)  |'
          ' latency (p50)  | latency (p99)  |')
    print('| %d | %.2f | %.2f | 0 | 10 | 30 | 90 |' % (seconds, qps, qps))
    return 0


def storage_node(argv):
    import yaml
    launch = yaml.safe_load(Path(argv[argv.index('--experimental-storage-node') + 1]).read_text())
    Path(launch['ready_file']).write_text(launch['listen'])
    signal.signal(signal.SIGTERM, lambda *args: os._exit(0))
    while not Path(launch['stop_file']).exists():
        time.sleep(0.05)
    Path(launch['ready_file']).unlink(missing_ok=True)
    return 0


def main():
    name = Path(sys.argv[0]).name
    argv = sys.argv[1:]
    if name == 'sui':
        return sui(argv)
    if name == 'sui-node':
        return sui_node(argv)
    if name == 'stress':
        return stress(argv)
    if name == 'storage-node':
        return storage_node(argv)
    return 2


if __name__ == '__main__':
    sys.exit(main())
'''


class MixedEndToEnd(unittest.TestCase):
    """The mixed pipeline under the machine-wide lock, with fake binaries."""

    def setUp(self):
        import fcntl
        import os
        import shutil
        if os.environ.get('SUI_TPS_LOCKED_TEST') != '1':
            self.skipTest('set SUI_TPS_LOCKED_TEST=1 to take the rehearsal lock')
        if shutil.which('docker') is None:
            self.skipTest('the root wrapper needs docker')
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        for name in ('sui', 'sui-node', 'stress', 'storage-node'):
            target = self.bin / name
            target.write_text(FAKE)
            target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP)
        self.lock = os.open('/var/lib/th-reh/.kv-rehearsal.lock', os.O_RDONLY)
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(self.lock)
            self.skipTest('the rehearsal lock is held by another run')

    def tearDown(self):
        import fcntl
        import os
        fcntl.flock(self.lock, fcntl.LOCK_UN)
        os.close(self.lock)

    def test_mixed_run_provisions_owners_and_reports(self):
        workdir = self.root / 'run'
        command = [sys.executable, str(HERE / 'run.py'),
                   '--mode', 'mixed', '--root', '--allow-unlocked',
                   '--bin-dir', str(self.bin), '--workdir', str(workdir),
                   '--targets', '40,57', '--phase-seconds', '2',
                   '--warmup-seconds', '0', '--workers', '2',
                   '--client-threads', '2', '--server-threads', '2',
                   '--sui-commit', 'test', '--engine-snapshot', 'test']
        result = subprocess.run(command, capture_output=True, text=True, timeout=900)
        self.assertEqual(result.returncode, 0, result.stdout[-4000:] + result.stderr[-4000:])
        document = json.loads((workdir / 'results.json').read_text())
        self.assertEqual(document['mode'], 'mixed')
        self.assertEqual(document['placement']['remote_namespaces'],
                         ['store/perpetual', 'checkpoints'])
        self.assertEqual(document['placement']['owner_processes'], 8)
        self.assertEqual(len(document['phases']), 2)
        self.assertGreater(document['phases'][0]['client']['tps'], 0)
        roles = [record['role'] for record in document['teardown']]
        self.assertEqual(sum(role.startswith('owner-') for role in roles), 8)
        self.assertTrue(all(record['still_alive'] is False
                            for record in document['teardown']))
        config = json.loads((workdir / 'deploy/validator-0/config.json').read_text())
        self.assertEqual(set(config['databases']),
                         {'store/perpetual', 'checkpoints'})
        self.assertEqual(config['databases']['store/perpetual']['live_nvme']
                         ['leased_durability'], 'native')
        fullnode = json.loads((workdir / 'deploy/fullnode/config.json').read_text())
        self.assertEqual(fullnode['databases'], {})
        self.assertTrue((workdir / 'logs/preflight.log').is_file())
        self.assertIn('mixed', (workdir / 'report.md').read_text())
        self.assertTrue((workdir / 'genesis/genesis.blob').is_file())
        # Owner WAL trees are bulk data and are gone; their configs remain.
        self.assertFalse(any((workdir / 'deploy').glob('*/*/node-*/storage')))
        self.assertTrue((workdir / 'deploy/validator-0/nodes.json').is_file())


class EndToEnd(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.bin = self.root / 'bin'
        self.bin.mkdir()
        source = self.bin / 'fake.py'
        source.write_text(FAKE)
        for name in ('sui', 'sui-node', 'stress', 'storage-node'):
            target = self.bin / name
            target.write_text(FAKE)
            target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP)

    def run_native(self, workdir, *extra):
        command = [sys.executable, str(HERE / 'run.py'),
                   '--mode', 'native', '--bin-dir', str(self.bin),
                   '--workdir', str(workdir), '--targets', '50',
                   '--phase-seconds', '2', '--warmup-seconds', '0',
                   '--workers', '2', '--client-threads', '2',
                   '--server-threads', '2', '--sui-commit', 'test',
                   '--engine-snapshot', 'test', *extra]
        result = subprocess.run(command, capture_output=True, text=True, timeout=300)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads((workdir / 'results.json').read_text())

    def test_genesis_can_be_reused_between_arms(self):
        first = self.run_native(self.root / 'arm1')
        second = self.run_native(self.root / 'arm2',
                                 '--genesis-from', str(self.root / 'arm1'))
        self.assertEqual(first['genesis']['sha256'], second['genesis']['sha256'])
        self.assertTrue(second['genesis']['source'].endswith('arm1/genesis'))
        self.assertIn('reused genesis',
                      (self.root / 'arm2/logs/genesis.log').read_text())
        # The reused tree is re-patched for the new run's own database paths.
        config = (self.root / 'arm2/genesis/validator-config-0.yaml').read_text()
        self.assertIn(str(self.root / 'arm2/data/validator-0'), config)
        self.assertNotIn(str(self.root / 'arm1/data/validator-0'), config)

    def test_native_run_produces_a_labelled_report(self):
        workdir = self.root / 'run'
        command = [sys.executable, str(HERE / 'run.py'),
                   '--mode', 'native', '--bin-dir', str(self.bin),
                   '--workdir', str(workdir), '--targets', '50,71',
                   '--phase-seconds', '2', '--warmup-seconds', '0',
                   '--workers', '2', '--client-threads', '2',
                   '--server-threads', '2', '--sui-commit', 'test',
                   '--engine-snapshot', 'test']
        result = subprocess.run(command, capture_output=True, text=True, timeout=300)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        document = json.loads((workdir / 'results.json').read_text())
        self.assertEqual(document['label'], 'LOCAL')
        self.assertEqual(document['mode'], 'native')
        self.assertEqual(len(document['phases']), 2)
        for phase in document['phases']:
            self.assertGreater(phase['client']['tps'], 0)
            self.assertIsNotNone(phase['client']['latency']['p50'])
            self.assertIsNotNone(phase['summary']['settlement']['p50'])
            self.assertEqual(phase['summary']['last_executed_checkpoint'], None
                             if False else phase['summary']['last_executed_checkpoint'])
            self.assertGreaterEqual(phase['summary']['last_executed_checkpoint'], 1)
            # Idle Python stand-ins may accrue zero clock ticks, but their RSS
            # and the host disk counters must be attributed.
            self.assertGreaterEqual(phase['summary']['node_cpu_cores'], 0.0)
            validators = [row for row in phase['resources']['processes'].values()
                          if str(row['role']).startswith('validator')]
            self.assertEqual(len(validators), 4)
            self.assertTrue(all(row['rss_bytes'] > 0 for row in validators))
            self.assertGreaterEqual(
                phase['summary']['disk_write_bytes_per_second'], 0)
            self.assertTrue(phase['resources']['hosts'])
        self.assertTrue(all(record['still_alive'] is False
                            for record in document['teardown']))
        text = (workdir / 'report.md').read_text()
        self.assertIn('# LOCAL Sui TPS run - native', text)
        self.assertIn('## Load profile and provenance', text)
        self.assertIn('| p1 | 50 |', text)
        self.assertIn('| p2 | 71 |', text)
        # Bulk data is deleted by default; the plan, logs, genesis evidence and
        # report remain.
        self.assertFalse((workdir / 'data').exists())
        self.assertTrue((workdir / 'genesis/validator-config-0.yaml').is_file())
        self.assertTrue((workdir / 'plan.json').is_file())
        self.assertTrue((workdir / 'logs/validator-0.log').is_file())


if __name__ == '__main__':
    unittest.main()
