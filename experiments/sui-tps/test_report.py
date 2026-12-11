"""Report assembly and rendering from saved metrics; no process, no scrape."""
from pathlib import Path
import json
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / 'fixtures'
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import metrics
import plan as planning
import report


def fixture(name):
    return (FIXTURES / name).read_text()


def rows(window):
    common = dict(rss_bytes=0, hwm_bytes=0, swap_bytes=0, rchar=0, wchar=0,
                  syscr=0, syscw=0, read_bytes=0, write_bytes=0,
                  swap_in=None, swap_out=None, device_read_bytes=None,
                  device_write_bytes=None, exited=False, host='laptop')
    return [
        dict(common, role='validator-0', pid='10', unix_ns=1, cpu_seconds=10.0,
             rss_bytes=900 << 20),
        dict(common, role='validator-0', pid='10', unix_ns=2, cpu_seconds=10 + window,
             rss_bytes=1024 << 20, hwm_bytes=1100 << 20,
             read_bytes=window * 1024 * 1024, write_bytes=window * 2 * 1024 * 1024),
        dict(common, role='validator-1', pid='11', unix_ns=1, cpu_seconds=5.0,
             rss_bytes=800 << 20),
        dict(common, role='validator-1', pid='11', unix_ns=2, cpu_seconds=5 + window / 2,
             rss_bytes=850 << 20, hwm_bytes=900 << 20,
             read_bytes=window * 512 * 1024, write_bytes=window * 1024 * 1024),
        dict(common, role='owner-0-ns0-p0', pid='12', unix_ns=1, cpu_seconds=1.0,
             rss_bytes=100 << 20),
        dict(common, role='owner-0-ns0-p0', pid='12', unix_ns=2,
             cpu_seconds=1.0 + window,
             rss_bytes=120 << 20, read_bytes=window * 100 * 1024,
             write_bytes=window * 300 * 1024),
        dict(common, role='host', pid='', unix_ns=1, cpu_seconds=None,
             device_read_bytes=10_000, device_write_bytes=20_000,
             swap_in=1, swap_out=2),
        dict(common, role='host', pid='', unix_ns=2, cpu_seconds=None,
             device_read_bytes=10_000 + window * 10 * 1024 * 1024,
             device_write_bytes=20_000 + window * 40 * 1024 * 1024,
             swap_in=1, swap_out=2),
    ]


def host_rows(window):
    """Two host samples: 60 % busy, no swapping, full utilisation on one disk."""
    return [dict(unix_ns=index * 10**9,
                 cpu={'cpu0': (index * 1000, index * 400),
                      'cpu1': (index * 1000, index * 400)},
                 load=[8.0, 7.0, 6.0],
                 mem={'MemAvailable': 6 << 30},
                 vmstat={'pswpin': 0, 'pswpout': 0},
                 psi={'cpu': {'some': {'avg10': 12.0}},
                      'memory': {'some': {'avg10': 1.0}},
                      'io': {'some': {'avg10': 30.0}}},
                 block={'nvme0n1': dict(read_ios=index * 100,
                                        read_sectors=index * 2048 * 100,
                                        write_ios=index * 100,
                                        write_sectors=index * 4096 * 100,
                                        io_ticks=index * 1000,
                                        wait_ticks=index * 100, in_flight=2)},
                 net={'lo': (index * 2**20, index * 2**20)},
                 cgroups={'owner-0-ns0-p0': dict(path='/docker/x',
                                                 memory_current=300 << 20,
                                                 memory_peak=350 << 20)})
            for index in range(2)]


def make_phase(phase, plan, nodes_count=2):
    window = 300.0
    before = [metrics.Sample(s.name, dict(s.labels), 0.0)
              for s in metrics.parse_text(fixture('node-metrics.prom'))]
    after = metrics.parse_text(fixture('node-metrics.prom'))
    start_client = metrics.parse_text(fixture('client-metrics-start.prom'))
    end_client = metrics.parse_text(fixture('client-metrics-end.prom'))
    client = metrics.phase_client_metrics(start_client, end_client,
                                          window_seconds=window,
                                          target_qps=phase['target_qps'])
    client['mean_in_flight'] = 4.5
    client['max_in_flight'] = 9
    nodes = {str(index): metrics.phase_node_metrics(before, after,
                                                    window_seconds=window)
             for index in range(nodes_count)}
    # The fullnode is a distinct role with its own (here zero) counters; a
    # report that cannot serialize string validator keys plus the role name
    # must fail here, not at write time.
    nodes['fullnode'] = metrics.phase_node_metrics([], [], window_seconds=window)
    return dict(id=phase['id'], target_qps=phase['target_qps'],
                seconds=phase['seconds'], mix='transfer',
                starts_unix_ns=1, ends_unix_ns=2,
                measured_window_seconds=window, client=client, nodes=nodes,
                resources=metrics.resource_delta(rows(window), window_seconds=window),
                host=metrics.host_saturation(host_rows(window), window_seconds=window),
                stress_report=metrics.parse_benchmark_report(
                    fixture('stress-report.txt')),
                stress_stats=metrics.parse_stress_stats(
                    fixture('stress-stats.json')),
                disk={})


class Build(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.workdir = Path(self.tmp.name)
        self.plan = planning.build_plan(
            'mixed', workdir=str(self.workdir), bin_dir=str(self.workdir),
            sui_node=self.workdir / 'sui-node', sui=self.workdir / 'sui',
            stress=self.workdir / 'stress',
            storage_node=self.workdir / 'storage-node',
            targets=(100, 250, 500), seconds=300, workers=8,
            client_threads=8, server_threads=8, target_base=100,
            sui_commit='df317bbf5e6c76dc99244b52b356db04601c60e3',
            engine_snapshot='8b4f61ac',
            machine=dict(hostname='laptop', kernel='7.2.6', cpu_model='test cpu',
                         cores=20, memory_bytes=31 * 1024 ** 3,
                         load_average=(1.5, 1.0, 0.5),
                         disks=[dict(name='nvme0n1', model='test-ssd')]))
        self.plan['provenance']['binaries'] = {
            'sui-node': dict(path=str(self.workdir / 'sui-node'),
                             version='sui-node 1.63.0-9d2c6f0b1c')}
        self.phases = [make_phase(row, self.plan)
                       for row in self.plan['load']['phases'][:2]]
        self.results = report.build_results(
            plan=self.plan, run_id='mixed-test', created_unix_ns=1,
            binary_sha256='ab' * 32, genesis_sha256='cd' * 32,
            phases=self.phases,
            artifacts={'run': str(self.workdir)})

    def test_document_is_labelled_local_and_names_the_placement(self):
        self.assertEqual(self.results['label'], 'LOCAL')
        self.assertEqual(self.results['mode'], 'mixed')
        self.assertEqual(self.results['placement']['remote_namespaces'],
                         ['store/perpetual', 'checkpoints'])
        self.assertEqual(self.results['contract']['visibility'], 'native')
        self.assertEqual(self.results['contract']['recovery'], 'native')
        self.assertEqual(len(self.results['phases']), 2)
        self.assertTrue(any('LOCAL' in note for note in self.results['notes']))
        self.assertEqual(self.results['provenance']['sui_commit'],
                         'df317bbf5e6c76dc99244b52b356db04601c60e3')
        self.assertEqual(self.results['load']['profile']['targets'], [100, 250, 500])
        self.assertEqual(self.results['load']['profile']['client_processes'], 1)

    def test_phase_summary_aggregates_validators_and_resources(self):
        summary = self.results['phases'][0]['summary']
        self.assertEqual(summary['settlement']['count'], 400)
        self.assertAlmostEqual(summary['settlement_submitted_per_second'],
                               (1234 + 321) * 2 / 300)
        self.assertEqual(summary['last_executed_checkpoint'], 777)
        self.assertAlmostEqual(summary['disk_write_bytes_per_second'],
                               40 * 1024 * 1024, delta=1)
        self.assertAlmostEqual(summary['disk_read_bytes_per_second'],
                               10 * 1024 * 1024, delta=1)
        # Two validators: one full core and a half.
        self.assertAlmostEqual(summary['node_cpu_cores'], 1.5)
        self.assertEqual(summary['node_rss_bytes'], 1024 << 20)
        self.assertAlmostEqual(summary['owner_cpu_cores'], 1.0)
        self.assertAlmostEqual(summary['owner_write_bytes_per_second'],
                               300 * 1024, delta=1)

    def test_markdown_carries_rates_latency_and_buckets(self):
        text = report.render_markdown(self.results)
        self.assertIn('# LOCAL Sui TPS run - mixed - mixed-test', text)
        self.assertIn('| phase | target TPS | achieved TPS |', text)
        self.assertIn('| node CPU | client CPU |', text)
        self.assertIn('| p1 | 100 |', text)
        self.assertIn('249.6', text)              # client tps
        self.assertIn('mean in-flight', text)
        self.assertIn('4.5', text)                # mean in flight next to the rate
        self.assertIn('ms', text)                 # latency in milliseconds
        self.assertIn('[0.0, 1.0)', text)         # raw client interval table
        self.assertIn('settlement finality intervals', text)
        self.assertIn('bucket [lo, hi) s', text)
        self.assertIn('owner-0-ns0-p0', text)
        self.assertIn('validator-0', text)
        self.assertIn('Per-process resources', text)
        self.assertIn('shard reads/s', text)
        self.assertIn('| 2.7 |', text)
        self.assertIn('Per-validator node metrics', text)
        self.assertIn('## Host saturation', text)
        self.assertIn('## Per-store TideHunter counters', text)
        self.assertIn('store/perpetual', text)
        self.assertIn('issued write MiB/s', text)
        self.assertIn('MemAvail min GiB', text)
        self.assertIn('| ok |', text)
        self.assertIn('## Load profile and provenance', text)
        self.assertIn('paper phases [6000, 8500] TPS, ratio 1.416667', text)
        self.assertIn('client processes: 1', text)
        self.assertIn('in-flight ratio: 4', text)
        self.assertIn('workers: 8', text)
        self.assertIn('transfer accounts: 5', text)
        self.assertIn('p1 shared=0 transfer=100', text)
        self.assertIn('Sui commit: df317bbf5e6c76dc99244b52b356db04601c60e3', text)
        self.assertIn('engine snapshot: 8b4f61ac', text)
        self.assertIn('machine: laptop', text)
        self.assertIn('binary versions: sui-node=sui-node 1.63.0-9d2c6f0b1c', text)
        self.assertIn('disks: nvme0n1 (test-ssd)', text)
        self.assertIn('load average at start: (1.5, 1.0, 0.5)', text)

    def test_open_bucket_is_rendered_as_a_lower_bound(self):
        cell = report._latency_cell(dict(p50=1.0, p99=5.0, open_ended=True))
        self.assertIn('p99 lower bound', cell)
        self.assertIn('1000.0 / 5000.0 ms', cell)

    def test_write_creates_json_and_markdown(self):
        paths = report.write(self.results, self.workdir / 'out')
        self.assertTrue(Path(paths['results']).is_file())
        self.assertTrue(Path(paths['report']).is_file())
        loaded = json.loads(Path(paths['results']).read_text())
        self.assertEqual(loaded['run_id'], 'mixed-test')
        self.assertEqual(loaded['binary']['sha256'], 'ab' * 32)
        self.assertIn('LOCAL', Path(paths['report']).read_text())


if __name__ == '__main__':
    unittest.main()
