"""Metric parsing and phase arithmetic against saved Sui and stress output."""
from pathlib import Path
import sys
import unittest

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / 'fixtures'
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import metrics


def fixture(name):
    return (FIXTURES / name).read_text()


def zeros(samples):
    """The same shape with every value zero, i.e. the scrape before a phase."""
    return [metrics.Sample(sample.name, dict(sample.labels), 0.0)
            for sample in samples]


class Exposition(unittest.TestCase):
    def test_parses_labels_and_open_ended_bucket(self):
        samples = metrics.parse_text(fixture('node-metrics.prom'))
        self.assertGreater(len(samples), 30)
        last = metrics.matching(
            samples, 'transaction_driver_settlement_finality_latency_bucket',
            tx_type='owned', ping='false')
        self.assertTrue(any(dict(row.labels).get('le') == '+Inf' for row in last))

    def test_client_selection_keeps_the_load_histogram(self):
        samples = metrics.parse_text(fixture('client-metrics-end.prom'))
        compact = metrics.select(samples, names=metrics.CLIENT_FAMILIES,
                                 prefixes=())
        self.assertIn('latency_s_bucket', compact)
        self.assertIn('num_in_flight', compact)
        self.assertIn('num_success', compact)

    def test_nan_samples_are_dropped_not_propagated(self):
        samples = metrics.parse_text(
            'a 1.0\nb NaN\nc{label="x"} 2.0\n')
        self.assertEqual([(row.name, row.value) for row in samples],
                         [('a', 1.0), ('c', 2.0)])

    def test_rejects_truncated_lines(self):
        with self.assertRaises(ValueError):
            metrics.parse_text('metric_without_value\n')
        with self.assertRaises(ValueError):
            metrics.parse_text('metric{label="a" not_a_number\n')

    def test_select_keeps_only_report_families_and_round_trips(self):
        samples = metrics.parse_text(fixture('node-metrics.prom'))
        compact = metrics.select(samples)
        self.assertIn('tidehunter_adapter', compact)
        self.assertIn('transaction_driver_settlement_finality_latency_bucket', compact)
        self.assertNotIn('num_success', compact)
        again = metrics.expand(compact)
        self.assertEqual(
            {(sample.name, sample.labels, sample.value) for sample in again},
            {(sample.name, sample.labels, sample.value) for sample in samples
             if sample.name.startswith('tidehunter_')
             or metrics._family(sample.name) in metrics.NODE_FAMILIES})


class Histograms(unittest.TestCase):
    def test_aggregates_label_sets_per_edge(self):
        samples = metrics.parse_text(fixture('node-metrics.prom'))
        histogram = metrics.histogram(
            samples, 'transaction_driver_settlement_finality_latency')
        self.assertEqual(histogram['count'], 200)
        self.assertAlmostEqual(histogram['sum'], 7.0)
        self.assertAlmostEqual(histogram['mean'], 0.035)
        edges = [le for le, _ in histogram['buckets']]
        self.assertEqual(edges, [0.001, 0.01, 0.05, 0.1, 0.5, float('inf')])
        self.assertEqual([count for _, count in histogram['buckets']],
                         [15, 55, 115, 185, 200, 200])

    def test_quantiles_interpolate_inside_the_bucket(self):
        samples = metrics.parse_text(fixture('node-metrics.prom'))
        histogram = metrics.histogram(
            samples, 'transaction_driver_settlement_finality_latency')
        self.assertAlmostEqual(metrics.quantile(histogram['buckets'], 0.5), 0.04)
        self.assertAlmostEqual(metrics.quantile(histogram['buckets'], 0.99),
                               0.1 + 0.4 * (198 - 185) / (200 - 185))
        self.assertIsNone(metrics.quantile([], 0.5))

    def test_intervals_are_non_cumulative(self):
        rows = metrics.bucket_counts([(0.001, 15), (0.01, 55), (float('inf'), 60)])
        self.assertEqual(rows[0], dict(lo=0.0, hi=0.001, count=15))
        self.assertEqual(rows[1], dict(lo=0.001, hi=0.01, count=40))
        self.assertEqual(rows[2], dict(lo=0.01, hi=float('inf'), count=5))

    def test_delta_of_two_scrapes(self):
        after = metrics.parse_text(fixture('client-metrics-end.prom'))
        before = metrics.parse_text(fixture('client-metrics-start.prom'))
        delta = metrics.histogram_delta(after, before, 'latency_s')
        self.assertEqual(delta['delta_count'], 74920)
        self.assertAlmostEqual(delta['delta_sum'], 5737.5)
        # `delta_buckets` stays cumulative so quantiles can use it directly.
        self.assertEqual([count for _, count in delta['delta_buckets']],
                         [118, 22990, 51960, 64940, 74820, 74920])
        report = metrics.latency_report(delta)
        self.assertAlmostEqual(report['p50'], 0.03, places=3)
        self.assertEqual(report['count'], 74920)
        self.assertFalse(report['open_ended'])

    def test_a_family_absent_from_the_start_scrape_counts_in_full(self):
        after = metrics.parse_text(fixture('client-metrics-end.prom'))
        before = metrics.parse_text('num_success{workload="x"} 0\n')
        delta = metrics.histogram_delta(after, before, 'latency_s')
        self.assertEqual(delta['delta_count'], 75000)
        self.assertEqual(delta['delta_buckets'][-1][1], 75000)

    def test_bucket_edges_must_match(self):
        after = metrics.parse_text(
            'latency_s_bucket{workload="w",le="0.1"} 1\n'
            'latency_s_count{workload="w"} 1\n')
        before = metrics.parse_text(
            'latency_s_bucket{workload="w",le="0.2"} 0\n'
            'latency_s_count{workload="w"} 0\n')
        with self.assertRaises(ValueError):
            metrics.histogram_delta(after, before, 'latency_s')

    def test_mysten_percentile_gauges(self):
        samples = metrics.parse_text(fixture('node-metrics.prom'))
        row = metrics.percentile_gauges(samples, 'last_executed_checkpoint_age_ms')
        self.assertEqual(row['percentiles'], {'500': 1500, '950': 3400, '990': 7800})
        self.assertEqual(row['sum'], 1500)
        self.assertEqual(row['count'], 1)


class Client(unittest.TestCase):
    def phase(self, target=250, window=300.0):
        after = metrics.parse_text(fixture('client-metrics-end.prom'))
        before = metrics.parse_text(fixture('client-metrics-start.prom'))
        return metrics.phase_client_metrics(before, after,
                                            window_seconds=window,
                                            target_qps=target)

    def test_rates_latency_and_error_fraction(self):
        phase = self.phase()
        self.assertAlmostEqual(phase['tps'], 74873 / 300)
        self.assertAlmostEqual(phase['tps_fraction'], (74873 / 300) / 250)
        self.assertAlmostEqual(phase['error_rate'], 1 / 74874)
        self.assertEqual(phase['measured_count'], 74920)
        self.assertAlmostEqual(phase['latency']['p50'], 0.03, places=3)
        self.assertAlmostEqual(phase['submitted_per_second'], 74874 / 300)

    def test_benchmark_report_table(self):
        row = metrics.parse_benchmark_report(fixture('stress-report.txt'))
        self.assertEqual(row['duration_seconds'], 300)
        self.assertAlmostEqual(row['tps'], 249.83)
        self.assertEqual(row['latency_p50_ms'], 240)
        self.assertEqual(row['gas_used'], 1_234_567)

    def test_missing_report_fails(self):
        with self.assertRaises(ValueError):
            metrics.parse_benchmark_report('no report here')

    def test_stats_document(self):
        stats = metrics.parse_stress_stats(fixture('stress-stats.json'))
        self.assertEqual(stats['duration_seconds'], 300)
        self.assertEqual(stats['success_txes'], 74951)
        self.assertAlmostEqual(stats['achieved_tps'], 74951 / 300)
        self.assertAlmostEqual(stats['error_rate'], 3 / 74954)


class NodePhase(unittest.TestCase):
    def test_settlement_checkpoint_and_adapter_deltas(self):
        samples = metrics.parse_text(fixture('node-metrics.prom'))
        end = samples
        start = zeros(samples)
        phase = metrics.phase_node_metrics(start, end, window_seconds=300.0)
        self.assertEqual(phase['settlement']['count'], 200)
        self.assertAlmostEqual(phase['settlement']['p50'], 0.04)
        self.assertAlmostEqual(phase['settlement_submitted_per_second'],
                               (1234 + 321) / 300)
        self.assertEqual(phase['last_executed_checkpoint'], 777)
        self.assertEqual(phase['last_executed_checkpoint_age_ms']['percentiles']['500'],
                         1500)
        self.assertEqual(phase['adapter']['store/perpetual']['cache_hits']['value'], 900)
        self.assertEqual(phase['adapter']['store/perpetual']['cache_hits']['delta'], 900)
        # Two partitions of completed_reads are summed for the namespace view
        # and kept per partition for the owner evidence.
        self.assertAlmostEqual(phase['adapter_rates']['completed_reads_per_second'],
                               (400 + 420) / 300)
        self.assertEqual(
            phase['adapter_partitions']['store/perpetual']['completed_reads']['0']['value'],
            400)
        self.assertEqual(
            phase['adapter_partitions']['store/perpetual']['completed_reads']['1']['value'],
            420)

    def test_counter_reset_contributes_zero(self):
        after = metrics.parse_text('n{role="a"} 5\n')
        before = metrics.parse_text('n{role="a"} 9\n')
        rows = metrics.counter_rates(after, before, 'n', 1.0)
        self.assertEqual(rows[0]['delta'], 0.0)


class Resources(unittest.TestCase):
    def rows(self):
        common = dict(host='h', rss_bytes=0, hwm_bytes=0, swap_bytes=0,
                      rchar=0, wchar=0, syscr=0, syscw=0,
                      read_bytes=0, write_bytes=0, swap_in=None, swap_out=None,
                      device_read_bytes=None, device_write_bytes=None, exited=False)
        return [
            dict(common, role='validator-0', pid='10', unix_ns=1,
                 cpu_seconds=1.0, rss_bytes=100 << 20),
            dict(common, role='validator-0', pid='10', unix_ns=2,
                 cpu_seconds=2.5, rss_bytes=180 << 20, hwm_bytes=200 << 20,
                 read_bytes=4096, write_bytes=8192),
            dict(common, role='host', pid='', unix_ns=1, cpu_seconds=None,
                 device_read_bytes=1000, device_write_bytes=2000,
                 swap_in=10, swap_out=20),
            dict(common, role='host', pid='', unix_ns=2, cpu_seconds=None,
                 device_read_bytes=5000, device_write_bytes=9000,
                 swap_in=11, swap_out=22),
        ]

    def test_cpu_rss_and_io_deltas(self):
        result = metrics.resource_delta(self.rows(), window_seconds=2.0)
        process = result['processes']['h/validator-0/10']
        self.assertAlmostEqual(process['cpu_seconds'], 1.5)
        self.assertAlmostEqual(process['cpu_core_fraction'], 0.75)
        self.assertEqual(process['rss_bytes'], 180 << 20)
        self.assertEqual(process['hwm_bytes'], 200 << 20)
        self.assertEqual(process['read_bytes'], 4096)
        self.assertEqual(process['write_bytes'], 8192)
        host = result['hosts']['h']
        self.assertEqual(host['device_read_bytes'], 4000)
        self.assertEqual(host['device_write_bytes'], 7000)
        self.assertEqual(host['swap_out'], 2)

    def test_window_must_be_positive(self):
        with self.assertRaises(ValueError):
            metrics.resource_delta([], window_seconds=0)


class Gauges(unittest.TestCase):
    def test_mean_and_max_skip_missing(self):
        self.assertAlmostEqual(metrics.mean_gauge([4, None, 6]), 5)
        self.assertEqual(metrics.max_gauge([4, None, 6]), 6)
        self.assertIsNone(metrics.mean_gauge([]))


if __name__ == '__main__':
    unittest.main()


class HostSaturation(unittest.TestCase):
    """The gate that separates a laptop limit from a placement result."""

    @staticmethod
    def sample(second, *, idle_ticks=190, total_ticks=200, swap_out=0,
               mem_available=8 << 30, psi_memory=0.0, psi_cpu=0.0,
               utilisation_ticks=0):
        return dict(
            unix_ns=second * 10**9,
            cpu={'cpu0': (second * total_ticks, second * idle_ticks)},
            load=[1.0, 1.0, 1.0],
            mem={'MemAvailable': mem_available},
            vmstat={'pswpin': 0, 'pswpout': swap_out},
            psi={'cpu': {'some': {'avg10': psi_cpu}},
                 'memory': {'some': {'avg10': psi_memory}},
                 'io': {'some': {'avg10': 0.0}}},
            block={'nvme0n1': dict(read_ios=second * 10, read_sectors=second * 2048,
                                   write_ios=second * 10, write_sectors=second * 2048,
                                   io_ticks=second * utilisation_ticks,
                                   wait_ticks=second * 10, in_flight=1)},
            net={'lo': (second * 1024 * 1024, second * 1024 * 1024)},
            cgroups={})

    def test_quiet_phase_passes_and_reports_the_numbers(self):
        rows = [self.sample(second, utilisation_ticks=1000) for second in range(4)]
        result = metrics.host_saturation(rows, window_seconds=3)
        self.assertTrue(result['valid'], result['reasons'])
        self.assertEqual(result['cpu_fraction'], 0.05)
        self.assertAlmostEqual(result['block']['nvme0n1']['utilisation'], 1.0)
        self.assertEqual(result['loopback']['tx_bytes_per_second'], 1024 * 1024)

    def test_swap_and_memory_pressure_invalidate_the_phase(self):
        rows = [self.sample(second, swap_out=second * 100,
                            psi_memory=9.0, mem_available=1 << 30)
                for second in range(4)]
        result = metrics.host_saturation(rows, window_seconds=3)
        self.assertFalse(result['valid'])
        joined = ' '.join(result['reasons'])
        self.assertIn('swap-out', joined)
        self.assertIn('memory PSI', joined)
        self.assertIn('MemAvailable', joined)

    def test_cpu_saturation_and_psi_are_judged_on_the_phase_mean(self):
        busy = [self.sample(second, idle_ticks=10, total_ticks=200,
                            psi_cpu=30.0) for second in range(4)]
        result = metrics.host_saturation(busy, window_seconds=3)
        self.assertFalse(result['valid'])
        self.assertAlmostEqual(result['cpu_fraction'], 0.95)
        self.assertIn('cpu PSI', ' '.join(result['reasons']))
