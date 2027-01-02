"""Tests of the alarm rules and the rendered configs: python3 -m unittest -v."""
import json
from pathlib import Path
import tempfile
import unittest

import render
import watch

CFG = {'max_protocol': 147, 'desktop_floor_gib': 120, 'spark_floor_gb': 150,
       'margin_gb': 10, 'mem_floor_gib': 8}


def sample(time, **overrides):
    values = {
        'time': time, 'node_running': True, 'last_executed_checkpoint': 1000 + time * 4,
        'tip': 1000 + time * 4, 'public_protocol': 147, 'desktop_free_gib': 300,
        'mem_available_gib': 20, 'kernel_bad': 0, 'node_log': [],
        'storage': {'a': {'running': True, 'free': 500e9, 'threads': 40, 'fds': 100,
                          'kernel_bad': 0, 'log': []}},
    }
    values.update(overrides)
    return values


def levels(alarms):
    return {level for level, _ in alarms}


class Alarms(unittest.TestCase):
    def test_a_healthy_sample_raises_nothing(self):
        history = [sample(0)]
        self.assertEqual(watch.evaluate(sample(60), history, CFG, False), [])

    def test_a_wrong_value_stops_even_during_a_fault(self):
        bad = sample(60, node_log=['2027 ERROR sui_core: Checkpoint fork detected'])
        self.assertEqual(levels(watch.evaluate(bad, [], CFG, True)), {'STOP'})

    def test_a_refused_open_stops(self):
        bad = sample(60, node_log=["thread 'main' panicked at x: it lost writes"])
        alarms = watch.evaluate(bad, [], CFG, True)
        self.assertIn('open refused', alarms[0][1])
        self.assertEqual(alarms[0][0], 'STOP')

    def test_a_panic_stops_outside_a_fault_only(self):
        bad = sample(60, node_log=["thread 'x' panicked at y: nvme timeout"])
        self.assertEqual(levels(watch.evaluate(bad, [], CFG, False)), {'STOP'})
        self.assertEqual(levels(watch.evaluate(bad, [], CFG, True)), {'WARN'})

    def test_information_lines_about_forks_are_not_errors(self):
        quiet = sample(60, node_log=['2027  WARN sui_core: no fork marker found'])
        self.assertEqual(watch.evaluate(quiet, [], CFG, False), [])

    def test_the_first_catch_up_may_lag_but_a_growing_lag_later_stops(self):
        behind = sample(3600, tip=10_000_000)
        self.assertEqual(watch.evaluate(behind, [sample(0, tip=10_000_000)], CFG, False), [])
        caught = sample(0)
        watch.evaluate(caught, [], CFG, False)
        late = sample(3600, last_executed_checkpoint=2000, tip=2000 + 15000)
        watch.evaluate(late, [caught], CFG, False)
        later = sample(5400, last_executed_checkpoint=3000, tip=3000 + 20000)
        alarms = watch.evaluate(later, [caught, late], CFG, False)
        self.assertTrue(any(level == 'STOP' and 'lag' in text for level, text in alarms), alarms)

    def test_free_space_stops_above_the_floor(self):
        self.assertIn('STOP', levels(watch.evaluate(sample(60, desktop_free_gib=129), [], CFG, False)))
        full = sample(60)
        full['storage']['a']['free'] = 155e9
        self.assertIn('STOP', levels(watch.evaluate(full, [], CFG, False)))

    def test_new_kernel_lines_stop_and_old_ones_do_not(self):
        history = [sample(0, kernel_bad=2)]
        self.assertEqual(watch.evaluate(sample(60, kernel_bad=2), history, CFG, False), [])
        self.assertEqual(levels(watch.evaluate(sample(120, kernel_bad=3), history, CFG, False)), {'STOP'})

    def test_a_dead_node_warns_first_and_stops_after_ten_minutes(self):
        dead = sample(60, node_running=False, node_oom=True)
        alarms = watch.evaluate(dead, [sample(0)], CFG, False)
        self.assertIn(('WARN', 'node is not running (killed by its memory limit)'), alarms)
        history = [sample(t, node_running=False) for t in (60, 120)]
        self.assertIn('STOP', levels(watch.evaluate(sample(720, node_running=False), history, CFG, False)))


class Parsing(unittest.TestCase):
    def test_metrics(self):
        text = '# HELP x\nlast_executed_checkpoint 5\nother{a="b"} 1\nhighest_synced_checkpoint{x="y"} 7\n'
        self.assertEqual(watch.parse_metrics(text),
                         {'last_executed_checkpoint': 5.0, 'highest_synced_checkpoint': 7.0})

    def test_storage_probe(self):
        values, log = watch.parse_probe(
            'running=true\nVmRSS:\t  100 kB\nThreads:\t9\nfds=12\nfree=1000\ntemp=\n---log\nline\n')
        self.assertEqual(values, {'running': True, 'rss_kb': 100, 'threads': 9, 'fds': 12,
                                  'free': 1000, 'temp': 0})
        self.assertEqual(log, ['line'])


class Configs(unittest.TestCase):
    def test_rendered_files(self):
        env = {'STORAGE': 'a=10.0.0.1 b=10.0.0.2', 'CONTROL_PORT': '9100', 'TRANSPORT': 'rdma',
               'DB': '/db', 'GENESIS': '/g', 'NETWORK': 'mainnet'}
        with tempfile.TemporaryDirectory() as out:
            render.render(env, out)
            config = json.loads((Path(out) / 'sharded-wal.json').read_text())
            self.assertEqual(config['root'], '/db/live')
            self.assertEqual(sorted(config['databases']), ['checkpoints', 'store/perpetual'])
            node = (Path(out) / 'node.yaml').read_text()
            self.assertIn('num-epochs-to-retain-for-checkpoints: 2', node)
            self.assertIn('peer-id', node)
            self.assertIn('listen: 10.0.0.2:9100', (Path(out) / 'storage-b.yaml').read_text())
        for peers in render.SEED_PEERS.values():
            for _, peer in peers:
                self.assertRegex(peer, '^[0-9a-f]{64}$')


if __name__ == '__main__':
    unittest.main()
