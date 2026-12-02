"""Arm comparison: one experiment's two documents, rendered as one report."""
from pathlib import Path
import sys
import unittest

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import compare


def document(mode, *, tps=120.0, p50=0.2, gate=True):
    phase = dict(
        id='p1', target_qps=120, seconds=300,
        client=dict(tps=tps, tps_fraction=tps / 120, error_rate=0.0,
                    mean_in_flight=30.0, latency=dict(p50=p50, p99=2.4)),
        summary=dict(checkpoint_age_p50_ms=230.0, last_executed_checkpoint=100,
                     settlement=dict(count=0.0, p50=None, p99=None),
                     disk_write_bytes_per_second=200e6,
                     disk_read_bytes_per_second=160e6,
                     node_cpu_cores=1.6),
        validators={'0': dict(checkpoint_exec_sync_tps=250.0)},
        host=dict(valid=gate, cpu_fraction=0.4, swap_in_pages_per_second=0.0,
                  swap_out_pages_per_second=0.0,
                  mem_available_bytes=dict(min=6 << 30),
                  psi=dict(cpu=dict(some=dict(mean=1.0)),
                           memory=dict(some=dict(mean=0.0)),
                           io=dict(some=dict(mean=2.0))),
                  reasons=[] if gate else ['sustained swap-out'],
                  warnings=[]))
    return dict(
        mode=mode, run_id=f'{mode}-test', label='LOCAL',
        binary=dict(path='/bin/sui-node', sha256='ab' * 32),
        genesis=dict(sha256='cd' * 32, epoch_ms=3600000),
        committee=4,
        placement=dict(owners_per_validator=1, owner_processes=8,
                       owner_tier='native', remote_namespaces=['a', 'b']),
        provenance=dict(engine_snapshot='deadbeef'),
        load=dict(mix='transfer', in_flight_ratio=4,
                  use_fullnode_for_execution=False,
                  profile=dict(targets=[120, 170], phase_seconds=300,
                               in_flight_ratio=4, workers=8, client_threads=8,
                               server_threads=8, transfer_accounts=5,
                               client_processes=1)),
        phases=[phase])


class Comparison(unittest.TestCase):
    def test_renders_both_arms_with_a_delta_and_the_gate(self):
        text = compare.render(document('native'), document('mixed', tps=100.0))
        self.assertIn('native vs mixed', text)
        self.assertIn('| p1 | native | 120 | 120.0 |', text)
        self.assertIn('-16.7 %', text)
        self.assertIn('gate: native PASS; mixed PASS', text)
        self.assertIn('250.0', text)          # checkpoint exec TPS

    def test_invalid_phase_is_carried_into_the_gate_line(self):
        text = compare.render(document('native'),
                              document('mixed', gate=False))
        self.assertIn('gate: native PASS; mixed FAIL', text)
        self.assertIn('sustained swap-out', text)

    def test_different_binaries_are_refused(self):
        mixed = document('mixed')
        mixed['binary']['sha256'] = 'ef' * 32
        with self.assertRaises(ValueError) as caught:
            compare.render(document('native'), mixed)
        self.assertIn('different sui-node binaries', str(caught.exception))

    def test_different_load_profile_is_refused(self):
        mixed = document('mixed')
        mixed['load']['profile']['workers'] = 16
        with self.assertRaises(ValueError):
            compare.render(document('native'), mixed)


if __name__ == '__main__':
    unittest.main()
