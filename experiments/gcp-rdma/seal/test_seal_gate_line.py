#!/usr/bin/env python3
"""Tests for the gate line the seal manifest records."""
import textwrap
import unittest
from pathlib import Path


def gate_line():
    """Load the helper embedded in seal.sh so the test checks the shipped code."""
    source = Path(__file__).with_name('seal.sh').read_text()
    start = source.index('def gate_line(campaign):')
    end = source.index('\nspecs = ', start)
    namespace = {}
    exec(textwrap.dedent(source[start:end]), namespace)
    return namespace['gate_line']


class GateLineTest(unittest.TestCase):
    def test_combined_plan_prints_every_ceiling(self):
        line = gate_line()({
            'spent_cents': 37163,
            'ceiling_cents': 1612,
            'ceilings_cents': [9668, 1612],
            'total_cents': 48443,
            'limit_cents': 49500,
            'cap_cents': 50000,
            'watch_stop_cents': 49500,
        })
        self.assertEqual(
            line,
            '$371.63 + $96.68 + $16.12 = $484.43 <= $495.00 '
            '(cap $500.00, watch stop $495.00)')

    def test_single_plan_prints_its_own_ceiling(self):
        line = gate_line()({
            'spent_cents': 37163,
            'ceiling_cents': 9668,
            'total_cents': 46831,
            'limit_cents': 49500,
            'cap_cents': 50000,
            'watch_stop_cents': 49500,
        })
        self.assertEqual(
            line,
            '$371.63 + $96.68 = $468.31 <= $495.00 '
            '(cap $500.00, watch stop $495.00)')


if __name__ == '__main__':
    unittest.main()
