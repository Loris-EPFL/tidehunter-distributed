#!/usr/bin/env python3
"""Tests for the seal campaign set and the offline plans it records."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SEAL_ROOT = Path(__file__).resolve().parent
RADMA = SEAL_ROOT.parent
sys.path[:0] = [str(SEAL_ROOT), str(RADMA), str(RADMA.parent / 'kv-comparison')]
import manual_campaign  # noqa: E402
import seal_plan  # noqa: E402


def budget(spent_usd):
    value = json.loads((RADMA / 'budget.json').read_text())
    value['campaign'] = dict(value['campaign'], spent_usd=spent_usd)
    return value


class CampaignSetTest(unittest.TestCase):
    def test_default_is_all_campaigns(self):
        expected = ['five-owner', 'perf', 'native-twin', 'b-w1', 'b-w2', 'b-twin',
                    'b-w3', 'b-w3-rehearsal', 'b-w4-k', 'b-w4-k-rehearsal',
                    'b-w4-k-twin', 'b-w4-k-twin-k3', 'b-w4-paper-native',
                    'b-w4-paper-dist', 'b-w4-paper-rehearsal']
        self.assertEqual(seal_plan.parse(None), expected)
        self.assertEqual(seal_plan.parse('  '), expected)

    def test_subset_keeps_the_reviewed_order(self):
        self.assertEqual(seal_plan.parse('native-twin five-owner'),
                         ['five-owner', 'native-twin'])
        self.assertEqual(seal_plan.parse('five-owner,native-twin'),
                         ['five-owner', 'native-twin'])
        self.assertEqual(seal_plan.parse('perf'), ['perf'])

    def test_unknown_or_duplicate_campaign_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'unknown seal campaigns'):
            seal_plan.parse('five-owner bogus')
        with self.assertRaisesRegex(ValueError, 'duplicate seal campaign'):
            seal_plan.parse('perf perf')

    def test_stage_keys_and_surcharges_follow_the_set(self):
        names = seal_plan.parse('five-owner native-twin')
        self.assertEqual(seal_plan.surcharges(names, 889, 297),
                         {'five-owner': 889, 'native-twin': 297})
        self.assertEqual([seal_plan.stage_key(name, '2026-11-30') for name in names],
                         ['five-owner-2026-11-30', 'native-twin-2026-11-30'])

    def test_campaign_b_windows_resolve_specs_and_surcharges(self):
        self.assertEqual(seal_plan.spec('b-w1'), manual_campaign.campaign_b_spec('w1'))
        self.assertEqual(seal_plan.spec('b-w2'), manual_campaign.campaign_b_spec('w2'))
        self.assertEqual(seal_plan.spec('b-twin'), manual_campaign.campaign_b_spec('twin'))
        self.assertEqual(seal_plan.spec('b-w3'), manual_campaign.campaign_b_spec('w3'))
        self.assertEqual(seal_plan.spec('b-w3-rehearsal'),
                         manual_campaign.campaign_b_spec('w3-rehearsal'))
        self.assertEqual(seal_plan.spec('b-w4-paper-native'),
                         manual_campaign.campaign_b_spec('w4-paper-native'))
        self.assertEqual(seal_plan.spec('b-w4-paper-dist'),
                         manual_campaign.campaign_b_spec('w4-paper-dist'))
        self.assertEqual(seal_plan.spec('b-w4-paper-rehearsal'),
                         manual_campaign.campaign_b_spec('w4-paper-rehearsal'))
        self.assertEqual(seal_plan.spec('b-w4-k'), manual_campaign.campaign_b_spec('w4-k'))
        self.assertEqual(seal_plan.spec('b-w4-k-rehearsal'),
                         manual_campaign.campaign_b_spec('w4-k-rehearsal'))
        self.assertEqual(seal_plan.spec('b-w4-k-twin'),
                         manual_campaign.campaign_b_spec('w4-k-twin'))
        self.assertEqual(seal_plan.spec('b-w4-k-twin-k3'),
                         manual_campaign.campaign_b_spec('w4-k-twin-k3'))
        self.assertEqual(seal_plan.surcharges(['b-w1', 'b-w2', 'b-twin', 'b-w3',
                                               'b-w3-rehearsal', 'b-w4-paper-native',
                                               'b-w4-paper-dist', 'b-w4-paper-rehearsal'],
                                              889, 297),
                         {'b-w1': 889, 'b-w2': 889, 'b-twin': 297, 'b-w3': 889,
                          'b-w3-rehearsal': 889, 'b-w4-paper-native': 297,
                          'b-w4-paper-dist': 889, 'b-w4-paper-rehearsal': 889})
        self.assertEqual(seal_plan.surcharges(['b-w1', 'b-w2', 'b-twin', 'b-w3',
                                               'b-w3-rehearsal', 'b-w4-k',
                                               'b-w4-k-rehearsal', 'b-w4-k-twin',
                                               'b-w4-k-twin-k3'], 889, 297),
                         {'b-w1': 889, 'b-w2': 889, 'b-twin': 297,
                          'b-w3': 889, 'b-w3-rehearsal': 889, 'b-w4-k': 889,
                          'b-w4-k-rehearsal': 889, 'b-w4-k-twin': 297,
                          'b-w4-k-twin-k3': 297})
        self.assertEqual(seal_plan.parse('b-twin,b-w1'), ['b-w1', 'b-twin'])
        self.assertEqual(seal_plan.parse('b-w3-rehearsal b-w3'), ['b-w3', 'b-w3-rehearsal'])
        self.assertEqual(seal_plan.parse('b-w4-k-rehearsal b-w4-k'),
                         ['b-w4-k', 'b-w4-k-rehearsal'])

    def test_campaign_b_plans_admit_at_the_recorded_spend(self):
        with mock.patch.object(manual_campaign.gcp_budget, 'load',
                               return_value=budget(860.0)):
            for name in ('b-w1', 'b-w2', 'b-twin', 'b-w3', 'b-w3-rehearsal',
                         'b-w4-k', 'b-w4-k-rehearsal', 'b-w4-k-twin',
                         'b-w4-k-twin-k3', 'b-w4-paper-native',
                         'b-w4-paper-dist', 'b-w4-paper-rehearsal'):
                with self.subTest(campaign=name):
                    plan = seal_plan.plan(name)
                    self.assertLessEqual(plan['campaign']['total_cents'],
                                         plan['campaign']['limit_cents'])


class PlanAdmissionTest(unittest.TestCase):
    def test_two_campaign_seal_admits_at_the_recorded_spend(self):
        with mock.patch.object(manual_campaign.gcp_budget, 'load',
                               return_value=budget(860.0)):
            five = seal_plan.plan('five-owner')
            twin = seal_plan.plan('native-twin')
        self.assertEqual(five['campaign']['total_cents'], 92042)
        self.assertEqual(seal_plan.gate_line(five['campaign']),
                         '$860.00 + $60.42 = $920.42 <= $1190.00 '
                         '(cap $1200.00, watch stop $1190.00)')
        # The twin is admitted as a planned campaign beside the fleet.
        self.assertEqual(twin['campaign']['total_cents'], 93654)
        self.assertEqual(seal_plan.gate_line(twin['campaign']),
                         '$860.00 + $60.42 + $16.12 = $936.54 <= $1190.00 '
                         '(cap $1200.00, watch stop $1190.00)')
        self.assertNotIn('gate_basis', twin['campaign'])

    def test_three_campaign_seal_still_refuses_on_the_perf_ceiling(self):
        with mock.patch.object(manual_campaign.gcp_budget, 'load',
                               return_value=budget(1100.0)):
            seal_plan.plan('five-owner')
            seal_plan.plan('native-twin')
            with self.assertRaisesRegex(ValueError, 'campaign cap'):
                seal_plan.plan('perf')

    def test_the_twin_is_never_replayed_at_a_completed_runs_spend(self):
        with mock.patch.object(manual_campaign.gcp_budget, 'load',
                               return_value=budget(860.0)):
            twin = seal_plan.plan('native-twin')
        self.assertEqual(twin['campaign']['spent_cents'], 86000)


class SealScriptCampaignsTest(unittest.TestCase):
    """The shell seal refuses an unknown campaign before any build step."""

    def test_unknown_campaign_is_refused_before_the_build(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            nvmet = root / 'nvmet-fix'
            wheels = root / 'wheels'
            nvmet.mkdir()
            wheels.mkdir()
            environment = {
                'PATH': '/usr/bin:/bin',
                'SEAL_NVMET_FIX': str(nvmet),
                'SEAL_WHEELS_DIR': str(wheels),
                'SEAL_CAMPAIGNS': 'five-owner bogus',
            }
            result = subprocess.run([str(SEAL_ROOT / 'seal.sh'), 'a' * 40,
                                     str(root / 'out')],
                                    env=environment, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('SEAL_CAMPAIGNS', result.stderr)
        self.assertIn('unknown seal campaigns', result.stderr)


if __name__ == '__main__':
    unittest.main()
