"""The campaign cap the create path enforces and the manifest publishes."""
import datetime as dt
import json
from pathlib import Path
import unittest

import gcp_api
import gcp_budget
import settle_weekly_ledger


class Store:
    """One bucket: the immutable-receipt surface a reservation needs."""

    def __init__(self):
        self.objects = {}
        self.generation = 0

    def put(self, key, data, *, if_generation_match=None, **kwargs):
        if if_generation_match == 0 and key in self.objects:
            raise gcp_api.ApiError(412, 'exists')
        self.generation += 1
        self.objects[key] = (str(self.generation), bytes(data))
        return {'generation': str(self.generation), 'size': len(data)}

    def head(self, key):
        if key not in self.objects:
            raise gcp_api.ApiError(404, key)
        generation, data = self.objects[key]
        return {'name': key, 'generation': generation, 'size': len(data)}

    def get(self, key, *, generation=None):
        if key not in self.objects:
            raise gcp_api.ApiError(404, key)
        return self.objects[key][1]

    def list(self, prefix):
        return iter([{'name': key, 'generation': generation}
                     for key, (generation, _data) in sorted(self.objects.items())
                     if key.startswith(prefix)])


class TrackingStore(Store):
    def __init__(self):
        super().__init__()
        self.reads = []

    def head(self, key):
        self.reads.append(key)
        return super().head(key)

    def get(self, key, *, generation=None):
        self.reads.append(key)
        return super().get(key, generation=generation)

    def list(self, prefix):
        self.reads.append(prefix)
        return super().list(prefix)


class FailAfterLedgerPut(Store):
    def __init__(self):
        super().__init__()
        self.fail_reads = False

    def put(self, key, data, *, if_generation_match=None, **kwargs):
        result = super().put(key, data, if_generation_match=if_generation_match, **kwargs)
        if key == gcp_budget.KEY:
            self.fail_reads = True
        return result

    def head(self, key):
        if self.fail_reads:
            raise gcp_api.ApiError(500, 'post-commit read failure')
        return super().head(key)

    def get(self, key, *, generation=None):
        if self.fail_reads:
            raise gcp_api.ApiError(500, 'post-commit read failure')
        return super().get(key, generation=generation)

    def list(self, prefix):
        if self.fail_reads:
            raise gcp_api.ApiError(500, 'post-commit read failure')
        return super().list(prefix)


class CampaignCap(unittest.TestCase):
    def test_the_reviewed_cap_and_spent_total_are_in_the_document(self):
        campaign = gcp_budget.load()['campaign']
        self.assertEqual(campaign['cap_usd'], 1200.0)
        self.assertEqual(campaign['spent_usd'], 860.0)
        self.assertEqual(campaign['hosts'], 3)

    def test_a_fleet_ceiling_is_the_price_based_rounded_up_bound(self):
        # 3 hosts x h hours at $3.287109973 plus the 14500/11834 ratio, as the
        # campaign manifest publishes it.
        self.assertEqual(gcp_budget.fleet_ceiling_cents(1, 3), 1209)
        self.assertEqual(gcp_budget.fleet_ceiling_cents(2, 3), 2417)
        self.assertEqual(gcp_budget.fleet_ceiling_cents(5, 3), 6042)
        self.assertEqual(gcp_budget.fleet_ceiling_cents(6, 3), 7250)
        with self.assertRaises(ValueError):
            gcp_budget.fleet_ceiling_cents(0, 3)
        with self.assertRaises(ValueError):
            gcp_budget.fleet_ceiling_cents(6, 0)

    def test_each_reviewed_stage_window_is_admitted(self):
        for hours, ceiling in ((5, 60.42), (6, 72.50), (2, 24.17)):
            admitted = gcp_budget.admit_campaign(hours, 3)
            self.assertEqual(admitted['fleet_ceiling_usd'], ceiling)
            self.assertEqual(admitted['spent_usd'], 860.0)
            self.assertEqual(admitted['cap_usd'], 1200.0)
            self.assertAlmostEqual(
                admitted['remaining_after_usd'], 340.00 - ceiling, places=2)

    def test_a_window_that_crosses_the_cap_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'campaign cap'):
            gcp_budget.admit_campaign(40, 3)

    def test_spent_plus_the_ceiling_above_the_cap_is_refused(self):
        path = Path(__file__).with_name('budget.json')
        value = json.loads(path.read_text())
        value['campaign']['spent_usd'] = 1150.00
        with self.assertRaisesRegex(ValueError, 'campaign cap'):
            gcp_budget.admit_campaign(5, 3, value)

    def test_a_window_receipt_is_immutable_and_counted_by_the_next_admission(self):
        store = Store()
        # The accounting case needs room for two windows; the live spend has its
        # own check above.
        value = json.loads(Path(__file__).with_name('budget.json').read_text())
        value['campaign']['spent_usd'] = 76.4
        entry = gcp_budget.reserve_window(store, 'bench-1', 'stage1', 5, 3)
        self.assertEqual(entry['ceiling_cents'], 6042)
        # A retry of the same run and stage reuses its own receipt, not a second one.
        admitted = gcp_budget.admit_campaign(5, 3, value, store=store,
                                             run_id='bench-1', stage='stage1')
        self.assertEqual(admitted['committed_usd'], 60.42)
        self.assertAlmostEqual(admitted['remaining_after_usd'], 1123.60 - 60.42, places=2)
        # Another stage sums on top of the first.
        admitted = gcp_budget.admit_campaign(6, 3, value, store=store,
                                             run_id='bench-1', stage='stage2')
        self.assertEqual(admitted['committed_usd'], 60.42)
        self.assertAlmostEqual(admitted['remaining_after_usd'], 1123.60 - 60.42 - 72.50, places=2)
        gcp_budget.reserve_window(store, 'bench-1', 'stage2', 6, 3)
        self.assertEqual(gcp_budget.committed_cents(store), 6042 + 7250)
        with self.assertRaisesRegex(ValueError, 'conflicts|different window'):
            gcp_budget.reserve_window(store, 'bench-1', 'stage1', 6, 3)

    def test_the_sum_of_receipts_refuses_a_window_above_the_cap(self):
        store = Store()
        gcp_budget.reserve_window(store, 'bench-1', 'stage1', 5, 3)
        gcp_budget.reserve_window(store, 'bench-1', 'stage2', 6, 3)
        gcp_budget.reserve_window(store, 'bench-1', 'stage3', 2, 3)
        for stage in ('stage4', 'stage5', 'stage6'):
            gcp_budget.reserve_window(store, 'bench-1', stage, 6, 3)
        with self.assertRaisesRegex(ValueError, 'campaign cap'):
            gcp_budget.admit_campaign(6, 3, store=store,
                                      run_id='bench-1', stage='extra')

    def test_delete_records_the_elapsed_estimate_or_keeps_the_ceiling(self):
        import datetime as dt
        store = Store()
        reserved = gcp_budget.reserve_window(
            store, 'bench-1', 'stage1', 5, 3,
            now=dt.datetime(2026, 11, 26, 10, 0, tzinfo=dt.timezone.utc))
        spend = gcp_budget.record_spend(
            store, 'bench-1', 'stage1',
            now=dt.datetime(2026, 11, 26, 12, 0, tzinfo=dt.timezone.utc))
        self.assertEqual(spend['seconds'], 7200)
        self.assertLess(spend['estimated_cents'], reserved['ceiling_cents'])
        self.assertEqual(gcp_budget.committed_cents(store), spend['estimated_cents'])
        # The window is closed: a second fleet on the same run and stage cannot
        # reuse its receipt, and the closed window is not counted twice.
        with self.assertRaisesRegex(ValueError, 'already spent its window'):
            gcp_budget.reserve_window(store, 'bench-1', 'stage1', 5, 3)
        admitted = gcp_budget.admit_campaign(5, 3, store=store,
                                             run_id='bench-1', stage='stage1')
        self.assertEqual(admitted['committed_usd'], spend['estimated_cents'] / 100)
        self.assertEqual(admitted['fleet_ceiling_usd'], 60.42)
        # No reservation: the ceiling is already the conservative total.
        self.assertIsNone(gcp_budget.record_spend(Store(), 'bench-2', 'stage1'))

    def test_an_unreviewed_campaign_block_is_refused(self):
        path = Path(__file__).with_name('budget.json')
        value = json.loads(path.read_text())
        del value['campaign']['cap_usd']
        with self.assertRaisesRegex(ValueError, 'lacks cap_usd'):
            gcp_budget.admit_campaign(5, 3, value)


class WeeklySettlement(unittest.TestCase):
    def _row(self, date='2026-12-11', cents=1000):
        return {'date': date, 'week': '2026-W50', 'month': date[:7],
                'estimated_cents': cents}

    def test_a_settled_run_frees_weekly_headroom(self):
        store = Store()
        first, second = 'bench-' + 'a' * 16, 'bench-' + 'b' * 16
        ledger = {'version': 1, 'runs': {first: self._row(), second: self._row()}}
        store.put(gcp_budget.KEY, json.dumps(ledger).encode())
        now = dt.datetime(2026, 12, 11, 12, tzinfo=dt.timezone.utc)
        new = 'bench-' + 'c' * 16
        with self.assertRaisesRegex(ValueError, 'weekly budget exceeded'):
            gcp_budget.reserve(store, new, 500, 2000, now=now)
        # A measured lifetime replaces the ceiling up to the reservation.
        spend = gcp_budget.record_lifetime_spend(store, first, 'fleet', 60, 1, 1000)
        self.assertEqual(spend['estimated_cents'], 7)
        report = gcp_budget.reserve(store, new, 500, 2000, now=now)
        self.assertEqual(report['weekly'], 1000 + 7 + 500)

    def test_verified_lifetimes_refuses_an_empty_fleet(self):
        self.assertIsNone(gcp_budget.verified_lifetimes([]))

    def test_a_flat_lifecycle_state_is_not_a_parent(self):
        store = Store()
        run = 'bench-' + '6' * 16
        store.put('runs/' + run + '/lifecycle/state.json', json.dumps(
            {'run_id': run, 'instances': []}).encode())
        self.assertIsNone(gcp_budget.recorded_spend_cents(store, run))
        self.assertEqual(gcp_budget.effective_cents(store, run, self._row()), 1000)

    def test_a_lifecycle_state_without_a_matching_run_id_has_no_children(self):
        store = Store()
        run = 'bench-' + 'c' * 16
        store.put('runs/' + run + '/lifecycle/state.json', json.dumps(
            {'instances': []}).encode())
        self.assertIsNone(gcp_budget.recorded_spend_cents(store, run))
        self.assertEqual(gcp_budget.effective_cents(store, run, self._row()), 1000)
        store.put('runs/' + run + '/lifecycle/state.json', json.dumps(
            {'run_id': 'bench-' + 'd' * 16, 'instances': []}).encode())
        self.assertIsNone(gcp_budget.recorded_spend_cents(store, run))

    def test_only_the_current_week_is_computed(self):
        store = TrackingStore()
        older, current = 'bench-' + '7' * 16, 'bench-' + '8' * 16
        runs = {older: {**self._row(date='2026-12-04'), 'week': '2026-W49'},
                current: self._row(date='2026-12-11')}
        amounts = gcp_budget.week_amounts(store, runs, '2026-W50')
        self.assertEqual(amounts, {current: 1000})
        self.assertFalse(any(older in key for key in store.reads))

    def test_a_post_commit_read_failure_keeps_the_reservation(self):
        store = FailAfterLedgerPut()
        now = dt.datetime(2026, 12, 11, 12, tzinfo=dt.timezone.utc)
        report = gcp_budget.reserve(store, 'bench-' + 'a' * 16, 1455, 319300, now=now)
        self.assertEqual(report['weekly'], 1455)
        self.assertIn('bench-' + 'a' * 16, json.loads(
            store.objects[gcp_budget.KEY][1])['runs'])

    def test_a_repeated_lifetime_receipt_is_identical(self):
        store = Store()
        run = 'bench-' + 'a' * 16
        first = gcp_budget.record_lifetime_spend(store, run, 'fleet', 60, 1, 1000)
        second = gcp_budget.record_lifetime_spend(store, run, 'fleet', 60, 1, 1000)
        self.assertEqual(first, second)

    def test_an_unsettled_run_keeps_its_reservation(self):
        store = Store()
        first = 'bench-' + 'a' * 16
        ledger = {'version': 1, 'runs': {first: self._row()}}
        store.put(gcp_budget.KEY, json.dumps(ledger).encode())
        with self.assertRaisesRegex(ValueError, 'weekly budget exceeded'):
            gcp_budget.reserve(store, 'bench-' + 'b' * 16, 1, 1000,
                               now=dt.datetime(2026, 12, 11, 12, tzinfo=dt.timezone.utc))

    def test_a_spend_above_the_reservation_counts_the_reservation(self):
        store = Store()
        run = 'bench-' + 'a' * 16
        spend = gcp_budget.record_lifetime_spend(store, run, 'fleet', 100000, 1, 1000)
        self.assertGreater(spend['estimated_cents'], 1000)
        self.assertEqual(gcp_budget.effective_cents(store, run, self._row()),
                         1000)
        store.put(gcp_budget.KEY, json.dumps(
            {'version': 1, 'runs': {run: self._row()}}).encode())
        report = gcp_budget.reserve(store, 'bench-' + 'b' * 16, 500, 2000,
                                    now=dt.datetime(2026, 12, 11, 12,
                                                    tzinfo=dt.timezone.utc))
        self.assertEqual(report['weekly'], 1000 + 500)

    def test_campaign_stage_spend_maps_through_the_parent_state(self):
        store = Store()
        parent, child = 'bench-' + 'd' * 16, 'bench-' + 'e' * 16
        store.put('runs/' + parent + '/lifecycle/state.json', json.dumps({
            'run_id': parent, 'children': {'fleet': {'run_id': child}}}).encode())
        gcp_budget.record_lifetime_spend(store, child, 'stage1', 60, 1, 1000)
        self.assertEqual(gcp_budget.effective_cents(store, parent, self._row()), 7)

    def test_the_real_w50_ledger_frees_headroom_after_settlement(self):
        document = json.loads(
            (Path(__file__).with_name('fixtures') / 'ledger-w50.json').read_text())
        ledger = settle_weekly_ledger.normalize_ledger(document)
        self.assertEqual(sum(row['estimated_cents'] for row in ledger['runs'].values()),
                         317845)
        store = Store()
        store.put(gcp_budget.KEY, json.dumps(ledger).encode())
        now = dt.datetime(2026, 12, 11, 12, tzinfo=dt.timezone.utc)
        with self.assertRaisesRegex(ValueError, 'weekly budget exceeded'):
            gcp_budget.reserve(store, 'bench-' + 'f' * 16, 2000, 319300, now=now)
        settled = [row for row in ledger['runs'].values()
                   if row['date'] in ('2026-12-11', '2026-12-12')]
        self.assertEqual(sum(row['estimated_cents'] for row in settled), 63253)
        for run_id, row in ledger['runs'].items():
            if row['date'] in ('2026-12-11', '2026-12-12'):
                gcp_budget.record_lifetime_spend(
                    store, run_id, 'fleet', 60, 1, row['estimated_cents'])
        freed = 63253 - 7 * len(settled)
        report = gcp_budget.reserve(store, 'bench-' + 'f' * 16, 2000, 319300, now=now)
        self.assertEqual(report['weekly'], 317845 - freed + 2000)


class MachineRateTest(unittest.TestCase):
    """A -48 window is reserved and spent at its own rate, not the -16 rate."""

    def test_48_window_reserves_and_spends_at_three_x(self):
        store = Store()
        run_id = 'bench-' + 'a' * 16
        now = dt.datetime(2026, 12, 14, 10, 0, tzinfo=dt.timezone.utc)
        reserved = gcp_budget.reserve_window(store, run_id, 's48', 4, 1,
                                             machine='z4m-highmem-48', now=now)
        self.assertEqual(reserved['ceiling_cents'], 4834)
        self.assertEqual(reserved['machine'], 'z4m-highmem-48')
        spend = gcp_budget.record_spend(store, run_id, 's48',
                                        now=now + dt.timedelta(hours=1))
        sixteen = gcp_budget.lifetime_cents(3600)
        forty_eight = gcp_budget.lifetime_cents(3600, 'z4m-highmem-48')
        self.assertEqual(forty_eight, 3 * sixteen)
        self.assertEqual(spend['estimated_cents'], forty_eight)
        self.assertEqual(spend['machine'], 'z4m-highmem-48')

    def test_lifetime_machine_reads_the_launch_spec(self):
        records = [{'launch_spec': {'machine_type': 'z4m-highmem-48'}},
                   {'launch_spec': {'machine_type': 'z4m-highmem-48'}}]
        self.assertEqual(gcp_budget.lifetime_machine(records), 'z4m-highmem-48')
        self.assertEqual(gcp_budget.lifetime_machine(
            [{'machine_type': 'z4m-highmem-16'}]), 'z4m-highmem-16')
        # A role-typed fleet is priced at its biggest machine.
        self.assertEqual(gcp_budget.lifetime_machine(
            [{'launch_spec': {'machine_type': 'z4m-highmem-16'}},
             {'launch_spec': {'machine_type': 'z4m-highmem-32'}}]), 'z4m-highmem-32')

    def test_lifetime_machine_reads_the_create_body(self):
        import gcp_campaign
        config = {'machine_type': 'z4m-highmem-48', 'hosts': 2,
                  'image': 'projects/p/global/images/i',
                  'service_account': 'bench-guest@mysten-research.iam.gserviceaccount.com'}
        state = {'run_id': 'bench-' + 'a' * 16, 'source_sha256': 'a' * 64,
                 'deadline': '2099-01-01T00:00:00Z', 'host_count': 2,
                 'policy': {'name': 'bench-' + 'a' * 16 + '-placement'}}
        candidate = {'zone': 'us-central1-a', 'ordinary_subnet': 'o',
                     'rdma_subnet': 'r', 'network_profile': 'default'}
        records = [{'create_body': gcp_campaign.instance_body(
            config, candidate, state, index, 'startup', 'a' * 32)}
            for index in (0, 1)]
        self.assertEqual(gcp_budget.lifetime_machine(records), 'z4m-highmem-48')
        mixed = records + [{'create_body': gcp_campaign.instance_body(
            dict(config, machine_type='z4m-highmem-16'), candidate, state, 0,
            'startup', 'b' * 32)}]
        self.assertEqual(gcp_budget.lifetime_machine(mixed), 'z4m-highmem-48')

    def test_lifetime_spend_records_the_machine_rate(self):
        store = Store()
        run = 'bench-' + 'b' * 16
        sixteen = gcp_budget.record_lifetime_spend(store, run, 'fleet', 3600, 1, 1000)
        store = Store()
        forty_eight = gcp_budget.record_lifetime_spend(
            store, run, 'fleet', 3600, 1, 1000, machine='z4m-highmem-48')
        self.assertEqual(forty_eight['machine'], 'z4m-highmem-48')
        self.assertEqual(forty_eight['estimated_cents'],
                         3 * sixteen['estimated_cents'])

    def test_verified_fleet_spend_passes_the_recorded_machine(self):
        import manual_campaign
        store = Store()
        parent = {'run_id': 'bench-' + 'd' * 16,
                  'budget': {'ceiling_cents': 9668}}
        child = {'host_count': 1, 'instances': [{
            'deleted': True, 'created_utc': '2026-12-14T10:00:00Z',
            'deleted_utc': '2026-12-14T11:00:00Z',
            'launch_spec': {'machine_type': 'z4m-highmem-48'}}]}
        receipt = manual_campaign._record_verified_spend(store, parent, child)
        self.assertEqual(receipt['machine'], 'z4m-highmem-48')
        self.assertEqual(receipt['estimated_cents'],
                         gcp_budget.lifetime_cents(3600, 'z4m-highmem-48'))

    def test_admission_prices_and_reuses_a_48_reservation(self):
        store = Store()
        run_id = 'bench-' + 'c' * 16
        now = dt.datetime(2026, 12, 14, 10, 0, tzinfo=dt.timezone.utc)
        reserved = gcp_budget.reserve_window(store, run_id, 's48', 4, 1,
                                             machine='z4m-highmem-48', now=now)
        admitted = gcp_budget.admit_campaign(
            4, 1, machine='z4m-highmem-48', store=store,
            run_id=run_id, stage='s48')
        self.assertEqual(admitted['fleet_ceiling_usd'],
                         reserved['ceiling_cents'] / 100)
        self.assertEqual(gcp_budget.fleet_ceiling_cents(
            4, 1, machine='z4m-highmem-48'), reserved['ceiling_cents'])
        with self.assertRaisesRegex(ValueError, 'different window'):
            gcp_budget.admit_campaign(4, 1, store=store, run_id=run_id, stage='s48')

    def test_budget_has_a_rate_for_every_reviewed_machine(self):
        import gcp_campaign
        import manual_campaign
        value = json.loads(Path(__file__).with_name('budget.json').read_text())
        machines = set(gcp_campaign.MACHINE_RATES)
        self.assertEqual(set(manual_campaign.MACHINE_RATE_NANODOLLARS), machines)
        for block in ('fair', 'campaign'):
            self.assertEqual(set(value[block]['machine_nanodollars_per_host_hour']),
                             machines)
            for machine, rate in gcp_campaign.MACHINE_RATES.items():
                self.assertEqual(
                    value[block]['machine_nanodollars_per_host_hour'][machine], rate)

    def test_an_unpriced_machine_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'no rate for machine'):
            gcp_budget.fleet_ceiling_cents(4, 1, machine='n1-standard-1')

if __name__ == '__main__':
    unittest.main()
