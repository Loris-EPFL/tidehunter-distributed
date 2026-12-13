"""The audited settlement command writes receipts only from verifiable teardown."""
import json
from pathlib import Path
import tempfile
import unittest

import gcp_api
import gcp_budget
import settle_weekly_ledger


class Store:
    def __init__(self):
        self.objects = {}
        self.next_generation = 1

    def put(self, key, data, *, if_generation_match=None, **kwargs):
        old = self.objects.get(key)
        if if_generation_match is not None and int(if_generation_match) != (old[0] if old else 0):
            raise gcp_api.ApiError(412, 'generation mismatch')
        generation = str(self.next_generation)
        self.next_generation += 1
        self.objects[key] = (generation, bytes(data))
        return {'generation': generation}

    def head(self, key):
        if key not in self.objects:
            raise gcp_api.ApiError(404, 'missing')
        generation, data = self.objects[key]
        return {'name': key, 'generation': generation, 'size': len(data)}

    def get(self, key, *, generation=None):
        if key not in self.objects:
            raise gcp_api.ApiError(404, 'missing')
        return self.objects[key][1]

    def list(self, prefix):
        return iter([{'name': key, 'generation': generation}
                     for key, (generation, _data) in sorted(self.objects.items())
                     if key.startswith(prefix)])


def parent_state(run_id, child_id, instances, *, verified=True):
    return {'run_id': run_id, 'cleanup_verified': verified,
            'children': {'fleet': {'run_id': child_id, 'host_count': len(instances),
                                   'cleanup_errors': [],
                                   'instances': instances}}}


def control(name, action, finished_at, *, exit_code=0):
    return {'argv': ['gcloud', 'compute', 'instances', action, name],
            'finished_at': finished_at, 'exit_code': exit_code}


class SettlementTests(unittest.TestCase):
    def _fixture(self, root):
        state_run, state_child = 'bench-' + 'a' * 16, 'bench-' + 'b' * 16
        control_run, control_child = 'bench-' + 'c' * 16, 'bench-' + 'd' * 16
        broken_run, broken_child = 'bench-' + 'e' * 16, 'bench-' + 'f' * 16
        (root / 'states').mkdir()
        (root / 'control').mkdir()
        with_state = {'name': state_child + '-0', 'deleted': True,
                      'created_utc': '2026-12-13T06:00:00Z',
                      'deleted_utc': '2026-12-13T06:20:00Z'}
        (root / 'states' / 'state-run.json').write_text(json.dumps(
            parent_state(state_run, state_child, [with_state])))
        without_state = {'name': control_child + '-0', 'deleted': True}
        (root / 'states' / 'control-run.json').write_text(json.dumps(
            parent_state(control_run, control_child, [without_state])))
        broken = {'name': broken_child + '-0', 'deleted': True}
        (root / 'states' / 'broken-run.json').write_text(json.dumps(
            parent_state(broken_run, broken_child, [broken])))
        for index, entry in enumerate((
                control(control_child + '-0', 'create', '2026-12-13T06:00:00Z'),
                control(control_child + '-0', 'delete', '2026-12-13T06:10:00Z'),
                control(broken_child + '-0', 'create', '2026-12-13T06:00:00Z'),
                control(broken_child + '-0', 'delete', '2026-12-13T06:10:00Z',
                        exit_code=1))):
            (root / 'control' / f'{index:04d}.json').write_text(json.dumps(entry))
        ledger = {'version': 1, 'runs': {
            run: {'date': '2026-12-13', 'week': '2026-W50', 'month': '2026-12',
                  'estimated_cents': 1000}
            for run in (state_run, control_run, broken_run, 'bench-' + '9' * 16)}}
        return ledger, (state_run, control_run, broken_run)

    def test_only_verified_runs_settle(self):
        store = Store()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger, (state_run, control_run, broken_run) = self._fixture(root)
            parents, fleets, control_entries = settle_weekly_ledger.index_evidence(
                [root / 'states', root / 'control'])
            rows = settle_weekly_ledger.settle(
                ledger, parents, fleets, control_entries, store=store, write=True)
        by_run = {row['run_id']: row for row in rows}
        self.assertEqual(by_run[state_run]['host_seconds'], 1200)
        self.assertEqual(by_run[state_run]['status'], 'settled')
        self.assertEqual(by_run[control_run]['host_seconds'], 600)
        self.assertEqual(by_run[control_run]['status'], 'settled')
        self.assertEqual(by_run[broken_run]['status'], 'skipped')
        self.assertIn('create/delete', by_run[broken_run]['reason'])
        self.assertIn(state_run + '/fleet.json',
                      '\n'.join(store.objects))
        self.assertIn(control_run + '/fleet.json',
                      '\n'.join(store.objects))
        receipt = json.loads(store.get('budget/spend/' + state_run + '/fleet.json'))
        self.assertEqual(receipt['host_seconds'], 1200)
        self.assertEqual(receipt['hosts'], 1)
        self.assertEqual(receipt['estimated_cents'],
                         gcp_budget.lifetime_cents(1200))
        self.assertEqual(receipt['ceiling_cents'], 1000)

    def test_a_fleet_state_applies_the_cleanup_guard(self):
        store = Store()
        instances = [{'name': 'bench-' + '5' * 16 + '-0', 'deleted': True,
                      'created_utc': '2026-12-13T06:00:00Z',
                      'deleted_utc': '2026-12-13T06:10:00Z'}]
        runs = {}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, verified, errors in (
                    ('good', True, []), ('errors', True, ['stale resource']),
                    ('unverified', False, [])):
                run_id = 'bench-' + ('5' if name == 'good' else
                                     '6' if name == 'errors' else '7') * 16
                runs[run_id] = {'date': '2026-12-13', 'week': '2026-W50',
                                'month': '2026-12', 'estimated_cents': 1000}
                fleet = {'run_id': run_id, 'cleanup_verified': verified,
                         'cleanup_errors': errors, 'host_count': len(instances),
                         'instances': instances}
                (root / (name + '.json')).write_text(json.dumps(fleet))
            parents, fleets, control_entries = settle_weekly_ledger.index_evidence(
                [root])
            rows = settle_weekly_ledger.settle(
                {'version': 1, 'runs': runs}, parents, fleets, control_entries,
                store=store, write=True)
        by_run = {row['run_id']: row for row in rows}
        self.assertEqual(by_run['bench-' + '5' * 16]['status'], 'settled')
        self.assertEqual(by_run['bench-' + '6' * 16]['status'], 'skipped')
        self.assertIn('cleanup errors', by_run['bench-' + '6' * 16]['reason'])
        self.assertEqual(by_run['bench-' + '7' * 16]['status'], 'skipped')
        self.assertIn('not verified', by_run['bench-' + '7' * 16]['reason'])
        self.assertEqual(len([key for key in store.objects
                              if key.startswith('budget/spend/')]), 1)

    def test_an_empty_fleet_is_skipped(self):
        store = Store()
        run_id = 'bench-' + '8' * 16
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'empty.json').write_text(json.dumps(
                {'run_id': run_id, 'cleanup_verified': True, 'cleanup_errors': [],
                 'host_count': 0, 'instances': []}))
            parents, fleets, control_entries = settle_weekly_ledger.index_evidence(
                [root])
            rows = settle_weekly_ledger.settle(
                {'version': 1, 'runs': {run_id: {
                    'date': '2026-12-13', 'week': '2026-W50',
                    'month': '2026-12', 'estimated_cents': 1000}}},
                parents, fleets, control_entries, store=store, write=True)
        self.assertEqual(rows[0]['status'], 'skipped')
        self.assertIn('no instance', rows[0]['reason'])
        self.assertEqual(store.objects, {})

    def test_the_complete_snapshot_wins(self):
        store = Store()
        run_id, child_id = 'bench-' + '9' * 16, 'bench-' + 'a' * 16
        instance = {'name': child_id + '-0', 'deleted': True,
                    'created_utc': '2026-12-13T06:00:00Z',
                    'deleted_utc': '2026-12-13T06:10:00Z'}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'a-full.json').write_text(json.dumps(
                parent_state(run_id, child_id, [instance])))
            (root / 'z-empty.json').write_text(json.dumps(
                parent_state(run_id, child_id, [])))
            parents, fleets, control_entries = settle_weekly_ledger.index_evidence(
                [root])
            rows = settle_weekly_ledger.settle(
                {'version': 1, 'runs': {run_id: {
                    'date': '2026-12-13', 'week': '2026-W50',
                    'month': '2026-12', 'estimated_cents': 1000}}},
                parents, fleets, control_entries, store=store, write=True)
        self.assertEqual(rows[0]['status'], 'settled')
        self.assertEqual(rows[0]['host_seconds'], 600)
        self.assertIn('budget/spend/' + run_id + '/fleet.json', store.objects)

    def test_a_settled_run_is_not_written_again(self):
        store = Store()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger, (state_run, _control_run, _broken_run) = self._fixture(root)
            gcp_budget.record_lifetime_spend(store, state_run, 'fleet', 60, 1, 1000)
            parents, fleets, control_entries = settle_weekly_ledger.index_evidence(
                [root])
            rows = settle_weekly_ledger.settle(
                ledger, parents, fleets, control_entries, store=store, write=True)
        by_run = {row['run_id']: row for row in rows}
        self.assertEqual(by_run[state_run]['status'], 'skipped')
        self.assertIn('already', by_run[state_run]['reason'])

    def test_dry_run_writes_nothing(self):
        store = Store()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger, _runs = self._fixture(root)
            parents, fleets, control_entries = settle_weekly_ledger.index_evidence(
                [root])
            rows = settle_weekly_ledger.settle(
                ledger, parents, fleets, control_entries, store=store)
        self.assertTrue(any(row['status'] == 'settled' for row in rows))
        self.assertEqual(store.objects, {})

    def test_unverified_parent_keeps_its_reservation(self):
        store = Store()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger, (state_run, _control_run, _broken_run) = self._fixture(root)
            path = root / 'states' / 'state-run.json'
            document = json.loads(path.read_text())
            document['cleanup_verified'] = False
            path.write_text(json.dumps(document))
            parents, fleets, control_entries = settle_weekly_ledger.index_evidence(
                [root])
            rows = settle_weekly_ledger.settle(
                ledger, parents, fleets, control_entries, store=store, write=True)
        by_run = {row['run_id']: row for row in rows}
        self.assertEqual(by_run[state_run]['status'], 'skipped')
        self.assertNotIn('budget/spend/' + state_run + '/fleet.json', store.objects)


class LedgerShapeTests(unittest.TestCase):
    def test_the_stored_and_exported_shapes_normalize_alike(self):
        stored = settle_weekly_ledger.normalize_ledger({'version': 1, 'runs': {
            'bench-' + '1' * 16: {'date': '2026-12-11', 'estimated_cents': 100}}})
        exported = settle_weekly_ledger.normalize_ledger({'week': '2026-W50', 'entries': [
            {'run_id': 'bench-' + '1' * 16, 'date': '2026-12-11',
             'ceiling_cents': 100}]})
        self.assertEqual(stored, exported)
        self.assertEqual(stored['runs']['bench-' + '1' * 16]['week'], '2026-W50')

    def test_week_and_run_selection(self):
        document = settle_weekly_ledger.normalize_ledger({'entries': [
            {'run_id': 'bench-' + '1' * 16, 'date': '2026-12-04',
             'ceiling_cents': 100},
            {'run_id': 'bench-' + '2' * 16, 'date': '2026-12-11',
             'ceiling_cents': 200}]})
        week = settle_weekly_ledger.select_runs(document, '2026-W50')
        self.assertEqual(set(week['runs']), {'bench-' + '2' * 16})
        one = settle_weekly_ledger.select_runs(
            document, '2026-W50', ['bench-' + '2' * 16])
        self.assertEqual(set(one['runs']), {'bench-' + '2' * 16})
        with self.assertRaisesRegex(ValueError, 'not in the ledger'):
            settle_weekly_ledger.select_runs(
                document, '2026-W50', ['bench-' + '1' * 16])

    def test_a_duplicate_exported_run_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            settle_weekly_ledger.normalize_ledger({'entries': [
                {'run_id': 'bench-' + '1' * 16, 'date': '2026-12-11',
                 'ceiling_cents': 100},
                {'run_id': 'bench-' + '1' * 16, 'date': '2026-12-12',
                 'ceiling_cents': 100}]})


if __name__ == '__main__':
    unittest.main()
