"""Stage-3 driver: local arm, host arm, owner lifecycle, upload-before-pass."""
import csv
import collections
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import textwrap
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'gcp-rdma'))
import campaign_ledger as ledger_module
import campaign_upload
import gcp_manual_compute
import gcs_ledger
import manual_sui
import stage3_campaign
import stage3_specs
from gcp_api import ApiError, ObjectStore
from test_stage3_specs import preparation


def kernel_admission(live_transport='rdma'):
    """The admission document `gcp_manual_compute.py ready` publishes."""
    report = ''.join(
        f'{module}|SRC|{gcp_manual_compute.KERNEL_RELEASE} SMP\n'
        for module in gcp_manual_compute.initiator_modules(live_transport))
    remote = mock.Mock()
    remote.shell.side_effect = [
        (0, gcp_manual_compute.KERNEL_RELEASE.encode(), b''),
        (0, gcp_manual_compute.NVMET_SRCVERSION.encode(), b''),
        (0, report.encode(), b'')]
    return gcp_manual_compute.kernel_admission(
        remote, {'owner-0': {'nvmet_fix': {'loaded': {'loaded_nvmet': {
            'srcversion': gcp_manual_compute.NVMET_SRCVERSION,
            'build_id': gcp_manual_compute.NVMET_BUILD_ID}}}}},
        live_transport=live_transport)


FAILURES = []


def record_failure(self, entry, artifacts, error, *, ledger=None):
    """The shared failure contract of `campaign_upload.Evidence`.

    SuiDriverFix owns the real method (`persist_failure`); this branch records
    its calls and applies the same ledger transition so the driver can be
    tested before the two branches merge.
    """
    ledger_module.Ledger().fail(entry, error)
    FAILURES.append(dict(entry=dict(entry), error=str(error),
                         artifacts=[dict(row) for row in artifacts],
                         keys=[self.key(entry['stage'], entry['id'], row['name'],
                                        entry['attempts'])
                               for row in artifacts]))
    return dict(cell_id=entry['id'], status='failed', uploaded=True)


FAKE = textwrap.dedent("""\
    #!/usr/bin/env python3
    import argparse, json, os
    from pathlib import Path
    parser = argparse.ArgumentParser()
    parser.add_argument('--config')
    parser.add_argument('--output')
    parser.add_argument('--validate-config', action='store_true')
    args = parser.parse_args()
    case = Path(args.config).stem
    cell = case[:-len('.rescale')] if case.endswith('.rescale') else case
    log = Path(os.environ['CALL_LOG'])
    prior = 0
    if log.exists():
        prior = sum(1 for line in log.read_text().splitlines() if line == cell)
    with log.open('a') as stream:
        stream.write(cell + '\\n')
    if cell in os.environ.get('FAIL_CASES', '').split(','):
        raise SystemExit(2)
    seq = [int(value) for value in os.environ.get('WINDOW_NS_SEQ', '').split(',') if value]
    window_ns = seq[min(prior, len(seq) - 1)] if seq else int(
        os.environ.get('WINDOW_NS', '40000000000'))
    if case.startswith('S3-CAL') or case == 'S3-P1-armB-c8-synchronous-probe':
        window_ns = 4_000_000
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'summary.json').write_text(json.dumps({
        'case': case, 'complete': True,
        'phase_counts': {'realized_mix': {'measurement.put': {'offered': 5,
                                                             'fraction': 1.0}}}}))
    (out / 'manifest.json').write_text(json.dumps({
        'status': 'completed', 'errors_or_wrong_values': 0,
        'completed_operations': 5}))
    rows = ['phase,operation,outcome,api_ns,completed_ns,bytes',
            'preload,put,success,0,0,8192']
    if case.startswith('S3-CAL') or case == 'S3-P1-armB-c8-synchronous-probe':
        rows += [f'measurement,put,success,{index * 1000},'
                 f'{index * 1000000},8192' for index in range(5)]
    else:
        rows += [f'measurement,put,success,0,{window_ns * index // 4},8192'
                 for index in range(5)]
    (out / 'samples.csv').write_text('\\n'.join(rows) + '\\n')
    """)


MEASUREMENT_CSV = ('phase,operation,outcome,api_ns,completed_ns,bytes\n'
                   'preload,put,success,0,0,8192\n' + ''.join(
                       f'measurement,put,success,{index * 1000},'
                       f'{index * 1000000},8192\n' for index in range(5))).encode()


class FakeObjectStore(ObjectStore):
    """In-memory storage JSON API with generations and uploads."""

    def __init__(self):
        self.objects = {}
        self.calls = []
        self.uploads = []
        self.corrupt = set()

    def head(self, key):
        if key not in self.objects:
            raise ApiError(404, 'missing')
        data, generation = self.objects[key]
        digest = 'corrupt' if key in self.corrupt else ledger_module.sha256_bytes(data)
        return dict(size=str(len(data)), generation=str(generation),
                    metadata={'sha256': digest})

    def get(self, key, *, generation=None, max_bytes=256 * 1024 * 1024):
        if key not in self.objects:
            raise ApiError(404, 'missing')
        data, current = self.objects[key]
        if generation is not None and int(generation) != current:
            raise ApiError(404, 'generation changed')
        return data

    def put(self, key, data, *, content_type='application/octet-stream',
            if_generation_match=None, metadata=None):
        data = bytes(data)
        self.calls.append((key, if_generation_match))
        current = self.objects.get(key, (b'', 0))[1]
        if if_generation_match is not None and int(if_generation_match) != current:
            raise ApiError(412, 'precondition failed')
        generation = current + 1
        self.objects[key] = (data, generation)
        return dict(size=str(len(data)), generation=str(generation),
                    metadata={'sha256': ledger_module.sha256_bytes(data)})

    def upload(self, key, path, *, content_type='application/octet-stream',
               if_generation_match=None, metadata=None, deadline_check=None):
        data = Path(path).read_bytes()
        self.uploads.append(key)
        return self.put(key, data, if_generation_match=if_generation_match,
                        metadata=metadata)


class FakeRemote:
    """The gcloud SSH callback with an in-memory file system per host."""

    def __init__(self):
        self.by_host = {}
        self.calls = []
        self.owner_ready = {}
        self.owner_ready_by_tier = {}
        self.tier_for_next_start = None
        self.windows = {}
        self.alive = set()
        self.fail_cases = set()

    def files(self, host):
        return self.by_host.setdefault(host, {})

    def commands(self, host=None):
        return [call for call in self.calls if host is None or call[0] == host]

    def sample_payload(self):
        """One /proc sample whose device counters advance per call."""
        self.samples_served = getattr(self, 'samples_served', 0) + 1
        sectors = 16 * self.samples_served
        stat = ('4242 (kv-research) S '
                + ' '.join(['0'] * 11 + ['100', '100'] + ['0'] * 6 + ['5'] + ['0'] * 30))
        return ('@@vmstat\npswpin 1\npswpout 2\n@@blk\n'
                f'sda 10 0 8 0 20 0 {sectors} 0 0 0 0\n'
                f'@@4242\n{stat}\n'
                'VmRSS:     1024 kB\nVmHWM:     2048 kB\nVmSwap:       0 kB\n'
                'rchar: 10\nwchar: 20\nsyscr: 30\nsyscw: 40\n'
                'read_bytes: 50\nwrite_bytes: 60\ncancelled_write_bytes: 0\n')

    def run(self, host, command, *, stdin=None, check=True):
        self.calls.append((host, command))
        tokens = shlex.split(command)
        files = self.files(host)
        if command.startswith('# tidehunter-owner-cleanup'):
            return 0, b'', b''
        if command.startswith("sh -c 'for f in"):
            return 0, b'', b''
        if '@@' in command:
            return 0, self.sample_payload().encode(), b''
        if tokens[:1] == ['pgrep']:
            return 0, b'4242\n', b''
        if tokens[:2] in (['rm', '-rf'], ['rm', '-f']):
            for target in tokens[2:]:
                if target == '&&':
                    break
                for key in [key for key in files
                            if key == target or key.startswith(target + '/')]:
                    del files[key]
            return 0, b'', b''
        if tokens[:1] == ['if']:
            if 'mv' in tokens:
                index = tokens.index('mv')
                source, target = (tokens[index + 1].rstrip(';'),
                                  tokens[index + 2].rstrip(';'))
                for key in [key for key in files if key.startswith(source + '/')]:
                    files[target + key[len(source):]] = files.pop(key)
            return 0, b'', b''
        if tokens[:2] in (['mkdir', '-p'], ['chmod', '+x']) or tokens[:1] in (
                ['kill'], ['touch']):
            if tokens[:1] == ['kill']:
                for pid in tokens[2:]:
                    if pid.startswith('-'):
                        pid = pid[1:]
                    if pid.isdigit():
                        self.alive.discard(int(pid))
            elif tokens[:1] == ['touch']:
                # The engine leaves `serve` when its typed stop marker appears.
                self.alive.discard(4242)
            return 0, b'', b''
        if tokens[:3] == ['tar', '-xzf', '-']:
            return 0, b'', b''
        if tokens[:2] == ['cat', '>']:
            files[tokens[2]] = stdin or b''
            return 0, b'', b''
        if tokens[:2] == ['tar', '-czf']:
            directory = tokens[tokens.index('-C') + 1]
            return 0, self.archive(directory, files), b''
        case = Path(tokens[tokens.index('--config') + 1]).stem
        output = tokens[tokens.index('--output') + 1]
        if case in self.fail_cases:
            return 2, b'', b'boom'
        files[f'{output}/summary.json'] = json.dumps({
            'case': case, 'phase_counts': {'realized_mix': {
                'measurement.put': {'offered': 5, 'fraction': 1.0}}}}).encode()
        files[f'{output}/manifest.json'] = json.dumps({
            'status': 'completed', 'errors_or_wrong_values': 0,
            'completed_operations': 5}).encode()
        files[f'{output}/samples.csv'] = MEASUREMENT_CSV
        if not (case.startswith('S3-CAL') or case == stage3_specs.PROBE_CASE):
            window = self.windows.get(case, 40.0)
            rows = ['phase,operation,outcome,api_ns,completed_ns,bytes',
                    'preload,put,success,0,0,8192']
            rows += [f'measurement,put,success,0,{int(window * 1e9) * i // 4},8192'
                     for i in range(5)]
            files[f'{output}/samples.csv'] = ('\n'.join(rows) + '\n').encode()
        config = Path(tokens[tokens.index('--config') + 1])
        database = config.parent.parent / 'db' / config.stem
        files[f'{database}/evidence/read.json'] = b'{"read": 1}\n'
        return 0, b'', b''

    def shell(self, host, command, *, stdin=None, check=True):
        if 'setsid' in command:
            self.calls.append((host, command))
            pidfile = re.search(r'echo \$\$ > (\S+);', command).group(1)
            files = self.files(host)
            files[pidfile] = b'4242\n'
            self.alive.add(4242)
            files.update(self.owner_ready.get(host, {}))
            # Both tiers share one guest root and one launch path, so a start
            # command cannot name the tier; the driver's start call can, and a
            # one-tier fake falls back to every seeded incarnation of the host.
            tier = self.tier_for_next_start
            if tier is None:
                for (seeded_host, _tier), entry in self.owner_ready_by_tier.items():
                    if seeded_host == host:
                        files.update(entry)
            else:
                files.update(self.owner_ready_by_tier.get((host, tier), {}))
            return 0, b'', b''
        code, out, err = self.run(host, command, stdin=stdin, check=False)
        if check and code != 0:
            raise manual_sui.LaunchError(f'{host}: command failed ({code})')
        return code, out, err

    def read_bytes(self, host, path):
        try:
            return self.files(host)[str(path)]
        except KeyError:
            raise manual_sui.LaunchError(f'{host}: cannot read {path}') from None

    def exists(self, host, path):
        path = str(path)
        match = re.fullmatch(r'/proc/([0-9]+)', path)
        if match:
            return int(match.group(1)) in self.alive
        files = self.files(host)
        return path in files or any(key.startswith(path + '/') for key in files)

    def archive(self, directory, files):
        import io
        import tarfile
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode='w:gz') as handle:
            for key, data in files.items():
                if not key.startswith(directory.rstrip('/') + '/'):
                    continue
                info = tarfile.TarInfo(key[len(directory.rstrip('/')) + 1:])
                info.size = len(data)
                handle.addfile(info, io.BytesIO(data))
        return buffer.getvalue()


class Driver(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.root = self.base / 'campaign'
        FAILURES.clear()
        patcher = mock.patch.object(campaign_upload.Evidence, 'persist_failure',
                                    create=True, new=record_failure)
        patcher.start()
        self.addCleanup(patcher.stop)
        spec_dir = self.root / 'stage3' / 'spec'
        spec_dir.mkdir(parents=True)
        self.binary = self.base / 'kv'
        self.binary.write_text(FAKE)
        self.binary.chmod(self.binary.stat().st_mode | stat.S_IXUSR)
        self.log = self.base / 'calls.txt'
        self.log.write_text('')
        self.old = dict(os.environ)
        os.environ['CALL_LOG'] = str(self.log)
        self.addCleanup(self.restore)
        self.cells = []
        for name, arm, tier in (('S3-A1-c2-native-cache0', 'A', 'native'),
                                ('S3-A2-c2-native-cache0', 'A', 'synchronous'),
                                ('S3-B1-c1-native-cache0', 'B', 'native')):
            path = spec_dir / f'{name}.json'
            path.write_text(json.dumps({'case_id': name}))
            self.cells.append(dict(id=name, stage='stage3', unit=name, arm=arm,
                                   tier=tier, path=str(path),
                                   config_hash=ledger_module.config_hash(
                                       spec=ledger_module.sha256_file(path),
                                       knobs={}, engine_rev='e', sui_rev='s',
                                       binary_ids={'kv': 'b'})))

    def restore(self):
        os.environ.clear()
        os.environ.update(self.old)

    def calls(self):
        return self.log.read_text().splitlines()

    def local(self, mode='rehearsal', remote=None):
        return stage3_campaign.LocalRunner(
            binary=self.binary, data_root=self.root,
            stale_root=self.root / 'stage3' / 'stale', mode=mode, remote=remote)

    def ledger(self):
        return ledger_module.Ledger(self.root / 'stage3' / 'run-ledger.json')

    def run_campaign(self, *, ledger=None, cells=None, stop=True, remote=None,
                     owners=None, bucket=None):
        return stage3_campaign.run_campaign(
            cells or self.cells, local=self.local(), root=self.root,
            ledger=ledger or self.ledger(), remote=remote, owners=owners,
            bucket=bucket, stop_on_failure=stop, allow_local_ledger=bucket is None)

    # ---- local arm -----------------------------------------------------
    def test_failed_cell_is_retried_and_passed_cells_are_skipped(self):
        os.environ['FAIL_CASES'] = self.cells[1]['id']
        results, planned = self.run_campaign()
        self.assertEqual([row['id'] for row in planned],
                         [cell['id'] for cell in self.cells])
        self.assertEqual([row['status'] for row in results], ['passed', 'failed'])
        saved = self.ledger().load()
        self.assertEqual(saved.status('stage3', self.cells[0]['id']), 'passed')
        self.assertEqual(saved.status('stage3', self.cells[1]['id']), 'failed')
        self.assertIsNone(saved.status('stage3', self.cells[2]['id']))
        del os.environ['FAIL_CASES']
        before = len(self.calls())
        results, planned = self.run_campaign(ledger=saved)
        self.assertEqual([row['id'] for row in planned],
                         [self.cells[1]['id'], self.cells[2]['id']])
        self.assertEqual(len(self.calls()) - before, 2)
        self.assertTrue(all(row['status'] == 'passed' for row in results))

    def test_interrupted_cell_reruns_alone(self):
        self.run_campaign()
        saved = self.ledger().load()
        saved.begin(stage='stage3', cell_id=self.cells[1]['id'], config_hash='new')
        saved.save()
        before = len(self.calls())
        results, planned = self.run_campaign(ledger=self.ledger().load())
        self.assertEqual([row['id'] for row in planned], [self.cells[1]['id']])
        self.assertEqual(len(self.calls()) - before, 1)
        self.assertEqual(results[0]['status'], 'passed')

    def test_changed_config_hash_marks_a_passed_cell_stale(self):
        self.run_campaign()
        changed = [dict(cell) for cell in self.cells]
        changed[1]['config_hash'] = 'changed'
        before = len(self.calls())
        results, planned = self.run_campaign(ledger=self.ledger().load(), cells=changed)
        self.assertEqual([row['id'] for row in planned], [self.cells[1]['id']])
        self.assertEqual(len(self.calls()) - before, 1)

    def test_only_and_from_select_cells(self):
        before = len(self.calls())
        self.run_campaign()
        self.assertEqual(len(self.calls()) - before, 3)
        saved = self.ledger().load()
        _, planned = stage3_campaign.run_campaign(
            self.cells, local=self.local(), root=self.root, ledger=saved,
            from_=self.cells[2]['id'], allow_local_ledger=True)
        self.assertEqual(planned, [])

    def test_previous_database_and_output_are_archived_not_reused(self):
        database = self.root / 'stage3' / 'db' / self.cells[0]['id']
        output = self.root / 'stage3' / 'out' / self.cells[0]['id']
        database.mkdir(parents=True)
        output.mkdir(parents=True)
        (database / 'leftover').write_text('old')
        (output / 'leftover').write_text('old')
        self.run_campaign(cells=self.cells[:1])
        stale = list((self.root / 'stage3' / 'stale').rglob('leftover'))
        self.assertEqual(len(stale), 2)
        self.assertFalse((database / 'leftover').exists())
        self.assertFalse((output / 'leftover').exists())
        saved = self.ledger().load()
        self.assertEqual(saved.entries[('stage3', self.cells[0]['id'])]['start_from'],
                         'fresh')

    def test_missing_summary_never_passes(self):
        self.binary.write_text(self.binary.read_text().replace(
            "(out / 'summary.json').write_text(json.dumps({",
            "(out / 'summary-absent.json').write_text(json.dumps({"))
        results, _ = self.run_campaign(cells=self.cells[:1])
        self.assertEqual(results[0]['status'], 'failed')
        saved = self.ledger().load()
        self.assertEqual(saved.status('stage3', self.cells[0]['id']), 'failed')

    def test_results_are_labelled_with_the_mode(self):
        results, _ = self.run_campaign(cells=self.cells[:1])
        self.assertEqual(results[0]['mode'], 'rehearsal')
        record = json.loads((self.root / 'stage3' / 'out' / self.cells[0]['id']
                             / 'run.json').read_text())
        self.assertEqual(record['mode'], 'rehearsal')
        self.assertEqual(record['execution'], 'local')

    # ---- host arm ------------------------------------------------------
    def test_arm_b_runs_on_the_owner_host_and_collects_the_output(self):
        remote = FakeRemote()
        native_root = Path('/mnt/tidehunter/campaign')
        runner = stage3_campaign.HostRunner(
            remote=remote, host='H1', binary=native_root / 'storage-node',
            data_root=native_root, mode='cluster')
        results, planned = self.run_campaign(remote=runner, cells=[self.cells[2]])
        self.assertEqual(results[0]['status'], 'passed')
        self.assertTrue(remote.commands('H1'))
        self.assertTrue(any('--config' in command for _, command in remote.calls))
        output = self.root / 'stage3' / 'out' / self.cells[2]['id']
        self.assertTrue((output / 'summary.json').is_file())
        self.assertTrue((output / 'samples.csv').is_file())
        self.assertTrue((output / 'evidence' / 'read.json').is_file())
        record = json.loads((output / 'run.json').read_text())
        self.assertEqual((record['execution'], record['host']), ('host', 'H1'))
        self.assertEqual(record['local_output'], str(output))

    def grid_cell(self, case_id='S3-A1-c2-native-cache0', count=50_000):
        """One real grid spec and its ledger cell, for the window band rules."""
        specs = self.root / 'stage3' / 'spec'
        for stale in specs.glob('*.json'):
            stale.unlink()
        paths = stage3_specs.write(self.root,
                                   counts=stage3_specs.operation_counts(count))
        path = next(path for path in paths if path.stem == case_id)
        return dict(id=case_id, stage='stage3', unit=case_id, arm='A', tier='native',
                    path=str(path), config_hash=ledger_module.config_hash(
                        spec=ledger_module.sha256_file(path), knobs={}, engine_rev='e',
                        sui_rev='s', binary_ids={'kv': 'b'}))

    def windowed(self, sequence, *, count=50_000):
        """Run one cell whose attempts see `sequence` measurement windows."""
        cell = self.grid_cell(count=count)
        os.environ['WINDOW_NS_SEQ'] = ','.join(str(value) for value in sequence)
        self.addCleanup(os.environ.pop, 'WINDOW_NS_SEQ', None)
        results, _ = self.run_campaign(cells=[cell])
        entry = self.ledger().load().entries[('stage3', cell['id'])]
        out = self.root / 'stage3' / 'out' / cell['id']
        record = (json.loads((out / 'rescale.json').read_text())
                  if (out / 'rescale.json').is_file() else None)
        return results[0], entry, record, cell

    def test_a_window_inside_the_band_is_not_rescaled(self):
        result, entry, record, cell = self.windowed([40_000_000_000])
        self.assertEqual(result['status'], 'passed')
        self.assertFalse(result['rescaled'])
        self.assertIsNone(record)
        self.assertEqual(entry['attempts'], 1)
        self.assertEqual(entry['superseded'], [])

    def test_a_low_window_is_rescaled_up_once(self):
        result, entry, record, cell = self.windowed([10_000_000_000, 40_000_000_000])
        self.assertEqual(result['status'], 'passed')
        self.assertTrue(result['rescaled'])
        self.assertEqual(entry['attempts'], 2)
        self.assertEqual([row['status'] for row in entry['superseded']], ['superseded'])
        self.assertEqual(entry['superseded'][0]['window'], 10.0)
        self.assertEqual((record['count'], record['scaled']), (50_000, 200_000))
        self.assertEqual(record['final_window_seconds'], 40.0)
        self.assertTrue(record['final_in_band'])
        # The corrected window's record is part of the passed evidence.
        self.assertIn('rescale.json', json.dumps(entry))
        # The rerun reads the rescaled spec; the frozen spec is untouched.
        self.assertEqual(json.loads(Path(record['path']).read_text())['phases']
                         ['measurement_operations'], 200_000)
        self.assertEqual(json.loads(Path(cell['path']).read_text())['phases']
                         ['measurement_operations'], 50_000)

    def test_a_high_window_is_rescaled_down_once(self):
        result, entry, record, cell = self.windowed([200_000_000_000, 40_000_000_000])
        self.assertEqual(result['status'], 'passed')
        self.assertTrue(result['rescaled'])
        # 50,000 x 40 / 200 = 10,000, below the 20,000 floor.
        self.assertEqual(record['scaled'], stage3_specs.FLOOR)
        self.assertEqual(record['final_window_seconds'], 40.0)
        self.assertEqual(entry['attempts'], 2)

    def test_a_second_out_of_band_window_invalidates_the_cell(self):
        result, entry, record, cell = self.windowed([10_000_000_000, 10_000_000_000])
        self.assertEqual(result['status'], 'invalid')
        self.assertIn('kept a 10.0 s window', result['failure'])
        self.assertEqual(entry['status'], 'invalid')
        self.assertFalse(record['final_in_band'])
        self.assertEqual([row['status'] for row in entry['superseded']], ['superseded'])
        self.assertTrue((self.root / 'stage3' / 'out' / cell['id']
                         / 'rescale.json').is_file())

    def test_a_floor_bound_cell_is_rescaled_into_the_band(self):
        """20,000 calls at 165 calls/s is 121 s; the floor is lowered instead."""
        result, entry, record, cell = self.windowed([121_000_000_000, 40_000_000_000],
                                                    count=20_000)
        self.assertEqual(result['status'], 'passed')
        self.assertTrue(result['rescaled'])
        self.assertTrue(record['floor_lowered'])
        self.assertIn('floor lowered to keep the plan 9.1 band', record['floor_reason'])
        self.assertEqual(record['scaled'], round(40 * 20_000 / 121.0))
        self.assertTrue(record['final_in_band'])
        self.assertEqual(entry['attempts'], 2)

    def test_a_cache_on_reference_cell_is_a_labelled_band_exception(self):
        """The frozen read count corrects to the 10M ceiling and still measures under 20 s."""
        first = self.grid_cell('S3-C1-c16-native-cache1000', count=6_349_206)
        second_path = self.root / 'stage3' / 'spec' / 'S3-A1-c4-native-cache0.json'
        second = dict(id='S3-A1-c4-native-cache0', stage='stage3',
                      unit='S3-A1-c4-native-cache0', arm='A', tier='native',
                      path=str(second_path), config_hash=ledger_module.config_hash(
                          spec=ledger_module.sha256_file(second_path), knobs={},
                          engine_rev='e', sui_rev='s', binary_ids={'kv': 'b'}))
        os.environ['WINDOW_NS_SEQ'] = '7400000000,9300000000'
        self.addCleanup(os.environ.pop, 'WINDOW_NS_SEQ', None)
        results, _ = self.run_campaign(cells=[first, second])
        # The labelled exception passes and does not stop Stage 3: the next
        # cell runs (its own count is not a reference, so it is not excepted).
        self.assertEqual(results[0]['status'], 'passed')
        self.assertEqual(len(results), 2)
        entry = self.ledger().load().entries[('stage3', first['id'])]
        self.assertEqual(entry['attempts'], 2)
        self.assertEqual([row['status'] for row in entry['superseded']], ['superseded'])
        self.assertEqual(entry['superseded'][0]['scaled'], 10_000_000)
        self.assertIn('cache-on reference', entry['band_exception'])
        record = json.loads((self.root / 'stage3' / 'out' / first['id']
                             / 'rescale.json').read_text())
        self.assertTrue(record['rerun'])
        self.assertEqual(record['scaled'], 10_000_000)
        self.assertFalse(record['final_in_band'])
        self.assertIn('by the call ceiling', record['band_exception'])

    def test_the_cli_exits_nonzero_when_stage_three_stops(self):
        """`runner.sh` writes main's rc into DONE; a stop must not read as 0."""
        root = self.base / 'cli'
        root.mkdir()
        self.addCleanup(os.environ.pop, 'WINDOW_NS_SEQ', None)
        command = [sys.executable, str(Path(stage3_campaign.__file__)),
                   '--mode', 'rehearsal', '--root', str(root),
                   '--binary', str(self.binary), '--allow-local-ledger',
                   '--only', 'S3-A1-c2-native-cache0']
        os.environ['WINDOW_NS_SEQ'] = '10000000000,10000000000'
        stopped = subprocess.run(command, env=dict(os.environ),
                                 capture_output=True, text=True)
        self.assertEqual(stopped.returncode, 3, stopped.stderr[-500:])
        self.assertIn('stage 3 stopped:', stopped.stderr)
        os.environ['WINDOW_NS_SEQ'] = '40000000000'
        passed = subprocess.run(command, env=dict(os.environ),
                                capture_output=True, text=True)
        self.assertEqual(passed.returncode, 0, passed.stderr[-500:])

    def test_an_arm_a_rescale_rerun_resets_the_owners_first(self):
        """A rerun mints a new database, so the one-slot owner must be empty.

        LocalRunner archives the coordinator database per attempt; without the
        per-attempt owner reset the rerun would meet the first attempt's
        provisioned database, which is the window-1 owner limit defect.
        """
        remote = FakeRemote()
        preparations = self.external()
        owners = stage3_campaign.Owners(remote, preparations, root=self.root,
                                        guest_root=self.base / 'guest')
        for tier in stage3_specs.TIERS:
            self.seed_owner_files(remote, preparations[tier], tier)
        start = owners.start

        def start_on(tier):
            remote.tier_for_next_start = tier
            return start(tier)

        owners.start = start_on
        cell = self.grid_cell()
        os.environ['WINDOW_NS_SEQ'] = '10000000000,40000000000'
        self.addCleanup(os.environ.pop, 'WINDOW_NS_SEQ', None)
        results, _ = self.run_campaign(cells=[cell], remote=remote, owners=owners)
        self.assertEqual(results[0]['status'], 'passed')
        self.assertTrue(results[0]['rescaled'])
        guest = str(self.base / 'guest')
        wipes = collections.Counter(host for host, command in remote.calls
                                    if command.startswith(f'rm -rf {guest}'))
        # One owner reset per attempt, on both owner hosts.
        self.assertEqual(sorted(wipes.values()), [2, 2])
        self.assertEqual(sorted(collections.Counter(
            row['host'] for row in owners.stops).values()), [2, 2])
        self.assertEqual(owners.forced(), [])

    def test_a_host_cell_that_exceeds_its_timeout_is_killed(self):
        class Hanging(FakeRemote):
            def shell(self, host, command, *, stdin=None, check=True):
                if '--config' in command and '--output' in command:
                    self.calls.append((host, command))
                    threading.Event().wait(2)
                    return 0, b'', b''
                if command.startswith('pgrep'):
                    self.calls.append((host, command))
                    return 0, b'4242\n', b''
                return super().shell(host, command, stdin=stdin, check=check)

        remote = Hanging()
        runner = stage3_campaign.HostRunner(
            remote=remote, host='H1', binary=Path('/mnt/c/storage-node'),
            data_root=Path('/mnt/c'), mode='cluster')
        with self.assertRaises(stage3_campaign.CellFailure) as raised:
            runner.run(self.cells[2], output=self.base / 'out', attempt=1, timeout=0.2)
        self.assertEqual(raised.exception.record['exit_code'], None)
        self.assertIn('kill -KILL 4242', [command for _, command in remote.calls])

    def test_unsafe_archive_member_is_refused(self):
        import io
        import tarfile
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode='w:gz') as handle:
            info = tarfile.TarInfo('../escape')
            info.size = 1
            handle.addfile(info, io.BytesIO(b'x'))
        with self.assertRaisesRegex(ValueError, 'unsafe archive member'):
            stage3_campaign.extract_archive(buffer.getvalue(),
                                            self.base / 'target')

    def test_schedule_runs_arm_a_before_arm_b(self):
        cells = [dict(id='b-sync', arm='B', tier='synchronous'),
                 dict(id='a-sync', arm='A', tier='synchronous'),
                 dict(id='b-native', arm='B', tier='native'),
                 dict(id='a-native', arm='A', tier='native')]
        self.assertEqual([cell['id'] for cell in stage3_campaign.schedule(cells)],
                         ['a-native', 'a-sync', 'b-native', 'b-sync'])

    # ---- owner lifecycle -----------------------------------------------
    def external(self):
        """Both tiers prepared with the one stage guest root, as on the cluster."""
        preparations = {}
        for tier in stage3_specs.TIERS:
            directory = preparation(self.base / tier, tier,
                                    guest=self.base / 'guest')
            preparations[tier] = stage3_specs.load_external(directory, tier=tier)
        return preparations

    def seed_owner_files(self, remote, preparation_, tier, *, pid=4242, nonce=None):
        """The next owner incarnation publishes its own ready and receipt files.

        Both tiers' files are kept: a calibration visits every tier, and the
        fake host re-adds whichever the next start asks for.
        """
        for record in preparation_['manifest']['hosts']:
            ready = record['ready_files'][preparation_['index']]
            receipt = dict(partition=record['partition'],
                           durability=dict(tier=tier), pid=pid,
                           launch_nonce=('nonce-' + tier) if nonce is None else nonce)
            remote.owner_ready_by_tier.setdefault((record['host'], tier), {}).update({
                ready: b'',
                ready + '.durability.json': json.dumps(receipt).encode()})

    def test_owners_start_the_tier_and_copy_the_receipts(self):
        remote = FakeRemote()
        preparations = self.external()
        owners = stage3_campaign.Owners(remote, preparations, root=self.root,
                                        guest_root=self.base / 'guest')
        self.seed_owner_files(remote, preparations['native'], 'native')
        receipts = owners.start('native')
        self.assertEqual([row['partition'] for row in receipts], [0, 1])
        for partition in (0, 1):
            path = stage3_specs.receipt_path(self.root, 'native', partition)
            self.assertEqual(json.loads(path.read_text())['launch_nonce'],
                             'nonce-native')
        self.assertTrue(any('--experimental-storage-node' in command
                            for _, command in remote.calls))
        # A tier switch stops the running set before installing the next one.
        self.seed_owner_files(remote, preparations['synchronous'], 'synchronous')
        owners.start('synchronous')
        self.assertEqual(json.loads(stage3_specs.receipt_path(
            self.root, 'synchronous', 0).read_text())['launch_nonce'], 'nonce-synchronous')
        self.assertTrue(any(command.startswith('touch')
                            for _, command in remote.calls))
        self.assertEqual(owners.active, 'synchronous')
        self.assertEqual(owners.stop(), [])
        self.assertIsNone(owners.active)

    def test_a_receipt_from_another_incarnation_is_refused(self):
        remote = FakeRemote()
        preparations = self.external()
        owners = stage3_campaign.Owners(remote, preparations, root=self.root,
                                        guest_root=self.base / 'guest')
        self.seed_owner_files(remote, preparations['native'], 'native', pid=9999)
        with self.assertRaisesRegex(ValueError, 'running incarnation'):
            owners.start('native')
        self.assertEqual(owners.stop(), [])

    def test_an_empty_launch_nonce_is_the_declared_value(self):
        remote = FakeRemote()
        preparations = self.external()
        owners = stage3_campaign.Owners(remote, preparations, root=self.root,
                                        guest_root=self.base / 'guest')
        self.seed_owner_files(remote, preparations['native'], 'native', nonce='')
        receipts = owners.start('native')
        self.assertEqual([row['launch_nonce'] for row in receipts], ['', ''])
        self.assertEqual(owners.stop(), [])

    def test_each_arm_a_cell_gets_an_empty_owner_root(self):
        """Two arm-A cells of one tier never share a one-database catalogue.

        Every cell's coordinator mints a new database identity and an owner
        keeps each provisioned database, so the second start must follow a
        removed guest root, not the first cell's owner process.
        """
        remote = FakeRemote()
        preparations = self.external()
        owners = stage3_campaign.Owners(remote, preparations, root=self.root,
                                        guest_root=self.base / 'guest')
        self.seed_owner_files(remote, preparations['native'], 'native')
        path = self.root / 'stage3' / 'spec' / 'S3-A9-c2-native-cache0.json'
        path.write_text(json.dumps({'case_id': path.stem}))
        second = dict(self.cells[0], id=path.stem, unit=path.stem, path=str(path),
                      config_hash=ledger_module.config_hash(
                          spec=ledger_module.sha256_file(path), knobs={},
                          engine_rev='e', sui_rev='s', binary_ids={'kv': 'b'}))
        results, planned = self.run_campaign(cells=[self.cells[0], second],
                                             owners=owners)
        self.assertEqual([row['id'] for row in planned],
                         [self.cells[0]['id'], second['id']])
        self.assertEqual([row['status'] for row in results
                          if row['id'] != 'owner-processes'], ['passed', 'passed'])
        guest = str(self.base / 'guest')
        wipes = collections.Counter(host for host, command in remote.calls
                                    if command.startswith(f'rm -rf {guest}'))
        self.assertEqual(sorted(wipes.values()), [2, 2])
        stops = [index for index, (_, command) in enumerate(remote.calls)
                 if command.startswith('touch')]
        self.assertTrue(stops and any(
            command.startswith(f'rm -rf {guest}')
            for _, command in remote.calls[stops[0]:]))
        # The second cell met no live owner of the first cell: each host is
        # closed once before its wipe and once at the end of the run.
        self.assertEqual(sorted(collections.Counter(
            row['host'] for row in owners.stops).values()), [2, 2])
        self.assertEqual(owners.forced(), [])

    def test_arm_b_stops_the_owner_set_first(self):
        remote = FakeRemote()
        preparations = self.external()
        self.seed_owner_files(remote, preparations['native'], 'native')
        owners = stage3_campaign.Owners(remote, preparations, root=self.root,
                                        guest_root=self.base / 'guest')
        runner = stage3_campaign.HostRunner(
            remote=remote, host='H1', binary=Path('/mnt/storage-node'),
            data_root=Path('/mnt/campaign'), mode='cluster')
        results, planned = self.run_campaign(
            cells=[self.cells[0], self.cells[2]], remote=runner, owners=owners)
        self.assertEqual([row['id'] for row in planned],
                         [self.cells[0]['id'], self.cells[2]['id']])
        reasons = [row['status'] for row in results if row['id'] != 'owner-processes']
        self.assertEqual(reasons, ['passed', 'passed'])
        self.assertTrue(any(command.startswith('touch')
                            for _, command in remote.calls))

    # ---- upload before pass --------------------------------------------
    def bucket(self, store):
        return stage3_campaign.Bucket(store, 'campaign-hybrid-sui-2026-11-25')

    def test_passed_requires_the_verified_upload(self):
        store = FakeObjectStore()
        results, _ = self.run_campaign(cells=self.cells[:1], bucket=self.bucket(store))
        self.assertEqual(results[0]['status'], 'passed')
        case = self.cells[0]['id']
        self.assertIn(f'campaign-hybrid-sui-2026-11-25/stage3/evidence/{case}/'
                      'attempt-1/summary.json', store.objects)
        self.assertIn(f'campaign-hybrid-sui-2026-11-25/stage3/evidence/{case}/'
                      'attempt-1/run.json', store.objects)
        self.assertIn(f'campaign-hybrid-sui-2026-11-25/stage3/raw/{case}/'
                      'attempt-1/samples.csv', store.objects)
        self.assertIn('campaign-hybrid-sui-2026-11-25/campaign-ledger.json', store.objects)
        saved = ledger_module.Ledger.from_bytes(
            store.objects['campaign-hybrid-sui-2026-11-25/campaign-ledger.json'][0])
        self.assertEqual(saved.status('stage3', case), 'passed')

    def test_an_upload_that_does_not_verify_never_passes(self):
        store = FakeObjectStore()
        store.corrupt.add('campaign-hybrid-sui-2026-11-25/stage3/evidence/'
                          f'{self.cells[0]["id"]}/attempt-1/summary.json')
        results, _ = self.run_campaign(cells=self.cells[:1], bucket=self.bucket(store))
        self.assertEqual(results[0]['status'], 'failed')
        saved = self.ledger().load()
        self.assertEqual(saved.status('stage3', self.cells[0]['id']), 'failed')
        # The failed attempt still uploads what it wrote, under its own attempt.
        self.assertEqual(len(FAILURES), 1)
        self.assertEqual(FAILURES[0]['entry']['attempts'], 1)
        self.assertEqual(FAILURES[0]['entry']['status'], 'failed')
        self.assertIn('uploaded artifact differs', FAILURES[0]['error'])
        names = {row['name'] for row in FAILURES[0]['artifacts']}
        self.assertIn('run.json', names)
        self.assertIn(f'campaign-hybrid-sui-2026-11-25/stage3/evidence/'
                      f'{self.cells[0]["id"]}/attempt-1/run.json', FAILURES[0]['keys'])

    def test_resume_merges_the_campaign_ledger_from_the_bucket(self):
        store = FakeObjectStore()
        bucket = self.bucket(store)
        passed = ledger_module.Ledger()
        entry = passed.begin(stage='stage3', cell_id=self.cells[0]['id'],
                             config_hash=self.cells[0]['config_hash'])
        output = self.root / 'stage3' / 'out' / self.cells[0]['id']
        output.mkdir(parents=True)
        (output / 'summary.json').write_text('{}')
        passed.mark_passed(entry, stage3_campaign.artifacts(output))
        store.put(bucket.key(), passed.to_bytes(), if_generation_match=0)
        merged = bucket.merge(ledger_module.Ledger(self.root / 'stage3' / 'run-ledger.json'))
        before = len(self.calls())
        results, planned = self.run_campaign(ledger=merged, cells=self.cells[:2])
        self.assertEqual([row['id'] for row in planned], [self.cells[1]['id']])
        self.assertEqual(len(self.calls()) - before, 1)

    def test_ledger_copy_is_written_before_and_after_every_cell(self):
        store = FakeObjectStore()
        self.run_campaign(cells=self.cells[:1], bucket=self.bucket(store))
        writes = [call for call in store.calls if call[0].endswith('campaign-ledger.json')]
        self.assertGreaterEqual(len(writes), 2)
        self.assertEqual(writes[0][1], 0)
        self.assertEqual(writes[-1][1], len(writes) - 1)

    def test_the_ledger_is_saved_locally_under_a_bucket(self):
        """A coordinator-host loss must not take the resume state with it."""
        store = FakeObjectStore()
        self.run_campaign(cells=self.cells[:1], bucket=self.bucket(store))
        path = self.root / 'stage3' / 'run-ledger.json'
        self.assertTrue(path.is_file())
        self.assertEqual(ledger_module.Ledger(path).load()
                         .status('stage3', self.cells[0]['id']), 'passed')


class Phases(Driver):
    """Phase A (probe), phase B (calibration) and the resource rows."""

    def test_the_probe_runs_on_the_store_host_and_projects_the_grid(self):
        remote = FakeRemote()
        owners = stage3_campaign.Owners(remote, self.external(), root=self.root,
                                       guest_root=self.base / 'guest')
        spec = stage3_specs.write_probe(self.root, native_root=Path('/mnt/campaign'))
        runner = stage3_campaign.HostRunner(
            remote=remote, host='H1', binary=Path('/mnt/campaign/storage-node'),
            data_root=Path('/mnt/campaign'), mode='cluster')
        identity = stage3_campaign.entry_identity(
            spec, knobs=dict(phase='probe'), engine_rev='e', sui_rev='s',
            binary_ids={'kv': 'b'})
        measurements = stage3_campaign.run_probe(
            path=spec, identity=identity, runner=runner, owners=owners,
            root=self.root, ledger=self.ledger(), bucket=None, timeout=60,
            allow_local_ledger=True)
        self.assertEqual(measurements['measurement_calls'], 5)
        self.assertAlmostEqual(measurements['measurement_window_seconds'], 0.004)
        self.assertAlmostEqual(measurements['calls_per_second'], 1250.0)
        self.assertEqual(measurements['cell'], stage3_specs.PROBE_CASE)
        saved = self.ledger().load()
        self.assertEqual(saved.status('stage3', stage3_specs.PROBE_CASE), 'passed')
        # The probe installed the native archive so arm B has its binary.
        self.assertEqual(owners.installed, 'native')
        self.assertIsNone(owners.active)
        baseline = stage3_specs.operation_counts(50_000)
        counts = {tier: dict(families, write=50_000 if tier == 'native' else 90_000)
                  for tier, families in baseline.items()}
        document = stage3_campaign.projection(measurements, counts, counts_source='test')
        # The probe is an arm-B synchronous write cell: its projection names the
        # synchronous freeze, not the native one.
        self.assertEqual(document['grid_measurement_operations'], 90_000)
        self.assertAlmostEqual(document['projected_grid_cell_seconds'],
                               measurements['preload_seconds'] + 99_000 / 1250.0)
        path = stage3_campaign.write_projection(self.root, None, document)
        self.assertEqual(json.loads(path.read_text())['counts_source'], 'test')

    def test_calibration_freezes_one_count_per_family_and_tier(self):
        remote = FakeRemote()
        preparations = self.external()
        owners = stage3_campaign.Owners(remote, preparations, root=self.root,
                                       guest_root=self.base / 'guest')
        for tier in stage3_specs.TIERS:
            self.seed_owner_files(remote, preparations[tier], tier)
        start = owners.start

        def start_on(tier):
            # The fake publishes the incarnation of the tier this start runs.
            remote.tier_for_next_start = tier
            return start(tier)

        owners.start = start_on
        counts = stage3_campaign.calibrate(
            root=self.root, runner=self.local(remote=remote), owners=owners,
            ledger=self.ledger(), bucket=None, external=preparations,
            identity_for=lambda path, knobs: stage3_campaign.entry_identity(
                path, knobs=knobs, engine_rev='e', sui_rev='s',
                binary_ids={'kv': 'b'}),
            timeout=60, allow_local_ledger=True)
        families = {family: 50_000 for family in stage3_specs.FAMILIES}
        self.assertEqual(counts, {tier: families for tier in stage3_specs.TIERS})
        frozen = json.loads((self.root / 'stage3' / 'calibration.json').read_text())
        self.assertEqual(frozen['counts'], counts)
        self.assertEqual(frozen['pilot_operations'], stage3_specs.PILOT_OPERATIONS)
        saved = self.ledger().load()
        # The tier is calibrated too: a Native count cannot fit a Synchronous cell.
        for tier in stage3_specs.TIERS:
            for family in stage3_specs.FAMILIES:
                self.assertEqual(saved.status('stage3', f'S3-CAL-{family}-c16-{tier}'),
                                 'passed')
        # The frozen file drives the generated specs, and a different set is refused.
        spec_root = self.base / 'specroot'
        paths = stage3_specs.write(spec_root, counts=counts)
        self.assertEqual(json.loads(paths[0].read_text())['phases']
                         ['measurement_operations'], 50_000)
        with self.assertRaisesRegex(ValueError, 'differs from these settings'):
            stage3_specs.write(spec_root, counts=stage3_specs.operation_counts(60_000))

    def test_a_calibration_file_is_the_frozen_count_source(self):
        path = self.root / 'stage3' / 'calibration.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        counts = {
            'native': dict(read=21_000, mixed=22_000, write=23_000,
                           get_many=24_000, put_batch=25_000),
            'synchronous': dict(read=31_000, mixed=32_000, write=33_000,
                                get_many=34_000, put_batch=35_000)}
        path.write_text(json.dumps(dict(schema=2, counts=counts)))
        frozen = stage3_specs.read_calibration(path)
        self.assertEqual(frozen, counts)
        paths = stage3_specs.write(self.base / 'specroot', counts=frozen)
        by_family = {}
        for spec in paths:
            document = json.loads(spec.read_text())
            by_family[document['case_id']] = document['phases']['measurement_operations']
        self.assertEqual(by_family['S3-A1-c2-native-cache0'], 21_000)
        self.assertEqual(by_family['S3-A2-c2-native-cache0'], 22_000)
        self.assertEqual(by_family['S3-A3-c2-native-cache0'], 23_000)
        self.assertEqual(by_family['S3-A7-c4-native-cache0'], 24_000)
        self.assertEqual(by_family['S3-A8-c4-native-cache0'], 25_000)
        self.assertEqual(by_family['S3-B1-c1-native-cache0'], 21_000)
        self.assertEqual(by_family['S3-B2-c1-native-cache0'], 23_000)
        self.assertEqual(by_family['S3-A1-c16-synchronous-cache0'], 31_000)
        self.assertEqual(by_family['S3-B2-c8-synchronous-cache0'], 33_000)
        # A schema-1 freeze has no tier and is refused, never half-applied.
        path.write_text(json.dumps(dict(schema=1, counts=counts['native'])))
        with self.assertRaisesRegex(ValueError, 'not schema 2'):
            stage3_specs.read_calibration(path)

    def test_resource_rows_are_written_for_the_local_arm(self):
        self.run_campaign(cells=self.cells[:1])
        output = self.root / 'stage3' / 'out' / self.cells[0]['id']
        with (output / 'resources.csv').open(newline='') as stream:
            rows = list(csv.DictReader(stream))
        self.assertTrue(rows)
        self.assertIn('coordinator', {row['role'] for row in rows})
        summary = json.loads((output / 'resources.json').read_text())
        self.assertEqual(summary['payload_bytes'], 5 * 8192)
        self.assertIsNone(summary['error'])
        self.assertEqual(summary['label'], stage3_campaign.cell_label(self.cells[0]))
        self.assertIn(socket.gethostname(), summary['hosts'])

    def test_resource_rows_come_from_the_store_host(self):
        remote = FakeRemote()
        runner = stage3_campaign.HostRunner(
            remote=remote, host='H1', binary=Path('/mnt/campaign/storage-node'),
            data_root=Path('/mnt/campaign'), mode='cluster')
        self.run_campaign(remote=runner, cells=[self.cells[2]])
        output = self.root / 'stage3' / 'out' / self.cells[2]['id']
        with (output / 'resources.csv').open(newline='') as stream:
            rows = list(csv.DictReader(stream))
        roles = {(row['host'], row['role']) for row in rows}
        self.assertIn(('H1', 'store'), roles)
        self.assertIn(('H1', 'host'), roles)
        store = [row for row in rows if row['role'] == 'store'][0]
        self.assertEqual(store['pid'], '4242')
        self.assertEqual(store['hwm_bytes'], str(2048 * 1024))
        summary = json.loads((output / 'resources.json').read_text())
        self.assertEqual(summary['payload_bytes'], 5 * 8192)
        self.assertEqual(summary['device_write_per_payload'],
                         summary['device_write_bytes'] / (5 * 8192))
        host = summary['hosts']['H1']
        self.assertEqual(host['samples'], len([row for row in rows
                                              if row['role'] == 'host']))
        self.assertGreater(host['device_write_bytes'], 0)

    def test_a_shortened_probe_window_never_projects(self):
        document = stage3_campaign.projection(
            dict(measurement_calls=0, measurement_window_seconds=0.0,
                 calls_per_second=None, preload_seconds=1.0, cell='p'),
            stage3_specs.operation_counts(20_000), counts_source='test')
        self.assertIn('error', document)
        self.assertNotIn('projected_grid_cell_seconds', document)


class CellTimeout(unittest.TestCase):
    """F12: one hung cell must not outlive its own deadline by much."""

    def cell(self, directory, deadline=600, shutdown=30):
        path = Path(directory) / 'spec.json'
        path.write_text(json.dumps({'case_id': 'c', 'limits': dict(
            deadline_seconds=deadline, shutdown_grace_seconds=shutdown)}))
        return dict(id='S3-A1-c2-native-cache0', path=str(path), arm='A',
                    tier='native', stage='stage3', unit='x', config_hash='h')

    def _run_cell(self, cell, output, *, timeout=None):
        seen = {}

        class Runner:
            def run(self, cell, *, output, attempt, timeout, watchers=()):
                seen['timeout'] = timeout
                Path(output).mkdir(parents=True, exist_ok=True)
                (Path(output) / 'summary.json').write_text('{}')
                return dict(cell=cell['id'], exit_code=0)

        stage3_campaign.run_cell(cell, Runner(), output=Path(output),
                                 stale_root=Path(output).parent / 'stale',
                                 attempt=1, timeout=timeout)
        return seen['timeout']

    def test_the_default_bound_is_the_spec_deadline_plus_the_grace(self):
        with tempfile.TemporaryDirectory() as tmp:
            cell = self.cell(tmp)
            self.assertEqual(self._run_cell(cell, Path(tmp) / 'out'), 750)
            self.assertEqual(self._run_cell(self.cell(tmp, 900, 60),
                                            Path(tmp) / 'out2'), 1080)
            # An explicit --timeout is still honoured unchanged.
            self.assertEqual(self._run_cell(cell, Path(tmp) / 'out3', timeout=42), 42)


class TierPreparation(unittest.TestCase):
    """F5: nothing else creates the two tier preparations the grid needs."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.build = self.base / 'build'
        source = (self.build / 'sources' / 'tidehunter-sharded-wal'
                  / 'experiments' / 'sui-checkpoint')
        source.mkdir(parents=True)
        (source / 'prepare_external.py').write_text('#')
        self.schema = self.base / 'schema'
        self.schema.mkdir()
        self.state = self.base / 'fleet.json'
        self.state.write_text(json.dumps({'run_id': 'bench-' + 'a' * 16, 'fleet': [
            dict(index=0, name='H0', internal_ip='10.0.0.2', rdma_ip='10.20.0.2'),
            dict(index=1, name='H1', internal_ip='10.0.0.3', rdma_ip='10.20.0.3'),
            dict(index=2, name='H2', internal_ip='10.0.0.4', rdma_ip='10.20.0.4')]}))
        self.commands = []
        self.real_run = subprocess.run

    def fake_run(self, command, **kwargs):
        if '--durability-tier' not in command:
            # deployment.prepare shells out to openssl; only the tier
            # preparation itself is simulated here.
            return self.real_run(command, **kwargs)
        self.commands.append(list(command))
        output = Path(command[command.index('--output') + 1])
        preparation(output, command[command.index('--durability-tier') + 1],
                    guest=Path(command[command.index('--guest-root') + 1]))
        return mock.Mock(returncode=0)

    def prepare(self):
        with mock.patch.object(stage3_campaign.subprocess, 'run', self.fake_run):
            return stage3_campaign.prepare_externals(
                root=self.base / 'root', build=self.build, schema=self.schema,
                fleet_state=self.state, owners=['H1', 'H2'],
                guest_root=Path('/mnt/tidehunter/sui-run-bench'))

    def test_both_tiers_use_the_fleet_control_and_live_addresses(self):
        items = self.prepare()
        self.assertEqual([tier for tier, _ in items], ['native', 'synchronous'])
        self.assertEqual(len(self.commands), 2)
        for index, (tier, directory) in enumerate(items):
            command = self.commands[index]
            self.assertEqual(directory, self.base / 'root' / 'external' / tier)
            self.assertEqual(command[command.index('--durability-tier') + 1], tier)
            self.assertEqual(command[command.index('--hosts') + 1], '10.0.0.3,10.0.0.4')
            self.assertEqual(command[command.index('--live-hosts') + 1],
                             '10.20.0.3,10.20.0.4')
            self.assertEqual(command[command.index('--transport') + 1], 'tcp')
            self.assertEqual(command[command.index('--live-transport') + 1], 'rdma')
            self.assertEqual(command[command.index('--coordinator-cache-mib') + 1], '0')
            self.assertEqual(command[command.index('--port') + 1], '9400')
            manifest = json.loads((directory / 'external-manifest.json').read_text())
            self.assertEqual(manifest['durability_tier'], tier)
            self.assertEqual(manifest['transport'], {'kind': 'tcp'})
            self.assertEqual(manifest['live_transport'], 'rdma')

    def test_the_tier_parent_exists_when_the_preparer_runs(self):
        """A fresh campaign root has no `external` parent directory."""
        seen = []

        def fake_run(command, **kwargs):
            if '--durability-tier' not in command:
                return self.real_run(command, **kwargs)
            output = Path(command[command.index('--output') + 1])
            seen.append(output.parent.is_dir())
            preparation(output, command[command.index('--durability-tier') + 1],
                        guest=Path(command[command.index('--guest-root') + 1]))
            return mock.Mock(returncode=0)

        self.assertFalse((self.base / 'root').exists())
        with mock.patch.object(stage3_campaign.subprocess, 'run', fake_run):
            stage3_campaign.prepare_externals(
                root=self.base / 'root', build=self.build, schema=self.schema,
                fleet_state=self.state, owners=['H1', 'H2'],
                guest_root=Path('/mnt/tidehunter/sui-run-bench'))
        self.assertEqual(seen, [True, True])

    def test_a_retry_in_the_same_fleet_reuses_the_preparation(self):
        self.prepare()
        before = len(self.commands)
        items = self.prepare()
        self.assertEqual(len(self.commands), before)
        self.assertEqual(len(items), 2)

    def test_a_build_without_the_preparer_is_refused(self):
        (self.build / 'sources' / 'tidehunter-sharded-wal' / 'experiments'
         / 'sui-checkpoint' / 'prepare_external.py').unlink()
        with self.assertRaisesRegex(SystemExit, 'prepare_external.py'):
            self.prepare()

    def test_a_state_with_only_instance_records_is_read(self):
        self.state.write_text(json.dumps({'instances': [
            dict(name='H' + str(index), fleet=dict(
                index=index, name='H' + str(index),
                internal_ip=f'10.0.0.{2 + index}', rdma_ip=f'10.20.0.{2 + index}'))
            for index in range(3)]}))
        self.assertEqual(stage3_campaign.fleet_addresses(self.state, ['H1', 'H2']),
                         (['10.0.0.3', '10.0.0.4'], ['10.20.0.3', '10.20.0.4']))

    def test_a_state_without_admitted_hosts_is_refused(self):
        self.state.write_text(json.dumps({'instances': []}))
        with self.assertRaisesRegex(SystemExit, 'no admitted hosts'):
            stage3_campaign.fleet_addresses(self.state, ['H1', 'H2'])

    def test_the_binary_must_be_the_one_the_preparation_was_built_from(self):
        items = self.prepare()
        external = stage3_specs.external_map(items)
        binary = self.base / 'storage-node'
        binary.write_bytes(b'binary')
        with self.assertRaisesRegex(SystemExit, 'not the storage binary'):
            stage3_campaign.check_binary(binary, external)
        for tier, directory in items:
            manifest_path = directory / 'external-manifest.json'
            manifest = json.loads(manifest_path.read_text())
            manifest['storage_binary_sha256'] = ledger_module.sha256_file(binary)
            manifest_path.write_text(json.dumps(manifest))
            external[tier] = stage3_specs.load_external(directory, tier=tier)
        stage3_campaign.check_binary(binary, external)


class CommandLine(unittest.TestCase):
    def run_main(self, *arguments):
        old = sys.argv
        sys.argv = ['stage3_campaign.py', *arguments]
        try:
            return stage3_campaign.main()
        finally:
            sys.argv = old

    def test_cluster_mode_names_every_missing_binding(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(SystemExit) as raised:
                self.run_main('--root', tmp, '--binary', 'kv')
        message = str(raised.exception)
        for flag in ('--guest-root', '--owners', '--native-root', '--bucket-prefix',
                     '--build', '--schema'):
            self.assertIn(flag, message)
        # The zone is only a hint for the SSH rehearsal, never a cluster binding.
        self.assertNotIn('--zone', message)

    def test_rehearsal_mode_refuses_cluster_bindings(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(SystemExit) as raised:
                self.run_main('--root', tmp, '--binary', 'kv', '--mode', 'rehearsal',
                              '--external', f'native={tmp}')
        self.assertIn('rehearsal mode', str(raised.exception))


class PlacementIdentity(unittest.TestCase):
    """A cell that passed on the boot disk is not the same measurement."""

    def test_the_data_device_changes_the_cell_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            spec = Path(tmp) / 'spec.json'
            spec.write_text('{}')

            def identity():
                return stage3_campaign.entry_identity(
                    spec, knobs=dict(case='native'), engine_rev='e', sui_rev='s',
                    binary_ids={'kv-research': 'b'})
            local_ssd = identity()
            stage3_specs.write(Path(tmp) / 'campaign')
            cells = stage3_campaign.cells_for(Path(tmp) / 'campaign', engine_rev='e',
                                              sui_rev='s', binary_ids={'kv-research': 'b'})
            grid_ssd = cells[0]['config_hash']
            with mock.patch.object(stage3_campaign.gcp_runtime, 'DATA_DEVICE',
                                   'boot-disk'):
                boot_disk = identity()
                grid_boot = stage3_campaign.cells_for(
                    Path(tmp) / 'campaign', engine_rev='e', sui_rev='s',
                    binary_ids={'kv-research': 'b'})[0]['config_hash']
        self.assertNotEqual(local_ssd, boot_disk)
        self.assertNotEqual(grid_ssd, grid_boot)


class ClusterDispatch(unittest.TestCase):
    """The laptop stages each tier's local preparation, then runs on H0."""

    def preparation(self, directory, tier, binary_sha):
        directory.mkdir(parents=True)
        manifest = {'schema': 1, 'protocol': 9, 'owners': 2,
                    'transport': {'kind': 'tcp'},
                    'live_transport': 'rdma', 'durability_tier': tier,
                    'storage_binary_sha256': binary_sha,
                    'hosts': [{'partition': partition,
                               'commands': [['node', 'a']],
                               'ready_files': ['/a/ready'],
                               'archive': '/a.tar.gz', 'archive_sha256': 'a' * 64,
                               'guest_root': '/mnt/tidehunter/sui'}
                              for partition in range(2)]}
        config = {'root': '/mnt/tidehunter/native', 'databases': {'live/x': {
            'storage': {'partitions': [0, 1]},
            'endpoints': [{'partition': 0, 'address': '10.90.0.12:9400'},
                          {'partition': 1, 'address': '10.90.0.13:9401'}],
            'tls': {'transport': {'kind': 'tcp'}},
            'live_nvme': {'leased_durability': tier},
            'read_cache_bytes': 0}}}
        for partition in range(2):
            archive = directory / f'host-{partition}.tar.gz'
            archive.write_bytes(b'archive-' + str(partition).encode())
            manifest['hosts'][partition]['archive'] = '/elsewhere/host-%d.tar.gz' % partition
            manifest['hosts'][partition]['archive_sha256'] = hashlib.sha256(
                archive.read_bytes()).hexdigest()
        (directory / 'external-manifest.json').write_text(json.dumps(manifest))
        (directory / 'config.json').write_text(json.dumps(config))

    def test_a_staged_preparation_resolves_its_own_archives(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / 'external'
            self.preparation(directory, 'native', 'a' * 64)
            prepared = stage3_specs.load_external(directory, tier='native')
        for record in prepared['manifest']['hosts']:
            self.assertEqual(Path(record['archive']).parent, directory)

    def test_a_missing_staged_archive_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / 'external'
            self.preparation(directory, 'native', 'a' * 64)
            (directory / 'host-1.tar.gz').unlink()
            with self.assertRaisesRegex(ValueError, 'archive is missing or differs'):
                stage3_specs.load_external(directory, tier='native')

    def test_each_external_tree_is_staged_local_first(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / 'storage-node'
            binary.write_bytes(b'binary')
            external = root / 'external-native'
            synchronous = root / 'external-synchronous'
            self.preparation(external, 'native', ledger_module.sha256_file(binary))
            self.preparation(synchronous, 'synchronous', ledger_module.sha256_file(binary))
            state = root / 'fleet.json'
            state.write_text(json.dumps({'run_id': 'bench-' + 'a' * 16, 'host_count': 3,
                                         'fleet': [{'index': 0}],
                                         'kernel_admission': kernel_admission()}))
            config = root / 'config.json'
            config.write_text('{}')
            data = stage3_campaign.gcp_runtime.run_data_root('bench-' + 'a' * 16)
            remote = mock.Mock()
            remote.fleet = [{'name': 'bench-' + 'a' * 16 + '-0'}]
            remote.run.return_value = (0, b'data_root', b'')
            remote.send_file.return_value = (0, b'', b'')
            remote.run_driver.return_value = (0, b'{}', b'')
            argv = ['stage3_campaign.py', '--root', str(root / 'out'),
                    '--binary', str(binary), '--external', 'native=' + str(external),
                    '--external', 'synchronous=' + str(synchronous),
                    '--native-root', str(data / 'native'),
                    '--guest-root', str(data / 'stage3-guest'), '--owners', 'H1,H2',
                    '--zone', 'us-central1-a',
                    '--bucket-prefix', 'gs://mysten-research-bench-artifacts/campaign',
                    '--fleet-state', str(state), '--fleet-config', str(config)]
            with mock.patch.object(stage3_campaign.mailbox_exec, 'open_executor',
                                   return_value=remote), \
                    mock.patch.object(stage3_campaign.mailbox_exec, 'coordinator_of',
                                      return_value='bench-' + 'a' * 16 + '-0'), \
                    mock.patch.object(stage3_campaign.sys, 'argv', argv):
                self.assertEqual(stage3_campaign.main(), 0)
        argv_sent = remote.run_driver.call_args.args[2]
        self.assertEqual(argv_sent.count('--external'), 2)
        for index, item in enumerate(argv_sent):
            if item == '--external':
                self.assertIn('=', argv_sent[index + 1])
                self.assertNotIn('--external', argv_sent[index + 1])
        campaign = stage3_campaign.gcp_runtime.run_data_root(
            'bench-' + 'a' * 16) / 'campaign'
        self.assertEqual(remote.stage_tree.call_args_list, [
            mock.call('bench-' + 'a' * 16 + '-0', external, campaign / 'external/native'),
            mock.call('bench-' + 'a' * 16 + '-0', synchronous,
                      campaign / 'external/synchronous')])
        self.assertIn(
            mock.call('bench-' + 'a' * 16 + '-0', campaign / 'binaries/storage-node',
                      binary, mode=0o755),
            remote.send_file.call_args_list)

    def test_the_build_and_schema_are_staged_when_no_external_is_named(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / 'storage-node'
            binary.write_bytes(b'binary')
            build = root / 'build'
            build.mkdir()
            schema = root / 'schema'
            schema.mkdir()
            state = root / 'fleet.json'
            state.write_text(json.dumps({'run_id': 'bench-' + 'b' * 16, 'host_count': 3,
                                         'fleet': [{'index': 0}],
                                         'kernel_admission': kernel_admission()}))
            config = root / 'config.json'
            config.write_text('{}')
            data = stage3_campaign.gcp_runtime.run_data_root('bench-' + 'b' * 16)
            remote = mock.Mock()
            remote.fleet = [{'name': 'bench-' + 'b' * 16 + '-0'}]
            remote.run.return_value = (0, b'data_root', b'')
            remote.send_file.return_value = (0, b'', b'')
            remote.run_driver.return_value = (0, b'{}', b'')
            argv = ['stage3_campaign.py', '--root=' + str(root / 'out'),
                    '--binary', str(binary), '--build', str(build),
                    '--schema', str(schema),
                    '--native-root', str(data / 'native'),
                    '--guest-root', str(data / 'stage3-guest'), '--owners', 'H1,H2',
                    '--bucket-prefix', 'gs://mysten-research-bench-artifacts/campaign',
                    '--fleet-state', str(state), '--fleet-config', str(config)]
            with mock.patch.object(stage3_campaign.mailbox_exec, 'open_executor',
                                   return_value=remote), \
                    mock.patch.object(stage3_campaign.mailbox_exec, 'coordinator_of',
                                      return_value='bench-' + 'b' * 16 + '-0'), \
                    mock.patch.object(stage3_campaign.sys, 'argv', argv):
                self.assertEqual(stage3_campaign.main(), 0)
        campaign = stage3_campaign.gcp_runtime.run_data_root(
            'bench-' + 'b' * 16) / 'campaign'
        self.assertEqual(remote.stage_tree.call_args_list, [
            mock.call('bench-' + 'b' * 16 + '-0', build, campaign / 'build'),
            mock.call('bench-' + 'b' * 16 + '-0', schema, campaign / 'schema')])
        argv_sent = remote.run_driver.call_args.args[2]
        for flag, target in (('--build', campaign / 'build'),
                            ('--schema', campaign / 'schema')):
            self.assertEqual(argv_sent[argv_sent.index(flag) + 1], str(target))
        # The equal form of an argparse flag is rewritten as well.
        self.assertIn('--root=' + str(campaign / 'root'), argv_sent)


    def test_a_fleet_without_the_initiator_record_is_refused_before_dispatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = root / 'storage-node'
            binary.write_bytes(b'binary')
            external = root / 'external-native'
            synchronous = root / 'external-synchronous'
            self.preparation(external, 'native', ledger_module.sha256_file(binary))
            self.preparation(synchronous, 'synchronous', ledger_module.sha256_file(binary))
            state = root / 'fleet.json'
            state.write_text(json.dumps({'run_id': 'bench-' + 'c' * 16, 'host_count': 3,
                                         'fleet': [{'index': 0}]}))
            config = root / 'config.json'
            config.write_text('{}')
            remote = mock.Mock()
            argv = ['stage3_campaign.py', '--root', str(root / 'out'),
                    '--binary', str(binary), '--external', 'native=' + str(external),
                    '--external', 'synchronous=' + str(synchronous),
                    '--native-root', '/mnt/tidehunter/native',
                    '--guest-root', '/mnt/tidehunter/sui', '--owners', 'H1,H2',
                    '--bucket-prefix', 'gs://mysten-research-bench-artifacts/campaign',
                    '--fleet-state', str(state), '--fleet-config', str(config)]
            with mock.patch.object(stage3_campaign.mailbox_exec, 'open_executor',
                                   return_value=remote), \
                    mock.patch.object(stage3_campaign.sys, 'argv', argv):
                with self.assertRaises(SystemExit) as raised:
                    stage3_campaign.main()
        self.assertIn('no initiator record', str(raised.exception))
        remote.run_driver.assert_not_called()
        remote.stage_tree.assert_not_called()

    def test_a_tcp_admission_does_not_dispatch_an_rdma_cell(self):
        document = kernel_admission('tcp')
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / 'fleet.json'
            state.write_text(json.dumps({'kernel_admission': document}))
            with self.assertRaises(SystemExit) as raised:
                manual_sui.kernel_gate(state, stage3_specs.LIVE_TRANSPORT)
        self.assertIn('rdma_cm initiator record', str(raised.exception))


class OwnerStops(unittest.TestCase):
    """A forced owner kill is a failed stop; the record is cell evidence."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.root = self.base / 'campaign'

    class Stubborn(FakeRemote):
        def __init__(self):
            super().__init__()
            self.killed = False

        def shell(self, host, command, *, stdin=None, check=True):
            if command.startswith('kill -KILL'):
                self.killed = True
            return super().shell(host, command, stdin=stdin, check=check)

        def exists(self, host, path):
            if str(path) == '/proc/4242':
                return not self.killed
            return super().exists(host, path)

    def owners(self, remote):
        owners = stage3_campaign.Owners(remote, {}, root=self.root,
                                        guest_root=self.base / 'guest')
        owners.namespaces = {'H1': dict(partition=0, pid=4242, process_group=4242,
                                        stopped=False)}
        return owners

    def test_a_forced_stop_is_recorded_and_never_clean(self):
        remote = self.Stubborn()
        owners = self.owners(remote)
        with mock.patch.object(stage3_campaign, 'OWNER_STOP_SECONDS', 0.05), \
                mock.patch.object(stage3_campaign, 'OWNER_KILL_SECONDS', 0.05), \
                mock.patch.object(stage3_campaign.time, 'sleep', lambda _: None):
            failures = owners.stop()
        self.assertEqual(failures, [])
        record = owners.stops[0]
        self.assertTrue(record['forced'])
        self.assertEqual(record['signal'], 'SIGTERM')
        self.assertEqual(record['grace_seconds'], 0.05)
        self.assertGreaterEqual(record['duration_seconds'], 0.0)
        self.assertEqual(owners.forced(), ['H1'])

    class Running(FakeRemote):
        def __init__(self):
            super().__init__()
            self.running = True

        def shell(self, host, command, *, stdin=None, check=True):
            if command.startswith('kill -TERM'):
                self.running = False
            return super().shell(host, command, stdin=stdin, check=check)

        def exists(self, host, path):
            if str(path) == '/proc/4242':
                return self.running
            return super().exists(host, path)

    def test_a_clean_stop_is_recorded(self):
        remote = self.Running()
        owners = self.owners(remote)
        owners.stop()
        self.assertFalse(owners.stops[0]['forced'])
        self.assertFalse(owners.stops[0]['still_alive'])
        self.assertEqual(owners.forced(), [])
        self.assertTrue(any(command.startswith('kill -TERM -4242')
                            for _, command in remote.calls))

    def test_the_engine_stop_marker_is_tried_before_any_signal(self):
        class Marker(FakeRemote):
            def __init__(self):
                super().__init__()
                self.running = True

            def shell(self, host, command, *, stdin=None, check=True):
                if command.startswith('touch /mnt/guest/stop-0'):
                    self.running = False
                return super().shell(host, command, stdin=stdin, check=check)

            def exists(self, host, path):
                if str(path) == '/proc/4242':
                    return self.running
                return super().exists(host, path)

        remote = Marker()
        owners = self.owners(remote)
        owners.namespaces['H1']['stop'] = '/mnt/guest/stop-0'
        owners.stop()
        record = owners.stops[0]
        self.assertEqual(record['signal'], 'stop-file')
        self.assertFalse(record['forced'])
        self.assertFalse(any(command.startswith('kill -')
                             for _, command in remote.calls))

    def test_a_stop_record_travels_with_the_cell(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'out'

            class Runner:
                def run(self, cell, *, output, attempt, timeout, watchers):
                    Path(output).mkdir(parents=True)
                    (Path(output) / 'summary.json').write_text('{}')
                    return dict(cell=cell['id'])

            stops = [dict(host='H1', partition=0, forced=False, signal='SIGTERM')]
            rows = stage3_campaign.run_cell(
                dict(id='S3-B1', path='b.json', arm='B', tier='native',
                     config_hash='h'), Runner(), output=output,
                stale_root=Path(tmp) / 'stale', attempt=1, timeout=5, stops=stops)
            written = json.loads((output / 'owner-stops.json').read_text())
        self.assertEqual(written, stops)
        self.assertIn(str(output / 'owner-stops.json'), {row['path'] for row in rows})

    def test_a_live_owner_under_the_guest_root_blocks_the_removal(self):
        class Live(FakeRemote):
            def shell(self, host, command, *, stdin=None, check=True):
                if command.startswith("sh -c 'for f in"):
                    self.calls.append((host, command))
                    return 0, b'777 /mnt/guest/owner-0.pid\n', b''
                return super().shell(host, command, stdin=stdin, check=check)

            def exists(self, host, path):
                if str(path) == '/proc/777':
                    return True
                return super().exists(host, path)

            def read_bytes(self, host, path):
                if str(path) == '/proc/777/cmdline':
                    return b'/mnt/guest/storage-node\0--experimental-storage-node\0'
                return super().read_bytes(host, path)

        remote = Live()
        owners = stage3_campaign.Owners(remote, {}, root=self.root,
                                        guest_root=Path('/mnt/guest'))
        prepared = {'manifest': {'hosts': [
            dict(host='H1', archive=str(self.base / 'a.tar'), archive_sha256='0' * 64)]}}
        (self.base / 'a.tar').write_text('x')
        with mock.patch.object(stage3_campaign, 'OWNER_STOP_SECONDS', 0.05), \
                mock.patch.object(stage3_campaign, 'OWNER_KILL_SECONDS', 0.05), \
                mock.patch.object(stage3_campaign.time, 'sleep', lambda _: None), \
                mock.patch.object(stage3_campaign.ledger_module, 'sha256_file',
                                  return_value='0' * 64):
            with self.assertRaisesRegex(ValueError, 'still alive'):
                owners._install(prepared)
        self.assertFalse(any(command.startswith('rm -rf')
                             for _, command in remote.calls))
        self.assertTrue(owners.stops[0]['forced'])


class HandshakeAndPreflight(unittest.TestCase):
    """The measurement window is gate-driven and the first cell preflights."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)

    def test_a_cell_spec_declares_both_marker_pairs(self):
        root = self.base / 'root'
        case = stage3_specs.cells()[0]
        document = stage3_specs.run_config(case, root)
        gate = document['measurement_gate']
        self.assertEqual(gate['ready_file'],
                         str(root / 'stage3' / 'gate' / case['case_id']
                             / 'measurement.ready'))
        self.assertTrue(Path(gate['ready_file']).is_absolute())
        self.assertEqual(document['measurement_completion_gate']['timeout_seconds'],
                         stage3_specs.GATE_SECONDS)

    def test_a_renamed_column_fails_with_its_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            (output / 'samples.csv').write_text(
                'phase,operation,result,api_ns,completed_ns,bytes\n'
                'measurement,put,success,1,1,4096\n')
            (output / 'manifest.json').write_text(
                json.dumps(dict(status='completed', errors_or_wrong_values=0,
                                completed_operations=1)))
            (output / 'summary.json').write_text(
                json.dumps(dict(phase_counts=dict(realized_mix={}))))
            with self.assertRaisesRegex(ValueError, 'lacks column\\(s\\): outcome'):
                stage3_campaign.preflight(output, cell='S3-P1')

    def test_a_renamed_manifest_key_fails_with_its_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp)
            (output / 'samples.csv').write_text(
                'phase,operation,outcome,api_ns,completed_ns,bytes\n'
                'measurement,put,success,1,1,4096\n')
            (output / 'manifest.json').write_text(json.dumps(dict(status='completed')))
            (output / 'summary.json').write_text(
                json.dumps(dict(phase_counts=dict(realized_mix={}))))
            with self.assertRaisesRegex(ValueError, 'completed_operations'):
                stage3_campaign.preflight(output, cell='S3-P1')


class BucketPrefix(unittest.TestCase):
    def test_only_the_reviewed_bucket_and_identity_are_accepted(self):
        with self.assertRaises(SystemExit):
            stage3_campaign.bucket_store('gs://other-bucket/campaign', 'bench-guest@mysten-research.iam.gserviceaccount.com', 60)
        with self.assertRaises(SystemExit):
            stage3_campaign.bucket_store('gs://mysten-research-bench-artifacts', 'bench-guest@mysten-research.iam.gserviceaccount.com', 60)
        with self.assertRaises(SystemExit):
            stage3_campaign.bucket_store('gs://mysten-research-bench-artifacts/campaign', 'loris.tran@epfl.ch', 60)


if __name__ == '__main__':
    unittest.main()
