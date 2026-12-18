import copy
import csv
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
from unittest.mock import patch

import analyze
import cloud_campaign as cloud
import cloud_controller as controller
import salvage_window


class WriteTimelineAdmissionTests(unittest.TestCase):
    def fixture(self, root):
        result = root / "result"
        result.mkdir()
        config = {"backend": {"kind": "tidehunter"}, "diagnostics": {"write_timeline_limit": 1}}
        job = {"case_id": "trace", "backend": "tidehunter_tcp",
               "diagnostics": {"write_timeline_limit": 1}}
        (root / "normalized-config.json").write_text(json.dumps(config))
        (result / "manifest.json").write_text(json.dumps({
            "run": {"config": config}, "backend_info": {"name": "tidehunter_tcp"}}))
        (result / "samples.csv").write_text(
            "phase,operation,outcome,scheduled_ns,dispatched_ns,dispatch_observed,completed_ns,api_ns,response_ns,scheduling_ns,logical_keys,bytes,error_kind,caller_sample_id\n"
            "measurement,put,success,0,1,true,11,10,11,1,1,8,,0\n")
        event = lambda stage, ns: {"stage": stage, "elapsed_ns": ns, "owner": 0, "envelope_id": 7}
        trace = {"limit": 1, "records": [{"caller_sample_id": 0, "completed": True, "error": None,
                  "operation": [0] * 16, "batch": {"epoch": 1, "sequence": 0},
                  "events": [event("tx_queued", 1), event("completion_harvested", 9)]}],
                 "owner_records": [{"owner": 0, "envelope_id": 7, "success": True}],
                 "checkpoint_events": [], "owner_errors": [], "dropped_calls": 0, "dropped_events": 0,
                 "incomplete_calls": 0, "dropped_checkpoint_events": 0, "owner_dropped_records": 0,
                 "owner_incomplete_records": 0, "owner_expected_connections": 1,
                 "owner_captured_connections": 1, "deadline_exceeded": False,
                 "owner_storage_durations_available": True}
        data = {"schema_version": 1, "requested_limit": 1, "measurement_attempted": True,
                "measurement_drained": True, "available": True, "status": "complete",
                "error": None, "timeline": trace}
        path = result / "write-timeline.json"
        path.write_text(json.dumps(data))
        return job, config, data, path

    def test_next_schema_requires_monotonic_origin_and_keeps_legacy(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            job, config, data, path = self.fixture(root)
            cloud.admit_write_timeline(root, job, config, completed=True)
            data["schema_version"] = 2
            path.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError, "monotonic origin"):
                cloud.admit_write_timeline(root, job, config, completed=True)
            data["timeline"]["origin_monotonic_ns"] = 123
            path.write_text(json.dumps(data))
            cloud.admit_write_timeline(root, job, config, completed=True)

    def test_completed_timeline_requires_real_matched_case_and_bounded_records(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            job, config, data, path = self.fixture(root)
            binding = cloud.admit_write_timeline(root, job, config, completed=True)
            self.assertEqual(binding["coverage"]["joined_records"], 1)
            self.assertNotIn("timeline", binding)
            for change in ("limit", "backend", "missing_frame", "missing_sample", "duplicate", "wrong_phase"):
                with self.subTest(change=change):
                    altered = copy.deepcopy(data)
                    altered_job = copy.deepcopy(job)
                    samples = root / "result/samples.csv"
                    original = samples.read_text()
                    if change == "limit":
                        altered["requested_limit"] = 2
                    elif change == "backend":
                        altered_job["backend"] = "tidehunter_efa"
                    elif change == "missing_frame":
                        altered["timeline"]["owner_records"] = []
                    elif change == "missing_sample":
                        samples.write_text(original.replace(",,0\n", ",,\n"))
                    elif change == "duplicate":
                        altered["timeline"]["records"].append(copy.deepcopy(altered["timeline"]["records"][0]))
                    else:
                        altered["measurement_attempted"] = False
                    path.write_text(json.dumps(altered))
                    with self.assertRaises(ValueError):
                        cloud.admit_write_timeline(root, altered_job, config, completed=True)
                    samples.write_text(original)
            path.unlink()
            with self.assertRaisesRegex(ValueError, "missing"):
                cloud.admit_write_timeline(root, job, config, completed=True)

    def test_extent_switch_stages_are_admitted(self):
        # Run 13 first launch: the engine emits these stages on a call whose group switched extents.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            job, config, data, path = self.fixture(root)
            events = data["timeline"]["records"][0]["events"]
            events[1:1] = [{"stage": "live_extent_switch_started", "elapsed_ns": 2, "owner": 0, "envelope_id": None},
                           {"stage": "live_extent_switch_completed", "elapsed_ns": 3, "owner": 0, "envelope_id": None}]
            path.write_text(json.dumps(data))
            self.assertEqual(cloud.admit_write_timeline(root, job, config, completed=True)["coverage"]["joined_records"], 1)
            events[1]["stage"] = "live_extent_switch_unknown"
            path.write_text(json.dumps(data))
            with self.assertRaises(ValueError):
                cloud.admit_write_timeline(root, job, config, completed=True)

    def test_sparse_write_ids_join_with_mixed_and_unprofiled_measurement_calls(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            job, config, data, path = self.fixture(root)
            data["timeline"]["records"][0]["caller_sample_id"] = 17
            samples = root / "result/samples.csv"
            samples.write_text(samples.read_text().replace(",,0\n", ",,17\n") +
                "measurement,read,success,20,21,true,31,10,11,1,1,8,,18\n" +
                "measurement,put,success,40,41,true,51,10,11,1,1,8,,19\n")
            path.write_text(json.dumps(data))
            admitted = cloud.admit_write_timeline(root, job, config, completed=True)
            self.assertEqual(admitted["coverage"]["joined_records"], 1)
            for caller in (18, 20, 2**64):
                with self.subTest(caller=caller):
                    data["timeline"]["records"][0]["caller_sample_id"] = caller
                    path.write_text(json.dumps(data))
                    with self.assertRaises(ValueError):
                        cloud.admit_write_timeline(root, job, config, completed=True)

    def test_checkpoint_generation_is_optional_validated_and_hash_bound(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            job, config, data, path = self.fixture(root)
            event = {"stage": "adopted", "elapsed_ns": 3, "epoch": 1}
            data["timeline"]["checkpoint_events"] = [event]
            path.write_text(json.dumps(data))
            old_binding = cloud.admit_write_timeline(root, job, config, completed=True)
            event["generation"] = 7
            path.write_text(json.dumps(data))
            new_binding = cloud.admit_write_timeline(root, job, config, completed=True)
            self.assertNotEqual(old_binding["sha256"], new_binding["sha256"])
            for invalid in (-1, True, 2**64):
                event["generation"] = invalid
                path.write_text(json.dumps(data))
                with self.assertRaisesRegex(ValueError, "checkpoint timeline"):
                    cloud.admit_write_timeline(root, job, config, completed=True)
            event["generation"] = 7
            event["pressure"] = {"reason": "bytes", "batches": 10, "encoded_bytes": 100,
                                 "max_batches": 20, "max_encoded_bytes": 120}
            path.write_text(json.dumps(data))
            pressure_binding = cloud.admit_write_timeline(root, job, config, completed=True)
            self.assertNotEqual(new_binding["sha256"], pressure_binding["sha256"])
            event["pressure"]["encoded_bytes"] = -1
            path.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError, "checkpoint pressure"):
                cloud.admit_write_timeline(root, job, config, completed=True)
            event["pressure"]["encoded_bytes"] = 100
            for invalid in (-1, True, 2**64):
                event["pressure"]["incoming_encoded_bytes"] = invalid
                path.write_text(json.dumps(data))
                with self.assertRaisesRegex(ValueError, "checkpoint pressure"):
                    cloud.admit_write_timeline(root, job, config, completed=True)

    def test_local_consumer_checks_timeline_receipt_binding(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            job, config, _, path = self.fixture(root)
            result = root / "result"
            backend = {"name": "tidehunter_tcp"}
            binary = "a" * 128
            manifest = {"run": {"config": config, "binary": {"blake2b512": binary}},
                        "backend_info": backend}
            summary = {"backend": backend}
            (result / "manifest.json").write_text(json.dumps(manifest))
            (result / "summary.json").write_text(json.dumps(summary))
            (result / "metrics.prom").write_text("")
            receipt = {"job": job, "status": "completed", "binary_blake2b512": binary,
                       "normalized_config_sha256": hashlib.sha256((root / "normalized-config.json").read_bytes()).hexdigest(),
                       "artifacts_sha256": {name: hashlib.sha256((result / name).read_bytes()).hexdigest()
                                            for name in ("manifest.json", "summary.json", "samples.csv", "metrics.prom")}}
            receipt["write_timeline"] = cloud.admit_write_timeline(root, job, config, completed=True)
            cloud.analyze.verify_binding(root, config, receipt, manifest, summary)
            path.write_text(path.read_text() + " ")
            with self.assertRaisesRegex(ValueError, "integrity"):
                cloud.analyze.verify_binding(root, config, receipt, manifest, summary)
            path.unlink()
            with self.assertRaisesRegex(ValueError, "missing"):
                cloud.analyze.verify_binding(root, config, receipt, manifest, summary)

    def test_partial_receipt_is_bound_and_tampering_or_missing_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            job, config, data, path = self.fixture(root)
            data.update(status="failed", available=False, error="deadline exceeded")
            data["timeline"].update(deadline_exceeded=True, owner_captured_connections=0,
                                    owner_storage_durations_available=False)
            path.write_text(json.dumps(data))
            binding = cloud.admit_write_timeline(root, job, config, completed=False)
            receipt = {"job": job, "status": "failed", "raw_artifacts_validated": False,
                       "write_timeline": binding}
            (root / "receipt.json").write_text(json.dumps(receipt))
            case = cloud.summarize_case(root)
            self.assertEqual(case["write_timeline"]["coverage"]["status"], "failed")
            self.assertFalse(case["write_timeline"]["coverage"]["available"])
            with self.assertRaises(ValueError):
                cloud.admit_write_timeline(root, job, config, completed=True)
            path.write_text(path.read_text() + " ")
            with self.assertRaisesRegex(ValueError, "integrity"):
                cloud.summarize_case(root)
            path.unlink()
            with self.assertRaisesRegex(ValueError, "integrity"):
                cloud.summarize_case(root)

    def test_report_retains_failed_invalid_partial_and_rejects_completed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            case = root / "cases" / "trace"
            case.mkdir(parents=True)
            job, config, data, path = self.fixture(case)
            job.update(repeat=0, value_size=8, cohort="write_timeline_diagnostics")
            data["timeline"]["live_groups"] = [{
                "owner": 0, "reservation_token": None, "owner_validation_ns": None,
                "owner_persistence": {"unexpected": 1},
                "batches": [{"epoch": 1, "sequence": 0}]}]
            data["timeline"]["dropped_live_groups"] = 0
            path.write_text(json.dumps(data))
            receipt = {"job": job, "status": "failed", "error": "deadline exceeded",
                       "raw_artifacts_validated": False}
            (case / "receipt.json").write_text(json.dumps(receipt))
            (root / "matrix.json").write_text(json.dumps({"jobs": [job]}))
            row = cloud.report(root)["cases"][0]
            self.assertEqual(row["status"], "failed")
            self.assertIn("deadline exceeded", row["error"])
            self.assertIn("invalid live group storage persistence profile", row["error"])
            self.assertTrue((root / "comparison.csv").is_file())
            with self.assertRaisesRegex(ValueError, "invalid live group storage persistence profile"):
                cloud.admit_write_timeline(case, job, config, completed=True)
            receipt["status"] = "completed"
            (case / "receipt.json").write_text(json.dumps(receipt))
            with patch.object(cloud, "summarize_case", side_effect=ValueError(
                    "invalid live group storage persistence profile")):
                with self.assertRaisesRegex(ValueError, "invalid live group storage persistence profile"):
                    cloud.report(root)


class CloudMatrixTests(unittest.TestCase):
    def contract_spec(self):
        arms = {'native': ['value_wal_barrier', 'page_cache'],
                'tidehunter_nvme_rdma': ['synchronous', 'native'],
                'valkey_tcp': ['synced'],
                'valkey_rdma': ['synced', 'os_buffered', 'periodic_sync'],
                'kvrocks': ['synced', 'page_cache']}
        return self.spec(2) | {'mode': 'standard-with-live-nvmeof', 'backends': list(arms),
                               'max_cases': 2000, 'shapes': 'contract_core', 'arms': arms}

    def test_contract_core_profiles_and_arms(self):
        spec = self.contract_spec()
        jobs = cloud.make_matrix(spec)
        self.assertEqual(len(jobs), 130)
        self.assertEqual(len({job['case_id'] for job in jobs}), len(jobs))
        self.assertEqual({job['backend'] for job in jobs}, set(spec['backends']))
        self.assertEqual({job['profile'] for job in jobs},
                         {'write-concurrent', 'write-c1', 'write-sustained', 'read-concurrent', 'read-c1'})
        def arm(job):
            backend = job['backend']
            return (job['durability_tier'] if backend in cloud.TRANSPORTS else
                    job['native_durability'] if backend == 'native' else job.get('ack_contract', 'synced'))
        for job in jobs:
            self.assertEqual(job['cohort'], 'primary_rf1')
            self.assertEqual(job['distribution'], 'uniform')
            self.assertIsNone(job['offered_ops_per_second'])
            self.assertNotIn('diagnostics', job)
            self.assertNotIn('sealed_dataset', job)
            self.assertIn(job['value_size'], (1024, 65536))
            self.assertEqual(job['concurrency'], 1 if job['profile'].endswith('-c1') else 16)
            writing = job['profile'].startswith('write-')
            self.assertEqual(job['mix'], cloud.mix(**{'put' if writing else 'read': 100}))
            self.assertEqual(job['measurement_operations'], 200000 if job['profile'] == 'write-sustained'
                             else 4096 if writing else 8192)
            if job['profile'] == 'write-sustained':
                self.assertEqual((job['repeat'], job['value_size']), (0, 1024))
            backend = job['backend']
            if backend == 'native' or backend in cloud.TRANSPORTS:
                self.assertNotIn('ack_contract', job)
            else:
                self.assertEqual(cloud.ack_contract.selected(backend, job.get('ack_contract', 'synced')), arm(job))
                self.assertEqual('ack_contract' in job, arm(job) != 'synced')
            self.assertIn(arm(job), job['case_id'])
            self.assertIn(job['profile'], job['case_id'])
            self.assertEqual(cloud.active_owner_count(job), 5)
            cloud.make_run_config(job, '/tmp/contract-core', {}, 'test')
            if backend in cloud.TRANSPORTS:
                self.assertEqual(job['history_persistence'], 'wal_replay')
                # No cell names read lanes; the engine resolves the automatic count.
                self.assertNotIn('read_lanes', job)
            if backend == 'tidehunter_nvme_rdma':
                self.assertEqual(job['nvmeof_route'], 'live')
                self.assertEqual(job['live_write_mode'], 'leased')
                self.assertTrue(job['live_lease_ahead'])
                self.assertFalse(job['live_polled_writes'])
                self.assertEqual(job['live_export_mode'], 'per_owner')
                self.assertEqual(job['owner_wal_geometry'], 'native_default')
        for backend, arms in spec['arms'].items():
            selected = [job for job in jobs if job['backend'] == backend]
            reads = [job for job in selected if job['mix']['read']]
            self.assertEqual(len(reads), 8)
            self.assertEqual({arm(job) for job in reads}, {arms[0]})
            puts = {}
            for job in selected:
                if job['mix']['put']:
                    puts.setdefault((job['profile'], job['value_size'], job['repeat']), []).append(arm(job))
            self.assertEqual(len(puts), 9)
            self.assertTrue(all(values == arms for values in puts.values()))
        self.assertEqual(controller.controller_matrix(spec), jobs)
        config = {'spec': spec, 'fleet': {'nodes': [{'address': f'10.0.0.{i+1}'} for i in range(5)]}}
        live = next(job for job in jobs if job['backend'] == 'tidehunter_nvme_rdma')
        self.assertEqual(len(controller.live_nvme_preparation(config, live['case_id'], 'rdma')['addresses']), 5)

    def test_contract_core_optional_keys_are_strict(self):
        spec = self.contract_spec()
        cases = []
        for value in (None, False, '', 'other', ['contract_core']):
            cases.append(spec | {'shapes': value})
        for value in (None, [], {}, {'native': ['page_cache']}):
            cases.append(spec | {'arms': value})
        for backend, values in (('native', []), ('native', ['page_cache', 'page_cache']),
                                ('native', ['unknown']), ('valkey_rdma', ['page_cache']),
                                ('valkey_tcp', ['os_buffered']), ('kvrocks', ['periodic_sync']),
                                ('native', 'page_cache'), ('native', [None])):
            cases.append(spec | {'arms': spec['arms'] | {backend: values}})
        cases.append({key: value for key, value in spec.items() if key != 'shapes'})
        cases.append(spec | {'arms': spec['arms'] | {'unknown': ['synced']}})
        for changed in cases:
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                cloud.make_matrix(changed)
        self.assertEqual(len(cloud.make_matrix({key: value for key, value in spec.items() if key != 'arms'})), 85)

    def test_advertised_read_evidence_cannot_be_missing(self):
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "result"
            result.mkdir()
            manifest = result / "manifest.json"
            manifest.write_text(json.dumps({"run": {}}))
            self.assertIsNone(cloud.admit_measurement_read_evidence(directory))
            manifest.write_text(json.dumps({"run": {"measurement_read_evidence_schema_version": 1}}))
            with self.assertRaisesRegex(ValueError, "advertised measurement read evidence"):
                cloud.admit_measurement_read_evidence(directory)

    @staticmethod
    def _read_evidence_route(owner, lane, grant, boundary):
        path = (f"/var/lib/th-reh/rehearsal/reh-b0fec5fe/kernel/s5-rdma/fixture/cells/"
                f"case/node-{owner}/storage/db-df07d70832610b011cba42b2636166f1/"
                f"epoch_0000000000000001/wal_{grant:016d}")
        return {
            "transport": "rdma",
            "address": f"198.18.0.{11 + owner}",
            "service": 4420 + 2 * owner,
            "host_nqn": ("nqn.2026-01.local.tidehunter:db-df07d70832610b011cba42b2636166f1-"
                         f"p{owner:08d}-host"),
            "host_id": list(range(16)),
            "namespace_identity": {
                "block_size": 4096, "bytes": 67108864,
                "controller": {"keep_alive_tmo": 5, "queue_count": 5, "sqsize": 127,
                               "sysfs_device": 24, "sysfs_inode": 5653196},
                "controller_instance": lane,
                "namespace_path": f"/dev/nvme{lane}n{grant + 1}",
                "nqn": ("nqn.2026-01.local.tidehunter:db-df07d70832610b011cba42b2636166f1-"
                        f"p{owner:08d}-sub-b1f20e2a-39ed-3393-2fc8-136f314a97fd"),
                "nsid": 1, "uuid": [252, 11, 32, 227, 237, 248, 77, 114,
                                    25, 44, 48, 211, 215, 97, 48, 62]},
            "writer": None if boundary == "start" else {
                "epoch": 1, "file_index": grant,
                "file_identity": {"block_size": 4096, "bytes": 67108864, "device": 66314,
                                  "inode": 54696975 + grant, "path": path}},
        }

    def _write_read_evidence(self, directory, evidence):
        result = Path(directory) / "result"
        result.mkdir()
        (result / "manifest.json").write_text(json.dumps(
            {"run": {"measurement_read_evidence_schema_version": 1}}))
        path = result / "measurement-read-evidence.json"
        path.write_text(json.dumps(evidence, indent=2, sort_keys=True))
        return path

    def test_five_owner_worst_case_read_evidence_is_admitted(self):
        # 5 owners x MAX_AUTO_READ_LANES 16 x LIVE_READ_CACHE_CAPACITY 8 grants.
        routes = [self._read_evidence_route(owner, lane, grant, boundary)
                  for boundary in ("start", "end")
                  for owner in range(5) for lane in range(16) for grant in range(8)]
        evidence = {
            "schema_version": 1, "scope": "measurement_boundary",
            "measurement_attempted": True, "measurement_drained": True,
            "retired_groups": ["owner_executor"],
            "start": {"live_nvmeof": {"routes": routes[:640]}},
            "end": {"live_nvmeof": {"routes": routes[640:]}},
            "deltas": {"coordinator": {"available": True, "counters": {"hits": 0}}}}
        with tempfile.TemporaryDirectory() as directory:
            self._write_read_evidence(directory, evidence)
            self.assertEqual(cloud.admit_measurement_read_evidence(directory)["observed"],
                             evidence)

    def test_oversized_read_evidence_is_refused_before_load(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "result"
            path.mkdir()
            (path / "manifest.json").write_text(json.dumps(
                {"run": {"measurement_read_evidence_schema_version": 1}}))
            (path / "measurement-read-evidence.json").write_bytes(
                b" " * (cloud.MEASUREMENT_READ_EVIDENCE_LIMIT_BYTES + 1))
            with self.assertRaisesRegex(ValueError, "exceeds bounded artifact size"):
                cloud.admit_measurement_read_evidence(directory)

    def test_failed_five_owner_cell_read_evidence_is_admitted(self):
        fixture = Path(__file__).parent / "fixtures" / "measurement-read-evidence-5o-0300.json"
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "result"
            result.mkdir()
            (result / "manifest.json").write_text(json.dumps(
                {"run": {"measurement_read_evidence_schema_version": 1}}))
            path = result / "measurement-read-evidence.json"
            path.write_bytes(fixture.read_bytes())
            self.assertGreater(path.stat().st_size, 256 * 1024)
            self.assertEqual(cloud.admit_measurement_read_evidence(directory)["observed"],
                             json.loads(fixture.read_text()))

    def test_retired_owner_executor_group_is_admitted_from_its_declaration(self):
        evidence = {"schema_version": 1, "scope": "measurement_boundary",
                    "measurement_attempted": True, "measurement_drained": True,
                    "retired_groups": ["owner_executor"], "start": {}, "end": {},
                    "deltas": {"coordinator": {"available": True, "counters": {"hits": 0}}}}
        with tempfile.TemporaryDirectory() as directory:
            result = Path(directory) / "result"
            result.mkdir()
            (result / "manifest.json").write_text(json.dumps(
                {"run": {"measurement_read_evidence_schema_version": 1}}))
            path = result / "measurement-read-evidence.json"
            path.write_text(json.dumps(evidence))
            self.assertEqual(cloud.admit_measurement_read_evidence(directory)["observed"], evidence)
            owner = {"available": True,
                     "partitions": {"0": {"available": True, "counters": {"wal_reads": 0}}}}
            archived = evidence | {"retired_groups": [], "deltas": {
                "coordinator": {"available": True, "counters": {"hits": 0}},
                "owner_executor": owner}}
            path.write_text(json.dumps(archived))
            self.assertEqual(cloud.admit_measurement_read_evidence(directory)["observed"], archived)
            del evidence["retired_groups"]
            path.write_text(json.dumps(evidence))
            with self.assertRaisesRegex(ValueError, "invalid measurement partition group"):
                cloud.admit_measurement_read_evidence(directory)
            evidence["retired_groups"] = ["owner_executor"]
            evidence["deltas"]["owner_executor"] = None
            path.write_text(json.dumps(evidence))
            with self.assertRaisesRegex(ValueError, "invalid measurement partition group"):
                cloud.admit_measurement_read_evidence(directory)

    def spec(self, repeats):
        return {
            "schema_version": 1, "seed": 1775, "repeats": repeats,
            "value_sizes": [64, 256, 1024, 8192, 65536],
            "backends": list(cloud.BACKENDS),
            "keys": 4096, "max_cases": 924, "offered_rates": [1000, 10000, 50000],
            "offered_seconds": 8, "case_deadline_seconds": 180,
            "hard_deadline_seconds": 10800, "export_reserve_seconds": 600,
        }
    def test_nvme_diagnostic_identity_distinguishes_historical_and_sealed(self):
        job = {"backend": "tidehunter_nvme_rdma"}
        self.assertEqual(cloud.diagnostic_backend(job), "tidehunter_nvme_rdma")
        self.assertEqual(cloud.diagnostic_backend(job | {"nvmeof_route": "live"}),
                         "tidehunter_live_nvmeof")
        self.assertEqual(cloud.diagnostic_backend(job | {"nvmeof_route": "sealed_read"}),
                         "tidehunter_nvme_rdma_sealed_read")

    def test_live_measurement_requires_unmodified_boundary_counters_and_io(self):
        zero = dict.fromkeys(cloud.LIVE_NVME_COUNTERS, 0)
        end = zero | {"completed_read_ops": 2, "completed_read_bytes": 8192,
                      "completed_write_ops": 1, "completed_write_bytes": 4096}
        evidence = {"measurement_attempted": True, "measurement_drained": True,
                    "start": {"live_nvmeof": zero}, "end": {"live_nvmeof": end},
                    "live_nvmeof": {"available": True, "counters": end.copy()}}
        job = {"mix": cloud.mix(read=50, put=50)}
        self.assertTrue(cloud.qualify_live_nvme_measurement(evidence, job)["qualified"])
        evidence["live_nvmeof"]["counters"]["completed_write_ops"] = 0
        self.assertFalse(cloud.qualify_live_nvme_measurement(evidence, job)["qualified"])
        evidence["live_nvmeof"]["counters"]["completed_write_ops"] = 1
        evidence["end"]["live_nvmeof"]["unknown_writes"] = 1
        evidence["live_nvmeof"]["counters"]["unknown_writes"] = 1
        self.assertFalse(cloud.qualify_live_nvme_measurement(evidence, job)["qualified"])

    def test_m3_live_measurement_does_not_require_retired_owner_executor_counters(self):
        zero = dict.fromkeys((*cloud.LIVE_NVME_COUNTERS, "grant_misses",
                              "controller_connect_ns", "controller_connect_samples",
                              "leased_frames", "leased_skip_markers", "fua_writes"), 0)
        end = zero | {"completed_write_ops": 1, "completed_write_bytes": 4096, "leased_frames": 1}
        evidence = {"measurement_attempted": True, "measurement_drained": True,
                    "start": {"live_nvmeof": zero}, "end": {"live_nvmeof": end},
                    "live_nvmeof": {"available": True, "counters": end.copy()}}
        job = {"selection": "nvmeof_m3_t2_2", "group": "G33W", "owner_count": 2,
               "backend": "tidehunter_nvme_rdma", "mix": cloud.mix(put=100)}
        self.assertTrue(cloud.qualify_live_nvme_measurement(evidence, job)["qualified"])
        evidence["end"]["live_nvmeof"]["fence_evidence_dropped"] = 1
        evidence["live_nvmeof"]["counters"]["fence_evidence_dropped"] = 1
        self.assertFalse(cloud.qualify_live_nvme_measurement(evidence, job)["qualified"])

    def test_live_cache_hit_cohort_can_avoid_measurement_io_with_accounting(self):
        zero = dict.fromkeys(cloud.LIVE_NVME_COUNTERS, 0)
        # The start boundary follows preload, so the live write route is already
        # proven there; the measurement window itself carries no live I/O.
        preloaded = dict(zero, completed_write_ops=64, completed_write_bytes=65536)
        evidence = {"measurement_attempted": True, "measurement_drained": True,
                    "start": {"live_nvmeof": preloaded, "coordinator": {"hits": 10}},
                    "end": {"live_nvmeof": preloaded, "coordinator": {"hits": 110}},
                    "live_nvmeof": {"available": True, "counters": zero},
                    "deltas": {"coordinator": {"available": True, "counters": {"hits": 100}}}}
        job = {"mix": cloud.mix(read=100), "coordinator_cache_bytes": 1024,
               "measurement_operations": 100}
        self.assertTrue(cloud.qualify_live_nvme_measurement(evidence, job)["qualified"])
        evidence["deltas"]["coordinator"]["counters"]["hits"] = 99
        self.assertFalse(cloud.qualify_live_nvme_measurement(evidence, job)["qualified"])
        # A duration-bound cell's measurement_operations is only its ceiling: its
        # hits must cover a measured read and cannot exceed the ceiling.
        timed = job | {"measurement_seconds": 10, "measurement_operations": 45_000_000}
        for hits in (1, 45_000_000):
            evidence["deltas"]["coordinator"]["counters"]["hits"] = hits
            evidence["end"]["coordinator"]["hits"] = 10 + hits
            self.assertTrue(cloud.qualify_live_nvme_measurement(evidence, timed)["qualified"],
                            f"timed hits {hits} must be admitted")
        for hits in (0, 45_000_001):
            evidence["deltas"]["coordinator"]["counters"]["hits"] = hits
            evidence["end"]["coordinator"]["hits"] = 10 + hits
            self.assertFalse(cloud.qualify_live_nvme_measurement(evidence, timed)["qualified"],
                             f"timed hits {hits} must be refused")

    def test_live_route_requires_actual_matching_kernel_namespace(self):
        zero = dict.fromkeys(cloud.LIVE_NVME_COUNTERS, 0)
        end = zero | {"completed_write_ops": 1, "completed_write_bytes": 4096}
        host = [1] * 16
        expected = {"transport": "rdma", "addresses": ["10.0.0.1"], "service": 4420,
                    "host_id": host, "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:01010101-0101-0101-0101-010101010101"}
        route = {"transport": "rdma", "address": "10.0.0.1", "service": 4420,
                 "host_id": host, "host_nqn": expected["host_nqn"],
                 "namespace_identity": {"namespace_path": "/dev/nvme0n1",
                    "controller_instance": 0, "nqn": "nqn.2026-01.example:wal",
                    "uuid": [2] * 16, "nsid": 1, "bytes": 4096, "block_size": 4096}}
        evidence = {"measurement_attempted": True, "measurement_drained": True,
                    "start": {"live_nvmeof": zero}, "end": {"live_nvmeof": end | {"routes": [route]}},
                    "live_nvmeof": {"available": True, "counters": end}}
        job = {"backend": "tidehunter_nvme_rdma", "mix": cloud.mix(put=100)}
        self.assertTrue(cloud.qualify_live_nvme_route(evidence, job, expected)["qualified"])
        route["transport"] = "tcp"
        self.assertFalse(cloud.qualify_live_nvme_route(evidence, job, expected)["qualified"])
        route["transport"] = "rdma"
        spdk_job = job | {"nvmeof_target": "spdk"}
        self.assertFalse(cloud.qualify_live_nvme_route(evidence, spdk_job, expected)["qualified"])
        route["target_implementation"] = "spdk"
        route["namespace_identity"]["target_implementation"] = "spdk"
        route["spdk"] = {"rpc_socket": "/run/spdk.sock", "image_path": "/wal/file",
                         "bdev_name": "wal0", "pid": 12, "process_start_ticks": 34}
        route["writer"] = {"file_identity": {"path": "/wal/file", "device": 8, "inode": 9,
                                               "bytes": 4096, "block_size": 4096}}
        self.assertTrue(cloud.qualify_live_nvme_route(evidence, spdk_job, expected)["qualified"])
        self.assertFalse(cloud.qualify_live_nvme_route(evidence, job, expected)["qualified"])
        route["writer"]["file_identity"]["inode"] = 0
        self.assertFalse(cloud.qualify_live_nvme_route(evidence, spdk_job, expected)["qualified"])

    def test_live_route_binds_database_and_partition_to_configured_seed(self):
        database = "aa" * 16
        host = {"host_id": [1] * 16, "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:01010101-0101-0101-0101-010101010101"}
        owner = dict(host, address="10.0.0.1", service=4420)
        owners = {"0": owner}
        for i in range(1, 5):
            host_id = [i + 1] * 16
            nqn = "nqn.2014-08.org.nvmexpress:uuid:" + str(cloud.uuid.UUID(bytes=bytes(host_id)))
            owners[str(i)] = dict(host_id=host_id, host_nqn=nqn, address=f"10.0.0.{i + 1}", service=4420 + 2 * i)
        expected = dict(host, transport="tcp", addresses=[r["address"] for r in owners.values()],
                        service=4420, owners=owners, identity_scope="database")
        effective = cloud.effective_live_owner(owner, database, 0)
        self.assertEqual(bytes(effective["host_id"]).hex(), "ef6d1c505470b25f2ee82873ff29ed23")
        route = {"transport": "tcp", **{key: effective[key] for key in ("host_id", "host_nqn", "address", "service")},
                 "namespace_identity": {"namespace_path": "/dev/nvme0n1", "controller_instance": 0,
                    "nqn": effective["subsystem_scope"] + "sub-00000000-0000-0000-0000-000000000001",
                    "uuid": [2] * 16, "nsid": 1, "bytes": 4096, "block_size": 4096}}
        routes = [route]
        for index, seed in list(owners.items())[1:]:
            effective = cloud.effective_live_owner(seed, database, int(index))
            routes.append({"transport": "tcp",
                **{key: effective[key] for key in ("host_id", "host_nqn", "address", "service")},
                "namespace_identity": dict(route["namespace_identity"],
                    nqn=effective["subsystem_scope"] + "sub-00000000-0000-0000-0000-000000000001")})
        zero = dict.fromkeys(cloud.LIVE_NVME_COUNTERS, 0)
        end = zero | {"completed_write_ops": 1, "completed_write_bytes": 4096}
        evidence = {"measurement_attempted": True, "measurement_drained": True,
                    "start": {"live_nvmeof": zero}, "end": {"live_nvmeof": end | {"routes": routes}},
                    "live_nvmeof": {"available": True, "counters": end}}
        job = {"backend": "tidehunter_nvme_tcp", "mix": cloud.mix(put=100)}
        backend = {"configuration": {"database": database}}
        def qualifies():
            return cloud.qualify_live_nvme_route(evidence, job, expected, backend)
        self.assertTrue(qualifies()["qualified"], qualifies()["reasons"])
        for wrong in (None, "0" * 32, "bb" * 16, "aa" * 15):
            with self.subTest(database=wrong):
                backend["configuration"]["database"] = wrong
                self.assertFalse(qualifies()["qualified"])
        backend["configuration"]["database"] = database
        nqn = route["namespace_identity"]["nqn"]
        route["namespace_identity"]["nqn"] = nqn.replace("-p00000000-", "-p00000001-")
        self.assertFalse(qualifies()["qualified"])
        route["namespace_identity"]["nqn"] = nqn
        route["host_id"] = host["host_id"]
        self.assertFalse(qualifies()["qualified"])

    def test_timeline_twins_have_matched_counts_and_no_legacy_profile(self):
        spec = self.spec(1) | {"mode": "standard-with-live-nvmeof",
                "backends": ["native", "tidehunter_nvme_tcp", "tidehunter_nvme_rdma"],
                "diagnostics": {"write_profile_limit": 256, "write_timeline_limit": 8192}}
        jobs = cloud.make_matrix(spec)
        timeline = [j for j in jobs if j["cohort"] == "write_timeline_diagnostics"]
        self.assertEqual(len(timeline), 2)
        for job in timeline:
            self.assertEqual(job["diagnostics"], {"write_profile_limit": 0, "write_timeline_limit": 8192})
            candidates = [j for j in jobs if j["backend"] == job["backend"]
                          and j["value_size"] == job["value_size"]
                          and j["mix"] == job["mix"] and j["concurrency"] == job["concurrency"]
                          and j["cohort"] in ("primary_rf1", "native_write_regression")
                          and j["profile"] in ("write-concurrent", "write-c16-baseline", "write-batch32-c16-baseline")]
            self.assertTrue(any(j["measurement_operations"] == job["measurement_operations"]
                                and j["warmup_operations"] == job["warmup_operations"]
                                and j["keys"] == job["keys"] for j in candidates))
            config = cloud.make_run_config(job, Path("/tmp/case"), {}, "source")
            self.assertEqual(config["diagnostics"], job["diagnostics"])
        self.assertTrue(all("diagnostics" not in j for j in jobs if j["cohort"] == "primary_rf1"))
        for value in (-1, 65537, True, "8192"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                cloud.make_matrix(spec | {"diagnostics": {"write_timeline_limit": value}})

    def test_portable_backends_preserve_standard_common_workloads(self):
        spec = self.spec(1) | {"mode": "standard-with-live-nvmeof"}
        selected = cloud.make_matrix(spec | {"backends": ["valkey_tcp", "valkey_rdma",
                                                         "tidehunter_nvme_tcp", "tidehunter_nvme_rdma"]})
        workload_fields = ("repeat", "profile", "cohort", "value_size", "keys", "mix",
                           "concurrency", "measurement_operations", "warmup_operations",
                           "offered_ops_per_second", "distribution")
        common = lambda backend: sorted(
            cloud.analyze.canonical({k: job[k] for k in workload_fields})
            for job in selected if job["backend"] == backend and job["cohort"] == "primary_rf1"
            and job["profile"] != "write-batch32")
        self.assertTrue(common("valkey_tcp"))
        self.assertEqual(common("valkey_tcp"), common("valkey_rdma"))
        self.assertEqual(common("valkey_tcp"), common("tidehunter_nvme_tcp"))
        self.assertEqual(common("valkey_tcp"), common("tidehunter_nvme_rdma"))


    def test_nvmeof_measurement_qualification_requires_complete_clean_interval(self):
        def evidence():
            def reader(count):
                return {"identity": {"transport": "tcp"}, "counters": {"available": True, "counters": {
                    "eligible_hits": count, "ineligible_fallbacks": 0,
                    "io_submissions": count, "io_completions": count,
                    "io_errors": 0, "io_timeouts": 0,
                }}}
            return {"nvmeof": {"available": True, "readers": {"0": reader(3), "1": reader(5)}},
                    "deltas": {"coordinator": {"available": True, "counters": {
                        "read_rpc_count": 0, "hits": 0}}}}
        targets = [{"target": {"exports": [{"target_receipt": {
            "target_cache": "buffered_file_page_cache", "target_cache_verified": True,
            "selected_transport": "tcp"}} for _ in range(2)]}}]
        def qualify(data, target_rows=targets):
            return cloud.qualify_nvme_measurement(data, 2, "tcp", target_rows)

        result = qualify(evidence())
        self.assertTrue(result["qualified"])
        self.assertEqual(result["reasons"], [])
        self.assertEqual(result["nvmeof_totals"], {
            "eligible_hits": 8, "ineligible_fallbacks": 0, "io_submissions": 8,
            "io_completions": 8, "io_errors": 0, "io_timeouts": 0})
        self.assertEqual(result["coordinator_read_rpc_count"], 0)
        self.assertEqual(result["coordinator_cache_hits"], 0)

        missing = evidence()
        del missing["nvmeof"]["readers"]["1"]
        result = qualify(missing)
        self.assertFalse(result["qualified"])
        self.assertIsNone(result["nvmeof_totals"])
        missing = evidence()
        del missing["nvmeof"]["readers"]["0"]["counters"]["counters"]["io_completions"]
        result = qualify(missing)
        self.assertFalse(result["qualified"])
        self.assertIsNone(result["nvmeof_totals"])
        missing = evidence()
        del missing["deltas"]["coordinator"]["counters"]["read_rpc_count"]
        result = qualify(missing)
        self.assertFalse(result["qualified"])
        self.assertIsNone(result["coordinator_read_rpc_count"])
        self.assertIsNone(result["coordinator_cache_hits"])

        for field, value in (("ineligible_fallbacks", 1), ("io_errors", 1),
                             ("io_timeouts", 1), ("io_completions", 2)):
            with self.subTest(field=field):
                invalid = evidence()
                invalid["nvmeof"]["readers"]["0"]["counters"]["counters"][field] = value
                self.assertFalse(qualify(invalid)["qualified"])
        for field in ("read_rpc_count", "hits"):
            with self.subTest(field=field):
                invalid = evidence()
                invalid["deltas"]["coordinator"]["counters"][field] = 1
                self.assertFalse(qualify(invalid)["qualified"])
        invalid = evidence()
        invalid["nvmeof"]["readers"]["0"]["identity"]["transport"] = None
        self.assertFalse(qualify(invalid)["qualified"])
        self.assertFalse(qualify(evidence(), [])["qualified"])
        self.assertFalse(qualify(evidence(), [{"target": {"exports": [
            {"target_receipt": {"target_cache": "buffered_file_page_cache",
                                "target_cache_verified": False, "selected_transport": "tcp"}}]}}])["qualified"])

    def test_one_repeat_preserves_every_first_repeat_job_and_run_configuration(self):
        single = cloud.make_matrix(self.spec(1))
        historical = cloud.make_matrix(self.spec(3))
        self.assertEqual((len(single), len(historical)), (190, 570))
        first = [job for job in historical if job["repeat"] == 0]
        for job, old_job in zip(single, first):
            self.assertEqual({k: v for k, v in job.items() if k != "case_id"},
                             {k: v for k, v in old_job.items() if k != "case_id"})
            if job["cohort"] != "native_async_write":
                self.assertEqual(job["case_id"], old_job["case_id"])

    def test_write_diagnostics_are_a_distinct_cohort_without_reducing_any_work(self):
        normal = cloud.make_matrix(self.spec(1))
        diagnostic = cloud.make_matrix(self.spec(1) | {"diagnostics": {"write_profile_limit": 256}})
        self.assertEqual(len(diagnostic), len(normal) + 1)
        def identity(job):
            return job["backend"], job["repeat"], job["profile"], job["cohort"], job["value_size"]
        retained = {identity(job): job for job in diagnostic if job["cohort"] != "write_stage_diagnostics"}
        self.assertEqual(len(retained), len(normal))
        for before in normal:
            after = retained[identity(before)]
            self.assertEqual({key: value for key, value in before.items() if key != "case_id"},
                             {key: value for key, value in after.items() if key != "case_id"})
        selected = [job for job in diagnostic if job["cohort"] == "write_stage_diagnostics"]
        self.assertEqual({job["backend"] for job in selected},
                         {"native"} | (set(self.spec(1)["backends"]) & set(cloud.TRANSPORTS)))
        for after in selected:
            before = retained[(*identity(after)[:3], "primary_rf1", after["value_size"])]
            self.assertEqual(after["diagnostics"]["write_profile_limit"], 256)
            for field in ("mix", "concurrency", "keys", "measurement_operations", "warmup_operations",
                          "offered_ops_per_second", "distribution", "coordinator_cache_bytes",
                          "native_durability", "drop_os_caches"):
                self.assertEqual(before[field], after[field])


    def test_historical_fullset_qualification_rejects_fallback_and_missing_observations(self):
        job = {"cohort": "registered_ram_fullset_control", "warmup_key_sweep": True,
               "resident_reads": {"require_device_read": True}}
        resident = {name: 0 for name in ("message_read_requests", "grant_acquisitions",
            "grant_candidates", "rma_errors", "fallback_missing", "fallback_oversize",
            "fallback_capacity", "fallback_unsupported", "fallback_stale")}
        resident.update(rma_posts=1, rma_completions=1)
        owners = {"wal_reads": 0, "async_read_submissions": 0, "cache_hits": 0}
        def group(counters):
            return {"available": True, "partitions": {
                str(index): {"available": True, "counters": dict(counters)} for index in range(5)}}
        evidence = {"measurement_drained": True, "deltas": {
            "coordinator": {"available": True, "counters": {"hits": 0}},
            "client_resident": group(resident), "owner_executor": group(owners)}}
        self.assertTrue(cloud.qualify_fullset_read_path(job, evidence)["qualified"])
        evidence["deltas"]["client_resident"]["partitions"]["2"]["counters"]["message_read_requests"] = 1
        proof = cloud.qualify_fullset_read_path(job, evidence)
        self.assertFalse(proof["qualified"])
        self.assertEqual(proof["observed"]["message_read_requests"], 1)
        evidence["deltas"]["client_resident"]["partitions"].pop("2")
        proof = cloud.qualify_fullset_read_path(job, evidence)
        self.assertFalse(proof["qualified"])
        self.assertIsNone(proof["observed"]["message_read_requests"])


    def test_manual_read_diagnostics_are_propagated_for_mixed_cases(self):
        spec = self.spec(1) | {"mode": "standard-with-live-nvmeof", "backends": ["tidehunter_nvme_tcp"]}
        job = next(job for job in cloud.make_matrix(spec) if job["profile"] == "point-mixed")
        job["diagnostics"] = {"read_profile_limit": 7, "write_profile_limit": 0}
        self.assertEqual(cloud.make_run_config(job, Path("/tmp/owned-case"), {}, "source")["diagnostics"],
                         job["diagnostics"])

    def test_invalid_read_diagnostic_limits_are_rejected(self):
        for value in (True, -1, 65537, 0.5, None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                cloud.make_matrix(self.spec(1) | {"diagnostics": {"read_profile_limit": value}})

    def test_invalid_diagnostic_budget_is_rejected_before_launch(self):
        for value in (True, -1, 65537, {}, {"write_profile_limit": 16, "unknown": 1}):
            diagnostics = value if isinstance(value, dict) else {"write_profile_limit": value}
            with self.subTest(value=value), self.assertRaises(ValueError):
                cloud.make_matrix(self.spec(1) | {"diagnostics": diagnostics})

    def test_full_profile_cohort_and_per_case_phase_contract(self):
        profiles = {
            "point-mixed": ({"read": 45, "put": 45, "delete": 5, "missing_read": 5}, 1, 8192),
            "read-concurrent": ({"read": 100}, 16, 8192),
            "write-concurrent": ({"put": 100}, 16, 4096),
            "read-many32": ({"get_many": 100}, 16, 2048),
        }
        spec = self.spec(1)
        jobs = cloud.make_matrix(spec)
        identities = {(job["backend"], job["cohort"], job["profile"], job["value_size"]) for job in jobs}
        expected = set()
        for backend in spec["backends"]:
            expected.update((backend, "primary_rf1", profile, size)
                            for profile in profiles for size in spec["value_sizes"])
            expected.update((backend, "primary_rf1", f"offered-{rate}", 1024)
                            for rate in spec["offered_rates"])
            expected.add((backend, "primary_rf1", "zipf-read", 1024))
            expected.add((backend, "cold_os_cache", "cold-os-large", 65536))
            if backend in ("tidehunter_tcp", "tidehunter_efa", "tidehunter_efa_direct", "tidehunter_efa_native"):
                expected.update((backend, "coordinator_cache_configured", "coordinator-cache", size)
                                for size in (256, 8192))
            if backend == "native":
                expected.update((backend, "native_pagecache", profile, size)
                                for profile in ("point-mixed", "read-many32") for size in spec["value_sizes"])
                expected.update((backend, "native_async_write", "write-concurrent", size)
                                for size in spec["value_sizes"])
        self.assertEqual(identities, expected)
        self.assertEqual(len(jobs), len(expected))
        for job in jobs:
            with self.subTest(case=job["case_id"]):
                profile, cohort = job["profile"], job["cohort"]
                if profile in profiles:
                    operation_mix, concurrency, operations = profiles[profile]
                elif job["offered_ops_per_second"] is not None:
                    operation_mix, concurrency = {"read": 70, "put": 30}, 32
                    operations = job["offered_ops_per_second"] * 8
                else:
                    operation_mix = {"read": 100}
                    concurrency = 16 if profile in ("zipf-read", "cold-os-large") else 1
                    operations = 4096 if profile == "cold-os-large" else 8192
                self.assertEqual({key: value for key, value in job["mix"].items() if value}, operation_mix)
                self.assertEqual((job["concurrency"], job["measurement_operations"]), (concurrency, operations))
                warmup = 0 if cohort == "cold_os_cache" else 1024 if cohort.endswith("_configured") else 512
                self.assertEqual(job["warmup_operations"], warmup)
                self.assertEqual(job["keys"], 131072 if cohort == "cold_os_cache" else 4096)
                self.assertEqual(job["drop_os_caches"], cohort == "cold_os_cache")
                self.assertEqual(job["coordinator_cache_bytes"], 128 * 1024**2 if cohort == "coordinator_cache_configured" else 0)
                self.assertNotIn("owner_read_cache_bytes", job)
                self.assertEqual(job["native_durability"], "page_cache" if cohort in ("native_pagecache", "native_async_write") else "value_wal_barrier")
                self.assertEqual(job["distribution"], {"zipf": {"exponent": 0.99}} if profile == "zipf-read" else "uniform")
                self.assertNotIn("resident_reads", job)
                config = cloud.make_run_config(job, Path("/tmp/owned-case"), {}, "source", 180)
                if job["backend"] == "native":
                    options = config["backend"]["options"]
                    self.assertEqual(options["native_wal_geometry"], "native_default")
                    self.assertEqual(options["durability"], job["native_durability"])
                self.assertEqual(config["phases"], {"preload": True, "warmup_operations": warmup,
                    "aging_operations": 0, "measurement_operations": operations})
                self.assertFalse(config["qualification_only"])
                self.assertEqual(config["workload"]["batch_size"], 32)
                self.assertEqual(config["limits"]["max_operations"], job["keys"] + warmup + operations + 4096)
                self.assertEqual(config["limits"]["deadline_seconds"], 600 if cohort == "cold_os_cache" else 180)

    def test_native_async_reference_matches_primary_work_but_not_acknowledgement(self):
        jobs = cloud.make_matrix(self.spec(1))
        references = [job for job in jobs if job["cohort"] == "native_async_write"]
        self.assertEqual({job["value_size"] for job in references}, set(self.spec(1)["value_sizes"]))
        for reference in references:
            primary = next(job for job in jobs if job["backend"] == "native"
                           and job["cohort"] == "primary_rf1"
                           and job["profile"] == reference["profile"]
                           and job["value_size"] == reference["value_size"])
            for field in ("mix", "concurrency", "keys", "measurement_operations",
                          "warmup_operations", "distribution", "native_wal_geometry"):
                self.assertEqual(reference[field], primary[field])
            durable = cloud.make_run_config(primary, Path("/tmp/owned-case"), {}, "source")
            asynchronous = cloud.make_run_config(reference, Path("/tmp/owned-case"), {}, "source")
            self.assertEqual(durable["backend"]["options"]["durability"], "value_wal_barrier")
            self.assertEqual(asynchronous["backend"]["options"]["durability"], "page_cache")
            self.assertNotEqual(durable["namespace"], asynchronous["namespace"])
            with self.assertRaisesRegex(ValueError, "durability differs"):
                cloud.make_run_config(primary, Path("/tmp/owned-case"), {"durability": "page_cache"}, "source")
            with self.assertRaisesRegex(ValueError, "native_wal_geometry differs"):
                cloud.make_run_config(primary, Path("/tmp/owned-case"), {"native_wal_geometry": "small"}, "source")
            legacy = cloud.make_run_config(primary | {"native_wal_geometry": "small"},
                                           Path("/tmp/owned-case"), {}, "source")
            self.assertEqual(legacy["backend"]["options"]["native_wal_geometry"], "small")
            self.assertEqual(legacy["backend"]["options"]["durability"], "value_wal_barrier")

    def test_exact_case_bound_admits_all_jobs_but_never_truncates(self):
        for repeats, count in ((1, 190), (3, 570)):
            with self.subTest(repeats=repeats):
                spec = self.spec(repeats) | {"max_cases": count}
                self.assertEqual(len(cloud.make_matrix(spec)), count)
                with self.assertRaisesRegex(ValueError, "exceeding explicit max_cases"):
                    cloud.make_matrix(spec | {"max_cases": count - 1})

    def test_selection_accepts_supported_subsets_and_keeps_complete_selected_cases(self):
        full = self.spec(1)
        full_jobs = cloud.make_matrix(full)
        subset = full | {"backends": ["valkey_tcp"], "max_cases": 25}
        selected = cloud.make_matrix(subset)
        self.assertEqual(len(selected), 25)
        self.assertEqual({job["backend"] for job in selected}, {"valkey_tcp"})
        valkey = [job for job in full_jobs if job['backend'] == 'valkey_tcp']
        common = [job for job in full_jobs if job['backend'] == 'tikv']
        ignored = {'backend', 'case_id'}
        self.assertEqual(
            sorted((cloud.analyze.canonical({k: v for k, v in job.items() if k not in ignored}) for job in valkey)),
            sorted((cloud.analyze.canonical({k: v for k, v in job.items() if k not in ignored}) for job in common)))
        self.assertEqual(len(valkey), 25)
        for name in ("garnet", "kvrocks"):
            jobs = [job for job in full_jobs if job["backend"] == name]
            self.assertEqual(len(jobs), 25)
            self.assertEqual(
                sorted(cloud.analyze.canonical({k: v for k, v in job.items() if k not in ignored}) for job in jobs),
                sorted(cloud.analyze.canonical({k: v for k, v in job.items() if k not in ignored}) for job in valkey))
        expected = [job for job in full_jobs if job["backend"] == "valkey_tcp"]
        self.assertEqual(
            [cloud.analyze.canonical({k: v for k, v in job.items() if k != "case_id"}) for job in selected],
            [cloud.analyze.canonical({k: v for k, v in job.items() if k != "case_id"}) for job in expected])
        for invalid in ([], ["native", "native"], ["not-a-backend"]):
            with self.subTest(backends=invalid), self.assertRaises(ValueError):
                cloud.make_matrix(full | {"backends": invalid})
        self.assertEqual(len(cloud.make_matrix(self.spec(3) | {
            'diagnostics': {'write_profile_limit': 256}})), 573)

    def test_historical_frozen_jobs_report_without_current_completeness(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            jobs = [job for job in cloud.make_matrix(self.spec(1))
                    if job["backend"] != "kvrocks"]
            jobs.append({**jobs[0], "case_id": "historical-registered-value",
                         "cohort": "registered_ram_fullset_control"})
            frozen = {"schema_version": 1, "spec": self.spec(1) | {
                "backends": [b for b in cloud.BACKENDS if b != "kvrocks"]}, "jobs": jobs}
            original = json.dumps(frozen)
            (root / "matrix.json").write_text(original)
            report = cloud.report(root)
            self.assertEqual(report["planned_cases"], len(jobs))
            self.assertEqual(report["planned_backends"], sorted(set(cloud.BACKENDS) - {"kvrocks"}))
            self.assertFalse(report["current_backend_coverage"])
            self.assertEqual((root / "matrix.json").read_text(), original)
            self.assertEqual([row["job"] for row in report["cases"]], jobs)


class TerminalStore:
    """The launcher's read view of the bucket: identity and bytes per key."""

    def __init__(self):
        self.objects = {}

    def put(self, key, data):
        self.objects[key] = {"generation": str(len(self.objects) + 1), "data": data,
                             "sha256": hashlib.sha256(data).hexdigest()}
        return self.objects[key]

    def head(self, key):
        item = self.objects[key]
        return {"name": key, "generation": item["generation"], "size": len(item["data"]),
                "metadata": {"sha256": item["sha256"]}}

    def get(self, key, generation=None, max_bytes=None):
        item = self.objects[key]
        if generation is not None and str(generation) != item["generation"]:
            raise AssertionError("terminal read used another generation")
        return item["data"]


class CloudReports(unittest.TestCase):
    def failure_fixture(self, root):
        spec = json.loads(Path(cloud.__file__).with_name("cloud-campaign.json").read_text())
        job = dict(cloud.make_matrix(spec)[0], backend="native", keys=4, warmup_operations=0,
                   measurement_operations=4, value_size=256)
        directory = root / "cases" / job["case_id"]
        result = directory / "result"
        result.mkdir(parents=True)
        config = cloud.make_run_config(job, directory, {"path": str(directory / "database")}, None)
        config["phases"]["preload"] = False
        backend = {"name": "native", "acknowledgement": "fixture", "replication_factor": 1}
        binary = "a" * 128
        (directory / "config.json").write_text(json.dumps(config))
        (directory / "normalized-config.json").write_text(json.dumps(config))
        (result / "manifest.json").write_text(json.dumps({"status": "failed", "backend_info": backend,
            "run": {"config": config, "binary": {"blake2b512": binary}}}))
        (result / "summary.json").write_text(json.dumps({"status": "failed", "backend": backend}))
        (result / "metrics.prom").write_text("# unit-test fixture\n")
        fields = ["phase", "operation", "outcome", "scheduled_ns", "dispatched_ns", "dispatch_observed",
                  "completed_ns", "api_ns", "response_ns", "scheduling_ns", "logical_keys", "bytes", "error_kind"]
        with (result / "samples.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            for outcome, scheduled, dispatched, completed, size, error in (
                ("ok", 100, 110, 150, 256, ""),
                ("timeout", 200, 220, 1220, 0, "timeout"),
                ("ok", 300, 320, 380, 256, "")):
                writer.writerow({"phase": "measurement", "operation": "get", "outcome": outcome,
                    "scheduled_ns": scheduled, "dispatched_ns": dispatched, "dispatch_observed": "true",
                    "completed_ns": completed, "api_ns": completed - dispatched,
                    "response_ns": completed - scheduled, "scheduling_ns": dispatched - scheduled,
                    "logical_keys": 1, "bytes": size, "error_kind": error})
        receipt = {"job": job, "status": "failed", "raw_artifacts_validated": True,
            "binary_blake2b512": binary, "error": "one timed-out call; fourth arrival not issued",
            "artifacts_sha256": {name: hashlib.sha256((result / name).read_bytes()).hexdigest()
                for name in ("manifest.json", "summary.json", "samples.csv", "metrics.prom")}}
        (directory / "receipt.json").write_text(json.dumps(receipt))
        (root / "matrix.json").write_text(json.dumps({"jobs": [job]}))
        return directory, receipt

    def timed_fixture(self, root):
        """One completed duration-bound receipt: 3 raw rows under a 1e6 ceiling."""
        spec = json.loads(Path(cloud.__file__).with_name("cloud-campaign.json").read_text())
        job = dict(cloud.make_matrix(spec)[0], backend="native", keys=4, warmup_operations=0,
                   measurement_operations=1_000_000, measurement_seconds=10,
                   profile="read-concurrent", value_size=8192)
        job.pop("oracle_presence", None)
        job["mix"] = {"read": 100, "put": 0, "delete": 0, "missing_read": 0,
                      "get_many": 0, "put_batch": 0}
        directory = root / "cases" / job["case_id"]
        result = directory / "result"
        result.mkdir(parents=True)
        config = cloud.make_run_config(job, directory, {"path": str(directory / "database")}, None)
        config["phases"]["preload"] = False
        backend = {"name": "native", "acknowledgement": "fixture", "replication_factor": 1}
        binary = "b" * 128
        phases = {"preload": False, "measurement_operations": 1_000_000,
                  "measurement_seconds": 10, "measurement_end": "duration",
                  "measurement_ended_by_duration": True}
        (directory / "config.json").write_text(json.dumps(config))
        (directory / "normalized-config.json").write_text(json.dumps(config))
        (result / "manifest.json").write_text(json.dumps({
            "status": "completed", "backend_info": backend, "raw_samples_complete": True,
            "run": {"config": config, "binary": {"blake2b512": binary}, "phase_semantics": phases}}))
        (result / "summary.json").write_text(json.dumps({"status": "completed", "backend": backend}))
        (result / "metrics.prom").write_text("# unit-test fixture\n")
        fields = ["phase", "operation", "outcome", "scheduled_ns", "dispatched_ns", "dispatch_observed",
                  "completed_ns", "api_ns", "response_ns", "scheduling_ns", "logical_keys", "bytes", "error_kind"]
        with (result / "samples.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            for scheduled, completed in ((0, 10_000_000_000), (1_000_000, 10_000_050_000),
                                         (5_000_000_000, 10_000_100_000)):
                writer.writerow({"phase": "measurement", "operation": "read", "outcome": "success",
                    "scheduled_ns": scheduled, "dispatched_ns": scheduled + 10,
                    "dispatch_observed": "true", "completed_ns": completed,
                    "api_ns": completed - scheduled - 10, "response_ns": completed - scheduled,
                    "scheduling_ns": 10, "logical_keys": 1, "bytes": 8192, "error_kind": ""})
        receipt = {"job": job, "status": "completed", "raw_artifacts_validated": True,
            "binary_blake2b512": binary,
            "artifacts_sha256": {name: hashlib.sha256((result / name).read_bytes()).hexdigest()
                for name in ("manifest.json", "summary.json", "samples.csv", "metrics.prom")}}
        (directory / "receipt.json").write_text(json.dumps(receipt))
        (root / "matrix.json").write_text(json.dumps({"jobs": [job]}))
        return directory, receipt

    def test_a_bound_case_summary_replaces_the_samples_parse(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            row = cloud.persist_case_summary(directory)
            receipt = json.loads((directory / "receipt.json").read_text())
            self.assertEqual(receipt["case_summary"]["path"], cloud.CASE_SUMMARY_FILE)
            # The raw payload is replaced after the case was admitted: only the
            # bound row can still answer, so a re-parse would fail the report.
            (directory / "result" / "samples.csv").write_text("not,a,valid\nrow\n")
            reported = cloud.report(root)
            self.assertTrue(reported["complete"])
            self.assertEqual(reported["cases"][0]["metrics"], row["metrics"])

    def test_a_case_summary_is_computed_once(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, _ = self.timed_fixture(Path(temporary))
            with patch.object(cloud, "summarize_case", wraps=cloud.summarize_case) as counted:
                first = cloud.persist_case_summary(directory)
                second = cloud.persist_case_summary(directory)
            self.assertEqual(counted.call_count, 1)
            self.assertEqual(first, second)

    def test_a_bound_row_equals_a_fresh_analysis(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            bound = cloud.persist_case_summary(directory)
            fresh = cloud.summarize_case(directory)
            # The report only ever sees the reloaded row: it must be the row a
            # fresh analysis gives, with no tuple, key or float drift.
            self.assertEqual(bound, fresh)
            self.assertEqual(bound, json.loads(json.dumps(bound)))
            self.assertEqual(cloud.report(root)["cases"][0]["metrics"], fresh["metrics"])

    def test_a_summary_that_differs_from_its_binding_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            cloud.persist_case_summary(directory)
            artifact = directory / cloud.CASE_SUMMARY_FILE
            artifact.write_text(artifact.read_text().replace('"completed"', '"failed"'))
            with self.assertRaisesRegex(ValueError, "case summary differs"):
                cloud.report(root)

    def test_a_summary_artifact_outside_its_binding_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, _ = self.timed_fixture(Path(temporary))
            cloud.persist_case_summary(directory)
            receipt = json.loads((directory / "receipt.json").read_text())
            receipt["case_summary"]["path"] = "result/samples.csv"
            (directory / "receipt.json").write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "case summary binding"):
                cloud.case_summary(directory)
            receipt["case_summary"] = {"path": cloud.CASE_SUMMARY_FILE,
                                       "sha256": receipt["artifacts_sha256"]["summary.json"]}
            (directory / "receipt.json").write_text(json.dumps(receipt))
            (directory / cloud.CASE_SUMMARY_FILE).unlink()
            with self.assertRaises(OSError):
                cloud.case_summary(directory)

    def test_the_controller_binds_the_summary_of_an_admitted_case(self):
        instance = controller.Controller.__new__(controller.Controller)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "results"
            directory, receipt = self.timed_fixture(root)
            instance.root = root
            instance.local_mode = None
            instance.clock = time.monotonic
            instance.sequence_lock = threading.Lock()
            instance.monitoring_events = []
            instance.monitoring_complete = True
            instance.admit_case_summary(receipt["job"], receipt)
            bound = json.loads((directory / "receipt.json").read_text())
            self.assertEqual(bound["case_summary"]["path"], cloud.CASE_SUMMARY_FILE)
            self.assertTrue((directory / cloud.CASE_SUMMARY_FILE).is_file())
            self.assertIsNone(instance.admit_case_summary(
                receipt["job"], {**receipt, "raw_artifacts_validated": False}))

    def export_receipt(self, root):
        """The receipt a success export of this results root writes."""
        instance = controller.Controller.__new__(controller.Controller)
        instance.root = root
        instance.root_owned = True
        instance.config = {"spec": {}, "prefix": "p", "source_sha256": "a" * 64,
                           "binary_blake2b512": "b" * 128}
        instance.clients = {}
        instance.monitoring_attempted = False
        instance.monitoring_complete = False
        instance.monitoring_events = []
        instance.remaining = mock.Mock(return_value=100)
        instance.resource_io_complete = False
        instance.local_mode = None
        instance.case_checkpoints = {}

        def archive(root, archive, **kwargs):
            Path(archive).write_bytes(b"controller-archive")
            return {}

        with patch.object(controller, "archive_results", side_effect=archive), \
             patch.object(controller, "upload_object"), \
             patch.object(controller, "digest", return_value="d" * 64), \
             patch.object(instance, "monitoring_receipt", return_value={"complete": True}), \
             patch.object(controller, "persist_json", return_value={"generation": "1"}), \
             patch.object(instance, "persist") as persisted:
            instance.export(None)
        return persisted.call_args.args[1]

    def test_an_exploratory_row_does_not_make_the_export_incomplete(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            classified = {**cloud.case_summary(directory), "status": "exploratory",
                          "classification": {"source": "replay_memory", "status": "exploratory",
                                             "reasons": ["unqualified replay peak"]}}
            with patch.object(cloud, "case_summary", return_value=classified):
                report = cloud.report(root)
                exported = self.export_receipt(root)
        classification = [{"case_id": receipt["job"]["case_id"], "status": "exploratory",
                           "source": "replay_memory", "reasons": ["unqualified replay peak"]}]
        self.assertTrue(report["complete"])
        self.assertEqual(report["completed_cases"], 1)
        self.assertEqual(report["analysis_classifications"], classification)
        self.assertEqual(report["cases"][0]["status"], "exploratory")
        self.assertEqual(exported["status"], "completed")
        self.assertEqual(exported["analysis_classifications"], classification)

    def test_a_bound_row_written_before_the_classification_field_stays_classified(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            legacy = {**cloud.case_summary(directory), "status": "exploratory",
                      "replay_memory": {"status": "exploratory", "reasons": [],
                                        "workload_sha256": "c" * 64,
                                        "qualified_peak_bytes": None, "cap_bytes": 1024}}
            (root / "matrix.json").write_text(json.dumps({
                "jobs": [receipt["job"]],
                "spec": {"replay_memory": {"workloads": {"c" * 64: {"qualified_peak_bytes": None}}}}}))
            with patch.object(cloud, "case_summary", return_value=legacy):
                report = cloud.report(root)
        self.assertTrue(report["complete"])
        self.assertEqual(report["analysis_classifications"], [
            {"case_id": receipt["job"]["case_id"], "status": "exploratory",
             "source": "replay_memory",
             "reasons": ["no reviewed qualified peak in the planned replay memory admission"]}])

    def test_a_reviewed_peak_classifies_the_row_as_measured(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            memory = {"status": "qualified", "reasons": [], "workload_sha256": "f" * 64,
                      "memory_workload_sha256": "e" * 64,
                      "qualified_peak_bytes": 1024, "cap_bytes": 4096}
            qualified = {**cloud.case_summary(directory), "replay_memory": memory}
            spec = {"replay_memory": {"workloads": {"e" * 64: {
                "qualified_peak_bytes": 1024}}}}
            (root / "matrix.json").write_text(json.dumps(
                {"jobs": [receipt["job"]], "spec": spec}))
            with patch.object(cloud, "case_summary", return_value=qualified):
                report = cloud.report(root)
        self.assertTrue(report["complete"])
        self.assertEqual(report["analysis_classifications"], [])
        self.assertEqual(report["cases"][0]["replay_memory"]["status"], "qualified")

    def test_a_failed_cell_makes_the_export_incomplete(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            (directory / "receipt.json").write_text(json.dumps({**receipt, "status": "failed"}))
            report = cloud.report(root)
            exported = self.export_receipt(root)
        self.assertFalse(report["complete"])
        self.assertEqual(report["completed_cases"], 0)
        self.assertEqual(report["analysis_classifications"], [])
        self.assertEqual(report["cases"][0]["status"], "failed")
        self.assertEqual(exported["status"], "incomplete")

    def terminal_export(self, root, store, *, classified=None):
        """Export into `store`, then let the launcher pin the terminal receipt."""
        sys.path.insert(0, str(Path(cloud.__file__).resolve().parents[1] / "gcp-rdma"))
        import manual_campaign
        instance = controller.Controller.__new__(controller.Controller)
        instance.root = root
        instance.root_owned = True
        instance.config = {"spec": {}, "prefix": "bench-test", "source_sha256": "a" * 64,
                           "binary_blake2b512": "b" * 128}
        instance.clients = {}
        instance.monitoring_attempted = False
        instance.monitoring_complete = False
        instance.monitoring_events = []
        instance.remaining = mock.Mock(return_value=100)
        instance.resource_io_complete = False
        instance.local_mode = None
        instance.case_checkpoints = {}
        summarize = cloud.case_summary

        def persist_json(clients, config, key, value, *, replace=False):
            raw = (json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
                   + "\n").encode()
            item = store.put(key, raw)
            return {"key": key, "bytes": len(raw), "sha256": item["sha256"],
                    "generation": item["generation"]}

        def upload_object(clients, config, key, path, *, deadline_check=None):
            store.put(key, Path(path).read_bytes())
            return store.head(key)

        def archive(root, archive, **kwargs):
            Path(archive).write_bytes(b"controller-archive" * 8)
            return {}

        with patch.object(cloud, "case_summary",
                          side_effect=(lambda directory: classified) if classified is not None
                          else summarize), \
             patch.object(controller, "archive_results", side_effect=archive), \
             patch.object(controller, "upload_object", side_effect=upload_object), \
             patch.object(controller, "persist_json", side_effect=persist_json), \
             patch.object(controller, "digest",
                          side_effect=lambda path, *rest: hashlib.sha256(
                              Path(path).read_bytes()).hexdigest()), \
             patch.object(instance, "monitoring_receipt", return_value={"complete": True}):
            instance.export(None)
        return manual_campaign._terminal_export(
            store, {"run_id": "bench-test", "source_sha256": "a" * 64},
            {"binary_blake2b512": "b" * 128}, require_complete=True)

    def test_a_complete_window_with_a_classified_row_passes_the_terminal_export(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            classified = {**cloud.case_summary(directory), "status": "exploratory",
                          "classification": {"source": "replay_memory", "status": "exploratory",
                                             "reasons": ["unqualified replay peak"]}}
            references = self.terminal_export(root, TerminalStore(), classified=classified)
        self.assertEqual(set(references), {"bench-test/results/receipt.json",
                                           "bench-test/results/controller.tar.gz",
                                           "bench-test/results/controller-inventory.json"})

    def test_a_failed_cell_is_refused_by_the_terminal_export(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            (directory / "receipt.json").write_text(json.dumps({**receipt, "status": "failed"}))
            with self.assertRaisesRegex(ValueError, "provenance mismatch"):
                self.terminal_export(root, TerminalStore())

    def checkpoint_fixture(self, root):
        """Two completed cases staged as the controller's per-cell checkpoints."""
        directory, _ = self.timed_fixture(root)
        case = root / "cases" / directory.name
        second = root / "cases" / "second-case"
        shutil.copytree(case, second)
        receipt = json.loads((second / "receipt.json").read_text())
        receipt["job"]["case_id"] = "second-case"
        (second / "receipt.json").write_text(json.dumps(receipt))
        staged = root / "staged"
        staged.mkdir()
        jobs = []
        for item in (case, second):
            archive = staged / (item.name + ".tar.gz")
            records = controller.archive_results(item, archive)
            (staged / (item.name + ".json")).write_text(json.dumps({
                "schema_version": 1, "case_id": item.name, "status": "completed",
                "archive": {"key": "p/results/case-checkpoints/" + item.name + ".tar.gz",
                            "bytes": archive.stat().st_size,
                            "sha256": hashlib.sha256(archive.read_bytes()).hexdigest()},
                "files": records, "observed_utc": "2026-12-12T05:11:55.191850+00:00"}))
            jobs.append(json.loads((item / "receipt.json").read_text())["job"])
        return staged, json.dumps({"jobs": jobs}), [case.name, second.name]

    def staged_fetch(self, staged):
        def fetch(case, directory):
            return staged / (case + ".json"), staged / (case + ".tar.gz")
        return fetch

    def test_salvage_rebuilds_a_window_from_its_checkpoints(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staged, matrix, cases = self.checkpoint_fixture(root)
            scratch = root / "scratch"
            scratch.mkdir()
            output = root / "attempt"
            document = salvage_window.salvage(
                cases, output=output, fetch=self.staged_fetch(staged), matrix=matrix,
                payload_limit=0, scratch=scratch)
            self.assertEqual(list(scratch.iterdir()), [])
            self.assertTrue(document["complete"])
            self.assertEqual((document["planned_cases"], document["salvaged_cases"],
                              document["completed_cases"]), (2, 2, 2))
            for case in cases:
                self.assertFalse((output / "cases" / case / "result" / "samples.csv").exists())
                receipt = json.loads((output / "cases" / case / "receipt.json").read_text())
                self.assertEqual(receipt["case_summary"]["path"], cloud.CASE_SUMMARY_FILE)
                self.assertTrue((output / "cases" / case / cloud.CASE_SUMMARY_FILE).is_file())
            payload = {item["path"]: item for item in document["cases"][0]["payload"]}
            self.assertIn("result/samples.csv", payload)
            self.assertEqual(payload["result/samples.csv"]["archive"],
                             "p/results/case-checkpoints/" + cases[0] + ".tar.gz")
            self.assertTrue((output / "comparison.csv").is_file())
            # The salvaged tree is what the report and the merge consume: the
            # bound rows answer without the raw payloads.
            reported = cloud.report(output)
            self.assertTrue(reported["complete"])
            self.assertEqual(reported["completed_cases"], 2)
            merged = root / "merged"
            cloud.merge_attempts([output], merged, cases)
            self.assertEqual(len(list(csv.DictReader((merged / "comparison.csv").open()))), 2)

    def test_salvage_refuses_an_archive_that_differs_from_its_manifest(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staged, matrix, cases = self.checkpoint_fixture(root)
            with (staged / (cases[0] + ".tar.gz")).open("ab") as stream:
                stream.write(b"x")
            with self.assertRaisesRegex(salvage_window.SalvageError, "archive differs"):
                salvage_window.salvage(cases, output=root / "attempt", matrix=matrix,
                                       fetch=self.staged_fetch(staged))

    def test_salvage_refuses_a_member_that_differs_from_its_record(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staged, matrix, cases = self.checkpoint_fixture(root)
            manifest_path = staged / (cases[0] + ".json")
            manifest = json.loads(manifest_path.read_text())
            manifest["files"]["result/samples.csv"]["sha256"] = "0" * 64
            manifest_path.write_text(json.dumps(manifest))
            with self.assertRaisesRegex(salvage_window.SalvageError, "member differs"):
                salvage_window.salvage(cases, output=root / "attempt", matrix=matrix,
                                       fetch=self.staged_fetch(staged))

    def test_salvage_bucket_urls_join_the_window_prefix_once(self):
        self.assertEqual(salvage_window.gs("bucket", "prefix", "results/x.json"),
                         "gs://bucket/prefix/results/x.json")
        self.assertEqual(salvage_window.gs("bucket", "prefix/", "results/x.json"),
                         "gs://bucket/prefix/results/x.json")

    def test_salvage_refuses_a_window_with_a_missing_cell(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staged, _, cases = self.checkpoint_fixture(root)
            expected = root / "expected.json"
            expected.write_text(json.dumps([*cases, "not-checkpointed"]))
            with self.assertRaisesRegex(salvage_window.SalvageError, "lacks expected cases"):
                salvage_window.main(["--output", str(root / "attempt"), "--staged", str(staged),
                                     "--expected", str(expected)])

    def test_block_sizes_binding_and_gauges(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            result = directory / "result"
            artifact = {"schema_version": 1, "scope": "fleet_readiness", "hosts": [
                {"name": "h0", "index": 0, "role": "coordinator", "available": True,
                 "source": "sysfs_read_only", "devices": [
                     {"name": "nvme0n1", "kind": "local", "transport": "pcie",
                      "logical_block_size": 4096, "physical_block_size": 4096,
                      "minimum_io_size": 4096, "optimal_io_size": 0, "max_hw_sectors_kb": 1024,
                      "model": "Local SSD", "firmware_rev": "fw", "lba_formats": None}]}]}
            (result / "block-sizes.json").write_text(json.dumps(artifact))
            receipt = json.loads((directory / "receipt.json").read_text())
            receipt["artifacts_sha256"]["block-sizes.json"] = hashlib.sha256(
                (result / "block-sizes.json").read_bytes()).hexdigest()
            (directory / "receipt.json").write_text(json.dumps(receipt))
            row = cloud.summarize_case(directory)
            self.assertEqual(row["block_sizes"], artifact)
            imported = __import__("campaign_exporter")
            text = imported.terminal_metrics({"status": "completed",
                                              "block_sizes": row["block_sizes"]}, {})
            self.assertIn('kv_case_nvme_block_bytes{host="h0",role="coordinator",device="nvme0n1",'
                          'kind="local",transport="pcie",property="logical_block_size"} 4096', text)

            (result / "block-sizes.json").write_text(json.dumps({**artifact, "scope": "x"}))
            with self.assertRaisesRegex(ValueError, "raw result checksum differs"):
                cloud.summarize_case(directory)

    def test_thread_cpu_binding_rejects_tampering_and_removal(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            result = directory / "result"
            thread_cpu = result / "thread-cpu.json"
            thread_cpu.write_text(json.dumps({"schema_version": 1, "scope": "measurement_window",
                                              "source": "in_process", "threads": []}))
            receipt = json.loads((directory / "receipt.json").read_text())
            receipt["artifacts_sha256"]["thread-cpu.json"] = hashlib.sha256(
                thread_cpu.read_bytes()).hexdigest()
            (directory / "receipt.json").write_text(json.dumps(receipt))
            cloud.summarize_case(directory)

            thread_cpu.write_text(json.dumps({"schema_version": 1, "scope": "measurement_window",
                                              "source": "in_process", "threads": [{"tid": 1}]}))
            with self.assertRaisesRegex(ValueError, "raw result checksum differs"):
                cloud.summarize_case(directory)

            thread_cpu.write_text(json.dumps({"schema_version": 1, "scope": "measurement_window",
                                              "source": "in_process", "threads": []}))
            del receipt["artifacts_sha256"]["thread-cpu.json"]
            (directory / "receipt.json").write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "thread-cpu.json binding differs"):
                cloud.summarize_case(directory)

            receipt["artifacts_sha256"]["thread-cpu.json"] = hashlib.sha256(
                thread_cpu.read_bytes()).hexdigest()
            (directory / "receipt.json").write_text(json.dumps(receipt))
            thread_cpu.unlink()
            with self.assertRaisesRegex(ValueError, "thread-cpu.json binding differs"):
                cloud.summarize_case(directory)

    def test_both_paths_use_the_recorded_exposure_window(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            result = directory / "result"
            manifest = json.loads((result / "manifest.json").read_text())
            exposure = 10_000_000_000
            manifest["run"]["phase_semantics"]["measurement_exposure_ns"] = exposure
            (result / "manifest.json").write_text(json.dumps(manifest))
            fields = ["phase", "operation", "outcome", "scheduled_ns", "dispatched_ns",
                      "dispatch_observed", "completed_ns", "api_ns", "response_ns",
                      "scheduling_ns", "logical_keys", "bytes", "error_kind"]
            with (result / "samples.csv").open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                for index in range(10):
                    scheduled = index * 500_000_000
                    api = 9_999_999_990
                    completed = scheduled + api + 10
                    writer.writerow({"phase": "measurement", "operation": "read",
                        "outcome": "success", "scheduled_ns": scheduled,
                        "dispatched_ns": scheduled + 10, "dispatch_observed": "true",
                        "completed_ns": completed, "api_ns": api,
                        "response_ns": completed - scheduled, "scheduling_ns": 10,
                        "logical_keys": 1, "bytes": 8192, "error_kind": ""})
            for name in ("manifest.json", "samples.csv"):
                receipt["artifacts_sha256"][name] = hashlib.sha256(
                    (result / name).read_bytes()).hexdigest()
            (directory / "receipt.json").write_text(json.dumps(receipt))

            metrics = cloud.summarize_case(directory)["metrics"]
            with patch.object(analyze, "boundary", return_value="fixture"), \
                 patch.object(analyze, "independent_run_identity",
                              return_value=("fixture",)):
                legacy = analyze.analyze([directory])["per_run_accounting"][0]
            self.assertAlmostEqual(metrics["mean_inflight_calls"],
                                   legacy["mean_inflight_calls"], places=9,
                                   msg="cloud and analyze must share the window")
            self.assertIs(metrics["generator_bound"], legacy["generator_bound"],
                          msg="one cell cannot get two generator-bound verdicts")
            # The rows drain past the bound: the span denominator would flip the
            # verdict, so the assertion above proves the recorded window is used.
            span_mean = metrics["mean_inflight_calls"] * exposure / 14_500_000_000
            self.assertLess(span_mean, 8,
                            msg="the fixture must expose the denominator difference")
            self.assertIs(metrics["generator_bound"], False,
                          msg="the offered window must not look generator-bound")

            manifest["run"]["phase_semantics"].pop("measurement_exposure_ns")
            (result / "manifest.json").write_text(json.dumps(manifest))
            receipt["artifacts_sha256"]["manifest.json"] = hashlib.sha256(
                (result / "manifest.json").read_bytes()).hexdigest()
            (directory / "receipt.json").write_text(json.dumps(receipt))
            fallback = cloud.summarize_case(directory)["metrics"]
            self.assertAlmostEqual(fallback["mean_inflight_calls"], span_mean,
                                   places=9,
                                   msg="an old manifest falls back to the row span")
            self.assertIs(fallback["generator_bound"], True,
                          msg="the span fallback keeps archived cells comparable")

    def test_generator_bound_and_dispatch_gap_are_derived_per_cell(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            metrics = cloud.summarize_case(directory)["metrics"]
            self.assertIs(metrics["generator_bound"], True)
            self.assertGreater(metrics["mean_inflight_calls"], 0)
            # Every fixture row is scheduled 10 ns before its dispatch.
            self.assertAlmostEqual(metrics["mean_dispatch_gap_us"], 0.01, places=6)
            # The derived fields reach the report CSV for filtering.
            cloud.write_csv_report(root, [cloud.summarize_case(directory)])
            header = (root / "comparison.csv").read_text().splitlines()[0].split(",")
            for field in ("generator_bound", "mean_inflight_calls", "mean_dispatch_gap_us"):
                self.assertIn(field, header)
            row = list(csv.DictReader((root / "comparison.csv").open()))[0]
            self.assertEqual(row["generator_bound"], "True")

    def test_placement_evidence_reaches_the_report_csv(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            (root / "placement.json").write_text(json.dumps({
                "max_distance": 1,
                "policy": {"name": "bench-0123456789abcdef-placement", "id": "100"},
                "instances": {"bench-0123456789abcdef-0": {
                    "instance_id": "200", "physical_host": "physical-0",
                    "physical_host_topology": {"block": "block-0", "subBlock": "sub-1"}}},
            }))
            cloud.write_csv_report(root, [cloud.summarize_case(directory)])
            row = list(csv.DictReader((root / "comparison.csv").open()))[0]
            self.assertEqual(row["placement_max_distance"], "1")
            self.assertEqual(row["placement_policy_name"], "bench-0123456789abcdef-placement")
            self.assertEqual(row["placement_policy_id"], "100")
            self.assertIn("physical_host", row["placement_instances"])

    def test_csv_records_the_matched_cache_budget(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.timed_fixture(root)
            result = cloud.summarize_case(directory)
            result["job"] = dict(result["job"], coordinator_cache_bytes=0,
                                 value_cache_size=0)
            cloud.write_csv_report(root, [result])
            row = list(csv.DictReader((root / "comparison.csv").open()))[0]
            self.assertEqual(row["coordinator_cache_bytes"], "0")
            self.assertEqual(row["value_cache_size"], "0")

    def test_merge_attempts_unions_and_refuses_conflicts(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            first, second, third = base / "a", base / "b", base / "c"

            def put(root, case_id, marker):
                directory = root / "cases" / case_id
                directory.mkdir(parents=True, exist_ok=True)
                (directory / "receipt.json").write_text(json.dumps({
                    "status": "completed", "job": {"case_id": case_id, "marker": marker},
                    "binary_blake2b512": "a" * 128}))

            put(first, "c1", 1)
            put(first, "c2", 1)
            put(second, "c3", 1)
            with mock.patch.object(cloud, "summarize_case",
                                   side_effect=lambda directory: {"job": json.loads(
                                       (directory / "receipt.json").read_text())["job"]}), \
                 mock.patch.object(cloud, "write_csv_report"):
                result = cloud.merge_attempts([first, second], base / "merged", ["c1", "c2", "c3"])
                self.assertEqual(result["cases"], ["c1", "c2", "c3"])
                self.assertTrue((base / "merged" / "cases" / "c3" / "receipt.json").is_file())
            put(third, "c1", 2)
            with mock.patch.object(cloud, "summarize_case", return_value={"job": {}}), \
                 mock.patch.object(cloud, "write_csv_report"):
                with self.assertRaisesRegex(ValueError, "differing evidence"):
                    cloud.merge_attempts([first, third], base / "conflict", ["c1"])
                with self.assertRaisesRegex(ValueError, "lacks expected cases"):
                    cloud.merge_attempts([first], base / "missing", ["c1", "c9"])

    def test_timed_receipt_reports_duration_bound_rows_and_exports(self):
        import sys
        observer = str(Path(cloud.__file__).parent / "observability")
        if observer not in sys.path:
            sys.path.insert(0, observer)
        import campaign_exporter
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            row = cloud.summarize_case(directory)
            metrics = row["metrics"]
            self.assertIsNone(metrics["planned_measurement_calls"])
            self.assertTrue(metrics["measurement_rows_complete"])
            self.assertEqual(metrics["measurement_seconds"], 10)
            self.assertEqual(metrics["measurement_end"], "duration")
            self.assertEqual(metrics["measurement_operation_ceiling"], 1_000_000)
            cloud.write_csv_report(root, [row])
            with (root / "comparison.csv").open() as stream:
                exported = list(csv.DictReader(stream))
            self.assertTrue(exported)
            for item in exported:
                self.assertEqual(item["planned_calls"], "")
                self.assertEqual(item["measurement_rows_complete"], "True")
                self.assertEqual(item["measurement_seconds"], "10")
                self.assertEqual(item["measurement_end"], "duration")
            text = campaign_exporter.terminal_metrics({"status": "completed", "metrics": metrics}, {})
            self.assertIn("kv_case_outcome_calls", text)
            self.assertIn('kv_case_measurement_seconds{} 10.0001', text)

    def test_timed_receipt_ended_on_its_ceiling_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            for key, value in (("measurement_end", "count"), ("measurement_ended_by_duration", False)):
                with self.subTest(key=key):
                    manifest_path = directory / "result" / "manifest.json"
                    manifest = json.loads(manifest_path.read_text())
                    manifest["run"]["phase_semantics"][key] = value
                    manifest_path.write_text(json.dumps(manifest))
                    receipt["artifacts_sha256"]["manifest.json"] = hashlib.sha256(
                        manifest_path.read_bytes()).hexdigest()
                    (directory / "receipt.json").write_text(json.dumps(receipt))
                    with self.assertRaisesRegex(ValueError, "wall-clock bound"):
                        cloud.summarize_case(directory)
                    manifest["run"]["phase_semantics"] = {
                        "measurement_end": "duration", "measurement_ended_by_duration": True}
                    manifest_path.write_text(json.dumps(manifest))
                    receipt["artifacts_sha256"]["manifest.json"] = hashlib.sha256(
                        manifest_path.read_bytes()).hexdigest()
                    (directory / "receipt.json").write_text(json.dumps(receipt))

    def test_summary_carries_the_measurement_counter_deltas_binding(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.timed_fixture(root)
            evidence = {"schema_version": 1, "hosts": [
                {"host_index": -1, "boot_id": "b", "available": True,
                 "nic": {"schema_version": 1, "available": True, "interfaces": []},
                 "rdma": {"schema_version": 1, "ports": []},
                 "context_switches": {"schema_version": 1, "processes": []}}]}
            path = directory / "measurement-counter-deltas.json"
            path.write_text(json.dumps(evidence))
            receipt["measurement_counter_deltas"] = {
                "path": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "observed": evidence}
            (directory / "receipt.json").write_text(json.dumps(receipt))
            row = cloud.summarize_case(directory)
            self.assertEqual(row["measurement_counter_deltas"], evidence)
            path.write_text(json.dumps({**evidence, "hosts": []}))
            (directory / "receipt.json").write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "differ from their integrity binding"):
                cloud.summarize_case(directory)

    def test_timed_receipt_accounting_rejects_incomplete_rows_and_short_exposure(self):
        config = {"phases": {"measurement_operations": 1_000_000, "measurement_seconds": 10}}
        manifest = {"raw_samples_complete": True,
                    "run": {"phase_semantics": {"measurement_end": "duration",
                                                "measurement_ended_by_duration": True}}}
        self.assertEqual(cloud.measurement_row_accounting(config, manifest, 200_000, 10.0),
                         (None, True, {"measurement_seconds": 10,
                                       "measurement_operation_ceiling": 1_000_000,
                                       "measurement_end": "duration"}))
        with self.assertRaisesRegex(ValueError, "raw rows are incomplete"):
            cloud.measurement_row_accounting(config, {"raw_samples_complete": False,
                                                      "run": manifest["run"]}, 200_000, 10.0)
        with self.assertRaisesRegex(ValueError, "wall-clock bound"):
            cloud.measurement_row_accounting(config, manifest, 200_000, 9.0)
        # The runner can reach its operation ceiling and still cross the bound
        # while it drains, then label the run duration-bound: refuse it.
        with self.assertRaisesRegex(ValueError, "exhausted its operation ceiling"):
            cloud.measurement_row_accounting(config, manifest, 1_000_000, 10.0)

    def test_owner_evidence_is_integrity_bound_even_for_failed_cases(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, receipt = self.failure_fixture(Path(temporary))
            receipt["raw_artifacts_validated"] = False
            owner = directory / "owner-durability" / "node-0.durability.json"
            owner.parent.mkdir()
            owner.write_text('{"partition": 0}')
            facts = directory / "owner-provider-facts.json"
            facts.write_text('{"owners": []}')
            receipt["owner_durability_receipts"] = [{"path": str(owner.relative_to(directory)),
                "sha256": hashlib.sha256(owner.read_bytes()).hexdigest()}]
            receipt["owner_provider_facts"] = {"path": facts.name,
                "sha256": hashlib.sha256(facts.read_bytes()).hexdigest()}
            (directory / "receipt.json").write_text(json.dumps(receipt))
            result = cloud.summarize_case(directory)
            self.assertEqual(result["owner_durability_receipts"], [{"partition": 0}])
            self.assertEqual(result["owner_provider_facts"], {"owners": []})
            facts.write_text('{"owners": [1]}')
            with self.assertRaisesRegex(ValueError, "provider facts differ"):
                cloud.summarize_case(directory)
            facts.write_text('{"owners": []}')
            owner.write_text('{"partition": 1}')
            with self.assertRaisesRegex(ValueError, "durability receipt differs"):
                cloud.summarize_case(directory)

    def test_native_report_rejects_self_consistent_wrong_planned_boundary(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, receipt = self.failure_fixture(Path(temporary))
            receipt["job"].update(cohort="primary_rf1", native_durability="value_wal_barrier",
                                  native_wal_geometry="native_default")
            receipt_path = directory / "receipt.json"
            receipt_path.write_text(json.dumps(receipt))
            cloud.summarize_case(directory)
            for option, wrong in (("durability", "page_cache"), ("native_wal_geometry", "small")):
                with self.subTest(option=option):
                    config_path = directory / "config.json"
                    original = json.loads(config_path.read_text())
                    config = copy.deepcopy(original)
                    config["backend"]["options"][option] = wrong
                    config_path.write_text(json.dumps(config))
                    normalized_path = directory / "normalized-config.json"
                    normalized_path.write_text(json.dumps(config))
                    manifest_path = directory / "result/manifest.json"
                    manifest = json.loads(manifest_path.read_text())
                    manifest["run"]["config"] = config
                    manifest_path.write_text(json.dumps(manifest))
                    receipt["artifacts_sha256"]["manifest.json"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
                    receipt_path.write_text(json.dumps(receipt))
                    with self.assertRaisesRegex(ValueError, f"native {option} differs from the planned case"):
                        cloud.summarize_case(directory)
                    config_path.write_text(json.dumps(original))
                    normalized_path.write_text(json.dumps(original))
                    manifest["run"]["config"] = original
                    manifest_path.write_text(json.dumps(manifest))
                    receipt["artifacts_sha256"]["manifest.json"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
                    receipt_path.write_text(json.dumps(receipt))

    def test_nvme_report_requires_bound_target_and_measurement_proof(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, receipt = self.failure_fixture(Path(temporary))
            receipt["job"]["backend"] = "tidehunter_nvme_tcp"
            config_path = directory / "config.json"
            config = json.loads(config_path.read_text())
            config["backend"]["options"]["nvmeof_readers"] = [{}]
            config_path.write_text(json.dumps(config))
            (directory / "normalized-config.json").write_text(json.dumps(config))
            manifest_path = directory / "result/manifest.json"
            manifest = json.loads(manifest_path.read_text())
            manifest["run"]["config"] = config
            manifest_path.write_text(json.dumps(manifest))
            receipt["artifacts_sha256"]["manifest.json"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
            receipt_path = directory / "receipt.json"

            # A trusted failed partial remains readable, but cannot acquire a proof.
            receipt_path.write_text(json.dumps(receipt))
            partial = cloud.summarize_case(directory)["nvmeof_measurement_qualification"]
            self.assertFalse(partial["qualified"])
            self.assertIn("measurement qualification receipt unavailable", partial["reasons"])

            receipt["status"] = "completed"
            receipt_path.write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "lacks bound target evidence or measurement qualification"):
                cloud.summarize_case(directory)
            receipt["nvmeof_measurement_qualification"] = {"qualified": True}
            receipt_path.write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "lacks bound target evidence or measurement qualification"):
                cloud.summarize_case(directory)
            del receipt["nvmeof_measurement_qualification"]
            target_path = directory / "nvme-targets.json"
            target_path.write_text(json.dumps([{"target": {"exports": [{"target_receipt": {
                "target_cache": "buffered_file_page_cache", "target_cache_verified": True,
                "selected_transport": "tcp"}}]}}]))
            receipt["nvmeof_target_evidence"] = {"path": "nvme-targets.json",
                "sha256": hashlib.sha256(target_path.read_bytes()).hexdigest()}
            receipt_path.write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "lacks bound target evidence or measurement qualification"):
                cloud.summarize_case(directory)

            receipt["nvmeof_measurement_qualification"] = {"qualified": True}
            receipt["nvmeof_target_evidence"]["sha256"] = "0" * 64
            receipt_path.write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "target evidence differs from its integrity binding"):
                cloud.summarize_case(directory)

    def test_resource_interval_must_match_both_observed_boundary_counters(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, receipt = self.failure_fixture(Path(temporary))
            before, after = json.loads(
                Path(__file__).with_name("resource-client-boundaries-0024.json").read_text())
            resources = cloud.resource_accounting.interval([before], [after])
            receipt["measurement_evidence"] = {}
            for field, name, frame in (("before", "measurement-before.json", before),
                                      ("end", "measurement-end.json", after)):
                path = directory / name
                path.write_text(json.dumps({"hosts": [{"resource_accounting": frame}]}))
                receipt["measurement_evidence"][field] = name
                receipt["measurement_evidence"][field + "_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
            path = directory / "resource-interval.json"
            path.write_text(json.dumps(resources))
            receipt["resource_evidence"] = {"path": path.name, "observed": resources,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                **cloud.resource_accounting.coverage(resources)}
            (directory / "receipt.json").write_text(json.dumps(receipt))
            row = cloud.summarize_case(directory)["resource_evidence"]["observed"]["processes"][0]
            self.assertFalse(row["available"])
            self.assertTrue(row["core_available"])
            self.assertEqual(row["cpu_seconds"], .670104)
            self.assertEqual(row["memory_current_bytes"], 19963904)
            self.assertNotIn("io_read_bytes", row)
            receipt["resource_evidence"]["io_complete"] = True
            (directory / "receipt.json").write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "resource coverage differs"):
                cloud.summarize_case(directory)
            receipt["resource_evidence"]["io_complete"] = False
            resources["processes"][0]["cpu_seconds"] = 5
            path.write_text(json.dumps(resources))
            receipt["resource_evidence"]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
            (directory / "receipt.json").write_text(json.dumps(receipt))
            with self.assertRaisesRegex(ValueError, "cannot be reproduced"):
                cloud.summarize_case(directory)

    def test_completed_requested_profile_requires_real_measurement_samples(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "result").mkdir()
            job = {"backend": "native", "diagnostics": {"write_profile_limit": 16}}
            with self.assertRaisesRegex(ValueError, "artifact is missing"):
                cloud.admit_write_diagnostics(directory, job, completed=True)
            profile = {"schema_version": 1, "backend": "native", "phase": "measurement",
                "selection": {"requested_limit": 16, "observed_samples": 0},
                "phase_attempted": True, "runtime_enabled": False, "profile": {}, "error": None}
            path = directory / "result/write-diagnostics.json"
            path.write_text(json.dumps(profile))
            with self.assertRaisesRegex(ValueError, "real measurement samples"):
                cloud.admit_write_diagnostics(directory, job, completed=True)
            profile["phase"] = "warmup"
            path.write_text(json.dumps(profile))
            with self.assertRaisesRegex(ValueError, "phase"):
                cloud.admit_write_diagnostics(directory, job, completed=False)

    def test_live_nvme_write_diagnostics_require_completed_consistent_io(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "result").mkdir()
            path = directory / "result/write-diagnostics.json"
            job = {"backend": "tidehunter_nvme_rdma", "nvmeof_route": "live",
                   "diagnostics": {"write_profile_limit": 2}}
            fields = json.loads((Path(__file__).parent / "observability" /
                                 "live_nvmeof_write_profile_fields.json").read_text())
            def evidence():
                return {"schema_version": 1, "backend": "tidehunter_live_nvmeof",
                        "phase": "measurement", "phase_attempted": True, "measurement_drained": True,
                        "runtime_enabled": True, "runtime_observation_mode": "live_nvmeof_phase_counters",
                        "selection": {"requested_limit": 2, "observed_samples": 3,
                                      "selection_policy": "measurement window", "phase_exclusions": ["warmup"]},
                        "clock_scope": "client-side", "overlap_semantics": "independent overlapping clocks",
                        "unsupported_stages": [], "error": None,
                        "profile": {"runtime_observation_mode": "live_nvmeof_phase_counters",
                                    "scope": "measurement_nvme_io_cumulative_delta", "requested_limit": 2,
                                    "selected_operations": 3,
                                    "finalization_error": None, "stages": {"live_nvmeof":
                                        dict.fromkeys(fields, 0) | {
                                            "completed_write_ops": 3, "completed_write_bytes": 12288,
                                            "queue_ns": 600, "queue_samples": 3,
                                            "lease_reserve_ns": 600, "lease_namespace_sync_ns": 800,
                                            "lease_publish_ns": 1000, "lease_profile_samples": 2,
                                            "adopt_owner_ns": 900, "adopt_close_scan_ns": 600,
                                            "adopt_profile_samples": 3, "adopt_close_scan_bytes": 4096}}}}
            value = evidence()
            path.write_text(json.dumps(value))
            admitted = cloud.admit_write_diagnostics(directory, job, completed=True)
            self.assertEqual(admitted["observed"], value)
            row = {"case_id": "case", "write_diagnostics": admitted}
            clocks = {clock["stage"]: clock for clock in cloud.write_diagnostic_summary(row)}
            self.assertEqual(clocks["queue"]["mean_ns"], 200)
            self.assertEqual(clocks["queue"]["scope"], "measurement_nvme_io_cumulative_delta")
            self.assertIsNone(clocks["cq"]["mean_ns"])
            self.assertEqual(clocks["lease_reserve"]["mean_ns"], 300)
            self.assertEqual(clocks["lease_namespace_sync"]["mean_ns"], 400)
            self.assertEqual(clocks["lease_publish"]["mean_ns"], 500)
            self.assertEqual(clocks["adopt_owner"]["mean_ns"], 300)
            self.assertEqual(clocks["adopt_close_scan"]["mean_ns"], 200)
            self.assertIn("measurement_nvme_io_cumulative_delta", "\n".join(cloud.write_diagnostic_report([row])))
            bad = []
            value = evidence()
            value["runtime_enabled"] = False
            value["selection"]["observed_samples"] = 0
            value["profile"]["selected_operations"] = 0
            value["profile"]["stages"]["live_nvmeof"]["completed_write_ops"] = 0
            bad.append(value)
            value = evidence()
            value["profile"] = None
            bad.append(value)
            value = evidence()
            value["profile"]["selected_operations"] = 4
            bad.append(value)
            value = evidence()
            value["profile"]["stages"]["live_nvmeof"]["completed_write_ops"] = 4
            bad.append(value)
            value = evidence()
            value["profile"]["stages"]["live_nvmeof"]["errors"] = 1
            bad.append(value)
            value = evidence()
            value["error"] = "counter reset"
            bad.append(value)
            value = evidence()
            value["runtime_observation_mode"] = "dynamically_armed_remote_append_connection_profiles"
            bad.append(value)
            value = evidence()
            value["selection"]["requested_limit"] = True
            bad.append(value)
            value = evidence()
            value["phase"] = "warmup"
            bad.append(value)
            value = evidence()
            value["backend"] = "tidehunter_tcp"
            bad.append(value)
            value = evidence()
            del value["measurement_drained"]
            bad.append(value)
            for value in bad:
                with self.subTest(value=value):
                    path.write_text(json.dumps(value))
                    with self.assertRaises(ValueError):
                        cloud.admit_write_diagnostics(directory, job, completed=True)

    def test_write_stage_means_keep_distinct_populations(self):
        evidence = {"phase_attempted": True, "runtime_enabled": True, "error": None,
                    "selection": {"observed_samples": 99}, "profile": {"stages": {
                        "write_profile_client_exchange_ns": 1000,
                        "write_profile_client_requests": 2,
                        "write_profile_storage_persist_wal_file_ns": 900,
                        "write_profile_storage_file_persist_calls": 3},
                        "coordinator_interval": {"stages": {
                            "write_storage_wait_ns": 800}}}}
        def summarize():
            return {item["stage"]: item for item in cloud.write_diagnostic_summary(
                {"write_diagnostics": {"observed": evidence}})}
        clocks = summarize()
        self.assertEqual(clocks["client_exchange"]["mean_ns"], 500)
        self.assertEqual(clocks["storage_persist_wal_file"]["mean_ns"], 300)
        # The interval clock keeps its own sum and never invents a call mean.
        self.assertEqual(clocks["write_completion_wait"]["sum_ns"], 800)
        self.assertIsNone(clocks["write_completion_wait"]["mean_ns"])
        # A connection finalization error does not invalidate the independent boundary.
        evidence["error"] = "connection profile capture failed"
        clocks = summarize()
        self.assertIsNone(clocks["client_exchange"]["mean_ns"])
        self.assertTrue(clocks["write_completion_wait"]["available"])

    def test_write_summary_uses_pre_gate_boundary_without_relabeling_fallback(self):
        evidence = {"phase_attempted": True, "profile": {"coordinator_interval": {"stages": {
            "write_storage_wait_ns": 900}}},
            "pre_completion_gate": {"available": True, "stages": {
                "write_storage_wait_ns": 200}}}
        row = {"write_diagnostics": {"observed": evidence}}
        clock = cloud.write_diagnostic_summary(row)[0]
        self.assertEqual(clock["sum_ns"], 200)
        self.assertEqual(clock["scope"], "coordinator_arm_through_pre_completion_gate")
        evidence["pre_completion_gate"] = {"available": False, "reason": "missing"}
        clock = cloud.write_diagnostic_summary(row)[0]
        self.assertEqual(clock["sum_ns"], 900)
        self.assertEqual(clock["scope"], "coordinator_arm_through_post_gate")

    def test_incomplete_measurement_does_not_publish_boundary_clocks(self):
        evidence = {"phase_attempted": True, "measurement_drained": False,
                    "pre_completion_gate": {"available": True, "stages": {
                        "write_storage_wait_ns": 200}}}
        clock = cloud.write_diagnostic_summary({"write_diagnostics": {"observed": evidence}})[0]
        self.assertFalse(clock["available"])
        self.assertIsNone(clock["mean_ns"])
        del evidence["measurement_drained"]
        clock = cloud.write_diagnostic_summary({"write_diagnostics": {"observed": evidence}})[0]
        self.assertTrue(clock["available"])
        self.assertEqual(clock["sum_ns"], 200)

    def test_write_completion_wait_has_no_invented_call_mean(self):
        row = {"write_diagnostics": {"observed": {
            "phase_attempted": True, "pre_completion_gate": {"available": True,
                "stages": {"write_storage_wait_ns": 1234}}}}}
        clock = cloud.write_diagnostic_summary(row)[0]
        self.assertEqual(clock["sum_ns"], 1234)
        self.assertIsNone(clock["count"])
        self.assertIsNone(clock["mean_ns"])
        del row["write_diagnostics"]["observed"]["pre_completion_gate"]["stages"]["write_storage_wait_ns"]
        self.assertEqual(cloud.write_diagnostic_summary(row), [])

    def test_write_stage_missing_and_unavailable_is_not_zero(self):
        for total, count in ((None, 2), (0, None), (0, 0), (-1, 2), (1, True)):
            with self.subTest(total=total, count=count):
                row = {"write_diagnostics": {"observed": {
                    "phase_attempted": True, "runtime_enabled": True, "error": None,
                    "selection": {"observed_samples": 2},
                    "profile": {"stages": {"write_profile_client_exchange_ns": total,
                        "write_profile_client_requests": count}}}}}
                result = cloud.write_diagnostic_summary(row)[0]
                self.assertFalse(result["available"])
                self.assertIsNone(result["mean_ns"])

    def test_requested_read_profile_limit_serves_config_and_admission(self):
        # One resolver: a probe states its limit as `read_profile`, the specs use
        # `diagnostics`, and both the run config and the artifact admission read it.
        self.assertEqual(cloud.requested_read_profile_limit({"read_profile": 4096}), 4096)
        self.assertEqual(cloud.requested_read_profile_limit({"read_profile": "off",
                                                             "diagnostics": {"read_profile_limit": 8}}), 0)
        self.assertEqual(cloud.requested_read_profile_limit({"diagnostics": {"read_profile_limit": 8}}), 8)
        self.assertEqual(cloud.requested_read_profile_limit({}), 0)
        for bad in ("on", 0, True, 65537):
            with self.subTest(value=bad), self.assertRaisesRegex(ValueError, "read_profile"):
                cloud.requested_read_profile_limit({"read_profile": bad})
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "result").mkdir()
            diagnostic = self.diagnostic_job()
            config = cloud.make_run_config(diagnostic, directory, {"path": str(directory)}, None)
            self.assertEqual(config["diagnostics"]["read_profile_limit"], 4096)
            profile = self.read_profile_artifact(4096)
            (directory / "result/read-diagnostics.json").write_text(json.dumps(profile))
            binding = cloud.admit_read_diagnostics(directory, diagnostic, completed=True)
            self.assertEqual(binding["observed"]["selection"]["requested_limit"], 4096)
            # The artifact must state the same executed limit the job plans.
            (directory / "result/read-diagnostics.json").write_text(
                json.dumps(self.read_profile_artifact(0)))
            with self.assertRaisesRegex(ValueError, "requested limit differs"):
                cloud.admit_read_diagnostics(directory, diagnostic, completed=True)

    def diagnostic_job(self):
        import sys as _sys
        root = Path(__file__).resolve().parents[2]
        for path in (root / 'experiments/gcp-rdma', root / 'experiments/kv-comparison'):
            if str(path) not in _sys.path:
                _sys.path.insert(0, str(path))
        import manual_campaign
        return next(job for job in manual_campaign._reviewed_jobs(manual_campaign.two_tier_spec())
                    if job.get('diagnostic') == 'read_profile' and job['concurrency'] == 1)

    def read_profile_artifact(self, requested):
        return {"schema_version": 1, "backend": cloud.diagnostic_backend(
                    self.diagnostic_job()), "phase": "measurement",
                "phase_attempted": True, "runtime_enabled": True,
                "runtime_observation_mode": "bounded_remote_read_requests",
                "selection": {"requested_limit": requested, "selected_operations": 1,
                              "completed_operations": 1, "selection_policy": "first",
                              "phase_exclusions": ["warmup"]},
                "clock_scope": "process monotonic", "overlap_semantics": "nested",
                "unsupported_stages": [], "profile": {"stages": {
                    "server_async": {"available": True, "sum_ns": 10, "count": 2, "max_ns": 8,
                                     "unavailable_reason": None},
                    "server_nowait": {"available": False, "sum_ns": None, "count": 0,
                                      "max_ns": None, "unavailable_reason": "no samples"}},
                    "counters": {}, "owners": {"3": {"stages": {
                        "server_async": {"available": True, "sum_ns": 8, "count": 1,
                                         "max_ns": 8, "unavailable_reason": None}},
                        "counters": {}}}}, "error": None}

    def test_read_diagnostics_admission_checks_runtime_and_integrity(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "result").mkdir()
            job = {"backend": "tidehunter_tcp", "diagnostics": {"read_profile_limit": 16}}
            with self.assertRaisesRegex(ValueError, "artifact is missing"):
                cloud.admit_read_diagnostics(directory, job, completed=True)
            profile = {"schema_version": 1, "backend": "tidehunter_tcp", "phase": "measurement",
                       "phase_attempted": True, "runtime_enabled": True,
                       "runtime_observation_mode": "sampled_prefix",
                       "selection": {"requested_limit": 16, "selected_operations": 1,
                                     "completed_operations": 1, "selection_policy": "first",
                                     "phase_exclusions": ["warmup"]},
                       "clock_scope": "process monotonic", "overlap_semantics": "nested",
                       "unsupported_stages": [], "profile": {"stages": {
                           "server_async": {"available": True, "sum_ns": 10, "count": 2, "max_ns": 8,
                                            "unavailable_reason": None},
                           "server_nowait": {"available": False, "sum_ns": None, "count": 0,
                                             "max_ns": None, "unavailable_reason": "no samples"}},
                           "counters": {}, "owners": {"3": {"stages": {
                               "server_async": {"available": True, "sum_ns": 8, "count": 1,
                                                "max_ns": 8, "unavailable_reason": None}},
                               "counters": {}}}}, "error": None}
            path = directory / "result/read-diagnostics.json"
            path.write_text(json.dumps(profile))
            binding = cloud.admit_read_diagnostics(directory, job, completed=True)
            self.assertEqual(binding["observed"], profile)
            self.assertEqual(binding["sha256"], hashlib.sha256(path.read_bytes()).hexdigest())
            text = "\n".join(cloud.read_diagnostic_report([{"case_id": "case", "job": {
                "cohort": "read_stage_diagnostics", "diagnostic_source_cohort": "owner_cache_configured"},
                "read_diagnostics": binding}]))
            self.assertIn("| case | owner_cache_configured | owner | aggregate | server_async | 2 | 10 | 5.000 | 8 |", text)
            self.assertIn("| case | owner_cache_configured | owner | aggregate | server_nowait | — | — | — | — |", text)
            self.assertIn("| case | owner_cache_configured | owner | 3 | server_async | 1 | 8 | 8.000 | 8 |", text)
            self.assertNotIn("p99", text)
            for change in ({"runtime_enabled": False}, {"error": "failed"}, {"phase": "warmup"}):
                path.write_text(json.dumps(profile | change))
                with self.assertRaises(ValueError):
                    cloud.admit_read_diagnostics(directory, job, completed=True)
            invalid = profile | {"selection": profile["selection"] | {"completed_operations": 2}}
            path.write_text(json.dumps(invalid))
            with self.assertRaises(ValueError):
                cloud.admit_read_diagnostics(directory, job, completed=True)

    def test_failed_partial_cell_preserves_timeout_denominator_and_observed_quantiles(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.failure_fixture(root)
            value = cloud.report(root)
            self.assertFalse(value["complete"])
            self.assertEqual(value["planned_repeats"], [0])
            self.assertEqual(value["planned_independent_repetitions"], 1)
            self.assertEqual(value["repetition_mode"], "single")
            row = value["cases"][0]
            self.assertEqual(row["status"], "failed")
            metrics = row["metrics"]
            self.assertEqual((metrics["offered_calls"], metrics["success_calls"], metrics["unsuccessful_calls"]), (3, 2, 1))
            self.assertEqual(metrics["success_fraction"], 2 / 3)
            self.assertEqual(metrics["planned_measurement_calls"], 4)
            self.assertFalse(metrics["measurement_rows_complete"])
            populations = {item["outcome"]: item for item in metrics["populations"]}
            self.assertEqual(populations["ok"]["api_ns"]["p50"], 40)
            self.assertEqual(populations["timeout"]["count"], 1)
            self.assertEqual(populations["ok"]["api_mean_ns"], 50)
            self.assertEqual(populations["ok"]["api_stddev_ns"], 10)
            self.assertEqual(populations["ok"]["response_mean_ns"], 65)
            self.assertEqual(populations["ok"]["response_stddev_ns"], 15)
            self.assertEqual(populations["ok"]["scheduling_mean_ns"], 15)
            self.assertEqual(populations["ok"]["scheduling_stddev_ns"], 5)
            with (root / "comparison.csv").open() as stream:
                output = {item["outcome"]: item for item in csv.DictReader(stream)}
            self.assertEqual(output["timeout"]["status"], "failed")
            self.assertEqual(output["timeout"]["unsuccessful_calls"], "1")
            self.assertEqual(output["ok"]["response_mean_us"], "0.065")
            self.assertEqual(output["ok"]["response_stddev_us"], "0.015")
            self.assertEqual(output["ok"]["scheduling_mean_us"], "0.015")
            self.assertEqual(output["ok"]["scheduling_stddev_us"], "0.005")
            self.assertEqual(output["ok"]["planned_independent_repetitions"], "1")
            self.assertEqual(output["ok"]["repetition_mode"], "single")
            self.assertEqual(output["ok"]["timing_stddev_scope"], "within_case_population")

    def test_pure_read_rows_are_labelled_tier_independent(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.failure_fixture(root)
            row = cloud.summarize_case(directory)
            row["job"]["backend"] = "tidehunter_nvme_rdma"
            row["job"]["durability_tier"] = "native"
            row["job"]["read_tier_independent"] = True
            row["backend"] = {"acknowledgement": "observed"}
            self.assertEqual(cloud.reported_durability_tier(row["job"]),
                             cloud.READ_TIER_INDEPENDENT)
            cloud.write_csv_report(root, [row])
            with (root / "comparison.csv").open() as stream:
                exported = list(csv.DictReader(stream))
            self.assertTrue(exported)
            for item in exported:
                self.assertEqual(item["durability_tier"], "read-path-tier-independent")
            row["job"]["read_tier_independent"] = False
            self.assertEqual(cloud.reported_durability_tier(row["job"]), "native")

    def test_csv_retains_actual_acknowledgement_roles_and_configuration(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, _ = self.failure_fixture(root)
            row = cloud.summarize_case(directory)
            row["backend"] = {"name": "valkey_tcp", "acknowledgement": "observed AOF always",
                "consistency": "primary TCP", "replication_factor": 1,
                "measurement_boundary": "application API; memory-resident GET",
                "get_many_strategy": "ordered bounded per-key GET", "batch_atomicity": "unsupported",
                "topology": {"primary_count": 5, "replica_count": 0},
                "configuration": {"appendfsync": "always", "maxmemory-policy": "noeviction"}}
            row["resource_evidence"] = {"observed": {"processes": [{"process_role": "valkey0", "cpu_seconds": 1.25}]}}
            cloud.write_csv_report(root, [row])
            with (root / "comparison.csv").open() as stream:
                exported = list(csv.DictReader(stream))
            for item in exported:
                self.assertEqual(item["acknowledgement"], row["backend"]["acknowledgement"])
                self.assertEqual(item["batch_atomicity"], "unsupported")
                self.assertEqual(json.loads(item["observed_topology"]), row["backend"]["topology"])
                self.assertEqual(json.loads(item["effective_configuration"]), row["backend"]["configuration"])
                self.assertEqual(json.loads(item["resource_evidence"]), row["resource_evidence"])

    def test_csv_exports_selected_external_ack_contract_without_changing_jobs(self):
        for backend in ("valkey_tcp", "valkey_rdma", "kvrocks"):
            contracts = ("synced", "periodic_sync", "os_buffered") if backend != "kvrocks" else ("synced", "page_cache")
            for contract in contracts:
                with self.subTest(backend=backend, contract=contract), tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    directory, _ = self.failure_fixture(root)
                    row = cloud.summarize_case(directory)
                    row["job"]["backend"] = backend
                    if contract != "synced":
                        row["job"]["ack_contract"] = contract
                    row["backend"] = {"acknowledgement": "observed strict boundary"}
                    if contract != "synced":
                        row["backend"]["configuration"] = {"ack_contract": contract}
                    original = copy.deepcopy(row["job"])
                    cloud.write_csv_report(root, [row])
                    with (root / "comparison.csv").open() as stream:
                        exported = list(csv.DictReader(stream))
                    self.assertTrue(exported)
                    for item in exported:
                        self.assertEqual(item["ack_contract"], contract)
                        self.assertEqual(item["acknowledgement"], row["backend"]["acknowledgement"])
                    self.assertEqual(row["job"], original)

    def test_run_config_binds_only_explicit_nondefault_ack_contract(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, receipt = self.failure_fixture(Path(temporary))
            for kind, contract in (("valkey_tcp", "synced"), ("valkey_tcp", "periodic_sync"),
                                   ("valkey_rdma", "os_buffered"), ("kvrocks", "page_cache")):
                job = dict(receipt["job"], backend=kind)
                if contract != "synced":
                    job["ack_contract"] = contract
                original = copy.deepcopy(job)
                config = cloud.make_run_config(job, directory, {}, None)
                self.assertEqual(config["backend"]["options"].get("ack_contract", "synced"), contract)
                self.assertEqual("ack_contract" in config["backend"]["options"], contract != "synced")
                self.assertEqual(job, original)
                different = "periodic_sync" if kind.startswith("valkey") and contract == "synced" else "synced"
                with self.assertRaisesRegex(ValueError, "ack_contract"):
                    cloud.make_run_config(job, directory, {"ack_contract": different}, None)

    def test_case_summary_requires_reported_and_executed_ack_contract_match(self):
        cases = (("periodic_sync", None, "periodic_sync", False),
                 ("synced", "periodic_sync", "synced", False),
                 ("periodic_sync", "periodic_sync", None, False),
                 ("periodic_sync", "periodic_sync", "periodic_sync", True),
                 ("os_buffered", "os_buffered", "os_buffered", True),
                 ("page_cache", "page_cache", "page_cache", True))
        for selected, reported, executed, admitted in cases:
            with self.subTest(selected=selected, reported=reported, executed=executed), tempfile.TemporaryDirectory() as temporary:
                directory, receipt = self.failure_fixture(Path(temporary))
                kind = "kvrocks" if selected == "page_cache" else "valkey_tcp"
                receipt["job"].update(backend=kind, ack_contract=selected)
                config = json.loads((directory / "config.json").read_text())
                config["backend"] = {"kind": kind, "options": {}}
                if executed is not None:
                    config["backend"]["options"]["ack_contract"] = executed
                for filename in ("config.json", "normalized-config.json"):
                    (directory / filename).write_text(json.dumps(config))
                for filename, field in (("manifest.json", "backend_info"), ("summary.json", "backend")):
                    path = directory / "result" / filename
                    data = json.loads(path.read_text())
                    data[field]["name"] = kind
                    data[field]["configuration"] = {} if reported is None else {"ack_contract": reported}
                    if filename == "manifest.json":
                        data["run"]["config"] = config
                    path.write_text(json.dumps(data))
                    receipt["artifacts_sha256"][filename] = hashlib.sha256(path.read_bytes()).hexdigest()
                (directory / "receipt.json").write_text(json.dumps(receipt))
                if admitted:
                    self.assertEqual(cloud.summarize_case(directory)["ack_contract"], reported)
                else:
                    with self.assertRaisesRegex(ValueError, "ack_contract"):
                        cloud.summarize_case(directory)

    def test_undispatched_rejection_retains_response_statistics_without_api_clocks(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory, receipt = self.failure_fixture(Path(temporary))
            samples = directory / "result/samples.csv"
            with samples.open() as stream:
                fields = csv.DictReader(stream).fieldnames
            with samples.open("a", newline="") as stream:
                csv.DictWriter(stream, fieldnames=fields).writerow({
                    "phase": "measurement", "operation": "get", "outcome": "rejected",
                    "scheduled_ns": 400, "dispatched_ns": 0, "dispatch_observed": "false",
                    "completed_ns": 430, "api_ns": 0, "response_ns": 30, "scheduling_ns": 0,
                    "logical_keys": 1, "bytes": 0, "error_kind": "capacity"})
            receipt["artifacts_sha256"]["samples.csv"] = hashlib.sha256(samples.read_bytes()).hexdigest()
            (directory / "receipt.json").write_text(json.dumps(receipt))
            row = cloud.summarize_case(directory)
            rejected = next(item for item in row["metrics"]["populations"] if item["outcome"] == "rejected")
            self.assertEqual(rejected["response_ns"]["sample_count"], 1)
            self.assertEqual(rejected["response_mean_ns"], 30)
            self.assertEqual(rejected["response_stddev_ns"], 0)
            for kind in ("api", "scheduling"):
                self.assertEqual(rejected[kind + "_ns"]["sample_count"], 0)
                for stat in ("mean", "min", "stddev"):
                    self.assertIsNone(rejected[kind + "_" + stat + "_ns"])

    def test_unvalidated_failure_never_becomes_a_performance_observation(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory, receipt = self.failure_fixture(root)
            receipt["raw_artifacts_validated"] = False
            (directory / "receipt.json").write_text(json.dumps(receipt))
            # A timed-out client can finish writing after receipt admission failed.
            # Those late artifacts are preserved, not promoted into observations.
            late = directory / "result" / "measurement-read-evidence.json"
            late.write_text(json.dumps({
                "schema_version": 1, "scope": "measurement_boundary",
                "measurement_attempted": True, "measurement_drained": False,
                "start": None, "end": None, "deltas": {"available": False}}))
            original_receipt = (directory / "receipt.json").read_bytes()
            row = cloud.summarize_case(directory)
            self.assertNotIn("metrics", row)
            self.assertEqual(row["status"], "failed")
            self.assertEqual((directory / "receipt.json").read_bytes(), original_receipt)
            receipt["status"] = "completed"
            (directory / "receipt.json").write_text(json.dumps(receipt))
            with self.assertRaises(ValueError):
                cloud.summarize_case(directory)

    def test_common_operation_order_is_identical_across_backends(self):
        spec = json.loads(Path(cloud.__file__).with_name("cloud-campaign.json").read_text())
        jobs = cloud.make_matrix(spec)
        for repeat in range(spec["repeats"]):
            expected = None
            for backend in cloud.BACKENDS:
                block = [job for job in jobs if job["repeat"] == repeat and job["backend"] == backend]
                common = [(job["profile"], job["value_size"], job["offered_ops_per_second"])
                          for job in block if job["cohort"] == "primary_rf1"]
                if expected is None:
                    expected = common
                self.assertEqual(common, expected)
                for job in block:
                    config = cloud.make_run_config(job, Path("/tmp/owned-case"), {}, None)
                    self.assertLessEqual(len(config["namespace"].encode()), 64)


class KernelProbeReportTests(unittest.TestCase):
    """A completed fabric probe is standalone evidence, not a KV sample case."""

    fixture = Path(__file__).resolve().parents[1] / "gcp-rdma" / "fixtures" / "diag1-kernel-cells.json"

    def jobs(self):
        # The fair matrix is the source of truth for the probe job shape.
        return json.loads(self.fixture.read_text())["jobs"]

    def case(self, root, job):
        directory = root / "cases" / job["case_id"]
        directory.mkdir(parents=True)
        phase = directory / "phase_timing.json"
        # The controller times the floor target prewrite as its own phase span.
        spans = ([{"operation": "prewrite", "host_index": 0, "monotonic_start_ns": 1, "monotonic_end_ns": 2,
                   "status": "completed"}] if job["case_kind"] == "nvmeof_floor" else [])
        phase.write_text(json.dumps({"schema_version": 1, "case_id": job["case_id"], "spans": spans}))
        receipt = {"job": job, "status": "completed", "raw_artifacts_validated": False,
                   "artifacts_sha256": {}, "measurement_evidence": {}, "counter_evidence": {},
                   "phase_timing": {"path": phase.name,
                                    "sha256": hashlib.sha256(phase.read_bytes()).hexdigest()}}
        if job["case_kind"] == "nvmeof_floor":
            workload = job["workload"]
            path = directory / "nvmeof_floor_result.json"
            path.write_text(json.dumps({
                "schema": 1, "case_id": job["case_id"], "kind": "nvmeof_floor",
                "owner_index": job["owner_index"], "io_mode": job["io_mode"],
                "queue_geometry": job["queue_geometry"], "workload": workload,
                "points": [{"queue_depth": depth, "pattern": workload["rw"], "iops": 1000.0,
                            "total_ios": 1000, "mean_ns": 80000.0, "p50_ns": 78000.0,
                            "p90_ns": 90000.0, "p99_ns": 120000.0, "p999_ns": 200000.0,
                            "min_ns": 60000, "max_ns": 300000,
                            "runtime_s": workload["runtime_s"]}
                           for depth in workload["iodepth"]],
                "target_page_cache": "buffered_file_page_cache"}))
            key = "nvmeof_floor_result"
        else:
            path = directory / "trace_result.json"
            path.write_text(json.dumps({
                "schema": 1, "case_id": job["case_id"], "kind": "nvmeof_stage_trace",
                "owner_index": job["owner_index"], "io_mode": job["io_mode"],
                "queue_geometry": job["queue_geometry"], "workload": job["workload"],
                "parsed": {"coordinator": {"host": {"count": 1}, "target": {"count": 0}},
                           "owner": {"host": {"count": 0}, "target": {"count": 1}}},
                "raw_files": {}}))
            key = "trace_result"
        receipt[key] = {"path": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        (directory / "receipt.json").write_text(json.dumps(receipt))
        return directory

    def test_completed_kernel_probes_report_without_kv_samples(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            jobs = self.jobs()
            self.assertEqual({job["case_kind"] for job in jobs},
                             {"nvmeof_floor", "nvmeof_stage_trace"})
            for job in jobs:
                self.case(root, job)
            (root / "matrix.json").write_text(json.dumps(
                {"spec": {"mode": "fair", "selection": "fair_diag1_mem_1"}, "jobs": jobs}))
            report = cloud.report(root)
            self.assertTrue(report["complete"])
            self.assertEqual(len(report["cases"]), len(jobs))
            self.assertEqual({row["status"] for row in report["cases"]}, {"completed"})
            self.assertEqual({row["metrics_unavailable"] for row in report["cases"]},
                             {"standalone evidence; no KV samples"})
            with (root / "comparison.csv").open(newline="") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual({row["case_kind"] for row in rows},
                             {"nvmeof_floor", "nvmeof_stage_trace"})
            for job in jobs:
                self.assertFalse((root / "cases" / job["case_id"] / "result").exists())

    def test_a_kv_case_still_requires_its_device_counters(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            phase = root / "phase_timing.json"
            phase.write_text(json.dumps({"schema_version": 1, "case_id": "kv-1", "spans": []}))
            receipt = {"phase_timing": {"path": phase.name,
                                        "sha256": hashlib.sha256(phase.read_bytes()).hexdigest()}}
            with self.assertRaisesRegex(ValueError, "completed case lacks requested device_counters"):
                analyze.admit_focused_artifacts(
                    root, {"case_kind": "live_read", "case_id": "kv-1", "device_counters": True},
                    receipt, completed=True)


if __name__ == "__main__":
    unittest.main()


class CapacityStepTests(unittest.TestCase):
    """An unsustained ladder step is a result; only errors and bad evidence fail."""

    verdict = {"operation": "read", "offered_operations": 16_000_000,
               "completed_terminal_operations": 10_410_915, "succeeded_operations": 383_892,
               "rejected_arrivals": 5_593_693, "timeouts_or_unknown_mutations": 10_027_023,
               "errors_or_wrong_values": 0,
               "completed_fraction": 10_410_915 / 16_000_000, "sustained": False,
               "reasons": ["completed_fraction_below_99_percent", "rejected_arrivals",
                           "timeouts_or_unknown_outcomes"],
               "rule": "reviewed rule text",
               "series_criterion": "api_p99_at_most_4x_c1"}

    def admitted(self, **changes):
        verdict = {**self.verdict, **changes}
        job = {"capacity_step": {"operation": verdict["operation"]}}
        return cloud.admit_capacity_step(
            job, {"status": "completed", "run": {"capacity_step": verdict}}, completed=True)

    def test_unsustained_timeout_step_is_admitted_with_its_reasons(self):
        admitted = self.admitted()
        self.assertFalse(admitted["sustained"])
        self.assertEqual(admitted["reasons"], self.verdict["reasons"])
        self.assertEqual(admitted["timeouts_or_unknown_mutations"], 10_027_023)
        self.assertEqual(admitted["scope"],
                         "measured window only; an unsustained step is the ladder's result")

    def test_error_outcome_in_a_ladder_step_still_fails(self):
        with self.assertRaisesRegex(ValueError, "error/wrong-value"):
            self.admitted(errors_or_wrong_values=1,
                          reasons=self.verdict["reasons"] + ["error_or_wrong_value_outcomes"])

    def test_non_ladder_cells_have_no_step_verdict(self):
        self.assertIsNone(cloud.admit_capacity_step({}, {"status": "completed", "run": {}},
                                                    completed=True))
        with self.assertRaisesRegex(ValueError, "without a planned step"):
            cloud.admit_capacity_step({}, {"status": "completed",
                                           "run": {"capacity_step": self.verdict}},
                                      completed=True)

    def test_completed_ladder_step_without_its_verdict_is_refused(self):
        job = {"capacity_step": {"operation": "read"}}
        with self.assertRaisesRegex(ValueError, "lacks its recorded verdict"):
            cloud.admit_capacity_step(job, {"status": "completed", "run": {}}, completed=True)
        self.assertIsNone(cloud.admit_capacity_step(
            job, {"status": "failed", "run": {}}, completed=False))

    def test_verdict_schema_and_reason_consistency_are_enforced(self):
        with self.assertRaisesRegex(ValueError, "verdict and reasons disagree"):
            self.admitted(sustained=True)
        with self.assertRaisesRegex(ValueError, "fraction differs"):
            self.admitted(completed_fraction=0.5)
        with self.assertRaisesRegex(ValueError, "timeouts lack their reason"):
            self.admitted(reasons=["completed_fraction_below_99_percent", "rejected_arrivals"])


class SampleStreamEqualityTests(unittest.TestCase):
    """The single-pass accumulator reports the exact full-list values."""

    def rows(self, count=50_000):
        rows = []
        for index in range(count):
            scheduled = index * 1_000
            api = None
            outcome = "success"
            if index % 997 == 0:
                outcome = "timeout"
                api = 6_000_000
            elif index % 149 == 0:
                outcome = "rejected"
            elif index % 37 == 0:
                api = 3_000_000
            elif index % 11 == 0:
                api = 2_000_000
            else:
                api = 1_000 + (index % 7)  # ties on purpose
            dispatched = api is not None
            rows.append({"phase": "measurement", "operation": "read" if index % 5 else "get_many",
                         "outcome": outcome, "scheduled_ns": scheduled,
                         "dispatched_ns": scheduled + 10 if dispatched else 0,
                         "dispatch_observed": dispatched,
                         "completed_ns": scheduled + (api + 10 if dispatched else 90_000),
                         "api_ns": api, "response_ns": api + 10 if dispatched else 90_000,
                         "scheduling_ns": 10 if dispatched else 0, "logical_keys": 1 + index % 3,
                         "bytes": 8192 if not index % 5 else 0})
        return rows

    def test_aggregate_and_timeline_match_the_full_list_exactly(self):
        rows = self.rows()
        stream = analyze.SampleStream()
        for row in rows:
            stream.add(row)
        self.assertEqual(stream.aggregate(), analyze.aggregate(rows))
        self.assertEqual(stream.timeline(), analyze.measurement_timeline(rows))
        self.assertEqual(stream.offered, len(rows))
        # The population columns feed the same mean/min/pstdev derivation.
        for population in stream.aggregate()["populations"]:
            columns = stream.population_columns(population["operation"], population["outcome"])
            selected = [row for row in rows if row["operation"] == population["operation"]
                        and row["outcome"] == population["outcome"]]
            for kind in ("api", "response", "scheduling"):
                expected = [row[kind + "_ns"] for row in selected
                            if row[kind + "_ns"] is not None]
                self.assertEqual(columns[kind], expected)

    def test_empty_stream_is_refused_like_the_full_list(self):
        with self.assertRaisesRegex(ValueError, "zero measurement samples"):
            analyze.SampleStream().aggregate()
        with self.assertRaises(ValueError):
            analyze.measurement_timeline([])

class TimedExposureEvidenceTests(unittest.TestCase):
    """A slow duration-bound cell exposes its offered window, not a row span."""

    def config(self):
        return {"phases": {"measurement_seconds": 10, "measurement_operations": 3_000_000}}

    def manifest(self, exposure):
        semantics = {"measurement_seconds": 10, "measurement_operations": 3_000_000,
                     "measurement_end": "duration", "measurement_ended_by_duration": True}
        if exposure is not None:
            semantics["measurement_exposure_ns"] = exposure
        return {"raw_samples_complete": True, "run": {"phase_semantics": semantics}}

    def test_slow_cell_with_153_rows_is_admitted_on_its_recorded_exposure(self):
        # The real failure shape: 153 put_batch calls, last one 2.7 s, so the
        # rows span 9.55 s while the runner offered calls for the whole bound.
        planned, complete, bound = cloud.measurement_row_accounting(
            self.config(), self.manifest(10_000_000_000), 153, 9.552069809)
        self.assertIsNone(planned)
        self.assertTrue(complete)
        self.assertEqual(bound["measurement_seconds"], 10)

    def test_recorded_short_window_is_refused(self):
        with self.assertRaisesRegex(ValueError, "shorter than its wall-clock bound"):
            cloud.measurement_row_accounting(
                self.config(), self.manifest(9_000_000_000), 153, 9.552069809)

    def test_archived_shape_without_the_field_keeps_the_row_span_rule(self):
        with self.assertRaisesRegex(ValueError, "shorter than its wall-clock bound"):
            cloud.measurement_row_accounting(
                self.config(), self.manifest(None), 153, 9.552069809)

    def test_malformed_recorded_exposure_is_refused(self):
        for value in (0, -1, "10", 10.5):
            with self.subTest(value=value), \
                    self.assertRaisesRegex(ValueError, "invalid timed measurement exposure"):
                cloud.measurement_row_accounting(
                    self.config(), self.manifest(value), 153, 9.552069809)


class ScopedLiveSubsystemTests(unittest.TestCase):
    scope = "nqn.2026-01.local.tidehunter:db-" + "aa" * 16 + "-p00000000-"
    current = scope + "sub-00000000-0000-0000-0000-000000000001"
    archive = scope + "sub-arch-0000000000000004-s0000"

    def test_current_and_archive_forms_are_scoped_subsystems(self):
        self.assertTrue(cloud.scoped_live_subsystem(self.current, self.scope))
        self.assertTrue(cloud.scoped_live_subsystem(self.archive, self.scope))
        self.assertTrue(cloud.scoped_live_subsystem_current(self.current, self.scope))
        self.assertFalse(cloud.scoped_live_subsystem_current(self.archive, self.scope))

    def test_near_miss_subsystem_names_are_rejected(self):
        wrong_scope = self.scope.replace("aa" * 16, "bb" * 16)
        rejected = [
            self.scope + "sub-arch-0000000000000004-s000",
            self.scope + "sub-arch-0000000000000004-s00000",
            self.scope + "sub-arch-000000000000000-s0000",
            self.scope + "sub-arch-00000000000000004-s0000",
            self.scope + "sub-arch-0000000000000004-s0000x",
            self.scope + "sub-arch-0000000000000004-x0000",
            self.scope + "sub-arch-0000000000000004-s000g",
            self.scope + "sub-arch-0000000000000004-s0000-extra",
            self.scope + "sub-arch-00000000-0000-0000-0000-000000000004-s0000",
            self.scope + "sub-00000000-0000-0000-0000-000000000001-extra",
            self.scope + "sub-00000000-0000-0000-0000-00000000000",
            self.scope + "sub-arb-0000000000000004-s0000",
            self.scope + "arch-0000000000000004-s0000",
            self.scope + "sub-arch-AAAAAAAAAAAAAAAA-s0000",
            self.scope + "sub-arch-0000000000000004-S0000",
            self.current[len(self.scope):],
            self.archive[len(self.scope):],
            wrong_scope + self.current[len(self.scope):],
            wrong_scope + self.archive[len(self.scope):],
            self.current + "/1",
            None,
            7,
        ]
        for value in rejected:
            with self.subTest(value=value):
                self.assertFalse(cloud.scoped_live_subsystem(value, self.scope))
                self.assertFalse(cloud.scoped_live_subsystem_current(value, self.scope))

    def test_live_route_matches_owner_requires_current_only_for_writer_routes(self):
        owner = cloud.effective_live_owner(
            {"host_id": [1] * 16, "address": "10.0.0.1", "service": 4420}, "aa" * 16, 0)
        current = owner["subsystem_scope"] + "sub-00000000-0000-0000-0000-000000000001"
        archive = owner["subsystem_scope"] + "sub-arch-0000000000000004-s0000"
        base = {"transport": "tcp", "address": "10.0.0.1", "service": 4420,
                "host_nqn": owner["host_nqn"], "host_id": owner["host_id"]}
        reader_archive = dict(base, namespace_identity={"nqn": archive})
        writer_current = dict(base, writer={"epoch": 1, "file_index": 0},
                              namespace_identity={"nqn": current})
        writer_archive = dict(base, writer={"epoch": 1, "file_index": 0},
                              namespace_identity={"nqn": archive})
        self.assertTrue(cloud.live_route_matches_owner(reader_archive, owner))
        self.assertTrue(cloud.live_route_matches_owner(writer_current, owner))
        self.assertFalse(cloud.live_route_matches_owner(writer_archive, owner))
