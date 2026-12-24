"""Desktop fair-rehearsal driver: preparation, twin parity, series grouping."""
import json
import os
import tempfile
import unittest
from unittest import mock
from pathlib import Path

import fair_campaign
import fair_rehearsal


class PrepareTests(unittest.TestCase):
    def test_prepare_caps_both_backends_identically(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "rehearsal"
            fair_rehearsal.prepare(root, 1024)
            cells = json.loads((root / "cells.json").read_text())["cells"]
            distributed = json.loads((root / "distributed-jobs.json").read_text())["jobs"]
            native = json.loads((root / "native-jobs.json").read_text())["jobs"]
            self.assertEqual(len(distributed) + len(native), len(cells))
            self.assertEqual(len(cells), len(fair_campaign.matrix("desktop")))
            by_id = {job["case_id"]: job for job in cells}
            pairs = 0
            for job in cells:
                if job.get("case_kind") == "mainnet_replay":
                    self.assertIn(job["backend"], ("tidehunter", "native"))
                    continue
                self.assertLessEqual(job["keys"], 1024)
                for field in ("keys", "value_size", "measurement_operations",
                              "warmup_operations", "batch_size"):
                    self.assertIn(field, job)
                if job.get("fair_role") == "native_twin":
                    source = by_id[job["fair_twin_source"]]
                    for field in ("keys", "value_size", "measurement_operations",
                                  "warmup_operations"):
                        self.assertEqual(job[field], source[field], field)
                    pairs += 1
            self.assertGreater(pairs, 0)


class ValidateTests(unittest.TestCase):
    def cell(self, case_id):
        return {"case_id": case_id, "fair_question": "q1", "fair_label": "x-c1-o1",
                "backend": "native", "owner_count": None, "keys": 8,
                "value_size": 64, "role": "source"}

    def test_merge_drops_rows_the_cell_list_no_longer_holds(self):
        cells = [self.cell("a"), self.cell("b")]
        previous = {"cells": [{"case_id": "a", "status": "pass"},
                              {"case_id": "stale", "status": "pass"}]}
        rows = [{"case_id": "b", "status": "pass"}]
        merged = fair_rehearsal.merge_rows(previous, rows, cells, {"b"})
        self.assertEqual([row["case_id"] for row in merged], ["a", "b"])

    def test_a_full_validate_refuses_to_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fair_rehearsal.dump_json(root / "cells.json", {"cells": []})
            fair_rehearsal.dump_json(root / "validation.json", {"cells": [], "series": {}})
            with self.assertRaisesRegex(ValueError, "--replace"):
                fair_rehearsal.validate(root)

    def test_a_chunk_sampled_before_anon_evidence_is_not_a_violation(self):
        memory = {"tag-memory": {"containers": {
            "reh-tag-coordinator": {"limit_bytes": 4 * 1024**3,
                                    "oom_kill": 0,
                                    "peak_bytes": 4 * 1024**3}}}}
        self.assertEqual(fair_rehearsal.memory_violations(memory), {})
        memory["tag-memory"]["containers"]["reh-tag-coordinator"]["peak_anon_bytes"] = 5 * 1024**3
        self.assertEqual(
            fair_rehearsal.memory_violations(memory),
            {"tag-memory": ["reh-tag-coordinator"]})
        memory["tag-memory"]["containers"]["reh-tag-coordinator"].update(
            peak_anon_bytes=0, oom_kill=1)
        self.assertEqual(
            fair_rehearsal.memory_violations(memory),
            {"tag-memory": ["reh-tag-coordinator"]})


class CommandTests(unittest.TestCase):
    def test_repeated_only_selects_every_family(self):
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(fair_rehearsal, "run_distributed",
                                   return_value=0) as run:
                code = fair_rehearsal.main([
                    "distributed", "--root", directory, "--binary", "/bin/true",
                    "--libs", "/bin", "--tag", "t1", "--only", "q5", "--only", "q6"])
            self.assertEqual(code, 0)
            self.assertEqual(run.call_args.args[5], ["q5", "q6"])

    def test_a_native_write_cell_needs_its_value_wal_bytes(self):
        job = {"backend": "native", "fair_role": "native_twin", "value_size": 64,
               "measurement_operations": 10, "batch_size": 32, "case_id": "n",
               "mix": {"put": 100, "put_batch": 0}}
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            (case / "result").mkdir()
            fair_rehearsal.dump_json(
                case / "result/measurement-read-evidence.json",
                {"end": {"file_bytes": 4096}})
            evidence = fair_rehearsal.write_evidence(job, case)
        self.assertEqual(evidence["missing"], [])
        self.assertEqual(evidence["space"]["value_wal_file_bytes"], 4096)
        self.assertFalse(evidence["native_wal_evidence"])

    def test_extraction_reuses_an_existing_case_dir_without_a_store(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = root / "store"
            store.mkdir()
            out = root / "distributed"
            (out / "case").mkdir(parents=True)
            (out / "case/trace.txt").write_text("x")
            cases = fair_rehearsal.extract_cases(store, out, {"case"})
        self.assertEqual(cases["case"].name, "case")

    def test_the_driver_work_root_prefers_the_explicit_override(self):
        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.dict(os.environ, {"TH_REHEARSAL_DRIVER_WORK": directory}):
                self.assertEqual(fair_rehearsal.store_root(), Path(directory))

    def test_the_driver_work_root_follows_the_driver_module(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.dict(
                "sys.modules", {"rehearse_kv": mock.Mock(OWNER_WORK="/x/ext4",
                                                         DRIVER_WORK="/x")}):
            self.assertEqual(fair_rehearsal.store_root(), Path("/x/ext4"))
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.dict(
                "sys.modules", {"rehearse_kv": mock.Mock(spec=["DRIVER_WORK"],
                                                         DRIVER_WORK="/x")}):
            self.assertEqual(fair_rehearsal.store_root(), Path("/x"))
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.dict("sys.modules", {"rehearse_kv": mock.Mock(spec=[])}):
            self.assertEqual(fair_rehearsal.store_root(),
                             Path(fair_rehearsal.DRIVER_WORK_DEFAULT))


class WriteEvidenceTests(unittest.TestCase):
    def job(self, backend="tidehunter"):
        return {"backend": backend, "fair_role": "source", "value_size": 64,
                "measurement_operations": 100, "batch_size": 32,
                "mix": {"put": 100, "put_batch": 0}, "case_id": "x"}

    def test_missing_counters_are_reported(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            (case / "result").mkdir()
            fair_rehearsal.dump_json(case / "result/measurement-read-evidence.json",
                                     {"live_nvmeof": {"available": True, "counters": {}}})
            evidence = fair_rehearsal.write_evidence(self.job(), case)
        for name in fair_rehearsal.WRITE_COUNTERS + fair_rehearsal.WRITE_HISTOGRAMS:
            self.assertIn(name, evidence["missing"])

    def test_present_counters_and_histograms_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            (case / "result").mkdir()
            counters = {name: 10 for name in fair_rehearsal.WRITE_COUNTERS}
            counters.update(leased_bytes=6400, leased_frames=10,
                            leased_frame_encoded_bytes=6000,
                            leased_payload_bytes=5000,
                            leased_frame_batches=12,
                            leased_packed_overlapped_writes=0)
            buckets = {name: [0, 5, 5] for name in fair_rehearsal.WRITE_HISTOGRAMS}
            # A pack cell's last-block buckets may be all zero; it still passes.
            buckets["leased_frame_last_block_buckets"] = [0, 0, 0]
            fair_rehearsal.dump_json(
                case / "result/measurement-read-evidence.json",
                {"live_nvmeof": {"available": True, "counters": counters},
                 "live_nvmeof_histograms": {"available": True, "buckets": buckets}})
            evidence = fair_rehearsal.write_evidence(self.job(), case)
        self.assertEqual(evidence["missing"], [])
        self.assertEqual(evidence["space"]["leased_bytes"], 6400)
        self.assertEqual(evidence["space"]["leased_payload_bytes"], 5000)

    def test_a_read_only_cell_has_no_write_evidence(self):
        job = self.job()
        job["mix"] = {"put": 0, "put_batch": 0, "read": 100}
        self.assertIsNone(fair_rehearsal.write_evidence(job, "/nonexistent"))


class ParityTests(unittest.TestCase):
    def config(self, backend):
        return {"backend": {"kind": backend}, "case_id": backend + "-case",
                "namespace": "ns-" + backend, "seed": 1775,
                "dataset": {"keys": 1024, "value_size": 64, "entropy": 1.0},
                "phases": {"measurement_operations": 10},
                "measurement_gate": {"ready_file": backend}}

    def test_only_the_documented_fields_may_differ(self):
        self.assertEqual(fair_rehearsal.config_parity(self.config("tidehunter"),
                                                      self.config("native")), {})
        twin = self.config("native")
        twin["phases"]["measurement_operations"] = 11
        self.assertEqual(fair_rehearsal.config_parity(self.config("tidehunter"), twin),
                         {"phases": {"distributed": {"measurement_operations": 10},
                                     "native": {"measurement_operations": 11}}})


class StoreTests(unittest.TestCase):
    def test_a_failed_checkpoint_is_not_a_completed_case(self):
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            store = work / "store" / "bucket"
            (store / "objects").mkdir(parents=True)
            (store / "objects" / "done").write_text(json.dumps({"status": "completed"}))
            (store / "objects" / "failed").write_text(json.dumps({"status": "failed"}))
            (store / "index.json").write_text(json.dumps({"objects": {
                "p/results/case-checkpoints/pass.tar.gz": {"sha256": "x"},
                "p/results/case-checkpoints/pass.json": {"sha256": "done"},
                "p/results/case-checkpoints/fail.tar.gz": {"sha256": "y"},
                "p/results/case-checkpoints/fail.json": {"sha256": "failed"},
                "p/results/case-checkpoints/probe-qualify.json": {"sha256": "done"},
            }}))
            self.assertEqual(fair_rehearsal.store_completed(work), {"pass"})


class SeriesTests(unittest.TestCase):
    def test_only_closed_loop_cells_form_series(self):
        cells = fair_rehearsal.local_cells(1024)
        groups = fair_rehearsal.series_groups(cells)
        self.assertTrue(groups)
        for key, jobs in groups.items():
            self.assertGreater(len(jobs), 1)
            for job in jobs:
                self.assertFalse(job.get("measurement_seconds"))
                self.assertIsNone(job.get("offered_ops_per_second"))
                self.assertNotEqual(job.get("case_kind"), "mainnet_replay")
                self.assertEqual(job["fair_question"], key[0])
                self.assertEqual(job["backend"], key[1])
                if job.get("fair_role") != "native_twin":
                    self.assertEqual(job.get("owner_count"), key[2])
                self.assertEqual(job["fair_role"], key[3])
            self.assertEqual(len({job["concurrency"] for job in jobs}), len(jobs))


if __name__ == "__main__":
    unittest.main()
