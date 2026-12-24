"""The rehearsal driver fails on every failed check; no case is started."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
import next_fleet_campaign
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import desktop_counter_ab as base
import desktop_next_fleet_rehearsal as rehearsal
import next_fleet_campaign as campaign

KERNEL = {"dmesg_bad": {"BUG:": 0}, "journal_bad": {"BUG:": 0}}


def setUpModule():
    # The run's single-node batch reads are off here: these tests hold the
    # six-window set, whose two arms run the same rows.
    for patch in (mock.patch.object(next_fleet_campaign, "NATIVE_BATCH_READS", False),
                  mock.patch.dict(next_fleet_campaign.NATIVE_FLEET,
                                  {"fills": ((4096, True), (16384, False))}),
                  mock.patch.dict(next_fleet_campaign._CACHE, clear=True)):
        patch.start()
        unittest.addModuleCleanup(patch.stop)


class _Controller:
    stop_error = None

    def __init__(self, work, binary):
        del work, binary

    def stop_tide(self):
        if self.stop_error is not None:
            raise self.stop_error


class DriverTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "fixture").mkdir()
        (self.root / "fixture/SHA256SUMS").write_text("")
        (self.root / "schema").mkdir()
        for name in ("sui-tool", "sui-tool-native"):
            (self.root / name).write_text("")
        self.failing_case = None
        self.without_evidence = None
        self.leftover = False
        self.compared = []
        self.kernels = [KERNEL, KERNEL]
        self.matched = True
        _Controller.stop_error = None

    def _case(self, job, case_dir):
        if job["case_id"] == self.failing_case:
            raise RuntimeError("case failed")
        if job["case_id"] != self.without_evidence:
            case_dir.mkdir(parents=True)
            (case_dir / "receipt.json").write_text("{}")
        arm = "native" if job["backend"] == "native" else "distributed"
        return {"effective_settings": [{"path": "settings.json", "arm": arm}]}

    def _paper(self, controller, job, case_dir, parameters):
        if self.leftover:
            (case_dir.parent / "left").mkdir(parents=True, exist_ok=True)
        return self._case(job, case_dir)

    def _restore(self, job, inputs, data_root):
        del inputs
        return self._case(job, rehearsal._restore_case_dir(data_root, job))

    def _compare(self, native, distributed, profile):
        self.compared.append((Path(native).parent.name, profile))
        return {"matched": self.matched, "profile": profile}

    def run_driver(self, *extra):
        evidence = self.root / f"evidence-{len(list(self.root.glob('evidence-*')))}"
        argv = ["--evidence", str(evidence), "--work", str(self.root / "work"),
                "--fixture", str(self.root / "fixture"),
                "--schema", str(self.root / "schema"),
                "--sui-tool", str(self.root / "sui-tool"),
                "--sui-tool-native", str(self.root / "sui-tool-native"),
                "--epoch", "7", *extra]
        with mock.patch.object(rehearsal, "_run_paper_case", self._paper), \
                mock.patch.object(rehearsal, "_run_restore_case", self._restore), \
                mock.patch.object(rehearsal.matched_settings, "compare_phase_files",
                                  self._compare), \
                mock.patch.object(base, "LocalHarnessController", _Controller), \
                mock.patch.object(base, "_sha256", return_value="0" * 64), \
                mock.patch.object(base, "kernel_summary",
                                  side_effect=[(k, "", "") for k in self.kernels]), \
                mock.patch("builtins.print"):
            code = rehearsal.main(argv)
        return code, json.loads((evidence / "rehearsal.json").read_text())

    def test_one_command_covers_all_six_windows_and_compares_every_pair(self):
        code, document = self.run_driver()
        self.assertEqual((code, document["errors"]), (0, []))
        self.assertTrue(document["complete"])
        self.assertEqual({case["selection"] for case in document["cases"]},
                         set(campaign.SELECTIONS))
        self.assertIn(("REH-SUIRN-r0", rehearsal.SUI_PROFILE), self.compared)
        self.assertEqual(
            sum(profile == rehearsal.REHEARSAL_PROFILE for _, profile in self.compared), 3)
        self.assertFalse((self.root / "work").exists())

    def test_every_failed_check_fails_the_command(self):
        bad_kernel = {"dmesg_bad": {"BUG:": 1}, "journal_bad": {"BUG:": 0}}
        restore = rehearsal.RESTORE_CASE_IDS[campaign.W2]
        paper = rehearsal.rehearsal_jobs()[0]["case_id"]
        faults = {
            "paper case": ("failing_case", paper),
            "restore case": ("failing_case", restore),
            "archive": ("without_evidence", restore),
            "settings": ("matched", False),
            "leftover case state": ("leftover", True),
            "kernel": ("kernels", [KERNEL, bad_kernel]),
        }
        for name, (field, value) in faults.items():
            with self.subTest(name):
                previous = getattr(self, field)
                setattr(self, field, value)
                code, document = self.run_driver()
                setattr(self, field, previous)
                self.assertEqual(code, 1)
                self.assertFalse(document["complete"])
                self.assertTrue(document["errors"])

    def test_failed_owner_stop_fails_the_command(self):
        _Controller.stop_error = RuntimeError("owner still running")
        code, document = self.run_driver()
        self.assertEqual(code, 1)
        self.assertIn("cleanup", [error["case_id"] for error in document["errors"]])

    def test_subset_never_counts_as_a_rehearsal(self):
        code, document = self.run_driver("--only", "SUIR")
        self.assertEqual((code, document["errors"]), (1, []))
        self.assertFalse(document["complete"])
        self.assertEqual(document["case_count"], 2)


class SettingsPairingTest(unittest.TestCase):
    def record(self, backend, rows, **extra):
        return {"kind": "paper", "value_size": 4096, "backend": backend, "archive": "/x",
                "effective_settings": [{"path": f"workloads/{row}/effective-settings.json"}
                                       for row in rows], **extra}

    def test_only_a_named_transport_row_may_lack_a_native_twin(self):
        native = self.record("native", ["read-c1"])
        distributed = self.record("tidehunter_nvme_rdma", ["read-c1", "polled"],
                                  transport_rows=["polled"])
        with mock.patch.object(rehearsal.matched_settings, "compare_phase_files",
                               return_value={"matched": True, "profile": "p"}):
            compared = rehearsal._compare_all_settings([native, distributed])
            self.assertEqual([row["evidence"] for row in compared],
                             ["workloads/read-c1/effective-settings.json"])
            with self.assertRaises(rehearsal.matched_settings.MatchedSettingsError):
                rehearsal._compare_all_settings(
                    [native, {**distributed, "transport_rows": []}])


class PostcheckTest(unittest.TestCase):
    def receipt(self, **changes):
        job = {"case_id": "c", "selection": campaign.W2, "databases": ["a", "b"]}
        receipt = {
            "status": "completed", "kernel_logs": {"new_bad": {}},
            "teardown": {"complete": True},
            "effective_settings": {"opened": ["a", "b"], "databases": ["a.json", "b.json"],
                                   "errors": [], "missing": []},
        }
        receipt.update(changes)
        return job, receipt

    def test_restore_needs_settings_of_every_opened_database_and_a_clean_teardown(self):
        self.assertEqual(rehearsal._postcheck_restore(*self.receipt()),
                         ["effective-settings/a.json", "effective-settings/b.json"])
        for change in (
                {"effective_settings": {"opened": ["a", "b"], "databases": ["a.json"],
                                        "errors": [], "missing": []}},
                {"effective_settings": {"opened": [], "databases": [],
                                        "errors": [], "missing": []}},
                {"teardown": {"complete": False}}, {"teardown": None},
                {"kernel_logs": {"error": "unreadable"}},
                {"kernel_logs": {"new_bad": {"BUG:": 1}}}):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                rehearsal._postcheck_restore(*self.receipt(**change))

    def test_live_counters_are_required_on_measured_rows_only(self):
        job = rehearsal.rehearsal_jobs()[0]
        settings = {"phase_end_index_save": True,
                    "effective_settings": "effective-settings.json"}
        phases = [dict(settings, workload=workload, read_counters={},
                       grant_misses=0, submit_samples=0)
                  for workload in job["paper"]["workloads"]]
        result = {"case_id": job["case_id"], "fill": settings,
                  "reopen": dict(settings, workload={"kind": "reopen"}),
                  "phases": phases}
        receipt = {"status": "completed"}
        with mock.patch.object(rehearsal.paper_campaign, "_paper_phase_rows",
                               return_value=[{"workload": p["workload"]["name"]}
                                             for p in phases]):
            rehearsal._postcheck_result(job, receipt, result)
            del phases[0]["grant_misses"]
            with self.assertRaises(RuntimeError):
                rehearsal._postcheck_result(job, receipt, result)


if __name__ == "__main__":
    unittest.main()
