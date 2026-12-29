#!/usr/bin/env python3
"""Controller ownership/unknown-outcome tests; all clients are local test doubles."""
import base64
import copy
from contextlib import ExitStack
from datetime import datetime, timezone
import hashlib
import importlib.util
import io
import json
import os
import stat
import sys
from pathlib import Path
import tarfile
import tempfile
import threading
import types
import unittest
from unittest.mock import MagicMock, Mock, patch

import cloud_controller as controller

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "nvmeof"))
import manage as nvme_manage  # noqa: E402


def config_fixture():
    run = "th-0123456789abcdef"
    return {"account": controller.ACCOUNT, "bucket": "test-comparison-bucket", "bucket_region": "us-east-1", "prefix": run,
        "source_revision": "a" * 40, "source_sha256": "b" * 64, "binary_sha256": "c" * 64,
        "binary_blake2b512": "d" * 128, "repository_root": "/opt/test-comparison/source",
        "binary": "/opt/test-comparison/runtime/bin/kv-research", "fdb_library_dir": "/opt/test-comparison/runtime/lib",
        "deadline_utc": "2099-01-01T02:00:00Z", "spec": json.loads((HERE / "cloud-campaign.json").read_text()),
        "fleet": {"schema_version": 1, "run_id": run, "region": "us-east-1",
            "data_root": "/mnt/tidehunter-kv-comparison/" + run,
            "coordinator": {"instance_id": "i-00000000000000001", "address": "10.0.0.1"},
            "nodes": [{"index": i, "instance_id": f"i-{i + 2:017x}", "address": f"10.0.0.{i + 2}"} for i in range(5)],
            "server_cpus": 4, "server_memory_mib": 8192, "client_cpus": 4, "client_memory_mib": 8192,
            "replication_factor": 1}}


class DeadlineBoundaryTests(unittest.TestCase):
    def test_whole_second_runtime_boundary(self):
        runtime = controller.Controller.__new__(controller.Controller)
        runtime.clock = lambda: 100
        for remaining in (0.5, 1.0, 1.000001):
            runtime.work_end = 100 + remaining
            with self.subTest(remaining=remaining):
                if remaining < 1:
                    with self.assertRaisesRegex(controller.CampaignTimeLimit, "campaign time limit reached"):
                        runtime.client_runtime_seconds(600)
                else:
                    self.assertEqual(runtime.client_runtime_seconds(600), 1)
        runtime.clock = Mock(side_effect=[100, 101.5])
        runtime.work_end = 102
        self.assertEqual(runtime.client_runtime_seconds(600), 2)
        with self.assertRaises(controller.CampaignTimeLimit):
            runtime.client_runtime_seconds(2)

    def test_interference_requires_duration_plus_one_second(self):
        runtime = controller.Controller.__new__(controller.Controller)
        runtime.clock = lambda: 100
        for remaining in (20.5, 21.0, 21.000001):
            runtime.work_end = 100 + remaining
            with self.subTest(remaining=remaining):
                if remaining < 21:
                    with self.assertRaises(controller.CampaignTimeLimit):
                        runtime.client_runtime_seconds(600, minimum=21)
                else:
                    self.assertEqual(runtime.client_runtime_seconds(600, minimum=21), 21)

    def test_time_limit_exports_partial_results_without_starting_case(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config), clock=lambda: 100)
        runtime.work_end = 100.5
        runtime.bootstrap = Mock()
        runtime.run_case = Mock()
        runtime.stop_tide = Mock()
        runtime.stop_backend = Mock()
        runtime.export = Mock(return_value={"complete": False})
        runtime.terminate = Mock(return_value={})
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
            with patch.object(controller, "platform_module", return_value=None):
                self.assertEqual(runtime.run(),
                                 {"complete": False, "failed_cases": [], "skipped_case_ids": [],
                                  "repeats_started": [], "repeats_completed": [],
                                  "repeat_wall_seconds": {}})
            runtime.run_case.assert_not_called()
            runtime.export.assert_called_once_with(None)
            self.assertEqual(json.loads((runtime.root / "campaign-outcome.json").read_text()),
                             {"outcome": "campaign time limit reached", "repeats_started": [],
                              "repeats_completed": [], "repeat_wall_seconds": {}})
            runtime.terminate.assert_called_once()

    def test_repeat_boundary_guard_stops_before_a_new_repeat(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config), clock=lambda: 100)
        runtime.bootstrap = Mock()
        runtime.run_case = Mock(return_value={"status": "completed"})
        runtime.stop_tide = Mock()
        runtime.stop_backend = Mock()
        runtime.export = Mock(return_value={"complete": False})
        runtime.terminate = Mock(return_value={})
        runtime.work_end = 130
        jobs = [
            {"case_id": "r0-case", "backend": "native", "repeat": 0},
            {"case_id": "r1-case", "backend": "native", "repeat": 1,
             "repeat_estimate_seconds": 60},
        ]
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(controller, "controller_matrix", return_value=jobs), \
                patch.object(controller, "platform_module", return_value=None):
            runtime.root = Path(tmp)
            runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
            report = runtime.run()
            outcome = json.loads((runtime.root / "campaign-outcome.json").read_text())
        runtime.run_case.assert_called_once_with(jobs[0])
        self.assertEqual(report["repeats_started"], [0])
        self.assertEqual(report["repeats_completed"], [0])
        self.assertEqual(outcome["outcome"], "campaign time limit reached")
        self.assertEqual(outcome["repeats_started"], [0])
        self.assertEqual(outcome["repeats_completed"], [0])
        self.assertEqual(outcome["repeat_stop"], {
            "repeat": 1, "repeat_estimate_seconds": 60,
            "base_repeat_estimate_seconds": 60,
            "longest_finished_repeat_seconds": 0.0, "remaining_seconds": 30.0})
        self.assertEqual(outcome["repeat_wall_seconds"], {"0": 0.0})

    def test_repeat_boundary_stop_keeps_export_reserve(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config), clock=lambda: 100)
        runtime.bootstrap = Mock()
        runtime.run_case = Mock(return_value={"status": "completed"})
        runtime.stop_tide = Mock()
        runtime.stop_backend = Mock()
        runtime.export = Mock(return_value={"complete": False})
        runtime.terminate = Mock(return_value={})
        runtime.export_reserve_seconds = 600
        runtime.work_end = 130
        runtime.end = 730
        jobs = [
            {"case_id": "r0-case", "backend": "native", "repeat": 0},
            {"case_id": "r1-case", "backend": "native", "repeat": 1,
             "repeat_estimate_seconds": 60},
        ]
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(controller, "controller_matrix", return_value=jobs), \
                patch.object(controller, "platform_module", return_value=None):
            runtime.root = Path(tmp)
            runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
            report = runtime.run()
            outcome = json.loads((runtime.root / "campaign-outcome.json").read_text())
        self.assertEqual(report["repeats_started"], [0])
        self.assertEqual(outcome["repeat_stop"]["remaining_seconds"], 30.0)
        # The work budget excluded the 600 s export reserve; the stop happened
        # with the full reserve still left to export the completed repeat.
        self.assertEqual(runtime.end - runtime.clock(), 630)
        self.assertEqual(runtime.end - runtime.work_end, 600)
        self.assertEqual(runtime.export_reserve_seconds, 600)

    def test_repeat_guard_uses_longest_finished_repeat_with_margin(self):
        config = config_fixture()
        now = [100.0]
        runtime = controller.Controller(config, clients_fixture(config),
                                        clock=lambda: now[0])
        runtime.bootstrap = Mock()

        def run_case(job):
            del job
            now[0] += 100.0
            return {"status": "completed"}

        runtime.run_case = Mock(side_effect=run_case)
        runtime.stop_tide = Mock()
        runtime.stop_backend = Mock()
        runtime.export = Mock(return_value={"complete": False})
        runtime.terminate = Mock(return_value={})
        runtime.work_end = 300.0
        runtime.end = 900.0
        runtime.export_reserve_seconds = 600
        jobs = [
            {"case_id": "r0-case", "backend": "native", "repeat": 0,
             "repeat_estimate_seconds": 60},
            {"case_id": "r1-case", "backend": "native", "repeat": 1,
             "repeat_estimate_seconds": 60},
        ]
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(controller, "controller_matrix", return_value=jobs), \
                patch.object(controller, "platform_module", return_value=None):
            runtime.root = Path(tmp)
            runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
            report = runtime.run()
            outcome = json.loads((runtime.root / "campaign-outcome.json").read_text())
        # Repeat 0 took 100 s measured; repeat 1 requires max(60, ceil(115)).
        runtime.run_case.assert_called_once_with(jobs[0])
        self.assertEqual(outcome["repeat_stop"]["repeat"], 1)
        self.assertEqual(outcome["repeat_stop"]["base_repeat_estimate_seconds"], 60)
        self.assertEqual(outcome["repeat_stop"]["longest_finished_repeat_seconds"], 100.0)
        self.assertEqual(outcome["repeat_stop"]["repeat_estimate_seconds"], 115)
        self.assertEqual(outcome["repeat_stop"]["remaining_seconds"], 100.0)
        self.assertEqual(outcome["repeat_wall_seconds"], {"0": 100.0})
        self.assertEqual(report["repeats_completed"], [0])

    def test_repeat_estimate_absent_or_within_budget_runs_all_repeats(self):
        for estimate in (None, 25):
            with self.subTest(estimate=estimate), tempfile.TemporaryDirectory() as tmp:
                config = config_fixture()
                runtime = controller.Controller(config, clients_fixture(config), clock=lambda: 100)
                runtime.bootstrap = Mock()
                runtime.run_case = Mock(return_value={"status": "completed"})
                runtime.stop_tide = Mock()
                runtime.stop_backend = Mock()
                runtime.export = Mock(return_value={"complete": True})
                runtime.terminate = Mock(return_value={})
                runtime.work_end = 130
                second = {"case_id": "r1-case", "backend": "native", "repeat": 1}
                if estimate is not None:
                    second["repeat_estimate_seconds"] = estimate
                jobs = [{"case_id": "r0-case", "backend": "native", "repeat": 0}, second]
                with patch.object(controller, "controller_matrix", return_value=jobs), \
                        patch.object(controller, "platform_module", return_value=None):
                    runtime.root = Path(tmp)
                    runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
                    report = runtime.run()
                self.assertEqual(runtime.run_case.call_count, 2)
                self.assertEqual(report["repeats_started"], [0, 1])
                self.assertEqual(report["repeats_completed"], [0, 1])

    def test_case_never_admits_or_launches_fractional_budget(self):
        for budgets in ((0.5,), (2.0, 0.5)):
            with self.subTest(budgets=budgets), tempfile.TemporaryDirectory() as tmp:
                config = config_fixture()
                runtime = controller.Controller(config, clients_fixture(config))
                runtime.root = Path(tmp)
                runtime.guard = Mock()
                runtime.select_monitoring = Mock()
                runtime.finish_monitoring = Mock()
                runtime.work_end = 100
                times = iter(100 - value for value in budgets)
                runtime.clock = lambda: next(times, 99.5)
                job = next(row for row in controller.cloud_campaign.make_matrix(config["spec"])
                           if row["backend"] == "native")
                with patch.object(controller.campaign, "admit_config") as admit, \
                     patch.object(controller, "command") as command:
                    with self.assertRaises(controller.CampaignTimeLimit):
                        runtime.run_case(job)
                admit.assert_not_called()
                command.assert_not_called()
                receipt = json.loads((runtime.root / "cases" / job["case_id"] / "receipt.json").read_text())
                self.assertEqual(receipt["status"], "not_started")
                self.assertIn("campaign time limit reached", receipt["error"])

    def test_qualification_context_precedes_empty_samples(self):
        cause = "pre-workload qualification failed: qualification initial read: Valkey RDMA GET timed out"
        manifest = {"status": "failed", "run": {"qualification_failure": cause}}
        with tempfile.TemporaryDirectory() as tmp:
            result = Path(tmp)
            (result / "samples.csv").write_text("phase,operation,outcome,error_kind\n")
            self.assertIn(cause, controller.core_workload_failure(result, manifest, {}, False, False))
            manifest["run"] = {}
            self.assertIn("without an unsuccessful recorded sample",
                          controller.core_workload_failure(result, manifest, {}, False, False))


class SsdFloorTests(unittest.TestCase):
    def test_every_reviewed_ssd_floor_builds_its_fio_command(self):
        import cloud_campaign
        jobs = cloud_campaign.floor_cells(cloud_campaign.FLOOR_CELLS_V1, prefix="t-",
                                          backend="tidehunter_nvme_rdma", owner_count=5)
        ssd_jobs = [job for job in jobs if job["case_kind"] == "ssd_floor"]
        self.assertTrue(ssd_jobs)
        for job in ssd_jobs:
            with self.subTest(case=job["case_id"]):
                ssd = job["ssd"]
                argv = controller.fio_read_command("/usr/bin/fio", "/scratch/file", controller.ssd_floor_fio(ssd),
                                                   ssd["region_bytes"], runtime_seconds=ssd["runtime_seconds"])
                self.assertIn("--rw=randread", argv)
                self.assertIn("--iodepth=1", argv)

    def test_reviewed_ssd_floor_result_completes_on_the_controller(self):
        import base64
        import cloud_campaign
        job = next(job for job in cloud_campaign.floor_cells(
            cloud_campaign.FLOOR_CELLS_V1, prefix="t-", backend="tidehunter_nvme_rdma", owner_count=5)
            if job["case_kind"] == "ssd_floor")
        block = job["ssd"]["block_bytes"]
        raw = {"jobs": [{"read": {"total_ios": 2, "io_bytes": 2 * block, "runtime": 10000,
                                  "clat_ns": {"percentile": {"50.000000": 1, "90.000000": 2,
                                                             "99.000000": 2, "99.900000": 3},
                                              "mean": 2, "bins": []}},
                         "write": {"total_ios": 0}, "elapsed": 10, "error": 0, "iodepth_level": {"1": 100.0}}]}
        log = f"1, 900, 0, {block}, 0\n2, 950, 0, {block}, {block}\n".encode()
        guest = {"raw_base64": base64.b64encode(json.dumps(raw).encode()).decode(),
                 "lat_base64": base64.b64encode(log).decode(), "argv": ["fio"],
                 "device_identity": "259:0", "scratch": {}, "opened_read_only": True,
                 "actual_direct": True, "host_index": 0}
        with tempfile.TemporaryDirectory() as tmp:
            run = object.__new__(controller.Controller)
            run.root = Path(tmp)
            run.config = {"binary_blake2b512": "0" * 128}
            run.active_nvme = run.active_tide = run.active_backend = None
            run.monitoring_attempted, run.monitoring_events = False, []
            with patch.object(run, "select_monitoring", create=True), \
                 patch.object(run, "finish_monitoring", create=True), \
                 patch.object(run, "guard", create=True), patch.object(run, "stop_tide", create=True), \
                 patch.object(run, "remaining", create=True, return_value=600), \
                 patch.object(run, "request", create=True, return_value=guest):
                receipt = run.run_floor_case(job)
            self.assertEqual(receipt["status"], "completed", receipt.get("error"))
            self.assertIn("ssd_floor_result", receipt)


class CaseTelemetryTests(unittest.TestCase):
    def test_start_rows_leave_the_case_directory_fresh_and_join_it_at_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runtime = types.SimpleNamespace(
                config={"spec": {"case_telemetry": True, "export_reserve_seconds": 0},
                        "fleet": {"nodes": [{}]}},
                root=root, remaining=lambda: 10_000,
                request=lambda index, request, case, timeout: {"host": index, "phase": request["phase"]})
            job = {"case_id": "CASE-1"}
            case = root / "cases" / "CASE-1"
            controller.Controller.snapshot_case_telemetry(runtime, job, "start")
            # run_case creates the case directory with exist_ok=False.
            case.mkdir(parents=True, exist_ok=False)
            controller.Controller.snapshot_case_telemetry(runtime, job, "end")
            self.assertEqual(sorted(path.name for path in case.iterdir()),
                             ["case-host-0-end.json", "case-host-0-start.json",
                              "case-host-1-end.json", "case-host-1-start.json"])
            self.assertFalse((root / "case-telemetry" / "CASE-1").exists())


class ForeignRdmaPortTests(unittest.TestCase):
    def test_only_engine_exports_are_ours(self):
        with tempfile.TemporaryDirectory() as tmp:
            for port, trtype, subsystem in (("1", "rdma", controller.ENGINE_NQN_PREFIX + "db-x"),
                                            ("2", "rdma", "nqn.other:data"),
                                            ("3", "tcp", "nqn.other:data"),
                                            ("4", "rdma", None)):
                path = Path(tmp) / port
                (path / "subsystems").mkdir(parents=True)
                (path / "addr_trtype").write_text(trtype + "\n")
                (path / "param_inline_data_size").write_text("16384\n")
                if subsystem:
                    (path / "subsystems" / subsystem).mkdir()
            ports = controller.nvmet_rdma_ports(Path(tmp))
            self.assertEqual([row["port"] for row in ports], ["1", "2", "4"])
            self.assertEqual(controller.foreign_rdma_ports(ports), ["2", "4"])


class ContinuedWindowTests(unittest.TestCase):
    """The continue/skip semantics a campaign-B window runs under."""

    def _runtime(self, config, tmp, outcomes):
        runtime = controller.Controller(config, clients_fixture(config), clock=lambda: 100)
        runtime.work_end = 10**9
        runtime.end = 10**9
        runtime.bootstrap = Mock()
        runtime.run_case = Mock(side_effect=outcomes)
        runtime.stop_tide = Mock()
        runtime.stop_backend = Mock()
        runtime.start_backend = Mock()
        runtime.export = Mock(return_value={"complete": False})
        runtime.terminate = Mock(return_value={})
        runtime.collect_kernel_logs = Mock()
        runtime.reset_case = Mock()
        runtime.guard = Mock()
        runtime.root = Path(tmp)
        runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
        return runtime

    def _continued_config(self):
        config = config_fixture()
        config["spec"].update(continue_on_case_failure=True, max_failed_cases=3)
        return config

    def test_continued_window_lists_a_failed_case_and_keeps_running(self):
        config = self._continued_config()
        jobs = controller.controller_matrix(config["spec"])
        outcomes = [{"status": "completed"} for _ in jobs]
        outcomes[1:2] = [ValueError("injected workload failure")] * 2
        with tempfile.TemporaryDirectory() as tmp:
            runtime = self._runtime(config, tmp, outcomes)
            with patch.object(controller, "platform_module", return_value=None):
                report = runtime.run()
            self.assertEqual(runtime.run_case.call_count, len(jobs) + 1)
            runtime.reset_case.assert_called_once_with(jobs[1]["case_id"])
            self.assertEqual(report["failed_cases"],
                             [{"case_id": jobs[1]["case_id"],
                               "error": "ValueError: injected workload failure"}])
            self.assertEqual(report["skipped_case_ids"], [])
            progress = json.loads((Path(tmp) / "progress.json").read_text())
            self.assertEqual(progress["failed_cases"], report["failed_cases"])
            self.assertEqual(progress["case_id"], jobs[-1]["case_id"])

    def test_failed_case_runs_again_on_the_same_fleet(self):
        config = self._continued_config()
        jobs = controller.controller_matrix(config["spec"])
        for error in (TimeoutError("injected"),
                      controller.DeadlineError("paper phase deadline reached"),
                      controller.InfrastructureError("guest operation failed: injected")):
            with self.subTest(error=error):
                self._assert_retried(config, jobs, error)

    def _assert_retried(self, config, jobs, error):
        ran = []

        def run_case(job):
            ran.append(job["case_id"])
            directory = Path(runtime.root) / "cases" / job["case_id"]
            directory.mkdir(parents=True)
            if ran.count(job["case_id"]) == 1 and job is jobs[1]:
                (directory / "client.log").write_text("injected timeout\n")
                raise error
            return {"status": "completed"}

        with tempfile.TemporaryDirectory() as tmp:
            runtime = self._runtime(config, tmp, run_case)
            with patch.object(controller, "platform_module", return_value=None), \
                    patch.object(controller, "controller_matrix", return_value=jobs):
                report = runtime.run()
            case = jobs[1]["case_id"]
            self.assertEqual(ran.count(case), 2)
            self.assertEqual(ran[1:3], [case, case])
            self.assertEqual(report["failed_cases"], [])
            self.assertEqual(runtime.completed_case_ids, [job["case_id"] for job in jobs])
            self.assertEqual([row["case_id"] for row in runtime.retried_cases], [case])
            self.assertTrue((Path(tmp) / "cases" / (case + ".attempt1") / "client.log").is_file())
            runtime.reset_case.assert_called_once_with(case)

    def test_a_retry_that_the_work_time_cannot_hold_is_refused(self):
        config = self._continued_config()
        jobs = controller.controller_matrix(config["spec"])
        sized = dict(jobs[1], measurement_sizing={"case_deadline_seconds": 600, "expected_case_seconds": 200})
        # (job, seconds of the failed attempt, work seconds left after it, retried)
        for name, job, attempt, left, retried in (
                ("the attempt does not fit", jobs[1], 620, 64, False),
                ("the attempt fits", jobs[1], 620, 620, True),
                ("the case estimate does not fit", sized, 1, 100, False),
                ("the case estimate fits", sized, 1, 200, True)):
            with self.subTest(name), tempfile.TemporaryDirectory() as tmp:
                now, ran = [100.0], []
                matrix = [jobs[0], job, *jobs[2:]]

                def run_case(ran_job):
                    ran.append(ran_job["case_id"])
                    (Path(runtime.root) / "cases" / ran_job["case_id"]).mkdir(parents=True)
                    if ran.count(ran_job["case_id"]) == 1 and ran_job is job:
                        now[0] += attempt
                        runtime.work_end = now[0] + left
                        raise controller.DeadlineError("paper phase deadline reached")
                    return {"status": "completed"}

                runtime = self._runtime(config, tmp, run_case)
                runtime.clock = lambda: now[0]
                with patch.object(controller, "platform_module", return_value=None), \
                        patch.object(controller, "controller_matrix", return_value=matrix):
                    report = runtime.run()
                self.assertEqual(ran.count(job["case_id"]), 2 if retried else 1)
                self.assertEqual(runtime.reset_case.call_count, int(retried))
                if retried:
                    self.assertEqual(report["failed_cases"], [])
                else:
                    [failed] = report["failed_cases"]
                    self.assertEqual(failed["case_id"], job["case_id"])
                    self.assertIn("not retried: %d s of work time left" % left, failed["error"])
                    self.assertEqual(runtime.retried_cases, [])
                    # The other cases still run.
                    self.assertEqual(len(ran), len(jobs))

    def test_lost_host_and_owner_start_failure_stop_the_window(self):
        for error, guard, runs in (
                (controller.InfrastructureError("guest operation failed: x"),
                 controller.InfrastructureError("host lost"), 1),
                (controller.InfrastructureError("storage provider exited before readiness"), None, 2)):
            with self.subTest(error=error), tempfile.TemporaryDirectory() as tmp:
                config = self._continued_config()
                runtime = self._runtime(config, tmp, [error] * 8)
                runtime.guard.side_effect = guard
                with patch.object(controller, "platform_module", return_value=None):
                    with self.assertRaises(controller.InfrastructureError):
                        runtime.run()
                self.assertEqual(runtime.run_case.call_count, runs)

    def test_case_reset_empties_only_the_case_root(self):
        config = config_fixture()
        with tempfile.TemporaryDirectory() as tmp:
            config["fleet"]["data_root"] = tmp
            case = Path(tmp) / "cells" / "CASE-1"
            (case / "node-0").mkdir(parents=True)
            (Path(tmp) / "cells" / "CASE-2").mkdir()
            local_mode = Mock()
            with patch.object(controller, "guarded", side_effect=lambda path, *_, **__: Path(path)), \
                    patch.object(controller, "command") as command:
                result = controller.guest_operation(
                    config, {"action": "case_reset", "case_id": "CASE-1", "index": 0},
                    {}, local_mode=local_mode)
            self.assertEqual(result, {"removed": True})
            self.assertFalse(case.exists())
            self.assertTrue((Path(tmp) / "cells" / "CASE-2").is_dir())
            command.assert_called_once_with(["systemctl", "reset-failed"], timeout=30)

    def test_check_case_and_wrong_data_stop_the_window_without_a_retry(self):
        for probe, line in ((True, "injected"), (False, "Found value does not match expected value")):
            with self.subTest(probe=probe), tempfile.TemporaryDirectory() as tmp:
                config = self._continued_config()
                jobs = controller.controller_matrix(config["spec"])
                if probe:
                    jobs[0] = dict(jobs[0], probe=True)

                def run_case(job):
                    directory = Path(runtime.root) / "cases" / job["case_id"]
                    directory.mkdir(parents=True)
                    (directory / "client.log").write_text(line + "\n")
                    raise ValueError("injected")

                runtime = self._runtime(config, tmp, run_case)
                with patch.object(controller, "platform_module", return_value=None), \
                        patch.object(controller, "controller_matrix", return_value=jobs):
                    with self.assertRaises(controller.InfrastructureError):
                        runtime.run()
                self.assertEqual(runtime.run_case.call_count, 1)
                runtime.reset_case.assert_not_called()

    def test_continued_window_aborts_above_the_failure_bound(self):
        config = self._continued_config()
        config["spec"]["max_failed_cases"] = 1
        jobs = controller.controller_matrix(config["spec"])
        outcomes = [ValueError("injected") for _ in range(2 * len(jobs))]
        with tempfile.TemporaryDirectory() as tmp:
            runtime = self._runtime(config, tmp, outcomes)
            with patch.object(controller, "platform_module", return_value=None):
                with self.assertRaises(controller.InfrastructureError):
                    runtime.run()
            self.assertEqual(runtime.run_case.call_count, 4)
            progress = json.loads((Path(tmp) / "progress.json").read_text())
            self.assertEqual([row["case_id"] for row in progress["failed_cases"]],
                             [jobs[0]["case_id"], jobs[1]["case_id"]])

    def test_skip_list_must_name_known_cases(self):
        config = self._continued_config()
        config["skip_case_ids"] = ["nope"]
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(controller, "validate_config", side_effect=lambda value: value):
            runtime = self._runtime(config, tmp, [])
            with patch.object(controller, "platform_module", return_value=None):
                with self.assertRaises(controller.InfrastructureError) as raised:
                    runtime.run()
            self.assertIn("skip_case_ids names an unknown case", str(raised.exception))

    def test_skipped_cases_do_not_run(self):
        config = self._continued_config()
        jobs = controller.controller_matrix(config["spec"])
        config["skip_case_ids"] = [jobs[0]["case_id"]]
        outcomes = [{"status": "completed"} for _ in jobs]
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(controller, "validate_config", side_effect=lambda value: value):
            runtime = self._runtime(config, tmp, outcomes)
            with patch.object(controller, "platform_module", return_value=None):
                report = runtime.run()
            self.assertEqual(report["skipped_case_ids"], [jobs[0]["case_id"]])
            self.assertEqual(runtime.run_case.call_count, len(jobs) - 1)
            ran = {call.args[0]["case_id"] for call in runtime.run_case.call_args_list}
            self.assertNotIn(jobs[0]["case_id"], ran)


    def test_stop_marker_ends_before_the_next_case(self):
        config = self._continued_config()
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(controller, "validate_config", side_effect=lambda value: value):
            runtime = self._runtime(config, tmp, [])
            (Path(tmp) / "campaign-stop").write_text("operator stop\n")
            with patch.object(controller, "platform_module", return_value=None):
                report = runtime.run()
            runtime.run_case.assert_not_called()
            self.assertTrue(runtime.stop_requested)
            self.assertFalse(report["complete"])
            self.assertTrue((Path(tmp) / "campaign-outcome.json").is_file())


class CaseSetupAdmissionTests(unittest.TestCase):
    def base(self, **changes):
        job = {"case_id": "case-1", "backend": "tidehunter_nvme_rdma",
               "profile": "p", "cohort": "c", "repeat": 0, "keys": 4096,
               "value_size": 64, "concurrency": 1, "mix": {"read": 100},
               "measurement_operations": 10, "warmup_operations": 1,
               "drop_os_caches": False, "coordinator_cache_bytes": 0}
        job.update(changes)
        return job

    def admit(self, job):
        with patch.object(controller.cloud_campaign, "active_owner_count",
                          return_value=5):
            return controller.admit_case_setup(config_fixture(), job)

    def test_fair_cell_requires_both_cache_arms(self):
        job = self.base(selection="fair_test")
        job.pop("coordinator_cache_bytes")
        with self.assertRaises(ValueError) as raised:
            self.admit(job)
        message = str(raised.exception)
        self.assertIn("coordinator_cache_bytes", message)
        self.assertIn("value_cache_size", message)

    def test_native_cell_needs_no_fair_cache_or_tier(self):
        job = self.base(backend="native", native_durability="synced")
        job.pop("coordinator_cache_bytes")
        self.assertIsNone(self.admit(job))

    def test_transport_cell_keeps_the_coordinator_cache_read(self):
        job = self.base()
        job.pop("coordinator_cache_bytes")
        with self.assertRaisesRegex(ValueError, "coordinator_cache_bytes"):
            self.admit(job)
        job["coordinator_cache_bytes"] = 0
        self.assertIsNone(self.admit(job))


class KernelLogTests(unittest.TestCase):
    def test_document_counts_every_rule(self):
        import kernel_logs
        text = ("kernel: BUG: unable to handle page fault\n"
                "kernel: Oops: 0002 [#1]\n"
                "kernel: general protection fault, probably for non-canonical address\n"
                "kernel: Internal Error: Oops: 96000004\n"
                "kernel: blk_update_request: I/O error, dev nvme0n1, sector 1\n"
                "kernel: nvme nvme0: resetting controller\n"
                "kernel: Bad page state in process kv-research\n"
                "kernel: ordinary line\n")
        document = kernel_logs.document(runner=lambda argv: (text.encode(), len(text)))
        self.assertEqual(document["source"], "journalctl")
        self.assertEqual(document["counts"], {
            "bad_page": 1, "bug": 1, "oops": 2, "general_protection": 1,
            "internal_error": 1, "io_error": 1, "nvme_reset_or_timeout": 1})
        self.assertFalse(document["truncated"])

    def test_journal_failure_falls_back_to_dmesg(self):
        import kernel_logs

        def runner(argv):
            if argv[0] == "journalctl":
                raise FileNotFoundError("journalctl missing")
            return b"kernel: I/O error, dev nvme0n1\n", 31

        document = kernel_logs.document(runner=runner)
        self.assertEqual(document["source"], "dmesg")
        self.assertEqual(document["counts"]["io_error"], 1)
        self.assertEqual(document["errors"][0]["command"], "journalctl")

    def test_oversized_text_keeps_the_newest_tail(self):
        import kernel_logs
        text = b"old\n" + b"x" * (kernel_logs.MAX_TEXT_BYTES + 10) + b"\nBUG: tail\n"
        document = kernel_logs.document(runner=lambda argv: (text, len(text)))
        self.assertTrue(document["truncated"])
        self.assertLessEqual(document["bytes"], kernel_logs.MAX_TEXT_BYTES)
        self.assertTrue(document["text"].endswith("BUG: tail\n"))
        self.assertEqual(document["counts"]["bug"], 1)

    def test_controller_writes_host_files_and_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = []

            def request(index, payload, *, case, timeout):
                calls.append((index, payload, case, timeout))
                if index == 1:
                    raise RuntimeError("host unreachable")
                return {"source": "journalctl", "text": "kernel: Bad page state\n",
                        "counts": {"bad_page": 1}, "truncated": False, "errors": []}

            runtime = types.SimpleNamespace(
                config={"fleet": {"nodes": [{}, {}]}}, root=Path(tmp), request=request)
            summary = controller.Controller.collect_kernel_logs(runtime, "case-failure", case="CASE-1")
            case_root = Path(tmp) / "cases" / "CASE-1" / "kernel-logs"
            self.assertEqual(summary["counts"]["bad_page"], 2)
            self.assertTrue(summary["kernel_errors"])
            self.assertEqual([row["host"] for row in summary["hosts"]], [1, 2, 3])
            self.assertFalse(summary["hosts"][2]["collected"])
            self.assertIn("host unreachable", summary["hosts"][2]["error"])
            self.assertEqual((case_root / "host-1.txt").read_text(), "kernel: Bad page state\n")
            self.assertEqual((case_root / "host-2.txt").read_text(), "kernel: Bad page state\n")
            self.assertFalse((case_root / "host-3.txt").exists())
            self.assertTrue((case_root / "summary.json").is_file())
            self.assertTrue(all(case == "CASE-1" for _, _, case, _ in calls))


class PathProbeGuestTests(unittest.TestCase):
    def test_floor_cleanup_runs_on_the_addressed_owner(self):
        config = config_fixture()
        config["spec"]["mode"] = "focused"
        with tempfile.TemporaryDirectory() as tmp:
            config["fleet"]["data_root"] = str(Path(tmp))
            base = Path(tmp) / "floors" / "floor-1"
            base.mkdir(parents=True)
            request = {"index": 0, "action": "nvmeof_floor_cleanup", "case_id": "floor-1",
                       "proof": None, "quiescent": True, "timeout": 60}
            with patch.object(controller, "verify_local_identity",
                              return_value={"instanceId": "i-1"}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, root, **kw: Path(path)), \
                    patch.object(controller, "command", return_value=json.dumps({"phase": "cleaned"})):
                result = controller.guest_operation(config, request, {})
            self.assertEqual(result, {"cleaned": True, "case_id": "floor-1"})
            self.assertFalse(base.exists())


    def test_write_export_creates_the_named_scratch_file(self):
        config = config_fixture()
        config["spec"]["mode"] = "focused"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config["fleet"]["data_root"] = str(root)
            job = {"case_kind": "nvmeof_floor", "case_id": "floor-w",
                   "backend": "tidehunter_nvmeof", "transport": "rdma",
                   "owner_index": 0,
                   "queue_geometry": {"io_queues": 4, "queue_size": 128},
                   "workload": {"rw": "write", "bs": 4096, "iodepth": [1],
                                "numjobs": 1, "direct": True,
                                "runtime_s": 10, "ramp_s": 2},
                   "warm": {"namespace_bytes": 8192}, "timeout_s": 120}
            created = []
            request = {"index": 0, "action": "nvmeof_floor_export", "case_id": "floor-w",
                       "job": job, "quiescent": True, "timeout": 60,
                       "address": "10.0.0.2"}
            with patch.object(controller, "verify_local_identity",
                              return_value={"instanceId": "i-1"}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, root, **kw: Path(path)), \
                    patch.object(controller.cloud_campaign, "validate_floor_job"), \
                    patch.object(controller, "write_floor_image",
                                 side_effect=lambda path, size: created.append(Path(path))), \
                    patch.object(controller, "command", return_value=json.dumps({"phase": "published"})):
                result = controller.guest_operation(config, request, {})
            self.assertEqual(created, [root / "floors" / "floor-w" / "export-0"
                                       / "floor-scratch.bin"])
            manifest = json.loads((root / "floors" / "floor-w" / "export-0"
                                   / "manifest.json").read_text())
            self.assertEqual(manifest["file"], "floor-scratch.bin")
            self.assertEqual(result["targets"], {"phase": "published"})

    def test_diag1_kernel_cells_pass_the_real_guest_export_guard(self):
        path = HERE.parent / "gcp-rdma" / "fixtures" / "diag1-kernel-cells.json"
        jobs = json.loads(path.read_text())["jobs"]
        self.assertEqual(len(jobs), 3)
        self.assertEqual({job["case_kind"] for job in jobs},
                         {"nvmeof_floor", "nvmeof_stage_trace"})
        for job in jobs:
            with self.subTest(case=job["case_id"]):
                config = config_fixture()
                config["spec"]["mode"] = "focused"
                config["repository_root"] = str(HERE.parents[1])
                request = {"index": job["owner_index"],
                           "action": "nvmeof_floor_export",
                           "case_id": job["case_id"], "job": job,
                           "quiescent": True, "timeout": 60,
                           "address": "10.0.0.2"}
                created = []
                with tempfile.TemporaryDirectory() as tmp:
                    config["fleet"]["data_root"] = tmp
                    with patch.object(controller, "verify_local_identity",
                                      return_value={"instanceId": "i-1"}), \
                            patch.object(controller, "guarded",
                                         side_effect=lambda path, root, **kw: Path(path)), \
                            patch.object(controller, "write_floor_image",
                                         side_effect=lambda path, size: created.append(
                                             (Path(path), size))), \
                            patch.object(controller, "command",
                                         return_value=json.dumps({"phase": "published"})):
                        result = controller.guest_operation(config, request, {})
                    export = Path(tmp) / "floors" / job["case_id"] / "export-0"
                    manifest = json.loads((export / "manifest.json").read_text())
                    # This is the exact comparison load_exports makes.
                    normalized = nvme_manage.manifest(export / "manifest.json")
                self.assertEqual(result["targets"], {"phase": "published"})
                self.assertEqual(result["exports"][0]["image_len"], result["image_bytes"])
                self.assertGreaterEqual(result["image_bytes"],
                                        controller.FLOOR_IMAGE_MIN_BYTES)
                self.assertEqual(manifest["image_len"], result["image_bytes"])
                self.assertEqual(len(created), 1)
                expected_file = ("floor-scratch.bin"
                                 if job["case_kind"] == "nvmeof_floor"
                                 and job["workload"]["rw"] == "write" else "image.wal")
                # Every written manifest names its image. The validator
                # normalizes a missing name to image.wal, so an omitted key
                # would read as a manifest changed during validation.
                self.assertEqual(manifest["file"], expected_file)
                self.assertEqual(created[0][0].name, expected_file)
                self.assertEqual({key: value for key, value in normalized.items()
                                  if key != "uuid_string"}, manifest)

    def test_trace_export_keeps_the_owner_and_quiescence_guard(self):
        path = HERE.parent / "gcp-rdma" / "fixtures" / "diag1-kernel-cells.json"
        job = next(item for item in json.loads(path.read_text())["jobs"]
                   if item["case_kind"] == "nvmeof_stage_trace")
        config = config_fixture()
        config["spec"]["mode"] = "focused"
        config["repository_root"] = str(HERE.parents[1])
        base = {"index": job["owner_index"], "action": "nvmeof_floor_export",
                "case_id": job["case_id"], "job": job, "quiescent": True,
                "timeout": 60, "address": "10.0.0.2"}
        with tempfile.TemporaryDirectory() as tmp:
            config["fleet"]["data_root"] = tmp
            with patch.object(controller, "verify_local_identity",
                              return_value={"instanceId": "i-1"}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, root, **kw: Path(path)):
                for change in ({"quiescent": False},
                               {"index": job["owner_index"] + 1}):
                    with self.assertRaisesRegex(controller.SafetyError,
                                                "owned quiescent owner"):
                        controller.guest_operation(config, {**base, **change}, {})

    def test_local_kernel_rehearsal_admits_only_its_declared_transport(self):
        path = HERE.parent / "gcp-rdma" / "fixtures" / "diag1-kernel-cells.json"
        job = next(item for item in json.loads(path.read_text())["jobs"]
                   if item["case_kind"] == "nvmeof_floor")
        config = config_fixture()
        config["spec"]["mode"] = "standard-with-live-nvmeof"
        config["repository_root"] = str(HERE.parents[1])

        class Rehearsal:
            kernel_transport = "tcp"

            def identity(self, index):
                return {"instanceId": "rehearsal-" + str(index)}

        class Closed:
            def identity(self, index):
                return {"instanceId": "closed-" + str(index)}

        base = {"index": job["owner_index"], "action": "nvmeof_floor_export",
                "case_id": job["case_id"], "job": {**job, "transport": "tcp"},
                "quiescent": True, "timeout": 60, "address": "10.0.0.2"}
        with tempfile.TemporaryDirectory() as tmp:
            config["fleet"]["data_root"] = tmp
            with patch.object(controller, "guarded",
                              side_effect=lambda path, root, **kw: Path(path)), \
                    patch.object(controller, "write_floor_image"), \
                    patch.object(controller, "command",
                                 return_value=json.dumps({"phase": "published"})):
                result = controller.guest_operation(config, {**base, "index": 0}, {},
                                                   local_mode=Rehearsal())
                self.assertEqual(result["targets"], {"phase": "published"})
                for local, request in (
                        (Rehearsal(), {**base, "index": 0,
                                       "job": {**base["job"], "transport": "rdma"}}),
                        (Closed(), {**base, "index": 0})):
                    with self.subTest(local=type(local).__name__,
                                      transport=request["job"]["transport"]):
                        with self.assertRaisesRegex(controller.SafetyError,
                                                    "owned quiescent owner"):
                            controller.guest_operation(config, request, {},
                                                       local_mode=local)


class PathProbeRouteTests(unittest.TestCase):
    def test_read_floor_route_exports_and_cleans_on_the_owner(self):
        job = {"case_kind": "nvmeof_floor", "case_id": "floor-1",
               "backend": "tidehunter_nvmeof", "transport": "rdma", "owner_index": 2,
               "queue_geometry": {"io_queues": 4, "queue_size": 128},
               "workload": {"rw": "read", "bs": 4096, "iodepth": [1, 4], "numjobs": 1,
                            "direct": True, "runtime_s": 10, "ramp_s": 2},
               "warm": {"namespace_bytes": 4096}, "timeout_s": 120}
        manifest = json.dumps({"version": 1, "nqn": "nqn.test", "nsid": 1,
                               "image_len": 4096, "block_size": 4096,
                               "export_uuid": [0] * 16}).encode()
        requests, argv = [], []

        def request(index, body, **kwargs):
            requests.append((index, body))
            if body["action"] == "nvmeof_floor_export":
                return {"exports": [{"name": "export-0"}],
                        "targets": {"exports": [{"target_receipt": {
                            "target_cache_verified": True,
                            "target_cache": "buffered_file_page_cache",
                            "buffered_io": 1}}]},
                        "manifests": [{"name": "export-0",
                                       "sha256": hashlib.sha256(manifest).hexdigest(),
                                       "base64": base64.b64encode(manifest).decode()}],
                        "image_bytes": 4096}
            return {"cleaned": True}

        def command(value, **kwargs):
            argv.append(list(value))
            if "host-connect" in value:
                return json.dumps({"phase": "connected", "transport": "rdma",
                                   "queue_geometry_requested": {
                                       "nr_io_queues": 4, "queue_size": 128},
                                   "bindings": [{"namespace_path": "/dev/nvme9n1",
                                                 "transport": "rdma", "target": "kernel",
                                                 "export_uuid": [0] * 16}]})
            return json.dumps({"phase": "disconnected"})

        runtime = object.__new__(controller.Controller)
        runtime.config = config_fixture()
        runtime.config["spec"]["mode"] = "focused"
        runtime.stop_tide = Mock()
        runtime.shared_tide = None
        runtime.active_tide = runtime.active_backend = runtime.active_nvme = None
        runtime.remaining = Mock(return_value=600)
        runtime.request = Mock(side_effect=request)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            probe_dir = root / "experiments/gcp-rdma"
            probe_dir.mkdir(parents=True)
            (probe_dir / "nvmeof_path_probe.py").write_text(
                "def validate_floor_job(job):\n    return job\n"
                "def run_floor_case(job, ctx):\n"
                "    assert ctx.namespace_path(job['owner_index']) == '/dev/nvme9n1'\n"
                "    assert ctx.fio_binary() == '/usr/bin/fio'\n"
                "    ctx.run('coordinator', ['fio', '--name=x', '--numjobs=1',\n"
                "                          '--filename=/dev/nvme9n1', '--direct=1',\n"
                "                          '--rw=read', '--readonly'], 10)\n"
                "    return {'points': [{'queue_depth': 1}]}\n")
            runtime.config["repository_root"] = str(root)
            (root / "case").mkdir()
            with patch.object(controller, "command", side_effect=command), \
                    patch.object(controller.shutil, "which", return_value="/usr/bin/fio"), \
                    patch.object(controller.os, "open", return_value=3), \
                    patch.object(controller.os, "fstat",
                                 return_value=types.SimpleNamespace(st_dev=1, st_ino=2)), \
                    patch.object(controller.os, "close"), \
                    patch.object(controller, "run_readonly_fio",
                                 return_value=("{}", {"read_only": True, "direct": True})):
                result = runtime.run_nvmeof_floor(job, root / "case", [])
        self.assertEqual(result["points"], [{"queue_depth": 1}])
        self.assertEqual([index for index, _ in requests], [2, 2])
        self.assertEqual([body["action"] for _, body in requests],
                         ["nvmeof_floor_export", "nvmeof_floor_cleanup"])
        connect = next(value for value in argv if "host-connect" in value)
        self.assertIn("--nr-io-queues", connect)
        self.assertEqual(connect[connect.index("--nr-io-queues") + 1], "4")
        self.assertNotIn("--writable", connect)
        self.assertIn("--queue-size", connect)

    def test_write_floor_route_connects_writable_and_pretouches(self):
        job = {"case_kind": "nvmeof_floor", "case_id": "floor-w", "backend": "tidehunter_nvmeof",
               "transport": "rdma", "owner_index": 2,
               "queue_geometry": {"io_queues": 4, "queue_size": 128},
               "workload": {"rw": "write", "bs": 4096, "iodepth": [1, 4, 16], "numjobs": 1,
                            "direct": True, "runtime_s": 10, "ramp_s": 2},
               "warm": {"namespace_bytes": 8192}, "timeout_s": 120}
        manifest = json.dumps({"version": 1, "nqn": "nqn.test", "nsid": 1,
                               "image_len": 8192, "block_size": 4096,
                               "export_uuid": [0] * 16, "file": "floor-scratch.bin"}).encode()
        requests, argv = [], []

        def request(index, body, **kwargs):
            requests.append((index, body))
            if body["action"] == "nvmeof_floor_export":
                return {"exports": [{"name": "export-0"}],
                        "targets": {"exports": [{"target_receipt": {
                            "target_cache_verified": True,
                            "target_cache": "buffered_file_page_cache",
                            "buffered_io": 1}}]},
                        "manifests": [{"name": "export-0",
                                       "sha256": hashlib.sha256(manifest).hexdigest(),
                                       "base64": base64.b64encode(manifest).decode()}],
                        "image_bytes": 8192}
            return {"cleaned": True}

        def command(value, **kwargs):
            argv.append(list(value))
            if "host-connect" in value:
                state = Path(value[value.index("--state") + 1]) / "export-000"
                state.mkdir(parents=True)
                (state / "state.json").write_text(json.dumps({"write_protected": False}))
                return json.dumps({"phase": "connected", "transport": "rdma",
                                   "queue_geometry_requested": {
                                       "nr_io_queues": 4, "queue_size": 128},
                                   "bindings": [{"namespace_path": "/dev/nvme9n1",
                                                 "transport": "rdma", "target": "kernel",
                                                 "export_uuid": [0] * 16}]})
            return json.dumps({"phase": "disconnected"})

        runtime = object.__new__(controller.Controller)
        runtime.config = config_fixture()
        runtime.config["spec"]["mode"] = "focused"
        runtime.stop_tide = Mock()
        runtime.shared_tide = None
        runtime.active_tide = runtime.active_backend = runtime.active_nvme = None
        runtime.remaining = Mock(return_value=600)
        runtime.request = Mock(side_effect=request)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            probe_dir = root / "experiments/gcp-rdma"
            probe_dir.mkdir(parents=True)
            (probe_dir / "nvmeof_path_probe.py").write_text(
                "def validate_floor_job(job):\n    return job\n"
                "def run_floor_case(job, ctx):\n"
                "    ctx.run('coordinator', ['fio', '--name=x', '--numjobs=1',\n"
                "                          '--filename=/dev/nvme9n1', '--direct=1',\n"
                "                          '--rw=randwrite'], 10)\n"
                "    return {'points': [{'queue_depth': 1}]}\n")
            runtime.config["repository_root"] = str(root)
            (root / "case").mkdir()
            with patch.object(controller, "command", side_effect=command), \
                    patch.object(controller.shutil, "which", return_value="/usr/bin/fio"), \
                    patch.object(controller.os, "open", return_value=3), \
                    patch.object(controller.os, "fstat",
                                 return_value=types.SimpleNamespace(st_dev=1, st_ino=2)), \
                    patch.object(controller.os, "close"), \
                    patch.object(controller.os, "pwrite", return_value=4096) as pwrite, \
                    patch.object(controller, "run_writable_fio",
                                 return_value=("{}", {"read_only": False, "direct": True})) as writable, \
                    patch.object(controller, "run_readonly_fio") as readonly:
                result = runtime.run_nvmeof_floor(job, root / "case", [])
        self.assertEqual(result["points"], [{"queue_depth": 1}])
        self.assertEqual(pwrite.call_count, 2)
        writable.assert_called_once()
        readonly.assert_not_called()
        connect = next(value for value in argv if "host-connect" in value)
        self.assertIn("--writable", connect)
        self.assertEqual([body["action"] for _, body in requests],
                         ["nvmeof_floor_export", "nvmeof_floor_cleanup"])

    def test_path_route_binds_the_job_transport_and_refuses_a_mismatch(self):
        def open_route(job_transport, receipt_transport):
            job = {"case_kind": "nvmeof_floor", "case_id": "floor-t",
                   "backend": "tidehunter_nvmeof", "transport": job_transport,
                   "owner_index": 0,
                   "queue_geometry": {"io_queues": 4, "queue_size": 128},
                   "workload": {"rw": "read", "bs": 4096, "iodepth": [1],
                                "numjobs": 1, "direct": True,
                                "runtime_s": 10, "ramp_s": 2},
                   "warm": {"namespace_bytes": 4096}, "timeout_s": 120}
            manifest = json.dumps({"version": 1, "nqn": "nqn.test", "nsid": 1,
                                   "image_len": 4096, "block_size": 4096,
                                   "export_uuid": [0] * 16,
                                   "file": "image.wal"}).encode()

            def request(index, body, **kwargs):
                if body["action"] == "nvmeof_floor_export":
                    return {"exports": [{"name": "export-0"}],
                            "targets": {"exports": [{"target_receipt": {
                                "target_cache_verified": True,
                                "target_cache": "buffered_file_page_cache",
                                "buffered_io": 1}}]},
                            "manifests": [{"name": "export-0",
                                           "sha256": hashlib.sha256(manifest).hexdigest(),
                                           "base64": base64.b64encode(manifest).decode()}],
                            "image_bytes": 4096}
                return {"cleaned": True}

            def command(value, **kwargs):
                if "host-connect" in value:
                    return json.dumps({"phase": "connected",
                                       "transport": receipt_transport,
                                       "queue_geometry_requested": {
                                           "nr_io_queues": 4, "queue_size": 128},
                                       "bindings": [{"namespace_path": "/dev/nvme9n1",
                                                     "transport": receipt_transport,
                                                     "target": "kernel",
                                                     "export_uuid": [0] * 16}]})
                return json.dumps({"phase": "disconnected"})

            runtime = object.__new__(controller.Controller)
            runtime.config = config_fixture()
            runtime.config["spec"]["mode"] = "focused"
            runtime.stop_tide = Mock()
            runtime.shared_tide = None
            runtime.active_tide = runtime.active_backend = runtime.active_nvme = None
            runtime.remaining = Mock(return_value=600)
            runtime.request = Mock(side_effect=request)
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                runtime.config["repository_root"] = str(root)
                (root / "case").mkdir()
                with patch.object(controller, "command", side_effect=command), \
                        patch.object(controller.os, "open", return_value=3), \
                        patch.object(controller.os, "fstat",
                                     return_value=types.SimpleNamespace(st_dev=1, st_ino=2)), \
                        patch.object(controller.os, "close"):
                    try:
                        opened = runtime._open_nvmeof_namespace(job, root / "case", [])
                    except controller.InfrastructureError as exc:
                        return exc
                    opened[-1]()
            return None

        self.assertIsNone(open_route("tcp", "tcp"))
        self.assertIsNone(open_route("rdma", "rdma"))
        self.assertIsInstance(open_route("tcp", "rdma"), controller.InfrastructureError)
        self.assertIsInstance(open_route("rdma", "tcp"), controller.InfrastructureError)

    def test_trace_shell_action_rebuilds_the_reviewed_snippet(self):
        config = config_fixture()
        config["spec"]["mode"] = "focused"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config["fleet"]["data_root"] = str(root)
            config["repository_root"] = str(root)
            probe_dir = root / "experiments/gcp-rdma"
            probe_dir.mkdir(parents=True)
            (probe_dir / "nvmeof_path_probe.py").write_text(
                "def trace_arm_shell(buffer_kb, filters=None):\n"
                "    return 'arm ' + str(buffer_kb) + ' ' + json_filters(filters)\n"
                "def trace_collect_shell():\n"
                "    return 'collect'\n"
                "def json_filters(filters):\n"
                "    return ','.join(sorted(filters)) if filters else ''\n")
            seen = []

            def capture(value, **kwargs):
                seen.append((value, kwargs))
                return {"returncode": 0, "text": "trace", "truncated": False}

            request = {"index": 0, "action": "trace_shell", "case_id": "trace-1",
                       "kind": "arm", "buffer_kb": 4096,
                       "filters": {"nvme/nvme_setup_cmd": "ctrl_id == 1"}, "timeout": 30}
            with patch.object(controller, "verify_local_identity",
                              return_value={"instanceId": "i-1"}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, root, **kw: Path(path)), \
                    patch.object(controller, "bounded_capture", side_effect=capture):
                result = controller.guest_operation(config, request, {})
                self.assertEqual(result["text"], "trace")
                self.assertEqual(seen[0][0], ["sh", "-c",
                                              "arm 4096 nvme/nvme_setup_cmd"])
                with self.assertRaises(controller.SafetyError):
                    controller.guest_operation(config, {**request, "kind": "other"}, {})


class FioPointGateTests(unittest.TestCase):
    def base(self, **changes):
        argv = ["fio", "--name=x", "--numjobs=1", "--filename=/dev/nvme9n1",
                "--direct=1", "--rw=randwrite"]
        argv = [changes.get(value, value) for value in argv]
        return argv

    def test_admit_pins_one_target_job_and_direction(self):
        valid = self.base()
        self.assertIs(controller.admit_fio_point(valid, "/dev/nvme9n1", True), valid)
        read = ["fio", "--name=x", "--numjobs=1", "--filename=/dev/nvme9n1",
                "--direct=1", "--rw=read", "--readonly"]
        controller.admit_fio_point(read, "/dev/nvme9n1", False)
        for bad in (
                ["fio", "--name=x", "--numjobs=1", "--filename=/dev/nvme0n1",
                 "--direct=1", "--rw=randwrite"],
                ["fio", "--name=x", "--numjobs=1", "--filename=/dev/nvme9n1",
                 "--filename=/dev/nvme0n1", "--direct=1", "--rw=randwrite"],
                ["fio", "--name=x", "--numjobs=2", "--filename=/dev/nvme9n1",
                 "--direct=1", "--rw=randwrite"],
                ["fio", "--name=x", "--numjobs=1", "--filename=/dev/nvme9n1",
                 "--rw=randwrite"],
                ["fio", "--name=x", "--numjobs=1", "--filename=/dev/nvme9n1",
                 "--direct=1", "--rw=read"],
                ["fio", "--name=x", "--numjobs=1", "--filename=/dev/nvme9n1",
                 "--direct=1", "--rw=randwrite", "--readonly"]):
            with self.subTest(argv=bad):
                with self.assertRaises(controller.SafetyError):
                    controller.admit_fio_point(bad, "/dev/nvme9n1", True)

    def test_writable_descriptor_scan_rejects_another_destination(self):
        regular = lambda ino, dev=99: types.SimpleNamespace(st_mode=stat.S_IFREG,
                                                            st_dev=dev, st_ino=ino, st_rdev=0)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("0", "1", "2", "3"):
                (root / name).touch()
            observations = {
                "0": (os.O_RDONLY, regular(1), "/dev/null"),
                "1": (os.O_WRONLY, regular(101), "/tmp/a"),
                "2": (os.O_WRONLY, regular(102), "/tmp/b"),
                "3": (os.O_RDWR | os.O_DIRECT, regular(20, dev=10), "/dev/nvme9n1"),
            }

            def inspect(directory, entry, *, strict):
                return observations[entry.name]

            with patch.object(controller, "inspect_process_fd", side_effect=inspect):
                flags = controller.writable_fio_flags(1, 10, 20, {101, 102},
                                                      directory=root)
            self.assertEqual(flags, {"read_only": False, "direct": True})
            observations["3"] = (os.O_RDONLY, regular(20, dev=10), "/dev/nvme9n1")
            with patch.object(controller, "inspect_process_fd", side_effect=inspect):
                flags = controller.writable_fio_flags(1, 10, 20, {101, 102},
                                                      directory=root)
            self.assertTrue(flags["read_only"])
            (root / "4").touch()
            observations["4"] = (os.O_WRONLY, types.SimpleNamespace(
                st_mode=stat.S_IFIFO, st_dev=0, st_ino=103, st_rdev=0), "pipe:[7]")
            observations["3"] = (os.O_RDWR | os.O_DIRECT, regular(20, dev=10),
                                 "/dev/nvme9n1")
            with patch.object(controller, "inspect_process_fd", side_effect=inspect):
                # fio's own io_uring pipe carries no durable bytes.
                flags = controller.writable_fio_flags(1, 10, 20, {101, 102},
                                                      directory=root)
            self.assertEqual(flags, {"read_only": False, "direct": True})
            (root / "5").touch()
            observations["5"] = (os.O_RDWR, regular(104), "/dev/nvme0n1")
            with patch.object(controller, "inspect_process_fd", side_effect=inspect):
                with self.assertRaises(controller.SafetyError):
                    controller.writable_fio_flags(1, 10, 20, {101, 102},
                                                  directory=root)

    def test_writable_descriptor_scan_admits_a_block_target_and_anonymous_fds(self):
        block = types.SimpleNamespace(st_mode=stat.S_IFBLK, st_dev=10,
                                      st_ino=20, st_rdev=7)
        anon = lambda ino, name: (os.O_RDWR, types.SimpleNamespace(
            st_mode=stat.S_IFREG, st_dev=0, st_ino=ino, st_rdev=0), name)
        observations = {
            "3": (os.O_RDONLY, types.SimpleNamespace(st_mode=stat.S_IFIFO,
                                                     st_dev=0, st_ino=52,
                                                     st_rdev=0), "pipe:[7]"),
            "4": (os.O_RDWR | os.O_DIRECT, block, "/dev/nvme9n1"),
            "5": anon(50, "anon_inode:[timerfd]"),
            "6": anon(51, "anon_inode:[io_uring]"),
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in observations:
                (root / name).touch()

            def inspect(directory, entry, *, strict):
                return observations[entry.name]

            with patch.object(controller, "inspect_process_fd", side_effect=inspect):
                flags = controller.writable_fio_flags(1, 10, 20, set(),
                                                      directory=root)
            # A writable socket can reach another process; it stays refused.
            (root / "7").touch()
            observations["7"] = (os.O_RDWR, types.SimpleNamespace(
                st_mode=stat.S_IFSOCK, st_dev=0, st_ino=60, st_rdev=0), "socket:[9]")
            with patch.object(controller, "inspect_process_fd", side_effect=inspect):
                with self.assertRaises(controller.SafetyError):
                    controller.writable_fio_flags(1, 10, 20, set(), directory=root)
        self.assertEqual(flags, {"read_only": False, "direct": True})

    def test_run_writable_fio_refuses_a_read_only_target(self):
        class Process:
            pid = 1
            returncode = 0
            _first = True

            def poll(self):
                if self._first:
                    self._first = False
                    return None
                return 0

        with patch.object(controller.subprocess, "Popen", return_value=Process()), \
                patch.object(controller, "writable_fio_flags",
                             return_value={"read_only": True, "direct": True}):
            with self.assertRaises(controller.SafetyError):
                controller.run_writable_fio(["fio"], 1, 2, 5)


TRACE_TEXT = """\
        kv-research-1234  [002] ..... 12345.000001: nvme_setup_cmd: nvme0: nvme0n1 qid=1, cmdid=7, nsid=1, flags=0x0, meta=0x0, cmd=(nvme_cmd_read slba=0, len=0)
        kv-research-1234  [002] ..... 12345.000026: nvme_complete_rq: nvme0: nvme0n1 qid=1, cmdid=7, res=0x0, retries=0, flags=0x0, status=0x0
        kworker/1:2-90  [001] ..... 12345.000010: nvmet_req_init: nvmet1: (disk) qid=1, cmdid=7, nsid=1, flags=0x0, meta=0x0, cmd=(nvme_cmd_read, slba=0)
        kworker/1:2-90  [001] ..... 12345.000019: nvmet_req_complete: nvmet1: qid=1, cmdid=7, res=0x0, status=0x0
"""


@unittest.skipUnless(
    (HERE.parent / "gcp-rdma" / "nvmeof_path_probe.py").is_file(),
    "requires the path probe from PR #311")
class RealProbeHandshakeTests(unittest.TestCase):
    def test_trace_filters_reach_the_real_probe_arm(self):
        probe_path = HERE.parent / "gcp-rdma" / "nvmeof_path_probe.py"
        spec = importlib.util.spec_from_file_location(
            "nvmeof_path_probe_handshake", probe_path)
        probe = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(probe)
        job = {"case_kind": probe.TRACE_CASE_KIND, "case_id": "trace-1",
               "backend": "tidehunter_nvmeof", "transport": "rdma",
               "roles": ["coordinator", "owner"], "owner_index": 0,
               "queue_geometry": {"io_queues": 4, "queue_size": 128},
               "workload": {"rw": "read", "bs": 4096, "iodepth": 4,
                            "numjobs": 1, "operations": 100},
               "trace": {"buffer_kb": 1024, "clock": "mono", "window_s": 10,
                         "events": ["nvme_setup_cmd", "nvme_complete_rq",
                                    "nvmet_req_init", "nvmet_req_complete"]},
               "timeout_s": 300}
        requests, commands = [], []
        manifest = json.dumps({"version": 1, "nqn": "nqn.test", "nsid": 1,
                               "image_len": 4096, "block_size": 4096,
                               "export_uuid": [0] * 16}).encode()

        def request(index, body, **kwargs):
            requests.append((index, body))
            if body["action"] == "nvmeof_floor_export":
                return {"exports": [{"name": "export-0"}],
                        "targets": {"exports": [{"target_receipt": {
                            "target_cache_verified": True,
                            "target_cache": "buffered_file_page_cache",
                            "buffered_io": 1}}]},
                        "manifests": [{"name": "export-0",
                                       "sha256": hashlib.sha256(manifest).hexdigest(),
                                       "base64": base64.b64encode(manifest).decode()}],
                        "image_bytes": 4096}
            if body["action"] == "trace_shell":
                return {"returncode": 0, "truncated": False,
                        "text": TRACE_TEXT if body["kind"] == "collect" else ""}
            return {"cleaned": True}

        def command(argv, **kwargs):
            commands.append(list(argv))
            if "host-connect" in argv:
                state = Path(argv[argv.index("--state") + 1]) / "export-000"
                state.mkdir(parents=True)
                (state / "state.json").write_text(
                    json.dumps({"controller": "nvme5", "write_protected": True}))
                return json.dumps({"phase": "connected", "transport": "rdma",
                                   "queue_geometry_requested": {
                                       "nr_io_queues": 4, "queue_size": 128},
                                   "bindings": [{"namespace_path": "/dev/nvme9n1",
                                                 "transport": "rdma", "target": "kernel",
                                                 "export_uuid": [0] * 16}]})
            return json.dumps({"phase": "disconnected"})

        runtime = object.__new__(controller.Controller)
        runtime.config = config_fixture()
        runtime.config["spec"]["mode"] = "focused"
        runtime.config["repository_root"] = str(HERE.parents[2])
        runtime.stop_tide = Mock()
        runtime.shared_tide = None
        runtime.active_tide = runtime.active_backend = runtime.active_nvme = None
        runtime.select_monitoring = Mock()
        runtime.finish_monitoring = Mock()
        runtime.guard = Mock()
        runtime.monitoring_attempted = False
        runtime.monitoring_events = []
        runtime.remaining = Mock(return_value=600)
        runtime.request = Mock(side_effect=request)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runtime.root = root
            with patch.object(controller, "command", side_effect=command), \
                    patch.object(controller, "nvme_cntlid", return_value=7), \
                    patch.object(controller.shutil, "which", return_value="/usr/bin/fio"), \
                    patch.object(controller.os, "open", return_value=3), \
                    patch.object(controller.os, "fstat",
                                 return_value=types.SimpleNamespace(st_dev=1, st_ino=2)), \
                    patch.object(controller.os, "close"), \
                    patch.object(controller, "run_readonly_fio",
                                 return_value=("{}", {"read_only": True, "direct": True})):
                receipt = runtime.run_stage_trace(job)
            self.assertEqual(receipt["status"], "completed", receipt.get("error"))
            result = json.loads((root / "cases" / "trace-1" / "trace_result.json").read_text())
            self.assertEqual(result["parsed"]["coordinator"]["host"]["count"], 1)
            self.assertEqual(result["parsed"]["owner"]["target"]["count"], 1)
            self.assertTrue((root / "cases" / "trace-1" / "trace-coordinator.txt").is_file())
        arm = [body for _, body in requests
               if body["action"] == "trace_shell" and body["kind"] == "arm"]
        self.assertEqual(len(arm), 2)
        self.assertTrue(any(body["filters"].get("nvme/nvme_setup_cmd") == "ctrl_id == 5"
                            for body in arm))
        self.assertTrue(any(body["filters"].get("nvmet/nvmet_req_init") == "ctrl_id == 7"
                            for body in arm), arm)


class PathProbeDispatchTests(unittest.TestCase):
    def test_probe_kinds_reach_their_routes(self):
        runtime = object.__new__(controller.Controller)
        runtime.config = config_fixture()
        runtime.run_nvmeof_floor = Mock(return_value="floor")
        runtime.run_stage_trace = Mock(return_value="trace")
        runtime.run_floor_case = Mock(return_value="other")
        with patch.object(controller, "admit_case_setup"), \
                patch.object(controller, "admit_case_fleet"), \
                patch.object(controller, "native_twin_fleet", return_value=False):
            self.assertEqual(runtime.run_case({"case_kind": "nvmeof_stage_trace",
                                               "case_id": "trace-1"}), "trace")
            # The floor kind enters the reviewed floor wrapper, which then
            # selects the path sweep from the case kind.
            self.assertEqual(runtime.run_case({"case_kind": "nvmeof_floor",
                                               "case_id": "floor-1"}), "other")
        runtime.run_stage_trace.assert_called_once()
        runtime.run_nvmeof_floor.assert_not_called()
        runtime.run_floor_case.assert_called_once()


class F7PackageTests(unittest.TestCase):
    def test_focused_package_profile_is_selection_specific(self):
        for selection, expected, rejected in (
                ("nvmeof_f7_highmem32", "focused", "focused_valkey"),
                ("valkey_rdma_reads", "focused_valkey", "focused")):
            config = config_fixture()
            config["spec"] = {"mode": "focused", "selection": selection}
            admission = {key: config[key] for key in
                         ("source_sha256", "binary_sha256", "binary_blake2b512")}
            admission["build_profile"] = expected
            with self.subTest(selection=selection), \
                    patch("cloud_package.verify_directory", return_value=admission), \
                    patch.object(controller, "platform_module", return_value=None), \
                    patch.object(Path, "read_text", return_value=json.dumps(
                        {"revision": config["source_revision"]})):
                self.assertIsNone(controller.verify_package(config)["fdb"])
                admission["build_profile"] = rejected
                with self.assertRaisesRegex(controller.SafetyError, "package profile"):
                    controller.verify_package(config)


def instance_response(config):
    tags = {**controller.TAGS, "RunId": config["prefix"], "ExpiresAt": config["deadline_utc"]}
    return {"Reservations": [{"OwnerId": config["account"], "Instances": [
        {"InstanceId": host["instance_id"], "PrivateIpAddress": host["address"], "State": {"Name": "running"},
         "Tags": [{"Key": key, "Value": value} for key, value in tags.items()]}
        for host in [config["fleet"]["coordinator"], *config["fleet"]["nodes"]]]}]}


def clients_fixture(config):
    ec2 = Mock()
    ec2.describe_instances.return_value = instance_response(config)
    ids = [h["instance_id"] for h in [config["fleet"]["coordinator"], *config["fleet"]["nodes"]]]
    ec2.terminate_instances.return_value = {"TerminatingInstances": [
        {"InstanceId": identity, "CurrentState": {"Name": "shutting-down"}} for identity in ids]}
    ssm = Mock()
    ssm.exceptions.InvocationDoesNotExist = type("InvocationDoesNotExist", (Exception,), {})
    ssm.exceptions.InvalidInstanceId = type("InvalidInstanceId", (Exception,), {})
    return {"ec2": ec2, "ssm": ssm, "s3": Mock(), "sts": Mock()}

class OwnerCountTests(unittest.TestCase):
    def test_counter_and_trace_expect_exact_active_partitions(self):
        for count in (1, 5):
            job = {"backend": "tidehunter_tcp", "coordinator_cache_bytes": 0, "owner_count": count}
            evidence = {"schema_version": 1, "backend": "tidehunter_tcp",
                        "coordinator": {"read_rpc_count": 0, "cache": {"budget_bytes": 0}},
                        "owner_read_configuration": [{"partition": i} for i in range(count)]}
            controller.verify_counter_evidence(job, evidence)
            evidence["owner_read_configuration"].append({"partition": count})
            with self.assertRaises(controller.SafetyError):
                controller.verify_counter_evidence(job, evidence)
            traces = [{}] + [{"available": True, "lost": 0, "device": {"device": str(i)}}
                             for i in range(count)] + [{"inactive": True}] * (5 - count)
            result = controller.block_trace_evidence("case", "owner", traces, count)
            self.assertTrue(result["available"])
            self.assertEqual(result["device_identity"], ",".join(map(str, range(count))))

    def test_compact_rejects_five_owner_and_unsupported_cases_before_dispatch(self):
        config = config_fixture()
        config["fleet"]["nodes"] = config["fleet"]["nodes"][:1]
        config["spec"].update(mode="focused", selection="nvmeof_path_core")
        # The dispatch checks under test; the selection itself no longer launches.
        launchable = patch.object(controller.cloud_campaign, "require_launchable")
        launchable.start()
        self.addCleanup(launchable.stop)
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.run_floor_case = Mock()
        runtime.run_fio_case = Mock()
        base = {"case_id": "case", "case_kind": "remote_put", "backend": "tidehunter_tcp",
                "durability_tier": "synchronous"}
        cases = [base, {**base, "owner_count": 5}, {**base, "backend": "tikv"},
                 {**base, "owner_count": 1, "case_kind": "interference"},
                 {**base, "owner_count": 1, "case_kind": "fio_floor"},
                 {**base, "owner_count": 1, "case_kind": "unknown"}]
        matrix = controller.cloud_campaign.make_focused_matrix("nvmeof_path_core")
        valid_owner = next(job for job in matrix if job["case_kind"] == "remote_put")
        cases.extend(({**valid_owner, "case_id": "unknown"}, {**valid_owner, "keys": valid_owner["keys"] + 1},
                      {key: value for key, value in valid_owner.items() if key != "owner_count"}))
        for kind in ("native_op", "remote_put"):
            valid = next(job for job in matrix if job["case_kind"] == kind)
            cases.extend(({**valid, "sealed_dataset": {}, "nvmeof_route": "sealed_read"},
                          {**valid, "interference": {}}, {**valid, "fio": {}}))
        cases += [{"case_id": "bad", "case_kind": "native_op", "backend": "tidehunter_tcp",
                   "owner_count": 1},
                  {"case_id": "bad", "case_kind": "ssd_write_floor", "backend": "native", "group": "G13W"},
                  {"case_id": "bad", "case_kind": "ssd_write_floor", "backend": "tidehunter_verbs_native",
                   "group": "G11W"}]
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            for job in cases:
                with self.subTest(job=job), self.assertRaises(ValueError):
                    runtime.run_case(job)
            self.assertEqual(list(runtime.root.iterdir()), [])
        runtime.run_floor_case.assert_not_called()
        runtime.run_fio_case.assert_not_called()
        runtime.config["spec"]["selection"] = "parity"
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with self.assertRaises(ValueError):
                runtime.run_case(matrix[0])
            self.assertEqual(list(runtime.root.iterdir()), [])
        runtime.run_floor_case.assert_not_called()
        runtime.run_fio_case.assert_not_called()

    def test_floor_dispatch_paths_are_distinct(self):
        # fio_floor has its own runner; the generic floor dispatch must not shadow it.
        config = config_fixture()
        config["spec"].update(mode="standard-with-live-nvmeof")
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.run_floor_case = Mock(return_value="floor")
        runtime.run_fio_case = Mock(return_value="fio")
        fio = {"case_id": "fio-cell", "case_kind": "fio_floor", "backend": "tidehunter_nvme_rdma",
               "owner_count": 5, "profile": "floor", "cohort": "floors", "value_size": 4096,
               "repeat": 0, "keys": 4096, "concurrency": 1, "mix": {"read": 100},
               "distribution": "uniform", "durability_tier": "native", "nvmeof_route": "live",
               "fio": {"location": "nvmeof_namespace", "block_bytes": 8192, "queue_depth": 1,
                       "runtime_seconds": 10, "direct": True, "pattern": "randread"}}
        self.assertEqual(runtime.run_case(fio), "fio")
        runtime.run_fio_case.assert_called_once_with(fio)
        runtime.run_floor_case.assert_not_called()
        runtime.run_fio_case.reset_mock()
        # A twin floor runs as a floor on the single native host, not through the
        # zero-owner KV branch that rejects owner_count=0.
        twin_config = config_fixture()
        twin_config["fleet"]["native_twin"] = True
        twin_config["fleet"]["provider"] = "gcp"
        twin_config["fleet"]["nodes"] = []
        twin_config["spec"].update(mode="standard-with-live-nvmeof")
        twin = controller.Controller(twin_config, clients_fixture(twin_config))
        twin.run_floor_case = Mock(return_value="floor")
        twin.run_fio_case = Mock(return_value="fio")
        ssd = {"case_id": "5n-floor-fio-ssd-4096", "case_kind": "ssd_floor",
               "backend": "native", "profile": "floor", "cohort": "floors",
               "value_size": 4096, "repeat": 0, "keys": 4096, "concurrency": 1,
               "mix": {"read": 100}, "distribution": "uniform",
               "durability_tier": "native", "nvmeof_route": "live",
               "ssd": {"block_bytes": 4096, "region_bytes": 64 * 1024**2,
                       "state": "aged", "age_seconds": 0, "runtime_seconds": 10,
                       "host": "client"}}
        self.assertEqual(twin.run_case(ssd), "floor")
        twin.run_floor_case.assert_called_once_with(ssd)
        twin.run_fio_case.assert_not_called()
        twin.run_floor_case.reset_mock()
        with self.assertRaisesRegex(ValueError, "zero-owner native case"):
            twin.run_case({**ssd, "owner_count": 1})
        twin.run_floor_case.assert_not_called()

    def test_twin_ssd_floor_passes_the_guest_host_gate_in_twin_mode(self):
        # The twin's config carries mode "native-twin"; its generated SSD floor
        # on the single host (index -1) must reach the floor body, not the
        # owned-host refusal.
        config = config_fixture()
        config["spec"].update(mode=controller.cloud_campaign.NATIVE_TWIN_MODE)
        jobs = controller.cloud_campaign.floor_cells(
            controller.cloud_campaign.FLOOR_TWIN_CELLS_V1, prefix="5n-", backend="native")
        for job in jobs:
            request = {"index": -1, "action": "ssd_floor", "case_id": job["case_id"],
                       "job": job, "quiescent": True, "timeout": 60}
            with self.subTest(case=job["case_id"]), \
                    patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded", side_effect=lambda p, *a, **kw: Path(p)), \
                    patch.object(controller.cloud_campaign, "validate_floor_job",
                                 side_effect=RuntimeError("floor body reached")):
                with self.assertRaisesRegex(RuntimeError, "floor body reached"):
                    controller.guest_operation(config, request, clients_fixture(config))

    def test_host_setup_records_host_state_and_validates_its_request(self):
        # Request-only and apply receipts both record the role floor and pages.
        config = config_fixture()
        with tempfile.TemporaryDirectory() as tmp:
            config["fleet"]["data_root"] = tmp
            request = {"index": -1, "action": "host_setup", "apply": False,
                       "dirty_bytes": 2147483648, "dirty_background_bytes": 536870912,
                       "page_cache_bytes": None}
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *args, **kwargs: Path(path)):
                record = controller.guest_operation(config, request, clients_fixture(config))
                setup = json.loads((Path(tmp) / "host-setup.json").read_text())
                self.assertEqual(setup, record)
                self.assertFalse(setup["apply"])
                self.assertIsNone(setup["page_cache_bytes"])
                self.assertEqual(setup["process_reserve_bytes"], 0)
                # Record-only mode changes nothing and records no post-state.
                self.assertNotIn("vm_after", setup)
                self.assertNotIn("meminfo_after", setup)
                self.assertNotIn("hugepages_requested", setup)
                self.assertGreater(setup["meminfo"]["MemTotal"], 0)
                self.assertGreater(setup["cpus"], 0)
                self.assertTrue(setup["kernel"])
                self.assertTrue(setup["run_root_fstype"])
                self.assertIn("dirty_bytes", setup["vm"])
                for bad in ({**request, "case_id": "x"},
                            {key: value for key, value in request.items() if key != "apply"}):
                    with self.assertRaisesRegex(controller.SafetyError, "host_setup request keys"):
                        controller.guest_operation(config, bad, clients_fixture(config))
                reserved = {**request, "process_reserve_bytes": 1024}
                reserved_record = controller.guest_operation(
                    config, reserved, clients_fixture(config))
                self.assertEqual(reserved_record["process_reserve_bytes"], 1024)
                floored = {**request, "min_free_bytes": 1024}
                floored_record = controller.guest_operation(
                    config, floored, clients_fixture(config))
                self.assertEqual(floored_record["min_free_bytes"], 1024)
                for bad in ({**request, "apply": "yes"}, {**request, "dirty_bytes": 0},
                            {**request, "dirty_background_bytes": -1},
                            {**request, "page_cache_bytes": -5},
                            {**request, "process_reserve_bytes": -1},
                            {**request, "min_free_bytes": -1},
                            {**request, "min_free_bytes": True},
                            {**request, "read_ahead_kb": -1},
                            {**request, "read_ahead_kb": True},
                            {**request, "read_ahead_kb": "0"},
                            {**request, "read_ahead_kb": None}):
                    with self.assertRaisesRegex(controller.SafetyError, "host_setup values"):
                        controller.guest_operation(config, bad, clients_fixture(config))

    def test_guest_host_setup_applies_min_free_kbytes_with_readback(self):
        for apply in (False, True):
            with self.subTest(apply=apply), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                config = config_fixture()
                config["fleet"]["data_root"] = str(root)
                request = {"index": 0, "action": "host_setup", "apply": apply,
                           "dirty_bytes": 2147483648,
                           "dirty_background_bytes": 536870912,
                           "page_cache_bytes": None, "min_free_bytes": 2048 * 1024}
                original_write = Path.write_text
                original_read = Path.read_text
                written = {}

                def write(path, data, *args, **kwargs):
                    if str(path) == "/proc/sys/vm/min_free_kbytes":
                        written["value"] = str(data)
                    if str(path).startswith("/proc/"):
                        target = root / Path(str(path).lstrip("/"))
                        target.parent.mkdir(parents=True, exist_ok=True)
                        return original_write(target, data, *args, **kwargs)
                    return original_write(path, data, *args, **kwargs)

                def read(path, *args, **kwargs):
                    if str(path) == "/proc/sys/vm/min_free_kbytes" and "value" in written:
                        return written["value"]
                    return original_read(path, *args, **kwargs)

                with patch.object(controller, "verify_local_identity", return_value={}), \
                        patch.object(controller, "guarded",
                                     side_effect=lambda path, *a, **k: Path(path)), \
                        patch.object(Path, "write_text", write), \
                        patch.object(Path, "read_text", read):
                    record = controller.guest_operation(
                        config, request, clients_fixture(config))
                self.assertEqual(record["min_free_bytes"], 2048 * 1024)
                if apply:
                    self.assertEqual(written["value"], "2048")
                    self.assertEqual(record["min_free_kbytes"], 2048)
                    self.assertIn("vm_after", record)
                else:
                    self.assertNotIn("value", written)
                    self.assertNotIn("vm_after", record)
                self.assertIn("nr_hugepages", record)
                setup = json.loads((root / "host-setup.json").read_text())
                self.assertEqual(setup["min_free_bytes"], 2048 * 1024)

    def _fake_block_sysfs(self, root, kind):
        data = root / "tidehunter"
        data.mkdir()
        stat = data.stat()
        disk = root / "devices" / "nvme0n1"
        (disk / "slaves").mkdir(parents=True)
        (disk / "queue").mkdir()
        (disk / "dev").write_text("259:0")
        queue = disk / "queue" / "read_ahead_kb"
        queue.write_text("128")
        if kind == "plain":
            node = disk
        elif kind == "partition":
            node = disk / "nvme0n1p1"
            node.mkdir()
            (node / "partition").write_text("1")
            (node / "dev").write_text("259:1")
        elif kind in ("dm", "ambiguous"):
            node = root / "devices" / "dm-0"
            (node / "slaves").mkdir(parents=True)
            (node / "dev").write_text("253:0")
            (node / "slaves" / "nvme0n1").symlink_to(disk)
            if kind == "ambiguous":
                other = root / "devices" / "nvme1n1"
                (other / "slaves").mkdir(parents=True)
                (other / "queue").mkdir()
                (other / "dev").write_text("259:2")
                (other / "queue" / "read_ahead_kb").write_text("128")
                (node / "slaves" / "nvme1n1").symlink_to(other)
        else:
            raise AssertionError(kind)
        sysblock = root / "sysblock"
        sysblock.mkdir()
        (sysblock / f"{os.major(stat.st_dev)}:{os.minor(stat.st_dev)}").symlink_to(node)
        return data, queue, sysblock

    @staticmethod
    def _proc_safe_write(fake_proc, overrides=None):
        original = Path.write_text

        def write(path, data, *args, **kwargs):
            if str(path).startswith("/proc/"):
                target = fake_proc / Path(str(path).lstrip("/"))
                target.parent.mkdir(parents=True, exist_ok=True)
                return original(target, data, *args, **kwargs)
            if overrides and Path(path) in overrides:
                return original(path, overrides[Path(path)], *args, **kwargs)
            return original(path, data, *args, **kwargs)
        return write

    def test_guest_host_setup_writes_read_ahead_on_plain_partition_and_dm(self):
        import cold_device_trace
        for kind in ("plain", "partition", "dm"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                data, queue, sysblock = self._fake_block_sysfs(root, kind)
                config = config_fixture()
                config["fleet"]["data_root"] = str(data)
                request = {"index": 0, "action": "host_setup", "apply": True,
                           "dirty_bytes": 2147483648,
                           "dirty_background_bytes": 536870912,
                           "page_cache_bytes": None, "read_ahead_kb": 0}
                with patch.object(controller, "verify_local_identity", return_value={}), \
                        patch.object(controller, "guarded",
                                     side_effect=lambda path, *a, **k: Path(path)), \
                        patch.object(cold_device_trace, "SYS_BLOCK", sysblock), \
                        patch.object(Path, "write_text",
                                     self._proc_safe_write(root / "proc")):
                    record = controller.guest_operation(
                        config, request, clients_fixture(config))
                self.assertEqual(queue.read_text(), "0")
                self.assertEqual(record["read_ahead"]["requested_kb"], 0)
                self.assertEqual(record["read_ahead"]["before_kb"], 128)
                self.assertEqual(record["read_ahead"]["after_kb"], 0)
                self.assertEqual(record["read_ahead"]["device"]["device"], "259:0")
                self.assertEqual(record["read_ahead"]["device"]["queue_path"], str(queue))
                setup = json.loads((data / "host-setup.json").read_text())
                self.assertEqual(setup["read_ahead"], record["read_ahead"])

    def test_guest_host_setup_rejects_read_ahead_mismatch_and_ambiguity(self):
        import cold_device_trace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, queue, sysblock = self._fake_block_sysfs(root, "dm")
            config = config_fixture()
            config["fleet"]["data_root"] = str(data)
            request = {"index": 0, "action": "host_setup", "apply": True,
                       "dirty_bytes": 2147483648,
                       "dirty_background_bytes": 536870912,
                       "page_cache_bytes": None, "read_ahead_kb": 0}
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *a, **k: Path(path)), \
                    patch.object(cold_device_trace, "SYS_BLOCK", sysblock), \
                    patch.object(Path, "write_text",
                                 self._proc_safe_write(root / "proc", {queue: "64"})):
                with self.assertRaisesRegex(controller.SafetyError,
                                            "read_ahead_kb readback mismatch"):
                    controller.guest_operation(config, request, clients_fixture(config))
            setup = json.loads((data / "host-setup.json").read_text())
            self.assertEqual(setup["read_ahead"]["after_kb"], 64)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, _, sysblock = self._fake_block_sysfs(root, "ambiguous")
            config = config_fixture()
            config["fleet"]["data_root"] = str(data)
            request = {"index": 0, "action": "host_setup", "apply": False,
                       "dirty_bytes": 2147483648,
                       "dirty_background_bytes": 536870912,
                       "page_cache_bytes": None, "read_ahead_kb": 0}
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *a, **k: Path(path)), \
                    patch.object(cold_device_trace, "SYS_BLOCK", sysblock):
                with self.assertRaisesRegex(controller.SafetyError,
                                            "read_ahead_kb device resolution failed"):
                    controller.guest_operation(config, request, clients_fixture(config))

    def test_case_telemetry_reports_data_device_read_ahead(self):
        import cold_device_trace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, queue, sysblock = self._fake_block_sysfs(root, "partition")
            config = config_fixture()
            config["fleet"]["data_root"] = str(data)
            request = {"index": 0, "action": "case_telemetry",
                       "case_id": "case-1", "phase": "start"}
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *a, **k: Path(path)), \
                    patch.object(cold_device_trace, "SYS_BLOCK", sysblock):
                snapshot = controller.guest_operation(
                    config, request, clients_fixture(config))
        self.assertEqual(snapshot["read_ahead_kb"], 128)

    def test_host_setup_read_ahead_selects_storage_hosts(self):
        setup = {"read_ahead_kb": 0}
        self.assertIsNone(controller.host_setup_read_ahead(setup, False, -1))
        self.assertEqual(controller.host_setup_read_ahead(setup, False, 0), 0)
        self.assertEqual(controller.host_setup_read_ahead(setup, True, -1), 0)
        self.assertIsNone(controller.host_setup_read_ahead({}, False, 0))
        for bad in (-1, True, 1.5, "0"):
            with self.subTest(bad=bad), self.assertRaises(controller.SafetyError):
                controller.host_setup_read_ahead({"read_ahead_kb": bad}, False, 0)

    def test_guest_read_ahead_action_writes_verifies_and_rejects_bad_requests(self):
        import cold_device_trace
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, queue, sysblock = self._fake_block_sysfs(root, "dm")
            config = config_fixture()
            config["fleet"]["data_root"] = str(data)
            request = {"index": 0, "action": "read_ahead", "read_ahead_kb": 0}
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *a, **k: Path(path)), \
                    patch.object(cold_device_trace, "SYS_BLOCK", sysblock):
                record = controller.guest_operation(
                    config, request, clients_fixture(config))
            self.assertEqual(queue.read_text(), "0")
            self.assertEqual(record["requested_kb"], 0)
            self.assertEqual(record["before_kb"], 128)
            self.assertEqual(record["after_kb"], 0)
            self.assertEqual(record["device"]["device"], "259:0")
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *a, **k: Path(path)):
                for bad in ({**request, "case_id": "x"},
                            {key: value for key, value in request.items()
                             if key != "read_ahead_kb"}):
                    with self.assertRaisesRegex(controller.SafetyError,
                                                "read_ahead request keys"):
                        controller.guest_operation(config, bad, clients_fixture(config))
                for bad in ({**request, "read_ahead_kb": -1},
                            {**request, "read_ahead_kb": True},
                            {**request, "read_ahead_kb": "0"}):
                    with self.assertRaisesRegex(controller.SafetyError,
                                                "read_ahead values"):
                        controller.guest_operation(config, bad, clients_fixture(config))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, queue, sysblock = self._fake_block_sysfs(root, "dm")
            config = config_fixture()
            config["fleet"]["data_root"] = str(data)
            request = {"index": 0, "action": "read_ahead", "read_ahead_kb": 0}
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *a, **k: Path(path)), \
                    patch.object(cold_device_trace, "SYS_BLOCK", sysblock), \
                    patch.object(Path, "write_text",
                                 self._proc_safe_write(root / "proc", {queue: "64"})):
                with self.assertRaisesRegex(controller.SafetyError,
                                            "read_ahead_kb readback mismatch"):
                    controller.guest_operation(config, request, clients_fixture(config))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data, _, sysblock = self._fake_block_sysfs(root, "ambiguous")
            config = config_fixture()
            config["fleet"]["data_root"] = str(data)
            request = {"index": 0, "action": "read_ahead", "read_ahead_kb": 0}
            with patch.object(controller, "verify_local_identity", return_value={}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, *a, **k: Path(path)), \
                    patch.object(cold_device_trace, "SYS_BLOCK", sysblock):
                with self.assertRaisesRegex(controller.SafetyError,
                                            "read_ahead device resolution failed"):
                    controller.guest_operation(config, request, clients_fixture(config))

    def test_controller_apply_case_read_ahead_targets_storage_hosts_only(self):
        target = object.__new__(controller.Controller)
        requests = []

        def request(index, body, *, timeout=180, **kwargs):
            requests.append((index, body, timeout))
            return {"requested_kb": body["read_ahead_kb"],
                    "before_kb": 128, "after_kb": body["read_ahead_kb"]}

        target.request = request
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            receipts = target.apply_case_read_ahead(
                {"backend": "tidehunter_nvme_rdma", "owner_count": 5,
                 "read_ahead_kb": 0}, directory)
            self.assertEqual([item[0] for item in requests], [0, 1, 2, 3, 4])
            self.assertTrue(all(item[1] == {"action": "read_ahead",
                                            "read_ahead_kb": 0}
                                for item in requests))
            saved = json.loads((directory / "read-ahead.json").read_text())
            self.assertEqual(saved, receipts)
        requests.clear()
        self.assertIsNone(target.apply_case_read_ahead(
            {"backend": "tidehunter_nvme_rdma", "owner_count": 5}, None))
        self.assertEqual(requests, [])
        target.apply_case_read_ahead(
            {"backend": "native", "read_ahead_kb": 0}, None)
        self.assertEqual(requests[-1][0], -1)
        for bad in (-1, True, "0"):
            with self.subTest(bad=bad), self.assertRaises(controller.SafetyError):
                target.apply_case_read_ahead(
                    {"backend": "native", "read_ahead_kb": bad}, None)

    def test_host_setup_cap_selects_the_role_cap(self):
        caps = {"coordinator_page_cache_bytes": 100, "owner_page_cache_bytes": 200,
                "twin_page_cache_bytes": 300}
        # A non-twin fleet: index -1 is the coordinator cap, owners the owner cap.
        self.assertEqual(controller.host_setup_cap(caps, False, -1), 100)
        self.assertEqual(controller.host_setup_cap(caps, False, 0), 200)
        self.assertEqual(controller.host_setup_cap(caps, False, 4), 200)
        # A native twin: index -1 takes the twin cap; the coordinator cap is ignored.
        self.assertEqual(controller.host_setup_cap(caps, True, -1), 300)
        self.assertEqual(controller.host_setup_cap(caps, True, 0), 200)

    def test_host_setup_process_reserve_selects_the_role(self):
        reserves = {"owner_process_reserve_bytes": 11,
                    "coordinator_process_reserve_bytes": None,
                    "twin_process_reserve_bytes": 22}
        self.assertEqual(controller.host_setup_process_reserve(reserves, False, -1), 0)
        self.assertEqual(controller.host_setup_process_reserve(reserves, False, 0), 11)
        self.assertEqual(controller.host_setup_process_reserve(reserves, True, -1), 22)
        self.assertEqual(controller.host_setup_process_reserve({}, False, 0), 0)
        for bad in (-1, 1.5, True):
            with self.assertRaises(controller.SafetyError):
                controller.host_setup_process_reserve(
                    {"owner_process_reserve_bytes": bad}, False, 0)

    def test_host_setup_min_free_selects_the_role_and_sizes_hugepages(self):
        floors = {"owner_min_free_bytes": 11,
                  "coordinator_min_free_bytes": None,
                  "twin_min_free_bytes": 22}
        self.assertEqual(controller.host_setup_min_free(floors, False, -1), 0)
        self.assertEqual(controller.host_setup_min_free(floors, False, 0), 11)
        self.assertEqual(controller.host_setup_min_free(floors, True, -1), 22)
        self.assertEqual(controller.host_setup_min_free({}, False, 0), 0)
        for bad in (-1, 1.5, True):
            with self.subTest(bad=bad), self.assertRaises(controller.SafetyError):
                controller.host_setup_min_free(
                    {"owner_min_free_bytes": bad}, False, 0)
        gib = 1024**3
        mem_total = 125_178_604 * 1024
        hugepage = 2 * 1024**2
        cache, anon, floor = 16 * gib, 177_889_280, 1 * gib
        without = controller.host_setup_pages(mem_total, hugepage, cache, anon)
        with_floor = controller.host_setup_pages(
            mem_total, hugepage, cache, anon, floor)
        self.assertEqual(without - with_floor, floor // hugepage)
        normal = mem_total - with_floor * hugepage
        target = cache + anon + controller.HOST_SETUP_RESERVE_BYTES + floor
        self.assertGreaterEqual(normal, target)
        self.assertLess(normal - target, hugepage)
        self.assertEqual(with_floor, 50_285)

    def test_host_setup_cap_allows_none_and_rejects_bad_values(self):
        # A missing key and an explicit None both mean unlimited.
        self.assertIsNone(controller.host_setup_cap({}, False, -1))
        self.assertIsNone(controller.host_setup_cap({"owner_page_cache_bytes": None}, False, 0))
        # The rehearsal carries no owner cap.
        rehearsal = {"coordinator_page_cache_bytes": 100, "owner_page_cache_bytes": None,
                     "twin_page_cache_bytes": None}
        self.assertIsNone(controller.host_setup_cap(rehearsal, False, 0))
        for bad in (0, -5, 1.5, True):
            with self.subTest(bad=bad), self.assertRaises(controller.SafetyError):
                controller.host_setup_cap({"coordinator_page_cache_bytes": bad}, False, -1)

    def test_owner_anon_sample_reads_rss_anon_and_meminfo(self):
        config = config_fixture()
        request = {"index": 0, "action": "owner_anon_sample", "case_id": "w4case"}
        with patch.object(controller, "verify_local_identity", return_value={}), \
                patch.object(controller, "guarded", side_effect=lambda path, *a, **k: Path(path)), \
                patch.object(controller, "unit_name", return_value="kvcloud-test-storage-0"), \
                patch.object(controller, "unit_status", return_value={"MainPID": str(os.getpid())}):
            result = controller.guest_operation(config, request, clients_fixture(config))
        self.assertEqual(result["case_id"], "w4case")
        self.assertEqual(result["host_index"], 0)
        self.assertEqual(result["pid"], os.getpid())
        self.assertGreater(result["rss_anon_bytes"], 0)
        self.assertIn("MemTotal", result["meminfo"])

    def test_owner_anon_sample_records_hugepage_counts_unscaled(self):
        config = config_fixture()
        request = {"index": 0, "action": "owner_anon_sample", "case_id": "w4case"}
        meminfo_text = "\n".join([
            "MemTotal:       125178604 kB",
            "MemAvailable:   120000000 kB",
            "Cached:            1024 kB",
            "HugePages_Total:   50285",
            "HugePages_Free:      123",
            "Hugepagesize:       2048 kB",
        ])
        original_read = Path.read_text

        def read(path, *args, **kwargs):
            if str(path) == "/proc/meminfo":
                return meminfo_text
            if str(path) == "/proc/sys/vm/min_free_kbytes":
                return "4096\n"
            return original_read(path, *args, **kwargs)

        with patch.object(controller, "verify_local_identity", return_value={}), \
                patch.object(controller, "guarded", side_effect=lambda path, *a, **k: Path(path)), \
                patch.object(controller, "unit_name", return_value="kvcloud-test-storage-0"), \
                patch.object(controller, "unit_status", return_value={"MainPID": str(os.getpid())}), \
                patch.object(Path, "read_text", read):
            result = controller.guest_operation(config, request, clients_fixture(config))
        self.assertEqual(result["meminfo"]["HugePages_Total"], 50_285,
                         "HugePages_Total is a page count, not KiB")
        self.assertEqual(result["meminfo"]["HugePages_Free"], 123,
                         "HugePages_Free is a page count, not KiB")
        self.assertEqual(result["nr_hugepages"], 50_285,
                         "nr_hugepages names the unscaled page count")
        self.assertEqual(result["meminfo"]["MemTotal"], 125_178_604 * 1024,
                         "memory-sized meminfo fields remain in bytes")
        self.assertEqual(result["min_free_kbytes"], 4096)

    def test_owner_anon_sample_keeps_rdma_queue_failure_tail(self):
        config = config_fixture()
        request = {"index": 0, "action": "owner_anon_sample", "case_id": "w4case"}
        lines = [
            "nvmet_rdma: failed to create_qp ret= -12",
            "nvmet_rdma_alloc_queue: creating RDMA queue failed (-12)",
            "page allocation failure: order:7, mode:0xcc0(GFP_KERNEL)",
            "nvmet_rdma: queue headroom check passed",
            "unrelated driver headroom message",
        ]
        with patch.object(controller, "verify_local_identity", return_value={}), \
                patch.object(controller, "guarded", side_effect=lambda path, *a, **k: Path(path)), \
                patch.object(controller, "unit_name", return_value="kvcloud-test-storage-0"), \
                patch.object(controller, "unit_status", return_value={"MainPID": str(os.getpid())}), \
                patch.object(controller, "command", return_value="\n".join(lines)):
            result = controller.guest_operation(config, request, clients_fixture(config))
        self.assertIn(lines[0], result["dmesg_nvme_tail"])
        self.assertIn(lines[1], result["dmesg_nvme_tail"])
        self.assertIn(lines[2], result["dmesg_nvme_tail"])
        self.assertIn(lines[3], result["dmesg_nvme_tail"])
        self.assertNotIn(lines[4], result["dmesg_nvme_tail"])
        self.assertEqual(result["kernel_oom"], [])

    def test_owner_anon_sample_rejects_bad_requests(self):
        config = config_fixture()
        base = {"index": 0, "action": "owner_anon_sample", "case_id": "w4"}
        with patch.object(controller, "verify_local_identity", return_value={}), \
                patch.object(controller, "guarded", side_effect=lambda path, *a, **k: Path(path)), \
                patch.object(controller, "unit_name", return_value="kvcloud-test-storage-0"):
            for bad, message in (({**base, "extra": 1}, "owner_anon_sample request keys"),
                                 ({**base, "case_id": ""}, "owner_anon_sample case_id")):
                with self.subTest(bad=bad), self.assertRaisesRegex(controller.SafetyError, message):
                    controller.guest_operation(config, bad, clients_fixture(config))
            # A unit with no main process cannot be sampled.
            with patch.object(controller, "unit_status", return_value={"MainPID": "0"}), \
                    self.assertRaisesRegex(controller.SafetyError, "no main process"):
                controller.guest_operation(config, base, clients_fixture(config))

    def test_compact_snapshots_contact_only_two_hosts(self):
        config = config_fixture()
        config["fleet"]["nodes"] = config["fleet"]["nodes"][:1]
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.request = Mock(side_effect=lambda index, request, **kwargs: {"index": index})
        result = runtime.all_hosts({"action": "bootstrap"})
        self.assertEqual(result, [{"index": -1}, {"index": 0}])
        self.assertEqual(sorted(call.args[0] for call in runtime.request.call_args_list), [-1, 0])

    def test_compact_accepts_native_and_leased_cases_without_extra_hosts(self):
        # The compact dispatch under test; the selection itself no longer launches.
        launchable = patch.object(controller.cloud_campaign, "require_launchable")
        launchable.start()
        self.addCleanup(launchable.stop)
        config = config_fixture()
        config["fleet"]["nodes"] = config["fleet"]["nodes"][:1]
        config["spec"].update(mode="focused", selection="nvmeof_path_core")
        runtime = controller.Controller(config, clients_fixture(config))
        matrix = controller.cloud_campaign.make_focused_matrix("nvmeof_path_core")
        native = next(job for job in matrix if job["case_kind"] == "native_op")
        remote = next(job for job in matrix if job["case_kind"] == "remote_put")
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            for job in (native, remote):
                with self.subTest(kind=job["case_kind"]), \
                     patch.object(controller, "guarded", side_effect=RuntimeError("guard reached")):
                    with self.assertRaisesRegex(RuntimeError, "guard reached"):
                        runtime.run_case(job)

    def test_compact_backend_cleanup_uses_only_fleet_hosts(self):
        config = config_fixture()
        config["fleet"]["nodes"] = config["fleet"]["nodes"][:1]
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.active_backend = "tikv"
        runtime.cleanup_deadline = Mock(return_value=300)
        runtime.cleanup_timeout = Mock(return_value=30)
        runtime.request = Mock(return_value={"status": "reset", "data_empty": True,
                                             "initialization_removed": True})
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            runtime.stop_backend()
        self.assertEqual([call.args[0] for call in runtime.request.call_args_list], [-1, 0] * 3)

    def test_invalid_one_owner_case_rejected_before_directory_creation(self):
        runtime = controller.Controller(config_fixture(), clients_fixture(config_fixture()))
        runtime.run_floor_case = Mock()
        runtime.run_fio_case = Mock()
        base = {"owner_count": 1, "backend": "tidehunter_tcp", "case_kind": "remote_put",
                "durability_tier": "synchronous", "case_id": "case"}
        cases = [{**base, "case_kind": kind} for kind in (
            "net_floor", "ssd_floor", "ssd_write_floor", "fio_floor", "hybrid_put",
            "sealed_knee", "interference", "media_read", "block_trace", "unknown", None)]
        cases += [{**base, "backend": backend} for backend in ("native", "tidehunter_verbs", "tidehunter_nvme_tcp")]
        cases += [{**base, "durability_tier": tier} for tier in ("native", None)]
        cases += [{**base, "sealed_dataset": {}}, {**base, "nvmeof_route": "live"},
                  {**base, "owner_count": 2}, {**base, "owner_count": True}]
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            for job in cases:
                with self.subTest(job=job), self.assertRaises(ValueError):
                    runtime.run_case(job)
            self.assertEqual(list(runtime.root.iterdir()), [])
        runtime.run_floor_case.assert_not_called()
        runtime.run_fio_case.assert_not_called()

    def test_preparation_launches_and_receipts_only_selected_owners(self):
        import yaml
        for count in (1, 5):
            config = config_fixture()
            runtime = controller.Controller(config, clients_fixture(config))
            runtime.remaining = Mock(return_value=300)
            runtime.request = Mock(return_value={"receipt": "proof"})
            job = {"case_id": "case", "backend": "tidehunter_nvme_tcp", "owner_count": count,
                   "nvmeof_route": "live", "keys": 16, "warmup_operations": 1, "measurement_operations": 2,
                   "coordinator_cache_bytes": 0, "owner_history_diagnostics": True}
            with tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp)
                def prepare(argv, **kwargs):
                    prep = json.loads((directory / "prepare-input.json").read_text())
                    self.assertEqual(prep["owner_wal_geometry"], "research")
                    self.assertNotIn("owner_read_resident_first", prep)
                    self.assertNotIn("owner_read_memory_allowance_bytes", prep)
                    self.assertNotIn("owner_read_workers", prep)
                    self.assertEqual(prep["addresses"], [
                        host["address"] + ":9400" for host in config["fleet"]["nodes"][:count]])
                    prepared = directory / "prepared"
                    prepared.mkdir()
                    (prepared / "remote.json").write_text(json.dumps({"tls": {}, "live_nvme": {},
                        "storage": {"fragment_bytes": 4194304, "wal_file_bytes": 1073741824}}))
                    for index in range(count):
                        node = prepared / f"node-{index}"
                        node.mkdir()
                        (node / "launch.yaml").write_text(yaml.safe_dump({"tls": {}, "node": {"partition": {"fragment_bytes": 4194304, "wal_file_bytes": 1073741824}}}))
                with patch.object(controller, "command", side_effect=prepare), \
                     patch.object(controller, "validate_launch"), \
                     patch.object(controller, "live_nvme_preparation", return_value={}), \
                     patch.object(controller, "admit_prepared_live_client", return_value="host"), \
                     patch.object(controller, "live_target_for_owner", return_value={}), \
                     patch.object(controller, "upload_object"), \
                     patch.object(controller, "confirm_owner_durability",
                                  side_effect=lambda proof, index, nonce: {"partition": index}):
                    options = runtime.prepare_tide(job, directory)
                self.assertEqual(options, {
                    "path": str(directory / "database"), "evidence": str(directory / "read-evidence"),
                    "owners": count, "key_count": 1048576, "max_batches_per_partition": 16384,
                    "coordinator_read_cache_bytes": 0,
                    "external_remote_config": {"tls": {}, "live_nvme": {},
                        "storage": {"fragment_bytes": 4194304, "wal_file_bytes": 1073741824}},
                    "transport": {"kind": "tcp"},
                    "external_owner_durability_receipts": [
                        str((directory / "owner-durability" / f"node-{i}.durability.json").absolute())
                        for i in range(count)]})
                self.assertEqual(len(options["external_owner_durability_receipts"]), count)
                self.assertEqual(sorted(call.args[0] for call in runtime.request.call_args_list), list(range(count)))
                self.assertTrue(all(not call.args[1]["owner_history_diagnostics"]
                                    for call in runtime.request.call_args_list))
                self.assertEqual(sorted(path.name for path in (directory / "owner-durability").iterdir()),
                                 [f"node-{i}.durability.json" for i in range(count)])


    def test_owner_batch_and_cleanup_only_touch_active_owner(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.remaining = Mock(return_value=300)
        runtime.cleanup_deadline = Mock(return_value=300)
        runtime.cleanup_timeout = Mock(return_value=30)
        runtime.request = Mock(return_value={"complete": True})
        with tempfile.TemporaryDirectory() as tmp:
            runtime.active_tide = ({"case_id": "case"}, Path(tmp), [0])
            self.assertEqual(runtime.owner_batch("nvme_owner_stop", "case"), [{"complete": True}])
            runtime.stop_tide()
        self.assertEqual([call.args[0] for call in runtime.request.call_args_list], [0, 0])

    def test_only_sealed_archive_case_collects_owner_history_on_stop(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.cleanup_deadline = Mock(return_value=300)
        runtime.cleanup_timeout = Mock(return_value=30)
        archive = controller.cloud_campaign.Q0_SELECTION
        record = {"schema_version": 1, "epoch_stats": [[1, {"waits": 0}]]}
        for selection in ("nvmeof_m3_t2_2", archive):
            with self.subTest(selection=selection), tempfile.TemporaryDirectory() as tmp:
                runtime.root = Path(tmp)
                directory = runtime.root / "case"
                job = {"case_id": "case", "selection": selection, "owner_history_diagnostics": True}
                runtime.active_tide = (job, directory, [0])
                result = {"history_maintenance": record} if selection == archive else {}
                runtime.request = Mock(return_value=result)
                runtime.stop_tide()
                self.assertIs(runtime.request.call_args.args[1]["owner_history_diagnostics"], selection == archive)
                path = directory / "owner-durability/node-0.history-maintenance.json"
                self.assertIs(path.exists(), selection == archive)
                if selection == archive:
                    self.assertEqual(json.loads(path.read_text()), record)

    def test_active_owner_failure_still_cleans_only_that_owner(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.remaining = Mock(return_value=300)
        runtime.cleanup_deadline = Mock(return_value=300)
        runtime.cleanup_timeout = Mock(return_value=30)
        runtime.request = Mock(side_effect=[{"complete": False}, {"complete": True}])
        with tempfile.TemporaryDirectory() as tmp:
            runtime.active_tide = ({"case_id": "case"}, Path(tmp), [0])
            with self.assertRaises(controller.InfrastructureError):
                runtime.owner_batch("nvme_owner_stop", "case")
            runtime.stop_tide()
        self.assertEqual([call.args[0] for call in runtime.request.call_args_list], [0, 0])

    def test_inactive_hosts_have_no_owner_cgroup(self):
        config = config_fixture()
        job = next(job for job in controller.cloud_campaign.make_focused_matrix("nvmeof_path_core")
                   if job["backend"] in controller.cloud_campaign.NVME_BACKENDS)
        with patch.object(controller, "unit_status", side_effect=lambda name: {"ControlGroup": "/system.slice/" + name}):
            self.assertEqual(len(controller.owned_monitor_processes(config, 0, job)["processes"]), 1)
        for index in range(1, 5):
            self.assertEqual(controller.owned_monitor_processes(config, index, job)["processes"], [])

    def test_owner_history_requires_selected_partition_set(self):
        def boundary(count):
            return {"owner_executor": {"available": True, "partitions": {
                str(i): {"authority": {"history_loads": i + 1}} for i in range(count)}}}
        evidence = {"measurement_drained": True, "start": boundary(1), "end": boundary(1)}
        self.assertEqual(controller.owner_history_boundaries(evidence, 1), (1, 1))
        self.assertEqual(controller.owner_history_boundaries(evidence), (None, None))
        evidence["end"] = boundary(5)
        self.assertEqual(controller.owner_history_boundaries(evidence, 1), (None, None))


class TerminalTimelineAdmissionTests(unittest.TestCase):
    def test_failed_manifest_records_timeline_error_completed_manifest_rejects(self):
        error = "invalid live group storage persistence profile"
        with patch.object(controller.cloud_campaign, "admit_write_timeline",
                          side_effect=ValueError(error)) as admit:
            receipt = {}
            controller.admit_terminal_write_timeline(
                Path("/case"), {}, {}, {"status": "failed"}, receipt)
            self.assertEqual(receipt["write_timeline_admission_error"], "ValueError: " + error)
            self.assertNotIn("write_timeline", receipt)
            self.assertFalse(admit.call_args.kwargs["completed"])
            with self.assertRaisesRegex(ValueError, error):
                controller.admit_terminal_write_timeline(
                    Path("/case"), {}, {}, {"status": "completed"}, {})
            self.assertTrue(admit.call_args.kwargs["completed"])

    def test_failed_manifest_retains_valid_partial_binding(self):
        binding = {"path": "result/write-timeline.json", "sha256": "a" * 64}
        with patch.object(controller.cloud_campaign, "admit_write_timeline", return_value=binding):
            receipt = {}
            controller.admit_terminal_write_timeline(
                Path("/case"), {}, {}, {"status": "failed"}, receipt)
            self.assertEqual(receipt["write_timeline"], binding)
            self.assertNotIn("write_timeline_admission_error", receipt)


class OwnerFailureEvidenceTests(unittest.TestCase):

    def test_owner_capture_precedes_guard_and_retains_partial_failures(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            runtime.active_tide = ({"case_id": "owner"}, directory, [0, 1])
            runtime.tide_cleanup_forbidden = True
            def request(index, request, **kwargs):
                self.assertEqual(request, {"action": "tide_evidence", "case_id": "owner"})
                if index == 1:
                    raise RuntimeError("host unavailable")
                return {"unit": {"available": True}, "journal": {"available": True, "text": "first owner error"}}
            runtime.request = Mock(side_effect=request)
            rows = runtime.failure_owner_evidence(directory)
            self.assertEqual([row["index"] for row in rows], [0, 1])
            self.assertTrue(rows[0]["available"])
            self.assertFalse(rows[1]["available"])
            self.assertIn("first owner error", (directory / "server-proofs/failure-0.json").read_text())
            self.assertIn("host unavailable", (directory / "server-proofs/failure-1.json").read_text())

    def test_coordinator_journal_capture_is_bounded_and_retained(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            captures = []
            def capture(argv, **kwargs):
                captures.append(list(argv))
                return {"available": True, "text": " ".join(argv), "truncated": False,
                        "max_bytes": kwargs["max_bytes"], "returncode": 0}
            with patch.object(controller, "bounded_owner_journal",
                              return_value={"available": True, "text": "client stderr", "truncated": False}) as unit_journal, \
                 patch.object(controller, "bounded_capture", side_effect=capture):
                row = runtime.failure_coordinator_evidence(
                    directory, "case-coord", "2026-12-14T23:15:27+00:00")
            text = (directory / "server-proofs/failure-coordinator.json").read_text()
            self.assertEqual(row["path"], "server-proofs/failure-coordinator.json")
            self.assertTrue(row["available"])
            self.assertIn("client stderr", text)
            self.assertIn("--since", text)
            self.assertEqual(len(captures), 2)
            self.assertIn("-k", captures[1])
            self.assertEqual(unit_journal.call_args.args[0],
                             controller.unit_name(config, "case-coord", "client"))

    def test_coordinator_failure_evidence_attach_is_idempotent_and_records_failures(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        job = {"case_id": "case-attach"}
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            receipt = {}
            runtime.failure_coordinator_evidence = Mock(side_effect=OSError("journal unavailable"))
            runtime.attach_coordinator_failure_evidence(directory, job, "2026-12-15T00:00:00+00:00", receipt)
            self.assertEqual(receipt["failure_coordinator_evidence"]["available"], False)
            self.assertIn("journal unavailable",
                          receipt["failure_coordinator_evidence"]["reason"])
            existing = {"path": "server-proofs/failure-coordinator.json"}
            receipt = {"failure_coordinator_evidence": existing}
            runtime.failure_coordinator_evidence.reset_mock()
            runtime.attach_coordinator_failure_evidence(directory, job, None, receipt)
            runtime.failure_coordinator_evidence.assert_not_called()
            self.assertEqual(receipt["failure_coordinator_evidence"], existing)

    def test_journal_capture_limits_output_and_uses_exact_unit(self):
        process = Mock()
        process.stdout.fileno.return_value = 5
        process.poll.return_value = None
        def read(fd, count):
            self.assertEqual(fd, 5)
            return b"x" * count
        with patch.object(controller.subprocess, "Popen", return_value=process) as popen, \
             patch.object(controller.select, "select", return_value=([process.stdout], [], [])), \
             patch.object(controller.os, "read", side_effect=read):
            result = controller.bounded_owner_journal("exact-unit")
        self.assertTrue(result["truncated"])
        self.assertEqual(len(result["text"]), 1048576)
        self.assertEqual(result["max_lines"], 512)
        self.assertEqual(popen.call_args.args[0][3], "exact-unit")
        process.kill.assert_called_once()

    def test_failed_diagnostic_retains_its_actual_exit_status_and_stderr(self):
        result = controller.bounded_capture(
            [sys.executable, "-c", "import sys; sys.stderr.write('permission denied\\n'); sys.exit(7)"],
            max_bytes=1024, timeout=5)
        self.assertFalse(result["available"])
        self.assertEqual(result["returncode"], 7)
        self.assertEqual(result["text"], "permission denied\n")
        self.assertFalse(result["truncated"])

    def test_initiator_uses_only_receipt_bound_controllers_and_reports_tool_failure(self):
        config = config_fixture()
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "case"
            directory.mkdir()
            hosts = []
            for index in range(6):
                receipt = {"controller": f"nvme{index}", "controller_inode": 42,
                           "nqn": f"nqn.test.{index}", "transport": "rdma",
                           "controller_address": "traddr=10.0.0.1,trsvcid=4420"}
                controller.dump(directory / f"nvme-host-{index}.json",
                                {"phase": "connected", "exports": [{"host_receipt": receipt}]})
                hosts.append({"index": index})
            active = {"case_directory": str(directory), "hosts": hosts}
            original_read = Path.read_text
            original_stat = Path.stat
            def read_text(path, *args, **kwargs):
                if str(path).startswith("/sys/class/nvme/"):
                    name, field = path.parent.name, path.name
                    return {"subsysnqn": "nqn.test." + name[4:], "transport": "rdma",
                            "address": "traddr=10.0.0.1,trsvcid=4420"}[field]
                return original_read(path, *args, **kwargs)
            def stat(path, *args, **kwargs):
                if str(path).startswith("/sys/class/nvme/"):
                    return Mock(st_ino=42)
                return original_stat(path, *args, **kwargs)
            def capture(argv, **kwargs):
                if argv[0] == "nvme" and argv[1] == "error-log":
                    raise FileNotFoundError("nvme unavailable")
                return {"available": True, "text": "", "truncated": False}
            with patch.object(controller, "verify_local_identity"), \
                 patch.object(Path, "stat", stat), patch.object(Path, "read_text", read_text), \
                 patch.object(controller, "bounded_capture", side_effect=capture) as bounded:
                frame = controller.initiator_failure_frame(
                    config, "case", "2026-11-05T00:00:00Z", "2026-11-05T00:01:00Z", active)
            self.assertEqual(frame["controllers_omitted"], 1)
            self.assertEqual(len(frame["controllers"]), 5)
            self.assertTrue(all(not row["error_log"]["available"] for row in frame["controllers"]))
            nvme_calls = [call for call in bounded.call_args_list if call.args[0][0] == "nvme"]
            self.assertEqual(len(nvme_calls), 10)
            self.assertEqual({call.args[0][2] for call in nvme_calls},
                             {f"/dev/nvme{i}" for i in range(5)})
            self.assertTrue(all(call.kwargs == {"max_bytes": 32768, "timeout": 5} for call in nvme_calls))
            self.assertTrue(all("--log-entries=16" in call.args[0]
                                for call in nvme_calls if call.args[0][1] == "error-log"))

    def test_initiator_refuses_observation_when_host_identity_unavailable(self):
        with patch.object(controller, "verify_local_identity", side_effect=RuntimeError("unverified")), \
             patch.object(controller, "bounded_capture") as capture:
            frame = controller.initiator_failure_frame(config_fixture(), "case", "start", "end", None)
        self.assertFalse(frame["kernel_journal"]["available"])
        self.assertIn("identity", frame["controllers_unavailable"])
        capture.assert_not_called()

    def test_initiator_rejects_replaced_controller(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "case"
            directory.mkdir()
            controller.dump(directory / "nvme-host-0.json", {"phase": "connected", "exports": [
                {"host_receipt": {"controller": "nvme999999999", "controller_inode": 1,
                                  "nqn": "nqn.test", "transport": "rdma",
                                  "controller_address": "traddr=10.0.0.1"}}]})
            active = {"case_directory": str(directory), "hosts": [{"index": 0}]}
            with patch.object(controller, "verify_local_identity"), \
                 patch.object(controller, "bounded_capture", return_value={"available": True}) as capture:
                frame = controller.initiator_failure_frame(
                    config_fixture(), "case", "2026-11-05T00:00:00Z", "2026-11-05T00:01:00Z", active)
            self.assertFalse(frame["controllers"][0]["available"])
            self.assertEqual(len(capture.call_args_list), 1)
            self.assertEqual(capture.call_args.args[0][0], "journalctl")


class NvmeActionAdmissionTests(unittest.TestCase):
    def test_nvme_mutations_reject_standard_mode_and_coordinator_role(self):
        for action in ("nvme_owner_stop", "nvme_owner_target_setup", "nvme_trace_start"):
            for mode, index in (("standard", 0), ("standard-with-nvmeof", -1),
                                ("nvmeof-focused", -1), ("standard-with-live-nvmeof", -1)):
                config = config_fixture()
                config["spec"]["mode"] = mode
                with self.subTest(action=action, mode=mode, index=index), \
                     patch.object(controller, "verify_local_identity", return_value={"instanceId": "owned"}), \
                     patch.object(controller, "guarded", return_value=Path("/owned")), \
                     patch.object(controller, "command") as command:
                    with self.assertRaises(controller.SafetyError):
                        controller.guest_operation(config, {"action": action, "index": index}, {})
                    command.assert_not_called()

    def test_live_and_sealed_routes_remain_distinct(self):
        for backend in ("tidehunter_nvme_tcp", "tidehunter_nvme_rdma"):
            controller.require_supported_nvme_route({"backend": backend, "nvmeof_route": "live"})
            for job in (
                {"backend": backend, "nvmeof_route": "live", "sealed_dataset": {}},
                {"backend": backend},
                {"backend": backend, "nvmeof_route": "sealed_read"},
                {"backend": backend, "nvmeof_route": "unknown", "sealed_dataset": {}},
            ):
                with self.subTest(job=job), self.assertRaises(controller.SafetyError):
                    controller.require_supported_nvme_route(job)
            for route in (None, "sealed_read"):
                job = {"backend": backend, "sealed_dataset": {}}
                if route is not None:
                    job["nvmeof_route"] = route
                controller.require_supported_nvme_route(job)

    def test_spdk_live_requires_rdma_and_remains_distinct_from_sealed(self):
        controller.require_supported_nvme_route({"backend": "tidehunter_nvme_rdma",
            "nvmeof_route": "live", "nvmeof_target": "spdk"})
        for job in (
                {"backend": "tidehunter_nvme_tcp", "nvmeof_route": "live"},
                {"backend": "tidehunter_nvme_tcp", "nvmeof_route": "sealed_read", "sealed_dataset": {}},
                {"backend": "native", "sealed_dataset": {}}):
            with self.subTest(job=job), self.assertRaises(controller.SafetyError):
                controller.require_supported_nvme_route({**job, "nvmeof_target": "spdk"})

    def test_live_route_rejected_before_target_connection(self):
        runtime = object.__new__(controller.Controller)
        runtime.shared_tide = None
        runtime.active_nvme = None
        with self.assertRaisesRegex(controller.SafetyError, "live NVMe route"):
            runtime.connect_nvme({"backend": "tidehunter_nvme_tcp", "nvmeof_route": "live"}, Path("/unused"))

    def test_aws_live_case_rejected_before_owner_start(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        job = next(row for row in controller.cloud_campaign.make_matrix(config["spec"]) if row["backend"] == "native")
        job = {**job, "backend": "tidehunter_nvme_tcp", "nvmeof_route": "live",
               "durability_tier": "native"}
        runtime.guard = Mock()
        runtime.select_monitoring = Mock()
        runtime.finish_monitoring = Mock()
        runtime.prepare_tide = Mock()
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with self.assertRaisesRegex(controller.SafetyError, "pair qualification"):
                runtime.run_case(job)
        runtime.prepare_tide.assert_not_called()

    def test_live_pair_admission_failure_aborts_before_owner_start(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        job = next(row for row in controller.cloud_campaign.make_matrix(config["spec"]) if row["backend"] == "native")
        job = {**job, "backend": "tidehunter_nvme_tcp", "nvmeof_route": "live",
               "durability_tier": "native"}
        runtime.config["platform"] = {"name": "gcp", "runtime": {}}
        runtime.guard = Mock()
        runtime.select_monitoring = Mock()
        runtime.finish_monitoring = Mock()
        runtime.prepare_tide = Mock()
        platform = Mock()
        platform.admit_live_qualification.side_effect = ValueError("pair mismatch")
        with tempfile.TemporaryDirectory() as tmp, patch.object(controller, "platform_module", return_value=platform):
            runtime.root = Path(tmp)
            with self.assertRaisesRegex(controller.SafetyError, "pair qualification failed"):
                runtime.run_case(job)
        runtime.prepare_tide.assert_not_called()

    def test_live_preparation_binds_owner_address_and_stable_host_identity(self):
        config = config_fixture()
        config["spec"]["mode"] = "standard-with-live-nvmeof"
        config["spec"]["backends"] = ["tidehunter_nvme_tcp"]
        prep = controller.live_nvme_preparation(config, "case-1", "tcp")
        self.assertEqual(prep["addresses"], [node["address"] for node in config["fleet"]["nodes"]])
        host_nqn = "nqn.2014-08.org.nvmexpress:uuid:12345678-1234-4234-8234-123456789abc"
        self.assertEqual(controller.live_host_identity(host_nqn),
                         list(controller.uuid.UUID(host_nqn.rsplit(":", 1)[1]).bytes))
        target = controller.live_target_for_owner(config, "case-1", 2, "tcp", host_nqn)
        self.assertEqual(target["address"], config["fleet"]["nodes"][2]["address"])
        self.assertEqual(target["state_dir"], config["fleet"]["data_root"] + "/cells/case-1/node-2/live-nvmeof")
        with self.assertRaises(controller.SafetyError):
            controller.live_nvme_preparation(config, "case-1", "rdma")

    def test_live_preparation_sizes_targets_for_the_case_owner_count(self):
        # A standard-with-live-nvmeof campaign has no config jobs; the W4-K
        # rehearsal one-owner cell must not get every fleet owner's address.
        config = config_fixture()
        config["spec"]["mode"] = "standard-with-live-nvmeof"
        config["spec"]["backends"] = ["tidehunter_nvme_tcp"]
        one = {"case_id": "case-one-owner", "owner_count": 1}
        with patch.object(controller, "controller_matrix", return_value=[one]):
            prep = controller.live_nvme_preparation(config, "case-one-owner", "tcp")
        self.assertEqual(prep["addresses"], [config["fleet"]["nodes"][0]["address"]])


    def test_live_spdk_boundary_retains_partial_owner_failures(self):
        runtime = object.__new__(controller.Controller)
        runtime.config = config_fixture()
        def request(index, request, **kwargs):
            if index == 2:
                raise RuntimeError("owner unavailable")
            return {"case_id": "case-1", "index": index, "target": {"daemon": {"pid": index + 1}}}
        runtime.request = Mock(side_effect=request)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            proof = runtime.spdk_boundary(directory, "start",
                                          {"case_id": "case-1", "nvmeof_route": "live"})
            rows = json.loads((directory / proof["path"]).read_text())
            self.assertEqual(len(rows), 5)
            self.assertEqual(rows[2]["available"], False)
            self.assertIn("owner unavailable", rows[2]["reason"])
            self.assertIn("target", rows[0])


class CgroupMemoryGuestTests(unittest.TestCase):
    def test_dispatch_binds_client_and_owner_to_exact_service_cgroups(self):
        import owner_ftrace
        config = config_fixture()
        case = "replay-1"
        with tempfile.TemporaryDirectory() as root, \
             patch.object(controller, "guarded", side_effect=lambda path, *args, **kwargs: Path(path)), \
             patch.object(controller, "verify_local_identity"), \
             patch.object(controller, "platform_module", return_value=object()):
            config["fleet"]["data_root"] = root
            for index, role in ((-1, "client"), (0, "storage-0")):
                with self.subTest(role=role):
                    service = controller.unit_name(config, case, role) + ".service"
                    cgroup = "/system.slice/" + service
                    directory = Path(root) / "cells" / case / "cgroup-memory" / role
                    sampler = {"directory": str(directory)}
                    start = {"action": "cgroup_memory_start", "case_id": case, "index": index}
                    with patch.object(controller, "unit_status", return_value={"ControlGroup": cgroup}), \
                         patch.object(owner_ftrace, "start_memory", return_value=sampler) as worker:
                        self.assertEqual(controller.guest_operation(config, start, {}), {"role": role, **sampler})
                    self.assertEqual(worker.call_args.args[:2], (directory, Path("/sys/fs/cgroup" + cgroup)))
                    with patch.object(owner_ftrace, "stop_memory", return_value={"available": True}) as worker:
                        result = controller.guest_operation(config, {**start, "action": "cgroup_memory_stop"}, {})
                        self.assertEqual(result, {"role": role, "physical_host_index": index, "available": True})
                    worker.assert_called_once_with(sampler)
                    with patch.object(controller, "unit_status", return_value={"ControlGroup": cgroup + "/child"}), \
                         self.assertRaisesRegex(controller.InfrastructureError, "CGROUP_MEMORY_UNAVAILABLE"):
                        controller.guest_operation(config, start, {})


class TracerCleanupTests(unittest.TestCase):
    def test_partial_start_is_stopped_and_evidence_is_bounded(self):
        receipt = {}
        rows = [{"available": False, "reason": "coordinator"}] + [
            {"available": False, "state_dir": f"/owned/{i}", "reason": "tracing unavailable",
             "raw_events": ["retained separately"]} for i in range(5)]
        stop = Mock(return_value=rows)
        self.assertTrue(controller.cleanup_unfinished_tracer(True, False, stop, receipt))
        stop.assert_called_once_with()
        self.assertTrue(receipt["cold_device_cleanup_complete"])
        self.assertNotIn("raw_events", receipt["cold_device_cleanup"][1])

    def test_unconfirmed_stop_aborts_next_case_and_retains_error(self):
        for stop in (Mock(side_effect=TimeoutError("lost response")),
                     Mock(return_value={"available": False, "state_dir": "/owned", "reason": "collector stop timed out"}),
                     Mock(return_value={"available": False, "state_dir": "/owned", "cleanup_error": "instance busy"})):
            receipt = {}
            self.assertFalse(controller.cleanup_unfinished_tracer(True, False, stop, receipt))
            self.assertFalse(receipt["cold_device_cleanup_complete"])
            stop.assert_called_once_with()

    def test_completed_or_never_started_tracer_is_not_stopped_twice(self):
        stop = Mock(side_effect=AssertionError("unexpected stop"))
        self.assertTrue(controller.cleanup_unfinished_tracer(False, False, stop, {}))
        self.assertTrue(controller.cleanup_unfinished_tracer(True, True, stop, {}))
        stop.assert_not_called()

    def test_identity_probe_zero_events_is_ready_and_stops(self):
        start = {"available": True, "backend": "bpftrace-request-identity", "state_dir": "/owned"}
        end = start | {"read_issues": 0, "read_completions": 0, "qualified": False}
        with patch.object(controller, "command", side_effect=[json.dumps(start), json.dumps(end)]) as run:
            proof = controller.probe_trace_capability("/collector", "/wal", "/owned", 30, {})
        self.assertTrue(proof["identity_backend_available"])
        self.assertTrue(proof["cleanup_complete"])
        self.assertEqual(run.call_count, 2)
        self.assertEqual(run.call_args_list[1].args[0][3], "stop")

    def test_probe_reports_attach_gap_and_always_attempts_stop(self):
        fallback = {"available": True, "state_dir": "/owned"}
        with patch.object(controller, "command", side_effect=[json.dumps(fallback), json.dumps(fallback)]) as run:
            proof = controller.probe_trace_capability("/collector", "/wal", "/owned", 30, {})
        self.assertFalse(proof["identity_backend_available"])
        self.assertTrue(proof["cleanup_complete"])
        self.assertTrue(proof["gaps"])
        self.assertEqual(run.call_count, 2)
        with patch.object(controller, "command", side_effect=[RuntimeError("start lost"), RuntimeError("stop lost")]) as run:
            proof = controller.probe_trace_capability("/collector", "/wal", "/owned", 30, {})
        self.assertFalse(proof["cleanup_complete"])
        self.assertEqual(run.call_count, 2)

    def test_device_terminal_evidence_preserves_host_scope_and_unknowns(self):
        stop = [{"available": False, "reason": "coordinator not traced"}] + [
            {"available": i != 2, "read_issues": None if i == 2 else i,
             "matched_reads": None, "raw_events": ["not exported"]} for i in range(5)]
        stop[3]["reason"] = "tracefs startup ring unavailable"
        stop[3]["identity_attempt"] = {"returncode": 1, "stderr": "root required"}
        actual = controller.terminal_device_evidence({"backend": "tidehunter_tcp"}, {"cold_device_evidence": stop})
        self.assertEqual([row["host_index"] for row in actual], list(range(5)))
        self.assertIsNone(actual[2]["evidence"]["read_issues"])
        self.assertEqual(actual[2]["evidence"]["identity_attempt"]["returncode"], 1)
        self.assertEqual(actual[2]["evidence"]["reason"], "tracefs startup ring unavailable")
        self.assertNotIn("raw_events", actual[0]["evidence"])
        native = controller.terminal_device_evidence({"backend": "native"},
                    {"cold_device_evidence": {"available": False, "reason": "unavailable"}})
        self.assertEqual(native, [{"host_index": -1, "evidence": {"available": False, "reason": "unavailable"}}])
        self.assertIsNone(controller.terminal_device_evidence({"backend": "tidehunter_tcp"},
                    {"cold_device_evidence": {"available": False, "reason": "host unknown"}}))


def physical_fixture():
    return [{"qualification_only": False, "independent_nvme_admitted": True,
             "host_identity": {"boot_id": f"boot-{i}"},
             "block_devices": {"blockdevices": [{"model": "Amazon EC2 NVMe Instance Storage", "serial": f"serial-{i}"}]}}
            for i in range(6)]
class MissingS3ObjectError(Exception):
    response = {"Error": {"Code": "NoSuchKey"}}



class ConfigTests(unittest.TestCase):
    def test_offline_validation_needs_no_sdk_or_health(self):
        config = config_fixture()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text(json.dumps(config))
            with patch.object(controller, "make_clients", side_effect=AssertionError("offline opened AWS")), patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(controller.main(["plan", "--config", str(path), "--output", str(Path(tmp) / "plan.json")]), 0)
            value = json.loads((Path(tmp) / "plan.json").read_text())
            self.assertEqual(set(j["backend"] for j in value["jobs"]), set(controller.cloud_campaign.BACKENDS))
            self.assertIn("no cloud health", value["scope"])

    def test_valkey_external_role_inventory_has_five_primaries_and_no_control_server(self):
        config = config_fixture()
        job = next(job for job in controller.cloud_campaign.make_matrix(config["spec"])
                   if job["backend"] == "valkey_tcp")
        with patch.object(controller, "unit_status", side_effect=lambda name: {"ControlGroup": "/system.slice/" + name}):
            coordinator = controller.owned_monitor_processes(config, -1, job)
        self.assertEqual([item["role"] for item in coordinator["processes"]], ["client"])
        options = controller.cloud_layout.backend_options(config["fleet"], "valkey_tcp", "/tmp/client")
        self.assertEqual(options["nodes"], [f"10.0.0.{i+2}:6379" for i in range(5)])
        self.assertEqual((options["required_primary_nodes"], options["required_replication_factor"]), (5, 1))
        roles = []
        for index in range(5):
            deployment = controller.cloud_layout.node_config(config["fleet"], "valkey_tcp", index)
            self.assertEqual(len(deployment["containers"]), 1)
            role = deployment["containers"][0]["service"]
            with patch.object(controller.cloud_layout, "inspect_container", return_value={}), \
                    patch.object(controller, "docker_monitor_identity", return_value={
                        "container_id": str(index) * 64, "pid": 100 + index,
                        "cgroup": f"/owned/valkey-{index}"}):
                observed = controller.owned_monitor_processes(config, index, job)
            self.assertEqual(observed["missing"], [])
            self.assertEqual(observed["processes"], [{"role": role, "cgroup": f"/owned/valkey-{index}"}])
            roles.append(role)
        self.assertEqual(len(set(roles)), 5)


    def test_account_duplicate_nonphysical_and_extra_fields_rejected(self):
        mutations = [lambda c: c.update(account="000000000000"),
            lambda c: c["fleet"]["nodes"][0].update(instance_id=c["fleet"]["coordinator"]["instance_id"]),
            lambda c: c["fleet"].update(qualification_only=True), lambda c: c.update(access_key="not-admitted"),
            lambda c: c.update(prefix="another-run"), lambda c: c.update(deadline_utc="2099-01-01T02:00:00")]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                config = config_fixture()
                mutate(config)
                with self.assertRaises((controller.SafetyError, ValueError)):
                    controller.validate_config(config)

    def test_guarded_paths_refuse_escape_and_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "link").symlink_to(root / "outside")
            for path in (root / ".." / "escape", root / "link" / "file", root.parent / "foreign"):
                with self.subTest(path=path), self.assertRaises(controller.SafetyError):
                    controller.guarded(path, root)

    def test_systemd_limits_and_provider_environment_are_explicit(self):
        config = config_fixture()
        argv = controller.systemd_argv(config, "0000-test", "storage-0", 4, 8192, 60, [config["binary"], "launch.yaml"])
        for expected in ("--property=CPUQuota=400%", "--property=MemoryMax=8192M", "--property=MemorySwapMax=0",
                         "--property=LimitMEMLOCK=infinity", "--property=RuntimeMaxSec=60",
                         "--setenv=LD_LIBRARY_PATH=" + config["fdb_library_dir"],
                         "--property=IOAccounting=yes",
                         "--property=RemainAfterExit=yes", "--property=CPUAccounting=yes", "--property=MemoryAccounting=yes"):
            self.assertIn(expected, argv)
        self.assertNotIn("--scope", argv)  # The service manager, not SSM, is the long-lived parent.
        argv = controller.systemd_argv(config, "0000-test", "storage-0", 4, 8192, 60, ["node"],
                                      setenv={"TIDEHUNTER_HISTORY_DIAGNOSTICS": "1"})
        self.assertIn("--setenv=TIDEHUNTER_HISTORY_DIAGNOSTICS=1", argv)
        config["spec"]["max_extension_seconds"] = 1800
        argv = controller.systemd_argv(config, "0000-test", "storage-0", 4, 8192, 60,
                                      [config["binary"], "launch.yaml"])
        self.assertIn("--property=RuntimeMaxSec=1860", argv)
        config["spec"]["max_extension_seconds"] = -1
        with self.assertRaises(controller.SafetyError):
            controller.systemd_argv(config, "0000-test", "storage-0", 4, 8192, 60,
                                    [config["binary"], "launch.yaml"])

    def test_controller_reads_its_real_deadline_from_the_local_file(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config), clock=lambda: 100.0)
        runtime.max_extension_seconds = 1800
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            runtime.deadline_file = runtime.root / "deadline.json"
            runtime.end = 100.0 + 3600
            runtime.work_end = runtime.end - runtime.export_reserve_seconds
            runtime._write_initial_deadline()
            document = json.loads(runtime.deadline_file.read_text())
            self.assertEqual(document["max_extension_seconds"], 1800)
            self.assertEqual(document["export_reserve_seconds"],
                             runtime.export_reserve_seconds)
            self.assertEqual(document["base_deadline_utc"],
                             document["deadline_utc"])
            base = controller.timestamp(document["deadline_utc"]).timestamp()
            extended = base + 600
            document["deadline_utc"] = controller.datetime.fromtimestamp(
                extended, controller.timezone.utc).isoformat()
            runtime.deadline_file.write_text(json.dumps(document))
            remaining = runtime.remaining()
            self.assertAlmostEqual(
                remaining,
                (extended - controller.utc().timestamp())
                - runtime.export_reserve_seconds, delta=1.0)
            document["deadline_utc"] = controller.datetime.fromtimestamp(
                base + 1801, controller.timezone.utc).isoformat()
            runtime.deadline_file.write_text(json.dumps(document))
            with self.assertRaisesRegex(controller.SafetyError, "outside its bounds"):
                runtime.remaining()


class FabricAdmissionTests(unittest.TestCase):
    def test_aws_tcp_startup_publishes_receipt_without_provider_probes(self):
        config = config_fixture()
        clients = clients_fixture(config)
        stored = {}
        clients["s3"].put_object.side_effect = lambda **value: stored.update(value)
        clients["s3"].head_object.side_effect = lambda **_: {
            "ContentLength": len(stored["Body"]), "Metadata": stored["Metadata"]}
        with tempfile.TemporaryDirectory() as tmp, patch.object(controller, "command") as command:
            result = controller.admit_fabrics(config, 2, clients, Path(tmp))
            receipt = json.loads((Path(tmp) / "fabric-admission.json").read_text())
        command.assert_not_called()
        self.assertEqual(result, receipt)
        self.assertTrue(receipt["complete"])
        self.assertEqual(receipt["instance_id"], config["fleet"]["nodes"][2]["instance_id"])
        self.assertEqual(receipt["source_sha256"], config["source_sha256"])
        self.assertEqual(receipt["binary_sha256"], config["binary_sha256"])
        self.assertEqual(receipt["probes"], {})
        self.assertIn("TCP control", receipt["scope"])
        self.assertEqual(json.loads(stored["Body"]), receipt)

    def test_tcp_receipt_export_failure_is_not_admitted(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["s3"].put_object.side_effect = OSError("receipt upload unavailable")
        with tempfile.TemporaryDirectory() as tmp, patch.object(controller, "command") as command:
            with self.assertRaisesRegex(OSError, "receipt upload unavailable"):
                controller.admit_fabrics(config, -1, clients, Path(tmp))
        command.assert_not_called()


class OwnershipTests(unittest.TestCase):
    def test_exact_six_current_hosts_required(self):
        config = config_fixture()
        good = instance_response(config)
        controller.verify_instances(config, good)
        mutations = [lambda r: r["Reservations"][0].update(OwnerId="000000000000"),
            lambda r: r["Reservations"][0]["Instances"].pop(),
            lambda r: r["Reservations"][0]["Instances"].append(copy.deepcopy(r["Reservations"][0]["Instances"][0])),
            lambda r: r["Reservations"][0]["Instances"][0].update(PrivateIpAddress="10.9.9.9"),
            lambda r: r["Reservations"][0]["Instances"][0]["Tags"].append({"Key": "RunId", "Value": "foreign"}),
            lambda r: r["Reservations"][0]["Instances"][0]["Tags"].append({"Key": "ExpiresAt", "Value": "2098-01-01T00:00:00Z"})]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                broken = copy.deepcopy(good)
                mutate(broken)
                with self.assertRaises(controller.SafetyError):
                    controller.verify_instances(config, broken)

    def test_expired_fleet_allows_cleanup_but_not_work(self):
        config = config_fixture()
        now = datetime(2100, 1, 1, tzinfo=timezone.utc)
        with self.assertRaises(controller.DeadlineError):
            controller.verify_instances(config, instance_response(config), now=now)
        self.assertEqual(len(controller.verify_instances(config, instance_response(config), terminating=True, now=now)), 6)

    def test_pending_is_readiness_only_never_work_admission(self):
        config = config_fixture()
        response = instance_response(config)
        response["Reservations"][0]["Instances"][2]["State"]["Name"] = "pending"
        controller.verify_instances(config, response, starting=True)
        with self.assertRaises(controller.InfrastructureError):
            controller.verify_instances(config, response)

    def test_foreign_tag_aborts_termination_entirely(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ec2"].describe_instances.return_value["Reservations"][0]["Instances"][4]["Tags"].append({"Key": "ManagedBy", "Value": "foreign"})
        runtime = controller.Controller(config, clients)
        with self.assertRaises(controller.SafetyError):
            runtime.terminate()
        clients["ec2"].terminate_instances.assert_not_called()

    def test_expiry_cannot_change_after_initial_ownership_admission(self):
        config = config_fixture()
        clients = clients_fixture(config)
        runtime = controller.Controller(config, clients)
        runtime.guard()
        for host in clients["ec2"].describe_instances.return_value["Reservations"][0]["Instances"]:
            host["Tags"].append({"Key": "ExpiresAt", "Value": "2099-01-01T03:00:00Z"})
        with self.assertRaisesRegex(controller.SafetyError, "deadline differs|immutable startup admission"):
            runtime.terminate()
        clients["ec2"].terminate_instances.assert_not_called()

    def test_termination_targets_only_admitted_ids_and_validates_response(self):
        config = config_fixture()
        clients = clients_fixture(config)
        runtime = controller.Controller(config, clients)
        runtime.terminate()
        clients["ec2"].terminate_instances.assert_called_once_with(InstanceIds=runtime.ids)
        clients["ec2"].terminate_instances.return_value = {"TerminatingInstances": []}
        with self.assertRaises(controller.InfrastructureError):
            runtime.terminate()

    def test_physical_independence_requires_actual_unique_boot_and_nvme(self):
        controller.validate_physical_proofs(physical_fixture())
        for field in ("boot", "serial", "qualification", "admission"):
            proofs = physical_fixture()
            if field == "boot":
                proofs[1]["host_identity"]["boot_id"] = proofs[0]["host_identity"]["boot_id"]
            elif field == "serial":
                proofs[1]["block_devices"] = proofs[0]["block_devices"]
            elif field == "qualification":
                proofs[2]["qualification_only"] = True
            else:
                proofs[2]["independent_nvme_admitted"] = False
            with self.subTest(field=field), self.assertRaises(controller.SafetyError):
                controller.validate_physical_proofs(proofs)


class CounterAdmissionTests(unittest.TestCase):
    def test_current_live_evidence_needs_no_retired_owner_read_configuration(self):
        job = {"backend": "tidehunter_nvme_rdma", "nvmeof_route": "live", "coordinator_cache_bytes": 0,
               "owner_read_resident_first": True}
        evidence = {"schema_version": 1, "backend": "tidehunter_live_nvmeof",
                    "coordinator": {"read_rpc_count": 0, "cache": {"budget_bytes": 0}}}
        controller.verify_counter_evidence(job, evidence)
        with self.assertRaisesRegex(controller.SafetyError, "actual owner configurations"):
            controller.verify_counter_evidence(job | {"selection": controller.cloud_campaign.Q0_SELECTION}, evidence)

    def test_zero_hits_is_observation_not_fabricated_cache_success(self):
        job = {"backend": "tidehunter_tcp", "coordinator_cache_bytes": 128 * 1024**2}
        evidence = {"schema_version": 1, "backend": "tidehunter_tcp",
            "coordinator": {"read_rpc_count": 42, "cache": {"budget_bytes": 128 * 1024**2, "hits": 0}},
            "owner_read_configuration": [{"partition": i} for i in range(5)]}
        controller.verify_counter_evidence(job, evidence)
        for mutation in (lambda x: x["coordinator"]["cache"].update(budget_bytes=0),
                         lambda x: x.update(coordinator=None),
                         lambda x: x["owner_read_configuration"][0].update(partition=1),
                         lambda x: x["owner_read_configuration"].pop()):
            broken = copy.deepcopy(evidence)
            mutation(broken)
            with self.assertRaises(controller.SafetyError):
                controller.verify_counter_evidence(job, broken)

    def test_live_and_sealed_counter_identities_are_distinct(self):
        evidence = {"schema_version": 1, "coordinator": {
            "read_rpc_count": 0, "cache": {"budget_bytes": 0}},
            "owner_read_configuration": [{"partition": i} for i in range(5)]}
        for backend in ("tidehunter_nvme_tcp", "tidehunter_nvme_rdma"):
            for route, actual in (("sealed_read", backend + "_sealed_read"),
                                  ("live", "tidehunter_live_nvmeof")):
                job = {"backend": backend, "nvmeof_route": route, "coordinator_cache_bytes": 0}
                with self.subTest(backend=backend, route=route):
                    controller.verify_counter_evidence(job, {**evidence, "backend": actual})
                    with self.assertRaises(controller.SafetyError):
                        controller.verify_counter_evidence(job, {**evidence, "backend": backend})




class BackendCleanupTests(unittest.TestCase):
    def test_export_all_then_stop_all_then_reset_all(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.active_backend = "tikv"
        calls = []

        def request(index, payload, **kwargs):
            calls.append((payload["operation"], index))
            if payload["operation"] == "reset-data":
                return {"status": "reset", "data_empty": True, "initialization_removed": True}
            return {"operation": payload["operation"], "host": index}

        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            runtime.request = request
            runtime.stop_backend()
        self.assertEqual(calls, [(operation, index) for operation in ("export", "stop", "reset-data")
                                 for index in range(-1, 5)])
        self.assertIsNone(runtime.active_backend)

    def test_export_or_stop_failure_preserves_data_and_still_attempts_every_stop(self):
        for failed_operation in ("export", "stop"):
            config = config_fixture()
            runtime = controller.Controller(config, clients_fixture(config))
            runtime.active_backend = "tikv"
            calls = []

            def request(index, payload, **kwargs):
                calls.append((payload["operation"], index))
                if payload["operation"] == failed_operation and index == 2:
                    raise controller.InfrastructureError("unknown operation outcome")
                return {"operation": payload["operation"], "host": index}

            with self.subTest(operation=failed_operation), tempfile.TemporaryDirectory() as tmp:
                runtime.root = Path(tmp)
                runtime.request = request
                with self.assertRaises(controller.InfrastructureError):
                    runtime.stop_backend()
            self.assertEqual([index for operation, index in calls if operation == "stop"], list(range(-1, 5)))
            self.assertFalse(any(operation == "reset-data" for operation, _ in calls))
            self.assertIsNone(runtime.active_backend)


    def test_adjacent_same_backend_repetitions_are_distinct_fresh_blocks(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        jobs = [{"backend": "tikv", "repeat": repeat, "case_id": f"case-{repeat}"} for repeat in range(2)]
        events = []

        def start(backend):
            events.append(("start", backend))
            runtime.active_backend = backend

        def stop():
            if runtime.active_backend:
                events.append(("stop", runtime.active_backend))
                runtime.active_backend = None

        def run_case(job):
            controller.dump(runtime.root / "cases" / job["case_id"] / "receipt.json", {"status": "completed"})

        runtime.bootstrap = Mock()
        runtime.start_backend = start
        runtime.stop_backend = stop
        runtime.run_case = run_case
        runtime.persist = Mock()
        runtime.export = Mock(return_value={"complete": True})
        runtime.terminate = Mock(return_value={})
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller.cloud_campaign, "make_matrix", return_value=jobs):
                runtime.run()
        self.assertEqual(events, [("start", "tikv"), ("stop", "tikv"), ("start", "tikv"), ("stop", "tikv")])


class CommandSafetyTests(unittest.TestCase):
    def test_lost_send_ack_accepts_exact_completed_receipt_without_resend(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ssm"].send_command.side_effect = TimeoutError("response lost after acceptance")
        runtime = controller.Controller(config, clients)
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller, "read_s3_json") as read_receipt:
                read_receipt.side_effect = lambda _client, _config, _key, limit=controller.MAX_JSON_BYTES: {
                    "request": {"action": "snapshot", "index": 0},
                    "instance_id": runtime.ids[1], "status": "completed",
                    "result": {"snapshot": "exact-result"}}
                self.assertEqual(runtime.request(0, {"action": "snapshot"}), {"snapshot": "exact-result"})
                self.assertEqual(read_receipt.call_count, 1)
        clients["ssm"].send_command.assert_called_once()
        clients["ssm"].get_command_invocation.assert_not_called()
    def test_unknown_mutating_snapshot_is_reconciled_without_resending(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ssm"].send_command.side_effect = TimeoutError("lost ack")
        now = [100.0]
        runtime = controller.Controller(config, clients, clock=lambda: now[0])
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller, "read_s3_json", side_effect=MissingS3ObjectError()), \
                 patch.object(controller.time, "sleep", side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)):
                with self.assertRaises(controller.InfrastructureError):
                    runtime.request(0, {"action": "snapshot", "drop": True}, timeout=3)
        clients["ssm"].send_command.assert_called_once()

    def test_snapshot_retry_is_per_host_and_never_retries_mutations(self):
        runtime = controller.Controller(config_fixture(), clients_fixture(config_fixture()))
        calls = []
        def request(index, req, **kwargs):
            calls.append((index, kwargs["timeout"]))
            if index == 3 and sum(i == 3 for i, _ in calls) == 1:
                raise controller.SnapshotTimeout("late")
            return {"index": index}
        runtime.request = request
        result = runtime.all_hosts({"action": "snapshot", "drop": False}, timeout=60)
        self.assertEqual([row["index"] for row in result], list(range(-1, 5)))
        self.assertEqual(sum(index == 3 for index, _ in calls), 2)
        self.assertTrue(all(sum(i == index for i, _ in calls) == 1 for index in (-1, 0, 1, 2, 4)))
        for mutation in ({"action": "snapshot", "drop": True},
                         {"action": "snapshot", "monitor_job": {"case_id": "x"}},
                         {"action": "layout", "operation": "start"}):
            calls.clear()
            with self.assertRaises(controller.SnapshotTimeout):
                runtime.all_hosts(mutation, timeout=60)
            self.assertEqual(sum(index == 3 for index, _ in calls), 1)

    def test_snapshot_first_attempt_keeps_sixty_second_budget(self):
        runtime = controller.Controller(config_fixture(), clients_fixture(config_fixture()))
        runtime.request = Mock(side_effect=lambda index, req, **kwargs: {"index": index})
        runtime.all_hosts({"action": "snapshot"}, timeout=110)
        remote = [call.kwargs["timeout"] for call in runtime.request.call_args_list if call.args[0] != -1]
        self.assertEqual(remote, [60] * 5)

    def test_snapshot_retry_does_not_hide_safety_errors(self):
        runtime = controller.Controller(config_fixture(), clients_fixture(config_fixture()))
        runtime.request = Mock(side_effect=controller.SafetyError("bad receipt"))
        with self.assertRaises(controller.SafetyError):
            runtime.all_hosts({"action": "snapshot"}, timeout=60)
        self.assertLessEqual(runtime.request.call_count, 6)

    def test_read_snapshot_safety_failure_does_not_wait_for_slow_host(self):
        runtime = controller.Controller(config_fixture(), clients_fixture(config_fixture()))
        slow_started = threading.Event()
        release = threading.Event()
        returned = threading.Event()
        errors = []
        def request(index, req, **kwargs):
            if index == -1:
                slow_started.set()
                # Held past the wait below, so a return that waited for this
                # host fails on any machine.
                release.wait(240)
            elif index == 0:
                self.assertTrue(slow_started.wait(120))
                raise controller.SafetyError("bad binding")
            return {"index": index}
        def run():
            try:
                runtime.all_hosts({"action": "snapshot", "drop": False}, timeout=60)
            except Exception as exc:
                errors.append(exc)
            finally:
                returned.set()
        runtime.request = request
        thread = threading.Thread(target=run)
        thread.start()
        try:
            self.assertTrue(returned.wait(120), "snapshot failure waited for unrelated host")
            self.assertEqual(len(errors), 1)
            self.assertIsInstance(errors[0], controller.SafetyError)
        finally:
            release.set()
            thread.join(120)

    def test_timed_out_read_snapshot_reconciles_exact_receipt(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ssm"].send_command.return_value = {"Command": {"CommandId": "00000000-0000-0000-0000-000000000000"}}
        clients["ssm"].get_command_invocation.return_value = {"Status": "TimedOut", "ResponseCode": -1}
        runtime = controller.Controller(config, clients)
        receipt = {"request": {"action": "snapshot", "index": 0}, "instance_id": runtime.ids[1],
                   "status": "completed", "result": {"snapshot": "bound"}}
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller, "read_s3_json", return_value=receipt):
                self.assertEqual(runtime.request(0, {"action": "snapshot"}), {"snapshot": "bound"})
        clients["ssm"].send_command.assert_called_once()


    def test_absent_receipt_replays_only_identical_invocation_with_bounded_attempts(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ssm"].send_command.side_effect = [TimeoutError("lost ack")] * 3
        now = [100.0]
        runtime = controller.Controller(config, clients, clock=lambda: now[0])
        def advance(seconds):
            now[0] += seconds
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller, "read_s3_json", side_effect=MissingS3ObjectError()), \
                 patch.object(controller.time, "sleep", side_effect=advance):
                with self.assertRaises(controller.InfrastructureError):
                    runtime.request(0, {"action": "snapshot"}, timeout=3)
        self.assertEqual(clients["ssm"].send_command.call_count, 3)
        calls = clients["ssm"].send_command.call_args_list
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(calls[1], calls[2])

    def test_untrusted_or_incomplete_receipts_never_succeed(self):
        config = config_fixture()
        cases = (
            ("null object", lambda runtime: None),
            ("array object", lambda runtime: []),
            ("foreign host", lambda runtime: {
                "request": {"action": "snapshot", "index": 0}, "instance_id": "i-foreign",
                "status": "completed", "result": {"forged": True}}),
            ("foreign request", lambda runtime: {
                "request": {"action": "other", "index": 0}, "instance_id": runtime.ids[1],
                "status": "completed", "result": {"forged": True}}),
            ("failed", lambda runtime: {
                "request": {"action": "snapshot", "index": 0}, "instance_id": runtime.ids[1],
                "status": "failed", "error": "operation failed"}),
            ("missing status", lambda runtime: {
                "request": {"action": "snapshot", "index": 0}, "instance_id": runtime.ids[1],
                "result": {"forged": True}}),
            ("missing result", lambda runtime: {
                "request": {"action": "snapshot", "index": 0}, "instance_id": runtime.ids[1],
                "status": "completed"}),
        )
        for name, make_receipt in cases:
            with self.subTest(name=name):
                clients = clients_fixture(config)
                clients["ssm"].send_command.side_effect = TimeoutError("lost ack")
                runtime = controller.Controller(config, clients)
                with tempfile.TemporaryDirectory() as tmp:
                    runtime.root = Path(tmp)
                    with patch.object(controller, "read_s3_json", side_effect=lambda *_: make_receipt(runtime)):
                        with self.assertRaises((controller.InfrastructureError, controller.SafetyError)):
                            runtime.request(0, {"action": "snapshot"}, timeout=3)
                clients["ssm"].send_command.assert_called_once()

    def test_expired_ambiguous_request_is_not_replayed_or_reported_successful(self):
        config = config_fixture()
        clients = clients_fixture(config)
        now = [100.0]
        def lost_ack_after_deadline(**_kwargs):
            now[0] += 2
            raise TimeoutError("lost ack after operation deadline")
        clients["ssm"].send_command.side_effect = lost_ack_after_deadline
        runtime = controller.Controller(config, clients, clock=lambda: now[0])
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller, "read_s3_json", side_effect=MissingS3ObjectError()):
                with self.assertRaises(controller.InfrastructureError):
                    runtime.request(0, {"action": "snapshot"}, timeout=1)
        clients["ssm"].send_command.assert_called_once()


    def test_failed_invocation_status_is_not_hidden_by_receipt(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ssm"].send_command.return_value = {"Command": {"CommandId": "00000000-0000-0000-0000-000000000000"}}
        clients["ssm"].get_command_invocation.return_value = {"Status": "Failed", "ResponseCode": 1}
        runtime = controller.Controller(config, clients)
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller, "read_s3_json") as read_receipt:
                with self.assertRaisesRegex(controller.InfrastructureError, "failed/unknown terminal status"):
                    runtime.request(0, {"action": "snapshot"})
                read_receipt.assert_not_called()

    def test_bootstrap_retries_only_explicit_nonacceptance_not_unknown_outcomes(self):
        config = config_fixture()
        clients = clients_fixture(config)
        rejection = clients["ssm"].exceptions.InvalidInstanceId("agent not registered")
        clients["ssm"].send_command.side_effect = [rejection,
            {"Command": {"CommandId": "00000000-0000-0000-0000-000000000000"}}]
        clients["ssm"].get_command_invocation.return_value = {"Status": "Success", "ResponseCode": 0}
        runtime = controller.Controller(config, clients)
        response = {"request": {"action": "bootstrap", "index": 0}, "instance_id": runtime.ids[1],
                    "status": "completed", "result": {"proof_fixture": True}}
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller.time, "sleep"), patch.object(controller, "read_s3_json", return_value=response):
                self.assertEqual(runtime.request(0, {"action": "bootstrap"}), {"proof_fixture": True})
        self.assertEqual(clients["ssm"].send_command.call_count, 2)
        clients["ssm"].describe_instance_information.assert_not_called()

    def test_unknown_invocation_status_is_not_success(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ssm"].send_command.return_value = {"Command": {"CommandId": "00000000-0000-0000-0000-000000000000"}}
        clients["ssm"].get_command_invocation.return_value = {"Status": "FutureUnknownStatus", "ResponseCode": 0}
        runtime = controller.Controller(config, clients)
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with self.assertRaisesRegex(controller.InfrastructureError, "unknown terminal status"):
                runtime.request(0, {"action": "snapshot"})
            clients["s3"].get_object.assert_not_called()

    def test_work_deadline_does_not_consume_export_reserve(self):
        config = config_fixture()
        now = [100.0]
        runtime = controller.Controller(config, clients_fixture(config), clock=lambda: now[0])
        now[0] = runtime.work_end + 1
        with self.assertRaises(controller.DeadlineError):
            runtime.remaining()
        self.assertGreater(runtime.remaining(export=True), 0)
        now[0] = runtime.end + 1
        with self.assertRaises(controller.DeadlineError):
            runtime.remaining(export=True)

    def test_export_failure_still_terminates_exact_fleet(self):
        config = config_fixture()
        clients = clients_fixture(config)
        runtime = controller.Controller(config, clients)
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            runtime.bootstrap = Mock(side_effect=controller.InfrastructureError("bootstrap failed"))
            runtime.export = Mock(side_effect=OSError("export unavailable"))
            runtime.persist = Mock(side_effect=OSError("S3 unavailable"))
            with self.assertRaises(controller.InfrastructureError):
                runtime.run()
        clients["ec2"].terminate_instances.assert_called_once_with(InstanceIds=runtime.ids)

    def test_case_failure_and_finalization_failure_preserve_evidence_and_terminate(self):
        for failure in ("receipt", "checkpoint", "progress"):
            for primary in ("exception", "base", None):
                with self.subTest(finalization=failure, primary=primary), tempfile.TemporaryDirectory() as tmp:
                    config = config_fixture()
                    clients = clients_fixture(config)
                    runtime = controller.Controller(config, clients)
                    platform = Mock()
                    platform.terminate.side_effect = lambda config, clients: clients["ec2"].terminate_instances(
                        InstanceIds=runtime.ids)
                    runtime.root = Path(tmp)
                    runtime.bootstrap = Mock()
                    runtime.stop_tide = Mock()
                    runtime.stop_backend = Mock()
                    runtime.export = Mock(return_value={"complete": True})
                    runtime.persist = Mock(side_effect=OSError("progress persistence failed") if failure == "progress" else None)
                    archive_error = (KeyboardInterrupt("checkpoint archive failed") if primary == "base"
                                     else OSError("checkpoint archive failed"))
                    runtime.checkpoint_case = Mock(side_effect=archive_error if failure == "checkpoint" else None)
                    job = {"backend": "native", "repeat": 0, "case_id": "case"}

                    def run_case(_job):
                        path = runtime.root / "cases" / "case" / "receipt.json"
                        path.parent.mkdir(parents=True)
                        path.write_text("invalid json" if failure == "receipt" else
                                        json.dumps({"status": "failed" if primary else "completed"}))
                        if primary == "base":
                            raise SystemExit("preload owner failed")
                        if primary:
                            raise controller.InfrastructureError("preload owner failed")

                    runtime.run_case = run_case
                    with patch.object(controller.cloud_campaign, "make_matrix", return_value=[job]), \
                         patch.object(controller, "platform_module", return_value=platform), \
                         patch.object(controller, "persist_json"), \
                         self.assertRaises(controller.InfrastructureError) as caught:
                        runtime.run()
                    evidence = runtime.export.call_args.args[0]
                    self.assertEqual(json.loads(str(caught.exception))["controller_error"], evidence)
                    secondary = {"receipt": "JSONDecodeError", "checkpoint": "checkpoint archive failed",
                                 "progress": "progress persistence failed"}[failure]
                    self.assertIn(secondary, evidence)
                    if primary:
                        kind = "SystemExit" if primary == "base" else "InfrastructureError"
                        self.assertTrue(evidence.startswith(f"{kind}: preload owner failed; case finalization: "))
                    else:
                        self.assertNotIn("preload owner failed", evidence)
                    runtime.stop_tide.assert_called_once()
                    self.assertEqual(runtime.stop_backend.call_count, 2)
                    clients["ec2"].terminate_instances.assert_called_once_with(InstanceIds=runtime.ids)

    def test_cleanup_failure_does_not_prevent_export_or_termination(self):
        config = config_fixture()
        clients = clients_fixture(config)
        runtime = controller.Controller(config, clients)
        runtime.bootstrap = Mock(side_effect=RuntimeError("failed before cases"))
        runtime.stop_backend = Mock(side_effect=RuntimeError("cleanup failed"))
        runtime.export = Mock(return_value={"complete": False})
        with self.assertRaises(controller.InfrastructureError):
            runtime.run()
        runtime.export.assert_called_once()
        self.assertIn("cleanup failed", runtime.export.call_args.args[0])
        clients["ec2"].terminate_instances.assert_called_once_with(InstanceIds=runtime.ids)
        self.assertLessEqual(runtime.cleanup_deadline(), runtime.end - config["spec"]["export_reserve_seconds"] / 2)
        with self.assertRaises(controller.DeadlineError):
            runtime.cleanup_timeout(runtime.clock() - 1)

    def test_local_cache_drop_rechecks_current_tags_before_touching_host(self):
        config = config_fixture()
        clients = clients_fixture(config)
        clients["ec2"].describe_instances.return_value["Reservations"][0]["Instances"][0]["Tags"].append({"Key": "RunId", "Value": "foreign"})
        runtime = controller.Controller(config, clients)
        with patch.object(controller, "guest_operation") as operation:
            with self.assertRaises(controller.SafetyError):
                runtime.request(-1, {"action": "snapshot", "drop": True})
        operation.assert_not_called()

    def test_bad_normalization_aborts_before_starting_workload(self):
        config = config_fixture()
        clients = clients_fixture(config)
        runtime = controller.Controller(config, clients)
        job = next(row for row in controller.cloud_campaign.make_matrix(config["spec"]) if row["backend"] == "native")
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with patch.object(controller.campaign, "admit_config", return_value={"wrong": "config"}), \
                 patch.object(controller.analyze, "verify_normalization", side_effect=ValueError("changed field")), \
                 patch.object(controller, "command") as command:
                with self.assertRaises(controller.SafetyError):
                    runtime.run_case(job)
            command.assert_not_called()
            directory = runtime.root / "cases" / job["case_id"]
            self.assertFalse((directory / "measurement.release").exists())
            self.assertEqual(json.loads((directory / "receipt.json").read_text())["status"], "failed")


    def test_uncertain_client_start_and_failed_stop_never_remove_live_database(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        job = next(row for row in controller.cloud_campaign.make_matrix(config["spec"]) if row["backend"] == "native")
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            database = runtime.root / "cases" / job["case_id"] / "database"

            def failed_command(argv, **kwargs):
                if argv[0] == "systemd-run":
                    database.mkdir()
                    (database / "live-wal").write_text("not-safe-to-delete")
                    raise controller.InfrastructureError("start response unknown")
                raise controller.InfrastructureError("stop failed")

            with patch.object(controller.campaign, "admit_config", return_value={}), \
                 patch.object(controller.analyze, "verify_normalization"), \
                 patch.object(controller, "command", side_effect=failed_command):
                with self.assertRaises(controller.InfrastructureError) as raised:
                    runtime.run_case(job)
            self.assertTrue((database / "live-wal").exists())
            receipt = json.loads((database.parent / "receipt.json").read_text())
            self.assertTrue(receipt["database_files_retained"])
            self.assertEqual(receipt["status"], "failed")
            self.assertIn("start response unknown", receipt["error"])
            self.assertEqual([error["phase"] for error in receipt["cleanup_errors"]], ["client_stop"])
            self.assertEqual(receipt["cleanup_errors"][0]["type"], "InfrastructureError")
            self.assertIn("stop failed", receipt["cleanup_errors"][0]["message"])
            self.assertIn("start response unknown", str(raised.exception))
            self.assertIn("stop failed", str(raised.exception))

    def test_live_case_core_failure_precedes_route_and_preserves_cleanup(self):
        self._exercise_live_case_diagnostics(failed=True)


    def test_live_diagnostic_captures_preload_failure_boundaries(self):
        self._exercise_live_case_diagnostics(failed=True, observe=True)

    def test_live_cold_case_traces_preload_without_profiling(self):
        self._exercise_live_case_diagnostics(failed=True, observe=True, cold=True)

    def test_completed_live_case_without_route_proof_is_rejected(self):
        self._exercise_live_case_diagnostics(failed=False)

    def test_qualification_failure_preserves_manifest_cause(self):
        self._exercise_live_case_diagnostics(failed=True, qualification=True)

    def test_q0_unavailable_overhead_fails_one_case_without_stopping_fleet(self):
        self._exercise_live_case_diagnostics(failed=False, q0=True)

    def test_ceiling_exhaustion_fails_one_case_and_confirms_cleanup(self):
        self._exercise_live_case_diagnostics(failed=False, ceiling=True)

    def _exercise_live_case_diagnostics(self, failed, observe=False, cold=False, qualification=False, q0=False,
                                        ceiling=False):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.config["platform"] = {"name": "gcp", "runtime": {}}
        runtime.monitoring_complete = True
        runtime.select_monitoring = Mock()
        runtime.finish_monitoring = Mock()
        runtime.guard = Mock()
        runtime.live_boundaries = Mock(return_value=[])
        runtime.live_boundary_deltas = Mock(return_value=[])
        events = []
        if observe:
            runtime.live_boundaries = Mock(side_effect=lambda case, boundary, directory, expected, **kw:
                                           events.append("boundary-" + boundary) or [])
            runtime.live_boundary_deltas = Mock(return_value=[])
            def hosts(request, **kwargs):
                action = request["action"]
                if action.startswith("cold_trace_"):
                    events.append(action)
                    return [{"state_dir": "/owned", "available": True} for _ in range(6)]
                return [{"resource_accounting": {}} for _ in range(6)]
            runtime.all_hosts = Mock(side_effect=hosts)
        else:
            runtime.all_hosts = Mock(return_value=[{"resource_accounting": {}} for _ in range(6)])
        runtime.observe_resource_interval = Mock(return_value={})
        identities = [controller.uuid.uuid4() for _ in range(5)]
        runtime.prepare_tide = Mock(return_value={"external_remote_config": {"live_nvme": {
            "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:12345678-1234-4234-8234-123456789abc",
            "host_id": list(controller.uuid.UUID("12345678-1234-4234-8234-123456789abc").bytes),
            "owner_identities": {str(i): {"host_id": list(identity.bytes),
                "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:" + str(identity)}
                for i, identity in enumerate(identities)}}}})
        runtime.stop_tide = Mock(side_effect=lambda: (_ for _ in ()).throw(
            controller.InfrastructureError("client quiescence unconfirmed; shared owner data retained"))
            if runtime.tide_cleanup_forbidden else None)
        job = next(row for row in controller.cloud_campaign.make_matrix(config["spec"]) if row["backend"] == "native")
        job = {**job, "backend": "tidehunter_nvme_rdma", "nvmeof_route": "live",
               "durability_tier": "native"}
        if cold:
            job["cohort"] = "cold_os_cache"
        elif observe:
            job["diagnostics"] = {"write_timeline_limit": 16}
        job.pop("read_tier", None)
        if q0:
            job.update(selection=controller.cloud_campaign.Q0_SELECTION, arm="baseline_ab",
                       durability_tier="native", measurement_sizing={"case_deadline_seconds": 30})
        admitted = {"dataset": {"keys": 2}, "phases": {"preload": True, "warmup_operations": 0,
            "aging_operations": 0, "measurement_operations": 1}, "execution": {"concurrency": 1}}
        if ceiling:
            admitted["phases"]["measurement_seconds"] = 5
        run_config = {"backend": {"options": {}}, "limits": {"deadline_seconds": 30}}
        terminal = {"SubState": "exited", "ActiveState": "failed" if failed else "inactive",
                    "Result": "exit-code" if failed else "success", "ExecMainStatus": "1" if failed else "0"}
        active = {"SubState": "running", "ActiveState": "active"}
        stopped = {"LoadState": "loaded", "ActiveState": "inactive", "MainPID": "0"}
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            directory = runtime.root / "cases" / job["case_id"]
            if observe:
                runtime.active_tide = (job, directory, [0])
                runtime.failure_owner_evidence = Mock(
                    side_effect=lambda directory: events.append("owner-evidence") or [{"index": 0}])
                def stop_owner():
                    events.append("owner-stop")
                    if runtime.tide_cleanup_forbidden:
                        raise controller.InfrastructureError("client quiescence unconfirmed; shared owner data retained")
                runtime.stop_tide = Mock(side_effect=stop_owner)
            def run_command(argv, **kwargs):
                if argv[0] == "systemd-run":
                    events.append("client-start")
                    result = directory / "result"
                    result.mkdir()
                    core_status = "failed" if failed else "completed"
                    backend = {"configuration": {"database": "aa" * 16}}
                    controller.dump(result / "manifest.json", {"schema_version": 1, "status": core_status,
                        "backend_info": backend, "raw_samples_complete": True,
                        "run": {"qualification_failure": "qualification initial read: Valkey RDMA GET timed out"}
                               if qualification else {}})
                    controller.dump(result / "summary.json", {"status": core_status, "backend": backend})
                    (result / "samples.csv").write_text(
                        "phase,operation,outcome,error_kind\npreload,put,error,authority stopped before acknowledgement\n"
                        if failed else "phase,operation,outcome,error_kind\nmeasurement,get,success,\n")
                    (result / "metrics.prom").write_text("")
                    if not failed:
                        (directory / "measurement.ready").touch()
                        (directory / "measurement.complete").touch()
                return ""
            counts = {"preload": 2, "warmup": 0, "aging": 0, "measurement": 0 if failed else 1}
            with ExitStack() as stack:
                def mock(obj, name, **kwargs):
                    return stack.enter_context(patch.object(obj, name, **kwargs))
                mock(controller, "platform_module", return_value=Mock())
                mock(controller, "live_nvme_preparation", return_value={
                    "addresses": ["10.0.0." + str(i + 2) for i in range(5)], "service": 4420})
                mock(controller.cloud_campaign, "make_run_config", return_value=run_config)
                mock(controller.campaign, "admit_config", return_value=admitted)
                mock(controller.analyze, "verify_normalization")
                mock(controller.campaign, "verify_run_identity")
                mock(controller.campaign, "verify_timing_result", return_value=counts)
                for name in ("admit_wal_eviction_evidence", "admit_write_diagnostics",
                             "admit_read_diagnostics", "admit_valkey_diagnostics", "admit_write_timeline",
                             "admit_measurement_read_evidence"):
                    mock(controller.cloud_campaign, name, return_value=None)
                mock(controller, "command", side_effect=run_command)
                def failed_initiator(*args):
                    events.append("initiator-evidence")
                    raise OSError("collector unavailable")
                mock(controller, "initiator_failure_frame", side_effect=failed_initiator)
                mock(controller, "unit_status", side_effect=[terminal, terminal, stopped] if failed else [active, terminal, stopped])
                mock(controller, "snapshot", return_value={})
                mock(controller.resource_accounting, "interval", return_value={})
                mock(controller, "host_cpu_interval", return_value={})
                if q0:
                    b = {"owner_storage": {"available": True},
                         "durable_cut": {"enabled": True, "epoch": 1, "nudges": 2}}
                    mock(controller.cloud_campaign, "qualify_live_nvme_route", return_value={"qualified": True})
                    mock(controller.cloud_campaign, "admit_live_write_contract")
                    mock(controller.cloud_campaign, "admit_measurement_read_evidence", side_effect=[
                        {"observed": {}}, {"observed": {"measurement_attempted": True, "measurement_drained": True,
                                                       "start": b, "end": b}},
                    ])
                    def verify_rows(*_args, phase_windows, **_kwargs):
                        phase_windows["measurement"] = {"elapsed_ns": 1_000_000_000}
                        return counts
                    mock(controller.campaign, "verify_timing_result", side_effect=verify_rows)
                    mock(controller, "unit_status", side_effect=[active, terminal, stopped] * 2)
                    mock(controller, "verify_counter_evidence")
                    def start_with_cache_evidence(argv, **kwargs):
                        result = run_command(argv, **kwargs)
                        if argv[0] == "systemd-run":
                            evidence = directory / "read-evidence" / "read-evidence.json"
                            evidence.parent.mkdir()
                            controller.dump(evidence, {})
                        return result
                    mock(controller, "command", side_effect=start_with_cache_evidence)
                    receipt = runtime.run_case(job)
                    self.assertEqual(receipt["status"], "failed")
                    self.assertIn("Q0 overhead counters unavailable", receipt["error"])
                    self.assertFalse(receipt["q0_overhead"]["available"])
                    self.assertTrue(receipt["raw_artifacts_validated"])
                    self.assertFalse(runtime.tide_cleanup_forbidden)
                    job = {**job, "case_id": job["case_id"] + "-next"}
                    directory = runtime.root / "cases" / job["case_id"]
                    receipt = runtime.run_case(job)
                    self.assertEqual(receipt["status"], "completed")
                    self.assertEqual(receipt["q0_overhead"]["counts"]["durable_cut_nudges"], 0)
                    return
                if ceiling:
                    mock(controller, "admit_measurement_bound",
                         side_effect=controller.analyze.MeasurementCeilingExceeded(
                             "timed measurement exhausted its operation ceiling"))
                    receipt = runtime.run_case(job)
                    self.assertEqual(receipt["status"], "failed")
                    self.assertIn("measurement admission refused", receipt["error"])
                    self.assertIn("MeasurementCeilingExceeded", receipt["raw_admission_error"])
                    self.assertFalse(runtime.tide_cleanup_forbidden)
                    return
                if failed:
                    with self.assertRaises(controller.InfrastructureError) as raised:
                        runtime.run_case(job)
                    self.assertIn("qualification initial read: Valkey RDMA GET timed out" if qualification
                                  else "authority stopped before acknowledgement", str(raised.exception))
                    self.assertIn("shared owner data retained", str(raised.exception))
                else:
                    receipt = runtime.run_case(job)
            receipt = json.loads((directory / "receipt.json").read_text())
            self.assertEqual(receipt["status"], "failed")
            self.assertEqual(receipt["validated_timing_rows_by_phase"]["measurement"], counts["measurement"])
            path_qualification = receipt["live_nvme_measurement_qualification"]
            self.assertFalse(path_qualification["qualified"])
            self.assertIn("live NVMe boundary counters unavailable", path_qualification["reasons"])
            self.assertIn("no verified kernel live NVMe namespace route", path_qualification["reasons"])
            if failed:
                self.assertIn("qualification initial read: Valkey RDMA GET timed out" if qualification
                              else '"phase": "preload"', receipt["error"])
                if not qualification:
                    self.assertIn('"outcome": "error"', receipt["error"])
                    self.assertIn("authority stopped before acknowledgement", receipt["error"])
                self.assertEqual(receipt["failure_initiator_evidence"],
                                 {"available": False, "reason": "OSError"})
                self.assertEqual(receipt["cleanup_errors"][0]["phase"], "owner_storage")
                self.assertTrue(runtime.tide_cleanup_forbidden)
                if observe:
                    self.assertLess(events.index("boundary-begin"), events.index("client-start"))
                    self.assertLess(events.index("cold_trace_start"), events.index("client-start"))
                    self.assertLess(events.index("client-start"), events.index("boundary-end"))
                    self.assertLess(events.index("boundary-end"), events.index("cold_trace_stop"))
                    self.assertTrue(receipt["live_block_trace_cleanup_complete"])
                    self.assertLess(events.index("initiator-evidence"), events.index("owner-stop"))
                    self.assertLess(events.index("owner-evidence"), events.index("owner-stop"))
                    self.assertEqual(receipt["failure_owner_evidence"], [{"index": 0}])
            else:
                self.assertIn("live NVMe measurement path was not qualified", receipt["error"])

    def test_systemd_not_found_is_observed_without_inventing_exit_success(self):
        observed = controller.subprocess.CompletedProcess([], 1, "LoadState=not-found\nActiveState=inactive\n", "Unit not found")
        with patch.object(controller.subprocess, "run", return_value=observed):
            status = controller.unit_status("kvcloud-owned.service")
        self.assertEqual(status["LoadState"], "not-found")
        self.assertNotIn("Result", status)
        self.assertNotIn("MainPID", status)
        unknown = controller.subprocess.CompletedProcess([], 1, "", "unknown manager error")
        with patch.object(controller.subprocess, "run", return_value=unknown):
            with self.assertRaises(controller.InfrastructureError):
                controller.unit_status("kvcloud-owned.service")


class CapsuleAndExportTests(unittest.TestCase):
    def make_tar(self, path, name, *, symlink=False):
        with tarfile.open(path, "w:gz") as archive:
            member = tarfile.TarInfo(name)
            if symlink:
                member.type = tarfile.SYMTYPE
                member.linkname = "/etc/passwd"
                archive.addfile(member)
            else:
                member.size = 4
                archive.addfile(member, io.BytesIO(b"test"))

    def test_capsule_refuses_traversal_links_and_unexpected_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for number, (name, symlink, expected) in enumerate([
                    ("../escape", False, ["../escape"]), ("launch.yaml", True, ["launch.yaml"]),
                    ("ca.key", False, ["launch.yaml"]) ]):
                archive = root / f"{number}.tar.gz"
                self.make_tar(archive, name, symlink=symlink)
                with self.subTest(name=name), self.assertRaises(controller.SafetyError):
                    controller.safe_extract_capsule(archive, root / f"out-{number}", expected)

    def test_raw_export_keeps_samples_configs_and_proof_not_secrets_or_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "results"
            for name in ("matrix.json", "cases/case/config.json", "cases/case/result/samples.csv",
                         "cases/case/result/read-diagnostics.json",
                         "cases/case/prepared/tls/ca.key", "cases/case/prepared/tls/node.pk8",
                         "cases/case/database/wal", "cases/case/storage-0.tar.gz"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"retained-or-denied")
            archive = Path(tmp) / "result.tar.gz"
            records = controller.archive_results(root, archive)
            self.assertEqual(set(records), {"matrix.json", "cases/case/config.json",
                "cases/case/result/samples.csv", "cases/case/result/read-diagnostics.json"})
            with tarfile.open(archive) as bundle:
                self.assertEqual(set(bundle.getnames()), set(records))
                self.assertTrue(all(m.isfile() for m in bundle.getmembers()))

    def test_head_mismatch_fails_json_admission(self):
        config = config_fixture()
        s3 = Mock()
        s3.head_object.return_value = {"ContentLength": 0, "Metadata": {"sha256": "wrong"}}
        with self.assertRaises(controller.InfrastructureError):
            controller.s3_json(s3, config, config["prefix"] + "/results/startup.json", {"status": "starting"})
        with self.assertRaises(controller.SafetyError):
            controller.s3_json(s3, config, "foreign/results/startup.json", {})

    def test_typed_launch_rejects_foreign_tls_or_node_root(self):
        config = config_fixture()
        case = "0000-case"
        root = Path(config["fleet"]["data_root"]) / "cells" / case
        launch = {"ready_file": str(root / "node-0/ready"), "stop_file": str(root / "node-0/stop"),
            "node": {"root": str(root / "node-0/storage"), "wal_prewrite": True}, "listen": "10.0.0.2:9400",
            "tls": {"transport": {"kind": "tcp"}, "ca": str(root / "node-0/tls/ca.der"),
                    "cert": str(root / "node-0/tls/tidehunter-node-0.der"), "key": str(root / "node-0/tls/tidehunter-node-0.pk8")}}
        controller.validate_launch(config, launch, case, 0)
        for mutation in (lambda x: x["tls"].update(key=str(root / "node-0/tls/ca.key")),
                         lambda x: x["node"].update(root="/mnt/foreign/storage")):
            broken = copy.deepcopy(launch)
            mutation(broken)
            with self.assertRaises(controller.SafetyError):
                controller.validate_launch(config, broken, case, 0)
        broken = copy.deepcopy(launch)
        broken["tls"].update(transport={"kind": "tcp-trusted"}, ca="", cert="", key="")
        with self.assertRaisesRegex(controller.SafetyError, "planned leased owner control protocol"):
            controller.validate_launch(config, broken, case, 0)

    def test_live_launch_rejects_changed_target_identity_and_state(self):
        config = config_fixture()
        config["spec"]["mode"] = "standard-with-live-nvmeof"
        config["spec"]["backends"] = ["tidehunter_nvme_tcp"]
        case = "0000-case"
        root = Path(config["fleet"]["data_root"]) / "cells" / case
        launch = {"ready_file": str(root / "node-0/ready"), "stop_file": str(root / "node-0/stop"),
            "node": {"root": str(root / "node-0/storage"), "wal_prewrite": True,
                     "live_target": controller.live_target_for_owner(config, case, 0, "tcp",
                         "nqn.2014-08.org.nvmexpress:uuid:12345678-1234-4234-8234-123456789abc")},
            "listen": "10.0.0.2:9400",
            "tls": {"transport": {"kind": "tcp"}, "ca": str(root / "node-0/tls/ca.der"),
                    "cert": str(root / "node-0/tls/tidehunter-node-0.der"), "key": str(root / "node-0/tls/tidehunter-node-0.pk8")}}
        controller.validate_launch(config, launch, case, 0)
        for field, value in (("state_dir", "/tmp/foreign"), ("address", "10.0.0.3"),
                             ("host_nqn", "nqn.foreign"), ("port_id", 999)):
            broken = copy.deepcopy(launch)
            broken["node"]["live_target"][field] = value
            with self.subTest(field=field), self.assertRaises(controller.SafetyError):
                controller.validate_launch(config, broken, case, 0)


class MonitoringBoundaryTests(unittest.TestCase):
    def test_targets_are_only_the_admitted_fleet_and_state_is_not_on_nvme(self):
        config = config_fixture()
        spec = controller.monitoring_spec(config, Path(config["fleet"]["data_root"]) / "results")
        self.assertEqual([host["address"] for host in spec["hosts"]],
            [host["address"] for host in [config["fleet"]["coordinator"], *config["fleet"]["nodes"]]])
        self.assertEqual([host["index"] for host in spec["hosts"]], list(range(-1, 5)))
        self.assertEqual(spec["deadline_utc"], config["deadline_utc"])
        self.assertEqual(spec["state_dir"], "/var/lib/tidehunter-observation/" + config["prefix"])
        self.assertFalse(spec["allow_loopback_hosts"])
        self.assertNotIn("instance_id", json.dumps(spec))

    def test_private_access_commands_bind_actual_coordinator_without_claiming_iam_grants(self):
        config = config_fixture()
        proofs = [{"snapshot": {"nvme": {"mount": {"filesystems": [
            {"source": f"/dev/nvme{index + 1}n1p1[/run]"}]}}}} for index in range(6)]
        receipt = controller.monitoring_access(config, proofs)
        self.assertEqual(receipt["coordinator_instance_id"], config["fleet"]["coordinator"]["instance_id"])
        self.assertEqual(receipt["region"], config["fleet"]["region"])
        for service, port in (("grafana", 13000), ("prometheus", 19090)):
            command = receipt["access"][service]
            argv = controller.shlex.split(command["command"])
            self.assertEqual(argv, command["argv"])
            self.assertEqual(argv[argv.index("--target") + 1], receipt["coordinator_instance_id"])
            self.assertEqual(argv[argv.index("--region") + 1], receipt["region"])
            self.assertEqual(json.loads(argv[-1]), {"portNumber": [str(port)], "localPortNumber": [str(port)]})
        self.assertIn("unknown", receipt["iam_granted"])
        self.assertEqual(receipt["required_permissions"][0]["action"], "ssm:StartSession")
        self.assertEqual(receipt["hosts"][0]["wal_device"], "nvme1n1")
        self.assertEqual(receipt["hosts"][-1]["labels"],
            {"run_id": config["prefix"], "host_index": "4", "host_role": "storage-4"})
        missing = controller.monitoring_access(config)
        self.assertNotIn("wal_device", missing["hosts"][0])
        self.assertIn("device_evidence_gap", missing["hosts"][0])

    def test_exact_docker_pid_membership_is_required_and_cgroup_v1_is_not_faked(self):
        identifier = "a" * 64
        item = {"Id": identifier, "State": {"Running": True, "Pid": 1234}}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "1234").mkdir()
            path = root / "1234/cgroup"
            for group in ("/system.slice/docker-" + identifier + ".scope",
                          "/docker/system.slice/docker-" + identifier + ".scope"):
                path.write_text("0::" + group + "\n")
                observed = controller.docker_monitor_identity(item, root)
                self.assertEqual(observed, {"container_id": identifier, "pid": 1234, "cgroup": group})
            for content in ("1:cpu:/docker/" + identifier + "\n",
                            "0::/system.slice/docker-" + "b" * 64 + ".scope\n",
                            "0::/user.slice/session.scope\n", "0::/docker/" + identifier + "/../../other\n",
                            "x" * 16385):
                path.write_text(content)
                with self.subTest(content=content[:80]), self.assertRaises(ValueError):
                    controller.docker_monitor_identity(item, root)
            item["State"]["Pid"] = 0
            with self.assertRaises(ValueError):
                controller.docker_monitor_identity(item, root)

    def test_observer_failure_stays_incomplete_after_later_success_and_records_time(self):
        config = config_fixture()
        clock = Mock(side_effect=[0, 10, 10.25, 11, 11.5])
        runtime = controller.Controller(config, clients_fixture(config), clock=clock)
        runtime.monitoring_attempted = True
        def fail():
            raise OSError("observer socket unavailable")
        self.assertIsNone(runtime.observe("collector_start", fail))
        self.assertEqual(runtime.observe("collector_stop", lambda: {"complete": True}), {"complete": True})
        receipt = runtime.monitoring_receipt()
        self.assertFalse(receipt["complete"])
        self.assertEqual(receipt["events"][0]["elapsed_seconds"], 0.25)
        self.assertEqual(receipt["events"][1]["elapsed_seconds"], 0.5)
        self.assertIn("observer socket unavailable", receipt["events"][0]["error"])

    def test_monitoring_sends_compact_correlation_without_mutating_raw(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.monitoring_attempted = True
        runtime.remaining = Mock(return_value=100)
        observer = Mock()
        observer.finish_case.return_value = {"complete": True}
        exporter = Mock()
        exporter.summarize_correlated_timings.return_value = {"kind": "read", "stages": []}
        raw = {"runtime_enabled": True,
               "profile": {"caller_correlation": {"trace": [{"sample": i} for i in range(40)]}}}
        receipt = {"raw_artifacts_validated": False, "status": "failed",
                   "read_diagnostics": {"observed": raw}}
        job = {"case_id": "case", "backend": "tidehunter_tcp"}
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(controller, "monitor_module", return_value=observer), \
             patch.object(controller, "monitoring_spec", return_value={}), \
             patch.object(controller.cloud_campaign, "diagnostic_backend", return_value="tidehunter_tcp"), \
             patch.dict("sys.modules", {"campaign_exporter": exporter}):
            runtime.root = Path(tmp)
            runtime.finish_monitoring(job, Path(tmp), receipt)
        kwargs = observer.finish_case.call_args.kwargs
        self.assertEqual(kwargs["correlation_summaries"], [{"kind": "read", "stages": []}])
        self.assertNotIn("caller_correlation", kwargs["read_diagnostics"]["profile"])
        self.assertEqual(len(raw["profile"]["caller_correlation"]["trace"]), 40)

    def test_monitoring_start_failure_blocks_work_and_keeps_cleanup(self):
        observer = controller.monitor_module({"repository_root": str(HERE.parents[1])})
        for failed in ("host", "collector"):
            with self.subTest(failed=failed), tempfile.TemporaryDirectory() as tmp:
                config = config_fixture()
                runtime = controller.Controller(config, clients_fixture(config))
                runtime.root = Path(tmp) / "results"
                runtime.request = lambda index, request, **kwargs: {
                    "complete": not (failed == "host" and index == 2)}
                def bootstrap():
                    runtime.root.mkdir()
                    runtime.root_owned = True
                    runtime.start_monitoring()
                runtime.bootstrap = bootstrap
                runtime.run_case = Mock()
                runtime.export = Mock(return_value={"complete": False})
                runtime.stop_tide = Mock()
                runtime.stop_backend = Mock()
                runtime.terminate = Mock(return_value={"external_lifecycle_owner": True})
                with patch.object(observer, "start_collector",
                                  side_effect=OSError("Grafana unavailable")) as collector:
                    with self.assertRaises(controller.InfrastructureError):
                        runtime.run()
                runtime.run_case.assert_not_called()
                runtime.export.assert_called_once()
                self.assertIn("readiness failed", runtime.export.call_args.args[0])
                runtime.terminate.assert_called_once()
                self.assertFalse(runtime.monitoring_receipt()["complete"])
                self.assertEqual(collector.call_count, 0 if failed == "host" else 1)

    def test_monitoring_loss_stops_before_next_case(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp) / "results"
            def bootstrap():
                runtime.root.mkdir()
                runtime.root_owned = True
                runtime.monitoring_attempted = True
                runtime.monitoring_complete = False
            runtime.bootstrap = bootstrap
            runtime.run_case = Mock()
            runtime.export = Mock(return_value={"complete": False})
            runtime.stop_tide = Mock()
            runtime.stop_backend = Mock()
            runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
            runtime.terminate = Mock(return_value={"external_lifecycle_owner": True})
            with self.assertRaises(controller.InfrastructureError):
                runtime.run()
            runtime.run_case.assert_not_called()
            self.assertIn("monitoring failed", runtime.export.call_args.args[0])
            runtime.terminate.assert_called_once()

    def test_io_partial_allows_next_case_but_core_or_observer_failure_does_not(self):
        fixture = json.loads((HERE / "resource-client-boundaries-0024.json").read_text())
        partial = controller.resource_accounting.interval([fixture[0]], [fixture[1]])
        jobs = [{"case_id": "first", "backend": "native", "repeat": 0},
                {"case_id": "second", "backend": "native", "repeat": 0}]
        for failure in ("io", "core", "observer"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                config = config_fixture()
                runtime = controller.Controller(config, clients_fixture(config))
                runtime.root = Path(tmp) / "results"
                def bootstrap():
                    runtime.root.mkdir()
                    runtime.root_owned = True
                    runtime.monitoring_attempted = True
                runtime.bootstrap = bootstrap
                runtime.stop_tide = Mock()
                runtime.stop_backend = Mock()
                runtime.export = Mock(return_value={"complete": True})
                runtime.terminate = Mock(return_value={"external_lifecycle_owner": True})
                runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
                def run_case(job):
                    if job["case_id"] == "first":
                        if failure == "observer":
                            runtime.observe("collector", lambda: {"complete": False})
                        elif failure == "core":
                            broken = copy.deepcopy(fixture[1])
                            broken["processes"][0]["cpu"]["usage_usec"] = 0
                            runtime.observe_resource_interval("first", controller.resource_accounting.interval(
                                [fixture[0]], [broken]))
                        else:
                            runtime.observe_resource_interval("first", partial)
                runtime.run_case = Mock(side_effect=run_case)
                with patch.object(controller.cloud_campaign, "make_matrix", return_value=jobs), \
                     patch.object(controller, "platform_module", return_value=None):
                    if failure == "io":
                        runtime.run()
                        self.assertEqual(runtime.run_case.call_count, 2)
                        receipt = runtime.monitoring_receipt()
                        self.assertTrue(receipt["complete"])
                        self.assertFalse(receipt["resource_io_complete"])
                        self.assertFalse(receipt["events"][0]["receipt"]["resource_complete"])
                    else:
                        with self.assertRaises(controller.InfrastructureError):
                            runtime.run()
                        self.assertEqual(runtime.run_case.call_count, 1)

    def test_monitoring_cleanup_preserves_raw_upload_floor_even_near_deadline(self):
        config = config_fixture()
        now = [100]
        runtime = controller.Controller(config, clients_fixture(config), clock=lambda: now[0])
        runtime.end = 300
        self.assertEqual(runtime.observer_cleanup_budget(90, following_seconds=40), 10)
        self.assertEqual(runtime.observer_cleanup_budget(20), 20)
        now[0] = 151
        with self.assertRaises(controller.DeadlineError):
            runtime.observer_cleanup_budget(20)
        self.assertEqual(runtime.remaining(export=True), 149)

    def test_monitoring_cleanup_errors_still_upload_real_raw_archive_and_terminate(self):
        config = config_fixture()
        clients = clients_fixture(config)
        runtime = controller.Controller(config, clients)
        uploads = {}
        def upload(path, bucket, key, **kwargs):
            uploads[key] = Path(path).read_bytes()
        def put(**kwargs):
            uploads[kwargs["Key"]] = kwargs["Body"]
        clients["s3"].put_object.side_effect = put
        def head(**kwargs):
            content = uploads[kwargs["Key"]]
            return {"ContentLength": len(content), "Metadata": {
                "sha256": controller.hashlib.sha256(content).hexdigest()}}
        clients["s3"].upload_file.side_effect = upload
        clients["s3"].head_object.side_effect = head
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp) / "results"
            def bootstrap():
                runtime.root.mkdir()
                runtime.root_owned = True
                runtime.monitoring_attempted = True
                source = runtime.root / "cases/failed/result/samples.csv"
                source.parent.mkdir(parents=True)
                source.write_bytes(b"authoritative,failed,raw\n")
                raise controller.InfrastructureError("workload did not start")
            runtime.bootstrap = bootstrap
            runtime.export_monitoring = Mock(side_effect=OSError("snapshot disk failed"))
            runtime.stop_monitoring = Mock(side_effect=OSError("collector stop failed"))
            runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
            transfer = Mock()
            with patch.dict(controller.sys.modules, {"boto3.s3.transfer": transfer}), \
                 self.assertRaises(controller.InfrastructureError):
                runtime.run()
            content = uploads[config["prefix"] + "/results/controller.tar.gz"]
            with tarfile.open(fileobj=io.BytesIO(content)) as archive:
                self.assertEqual(archive.extractfile("cases/failed/result/samples.csv").read(),
                                 b"authoritative,failed,raw\n")
                observation = json.load(archive.extractfile("observability/receipt.json"))
            self.assertFalse(observation["complete"])
            self.assertEqual([event["operation"] for event in observation["events"]],
                             ["session_export", "session_stop"])
            self.assertEqual(json.loads((runtime.root / "receipt.json").read_text())["status"], "incomplete")
        clients["ec2"].terminate_instances.assert_called_once_with(InstanceIds=runtime.ids)

    def test_inventory_publication_failure_preserves_raw_archive_and_termination(self):
        config = config_fixture()
        clients = clients_fixture(config)
        runtime = controller.Controller(config, clients)
        uploads = {}
        def upload(path, bucket, key, **kwargs):
            uploads[key] = Path(path).read_bytes()
        def head(**kwargs):
            raw = uploads[kwargs["Key"]]
            return {"ContentLength": len(raw),
                    "Metadata": {"sha256": controller.hashlib.sha256(raw).hexdigest()}}
        clients["s3"].upload_file.side_effect = upload
        clients["s3"].head_object.side_effect = head
        clients["s3"].put_object.side_effect = OSError("inventory publication unavailable")
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp) / "results"
            def bootstrap():
                runtime.root.mkdir()
                runtime.root_owned = True
                path = runtime.root / "cases/failed/result/samples.csv"
                path.parent.mkdir(parents=True)
                path.write_bytes(b"retain this complete raw payload\n")
                raise controller.InfrastructureError("workload failed")
            runtime.bootstrap = bootstrap
            runtime.export_monitoring = Mock()
            runtime.stop_monitoring = Mock()
            runtime.persist = lambda name, value: controller.dump(runtime.root / name, value)
            with patch.dict(controller.sys.modules, {"boto3.s3.transfer": Mock()}), \
                    self.assertRaises(controller.InfrastructureError):
                runtime.run()
            with tarfile.open(fileobj=io.BytesIO(uploads[config["prefix"] + "/results/controller.tar.gz"])) as archive:
                self.assertEqual(archive.extractfile("cases/failed/result/samples.csv").read(),
                                 b"retain this complete raw payload\n")
            receipt = json.loads((runtime.root / "receipt.json").read_text())
            self.assertEqual(receipt["status"], "export_failed")
            self.assertIn("inventory publication unavailable", receipt["export_error"])
        clients["ec2"].terminate_instances.assert_called_once_with(InstanceIds=runtime.ids)

    def test_only_exact_monitoring_archive_is_retained_with_raw_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "results"
            paths = ("observability/monitoring.tar.gz", "observability/foreign.tar.gz",
                     "cases/case/storage-0.tar.gz", "cases/case/result/samples.csv")
            for name in paths:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"exact archive bytes")
            archive = Path(tmp) / "raw.tar.gz"
            records = controller.archive_results(root, archive)
            self.assertEqual(set(records), {"observability/monitoring.tar.gz", "cases/case/result/samples.csv"})
            with tarfile.open(archive) as retained:
                self.assertEqual(retained.extractfile("observability/monitoring.tar.gz").read(), b"exact archive bytes")


class TikvDiagnosticsTests(unittest.TestCase):
    def test_node_snapshots_real_metric_names_and_bounded_log_interval(self):
        config = config_fixture()
        opener = MagicMock()
        response = opener.open.return_value.__enter__.return_value
        response.read1.side_effect = [b"tikv_raft_apply_wait_duration_seconds_count 4\n"
                                      b"tikv_storage_command_total 8\nunrelated_metric 2\n", b""]
        since = "2026-11-03T03:52:02+00:00"
        with patch.object(controller.cloud_layout, "require_state"), \
                patch.object(controller.cloud_layout, "inspect_container", return_value={"Id": "a" * 64}), \
                patch.object(controller.cloud_layout, "command", return_value="one log line\n") as logs, \
                patch.object(controller.urllib.request, "build_opener", return_value=opener):
            result = controller.tikv_diagnostics(config, 0, since=since)
        self.assertTrue(result["metrics"]["available"])
        self.assertIn("tikv_raft_apply_wait_duration_seconds_count 4", result["metrics"]["value"])
        self.assertNotIn("unrelated_metric", result["metrics"]["value"])
        self.assertFalse(result["client_retry_counts"]["available"])
        self.assertEqual(result["logs"]["value"]["since"], since)
        self.assertIn("--until", logs.call_args.args[0])
        self.assertIn("--tail", logs.call_args.args[0])
        self.assertLessEqual(result["started"]["monotonic_ns"], result["finished"]["monotonic_ns"])
        opener.open.assert_called_once_with("http://10.0.0.2:20180/metrics", timeout=3)

    def test_pd_region_peers_and_missing_or_oversized_data(self):
        config = config_fixture()
        opener = MagicMock()
        response = opener.open.return_value.__enter__.return_value
        response.read1.side_effect = [
            b'{"max-replicas":1}', b"",
            b'{"count":1,"regions":[{"id":1,"peers":[{"store_id":2}]}]}', b"",
        ]
        with patch.object(controller.cloud_layout, "require_state"), \
                patch.object(controller.cloud_layout, "inspect_container", return_value={"Id": "a" * 64}), \
                patch.object(controller.urllib.request, "build_opener", return_value=opener):
            result = controller.tikv_diagnostics(config, -1)
        self.assertEqual(result["pd_regions"]["value"]["regions"][0]["peers"][0]["store_id"], 2)
        self.assertEqual(result["pd_replication"]["value"]["max-replicas"], 1)
        response.read1.side_effect = None
        response.read1.return_value = b"x" * (4 * 1024 * 1024 + 1)
        with patch.object(controller.cloud_layout, "require_state"), \
                patch.object(controller.cloud_layout, "inspect_container", return_value={"Id": "a" * 64}), \
                patch.object(controller.urllib.request, "build_opener", return_value=opener):
            self.assertFalse(controller.tikv_diagnostics(config, 0)["metrics"]["available"])

    def test_unowned_container_never_queries_endpoint(self):
        with patch.object(controller.cloud_layout, "require_state", side_effect=ValueError("unowned")), \
                patch.object(controller.urllib.request, "build_opener") as opener:
            result = controller.tikv_diagnostics(config_fixture(), 0)
        self.assertFalse(result["container"]["available"])
        self.assertFalse(result["metrics"]["available"])
        opener.assert_not_called()


class OwnerDurabilityReceiptTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.ready = Path(self.directory.name) / "ready"
        self.launch = {
            "ready_file": str(self.ready), "listen": "10.0.0.3:9400", "launch_nonce": "nonce-3",
            "durability": {"max_pending_completions": 8},
            "node": {"partition": {"partition": 3, "inventory": {"database": list(range(16))}}}}

    def receipt(self, **changes):
        value = {"partition": 3, "database": list(range(16)), "address": "10.0.0.3:9400",
                 "launch_nonce": "nonce-3", "pid": 10, "boot_id": "boot", "started_unix_ns": 100,
                 "durability": {"max_pending_completions": 8}}
        return {**value, **changes}

    def publish(self, value):
        controller.publish_synced(
            self.ready.with_name("ready.durability.json"), json.dumps(value).encode())

    def test_receipt_must_exist_and_name_this_owner_launch_and_tier(self):
        with self.assertRaises(controller.InfrastructureError):
            controller.owner_durability_receipt(self.launch)
        foreign = (
            self.receipt(partition=2), self.receipt(database=[0] * 16),
            self.receipt(address="10.0.0.9:9400"), self.receipt(launch_nonce="old"),
            self.receipt(durability={"max_pending_completions": 9}),
            {k: v for k, v in self.receipt().items() if k != "boot_id"},
            {**self.receipt(), "extra": 1}, {}, {"durability": {}})
        for value in foreign:
            self.publish(value)
            with self.subTest(value=value), self.assertRaises(controller.SafetyError):
                controller.owner_durability_receipt(self.launch)
        self.publish(self.receipt())
        self.assertEqual(controller.owner_durability_receipt(self.launch), self.receipt())

    def test_a_launch_without_durability_accepts_the_two_field_receipt(self):
        launch = {k: v for k, v in self.launch.items() if k != "durability"}
        self.publish(self.receipt())
        self.assertEqual(controller.owner_durability_receipt(launch), self.receipt())

    def test_the_start_proof_must_confirm_partition_and_launch_nonce(self):
        proof = {"durability_receipt": self.receipt()}
        self.assertEqual(
            controller.confirm_owner_durability(proof, 3, "nonce-3"), self.receipt())
        bad = ({}, {"durability_receipt": "synchronous"}, {"durability_receipt": {}},
               {"durability_receipt": self.receipt(launch_nonce="x")},
               {"durability_receipt": self.receipt(partition=0)})
        for value in bad:
            with self.assertRaises(controller.SafetyError):
                controller.confirm_owner_durability(value, 3, "nonce-3")

    def test_a_restarted_owner_needs_its_own_later_receipt(self):
        previous = self.receipt()
        fresh = self.receipt(pid=11, started_unix_ns=200)
        fresh_check = controller.cloud_campaign.owner_receipt_is_fresh
        self.assertTrue(fresh_check(previous, fresh))
        # The copy left from the earlier process, or an older or different-owner one, is stale.
        self.assertFalse(fresh_check(previous, dict(previous)))
        self.assertFalse(fresh_check(previous, self.receipt(pid=11, started_unix_ns=50)))
        self.assertFalse(fresh_check(previous, self.receipt(pid=11, started_unix_ns=200, partition=4)))
        self.assertFalse(fresh_check(previous, self.receipt(pid=11, started_unix_ns=200, launch_nonce="n")))
        self.assertFalse(fresh_check(previous, None))

    def test_refresh_replaces_every_receipt_copy_and_rejects_a_stale_one(self):
        paths = []
        for index in range(2):
            path = Path(self.directory.name) / f"node-{index}.json"
            controller.publish_synced(path, json.dumps(self.receipt(partition=index)).encode())
            paths.append(str(path))
        options = {"external_owner_durability_receipts": paths}
        fresh = [{"durability_receipt": self.receipt(partition=i, pid=11, started_unix_ns=200)} for i in range(2)]
        stale = [fresh[0], {"durability_receipt": self.receipt(partition=1)}]
        shell = controller.Controller.__new__(controller.Controller)
        with self.assertRaises(controller.SafetyError):
            shell.refresh_owner_receipts(options, stale)
        # A rejected refresh leaves every copy untouched.
        self.assertEqual(json.loads(Path(paths[0]).read_text())["pid"], 10)
        shell.refresh_owner_receipts(options, fresh)
        self.assertEqual([json.loads(Path(path).read_text())["pid"] for path in paths], [11, 11])

    def test_publish_leaves_no_temporary_file_and_never_overwrites_a_pending_one(self):
        target = Path(self.directory.name) / "owner-durability" / "node-0.durability.json"
        controller.publish_synced(target, b"{}\n")
        self.assertEqual(target.read_bytes(), b"{}\n")
        self.assertEqual([path.name for path in target.parent.iterdir()], [target.name])
        target.with_name(target.name + ".pending").write_bytes(b"stale")
        with self.assertRaises(FileExistsError):
            controller.publish_synced(target, b"{}\n")

    def test_admission_needs_no_removed_tier_or_receipt(self):
        admit = controller.cloud_campaign.admit_durability_tier
        manifest = Path(self.directory.name) / "manifest.json"
        manifest.write_text(json.dumps({"durability": {"confirmed_by_backend_receipt": "synchronous"}}))
        admit({"backend": "tidehunter_nvme_tcp"}, {}, manifest)
        admit({"backend": "native"}, {}, manifest)



if __name__ == "__main__":
    unittest.main()


class NativeTwinSingleHostTests(unittest.TestCase):
    """The reviewed native twin reaches the completion gate on one host."""

    def gcp_proof(self):
        return {"qualification_only": False, "independent_nvme_admitted": True,
                "host_identity": {"boot_id": "boot-0", "instance_id": "1000"},
                "block_devices": {"blockdevices": [
                    {"model": "nvme_card0", "serial": "local-nvme-ssd-0"}]}}

    def test_physical_proofs_admit_one_validated_host(self):
        proof = self.gcp_proof()
        self.assertTrue(controller.validate_physical_proofs(
            [proof], provider="gcp", expected_instance_ids=["1000"], solo=True))
        with self.assertRaises(controller.SafetyError):
            controller.validate_physical_proofs([proof], provider="gcp",
                                               expected_instance_ids=["1000"])
        wrong = copy.deepcopy(proof)
        wrong["host_identity"]["instance_id"] = "1001"
        with self.assertRaises(controller.SafetyError):
            controller.validate_physical_proofs([wrong], provider="gcp",
                                               expected_instance_ids=["1000"], solo=True)

    def test_host_cpu_interval_admits_one_snapshot(self):
        snap = {"nvme": {"host_identity": {"boot_id": "boot-0"}},
                "host_cpu_hz": 100, "host_cpu_stat": "cpu  1 2 3 4 5 6 7 8\n"}
        rows = controller.host_cpu_interval([snap], [snap], solo=True)["hosts"]
        self.assertEqual([row["host_index"] for row in rows], [-1])
        self.assertTrue(rows[0]["available"])
        with self.assertRaises(ValueError):
            controller.host_cpu_interval([snap], [snap])

    def test_run_case_reaches_the_completion_gate_with_zero_owners(self):
        sys.path.insert(0, str(HERE.parent / "gcp-rdma"))
        import manual_campaign
        job = next(job for job in manual_campaign._reviewed_jobs(
            manual_campaign.native_twin_spec())
            if job["case_id"].endswith("group_barrier-r0")
            and job["profile"] == "write-concurrent")
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            case_dir = root / "results" / "cases" / job["case_id"]

            class Mode:
                def start_client(self, name, executable, budget, seconds):
                    case = Path(executable[-1]).parent
                    (case / "measurement.ready").write_text("")
                    (case / "measurement.complete").write_text("")

                def snapshot_client(self, name, completed=False):
                    return {"available": False}

                def stop_client(self, name):
                    return None

                def client_logs(self, name):
                    return ""

                def guard(self):
                    return {}

            def status(name):
                if (case_dir / "measurement.observed").exists():
                    return {"SubState": "exited", "ActiveState": "inactive",
                            "MainPID": "0", "ExecMainStatus": "0", "Result": "success"}
                return {"SubState": "running", "ActiveState": "active",
                        "MainPID": "1", "ControlGroup": ""}

            def snapshot():
                return {"nvme": {"host_identity": {"boot_id": "boot-0"}},
                        "resource_accounting": {"schema_version": 1, "host_index": -1,
                                                "processes": []}}

            runtime = controller.Controller.__new__(controller.Controller)
            runtime.config = {
                "prefix": "reh-twin", "binary": sys.executable,
                "binary_blake2b512": "d" * 128, "source_revision": "a" * 40,
                "repository_root": str(HERE.parents[1]),
                "fdb_library_dir": str(HERE.parents[1]),
                "deadline_utc": "2099-01-01T02:00:00Z", "source_sha256": "b" * 64,
                "spec": {"mode": "native-twin", "native_twin": {},
                         "case_deadline_seconds": 60, "export_reserve_seconds": 60},
                "fleet": {"native_twin": True, "nodes": [],
                          "coordinator": {"address": "10.0.0.1"},
                          "client_cpus": 16, "client_memory_mib": 16384,
                          "server_cpus": 16, "server_memory_mib": 16384}}
            runtime.root = root / "results"
            runtime.root_owned = True
            runtime.clients = {}
            runtime.local_mode = Mode()
            runtime.package = {}
            runtime.sequence = 0
            runtime.active_backend = None
            runtime.active_tide = None
            runtime.stop_tide = Mock()
            runtime.stop_backend = Mock()
            runtime.shared_tide = None
            runtime.active_nvme = None
            runtime.perf_trace_case = None
            runtime.perf_trace_pending = False
            runtime.perf_fio_attempted = False
            runtime.tide_cleanup_forbidden = False
            runtime.resource_io_complete = None
            runtime.expiry = None
            runtime.monitoring_attempted = False
            runtime.monitoring_complete = True
            runtime.monitoring_events = []
            runtime.clock = Mock(return_value=0)
            runtime.remaining = Mock(return_value=600)
            runtime.end = runtime.work_end = 600
            runtime.guard = Mock(return_value={})
            runtime.observe = Mock()
            runtime.observe_resource_interval = Mock(return_value={})
            runtime.finish_monitoring = Mock()
            runtime.select_monitoring = Mock()
            runtime.all_hosts = Mock(return_value=[snapshot()])

            with patch.object(controller, "unit_status", side_effect=status), \
                    patch.object(controller.campaign, "admit_config",
                                 side_effect=lambda binary, path, directory, env, timeout:
                                 json.loads(Path(path).read_text())), \
                    patch.object(controller.analyze, "verify_normalization"), \
                    patch.object(controller, "environment", return_value={}), \
                    patch.object(controller, "require_supported_nvme_route"), \
                    patch.object(controller, "host_cpu_interval",
                                 return_value=[]) as cpu:
                with self.assertRaises(controller.SafetyError):
                    runtime.run_case(job)
            cpu.assert_called_once()
            self.assertIs(cpu.call_args.kwargs["solo"], True)
            self.assertTrue((case_dir / "host-cpu-interval.json").is_file())
            self.assertEqual(json.loads((case_dir / "config.json").read_text())
                             ["backend"]["options"]["durability"],
                             "value_wal_group_barrier")


class NativeTwinLayoutTests(unittest.TestCase):
    """A native twin is the only layout without owner nodes."""

    @staticmethod
    def fleet(**changes):
        value = {"schema_version": 1, "run_id": "th-0123456789abcdef", "provider": "gcp",
                 "qualification_only": False, "replication_factor": 1,
                 "data_root": "/mnt/tidehunter-kv-comparison/th-0123456789abcdef",
                 "coordinator": {"instance_id": "100", "address": "10.0.0.1"},
                 "nodes": [], "server_cpus": 16, "client_cpus": 16,
                 "server_memory_mib": 16384, "client_memory_mib": 16384}
        value.update(changes)
        return value

    def test_native_twin_admits_no_owner_nodes(self):
        import cloud_layout
        accepted = cloud_layout.validate_fleet(self.fleet(native_twin=True))
        self.assertEqual(accepted["nodes"], [])
        self.assertEqual(len([accepted["coordinator"]]), 1)

    def test_distributed_layouts_refuse_no_owner_nodes(self):
        import cloud_layout
        with self.assertRaises(ValueError):
            cloud_layout.validate_fleet(self.fleet())

    def test_native_twin_requires_the_gcp_one_host_layout(self):
        import cloud_layout
        for changes in ({"native_twin": "yes"},
                        {"native_twin": True, "provider": "aws"},
                        {"native_twin": True, "nodes": [
                            {"index": 0, "instance_id": "101", "address": "10.0.0.2"}]}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                cloud_layout.validate_fleet(self.fleet(**changes))

    def test_single_host_monitoring_spec_is_admitted(self):
        config = {"prefix": "bench-0123456789abcdef",
                  "repository_root": str(HERE.parents[1]),
                  "deadline_utc": "2099-01-01T02:00:00Z",
                  "spec": {"mode": "native-twin", "native_twin": {}},
                  "fleet": {"coordinator": {"address": "10.0.0.1"}, "nodes": []}}
        monitor = controller.monitor_module(config)
        spec = controller.monitoring_spec(config, "/mnt/tidehunter/results")
        self.assertIs(spec["native_twin"], True)
        self.assertEqual([host["index"] for host in spec["hosts"]], [-1])
        monitor.validate_spec(spec)
        distributed = controller.monitoring_spec(
            {**config, "spec": {"mode": "standard-with-live-nvmeof"},
             "fleet": {"coordinator": {"address": "10.0.0.1"},
                       "nodes": [{"address": f"10.0.0.{i + 2}"} for i in range(5)]}},
            "/mnt/tidehunter/results")
        self.assertNotIn("native_twin", distributed)


class TimedMeasurementBoundTests(unittest.TestCase):
    """A duration-bound cell's planned rows are its own rows plus bound evidence."""

    def timed_config(self, seconds=10):
        return {"dataset": {"keys": 1},
                "phases": {"preload": False, "warmup_operations": 0, "aging_operations": 0,
                           "measurement_operations": 45_000_000, "measurement_seconds": seconds},
                "execution": {"concurrency": 1}}

    def completed_manifest(self, end="duration", ended_by_duration=True):
        return {"status": "completed", "raw_samples_complete": True,
                "run": {"phase_semantics": {"measurement_end": end,
                                            "measurement_ended_by_duration": ended_by_duration}}}

    def write_samples(self, directory, spans):
        result = directory / "result"
        result.mkdir()
        header = ("phase,operation,outcome,error_kind,scheduled_ns,dispatched_ns,dispatch_observed,"
                  "completed_ns,api_ns,response_ns,scheduling_ns,logical_keys,bytes\n")
        rows = []
        for scheduled, completed in spans:
            dispatched = scheduled + 1_000_000
            rows.append("measurement,get,success,,%d,%d,true,%d,%d,%d,%d,1,8192\n"
                        % (scheduled, dispatched, completed, completed - dispatched,
                           completed - scheduled, dispatched - scheduled))
        (result / "samples.csv").write_text(header + "".join(rows))
        return result

    def test_window_span_is_min_scheduled_to_max_completed(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.write_samples(Path(tmp), [(0, 300_000_000),
                                                    (5_000_000_000, 5_300_000_000),
                                                    (10_100_000_000, 10_200_000_000)])
            windows = {}
            controller.campaign.verify_timing_result(
                result, self.timed_config(), allow_partial=True, phase_windows=windows)
            rows = list(controller.analyze.read_samples(result / "samples.csv"))
        self.assertEqual(windows["measurement"]["elapsed_ns"],
                         max(row["completed_ns"] for row in rows)
                         - min(row["scheduled_ns"] for row in rows))
        self.assertEqual(windows["measurement"]["elapsed_ns"], 10_200_000_000)

    def test_timed_completed_cell_is_admitted_with_bound_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.write_samples(Path(tmp), [(0, 300_000_000),
                                                    (5_000_000_000, 5_300_000_000),
                                                    (10_100_000_000, 10_200_000_000)])
            windows = {}
            observed = controller.campaign.verify_timing_result(
                result, self.timed_config(), allow_partial=True, phase_windows=windows)
            bound = controller.admit_measurement_bound(
                self.timed_config(), self.completed_manifest(), observed, windows)
        self.assertEqual(bound, {"measurement_seconds": 10,
                                 "measurement_operation_ceiling": 45_000_000,
                                 "measurement_end": "duration",
                                 "elapsed_ns": 10_200_000_000,
                                 "measurement_rows": 3,
                                 "scope": "raw measurement rows, min scheduled_ns to max completed_ns"})

    def test_timed_override_restores_the_planned_row_equality(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.write_samples(Path(tmp), [(0, 300_000_000),
                                                    (10_100_000_000, 10_200_000_000)])
            windows = {}
            observed = controller.campaign.verify_timing_result(
                result, self.timed_config(), allow_partial=True, phase_windows=windows)
        planned = controller.campaign.planned_timing_rows(self.timed_config())
        self.assertEqual(planned["measurement"], 45_000_000)
        self.assertNotEqual(observed, planned,
                            "the operation ceiling must not equal the observed row count")
        planned["measurement"] = observed["measurement"]
        self.assertEqual(observed, planned,
                         "preload, warmup and aging keep their exact planned counts")

    def test_timed_cell_ended_on_its_ceiling_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.write_samples(Path(tmp), [(0, 10_200_000_000)])
            windows = {}
            observed = controller.campaign.verify_timing_result(
                result, self.timed_config(), allow_partial=True, phase_windows=windows)
            for manifest in (self.completed_manifest(end="ceiling", ended_by_duration=False),
                             self.completed_manifest(ended_by_duration=False)):
                with self.assertRaisesRegex(ValueError, "ended on its operation ceiling"):
                    controller.admit_measurement_bound(
                        self.timed_config(), manifest, observed, windows)

    def test_timed_cell_with_short_exposure_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.write_samples(Path(tmp), [(0, 9_800_000_000)])
            windows = {}
            observed = controller.campaign.verify_timing_result(
                result, self.timed_config(), allow_partial=True, phase_windows=windows)
            with self.assertRaisesRegex(ValueError, "shorter than its wall-clock bound"):
                controller.admit_measurement_bound(
                    self.timed_config(), self.completed_manifest(), observed, windows)

    def test_timed_cell_without_raw_rows_is_refused(self):
        with self.assertRaisesRegex(ValueError, "no raw rows"):
            controller.admit_measurement_bound(
                self.timed_config(), self.completed_manifest(), {"measurement": 0}, {})

    def test_count_bound_cell_keeps_its_exact_planned_counts(self):
        config = self.timed_config()
        del config["phases"]["measurement_seconds"]
        observed = {"preload": 0, "warmup": 0, "aging": 0, "measurement": 45_000_000}
        self.assertEqual(controller.campaign.planned_timing_rows(config), observed)
        planned, rows_complete, bound = controller.cloud_campaign.measurement_row_accounting(
            config, self.completed_manifest(), 45_000_000, 12.0)
        self.assertEqual((planned, rows_complete, bound), (45_000_000, True, {}))

    def test_the_override_is_guarded_by_a_completed_timed_cell(self):
        import inspect
        source = inspect.getsource(controller.Controller.run_case)
        self.assertIn('if timed and manifest["status"] == "completed":', source)
        self.assertIn('receipt["planned_timing_rows_by_phase"]["measurement"] '
                      '= observed_counts["measurement"]', source)
        self.assertIn("admit_measurement_bound(", source)


class MeasurementCounterDeltaTests(unittest.TestCase):
    """Device and scheduler counters over the measured interval, never per-call alone."""

    def cgroup_tree(self, root, procs):
        for role, pids in procs.items():
            directory = root / "system.slice" / (role + ".service")
            directory.mkdir(parents=True)
            (directory / "cgroup.procs").write_text("".join(f"{pid}\n" for pid in pids))
        return root

    def proc_tree(self, root, values):
        for pid, (voluntary, nonvoluntary) in values.items():
            directory = root / str(pid)
            directory.mkdir(parents=True)
            (directory / "status").write_text(
                "Name:\tkv-research\nState:\tS (sleeping)\n"
                f"voluntary_ctxt_switches:\t{voluntary}\n"
                f"nonvoluntary_ctxt_switches:\t{nonvoluntary}\n")

    def test_context_switch_snapshot_sums_the_owned_cgroup_pids(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            cgroups = self.cgroup_tree(root / "cgroup", {"client": [11, 12]})
            self.proc_tree(root / "proc", {11: (100, 2), 12: (50, 1)})
            snapshot = controller.context_switch_snapshot(
                [{"role": "client", "cgroup": "/system.slice/client.service"}],
                cgroup_root=cgroups, proc_root=root / "proc")
        self.assertEqual(len(snapshot["processes"]), 1)
        row = snapshot["processes"][0]
        self.assertTrue(row["available"])
        self.assertEqual((row["voluntary"], row["nonvoluntary"]), (150, 3))
        self.assertEqual(row["pids"], [11, 12])

    def test_context_switch_delta_requires_the_same_pid_set(self):
        before = {"schema_version": 1, "processes": [
            {"process_role": "client", "cgroup": "/system.slice/client.service",
             "available": True, "pids": [11, 12], "voluntary": 150, "nonvoluntary": 3}]}
        after = {"schema_version": 1, "processes": [
            {"process_role": "client", "cgroup": "/system.slice/client.service",
             "available": True, "pids": [11, 12], "voluntary": 210, "nonvoluntary": 9}]}
        delta = controller.context_switch_delta(before, after)
        row = delta["processes"][0]
        self.assertTrue(row["available"])
        self.assertEqual((row["voluntary"], row["nonvoluntary"]), (60, 6))
        changed = {"schema_version": 1, "processes": [
            {**after["processes"][0], "pids": [11, 13]}]}
        row = controller.context_switch_delta(before, changed)["processes"][0]
        self.assertFalse(row["available"])
        self.assertIn("pids changed", row["reason"])
        reset = {"schema_version": 1, "processes": [
            {**after["processes"][0], "voluntary": 10}]}
        row = controller.context_switch_delta(before, reset)["processes"][0]
        self.assertIn("reset", row["reason"])

    def test_live_data_address_field_matches_live_preparation(self):
        rdma = {"backend": "tidehunter_nvme_rdma", "nvmeof_route": "live"}
        tcp = {"backend": "tidehunter_nvme_tcp", "nvmeof_route": "live"}
        native = {"backend": "native"}
        gcp = object()
        with patch.object(controller, "platform_module", return_value=gcp):
            self.assertEqual(controller.live_data_address_field(
                {}, transport="rdma", live=True), "rdma_address")
            self.assertEqual(controller.live_data_address_field(
                {}, transport="tcp", live=True), "address")
            self.assertEqual(controller.live_data_address_field(
                {}, transport="rdma", live=False), "address")
        with patch.object(controller, "platform_module", return_value=None):
            # Off-platform and local runs bind the private address, exactly as
            # live preparation does outside GCP.
            self.assertEqual(controller.live_data_address_field(
                {}, transport="rdma", live=True), "address")
        matrix = {"spec": {"selection": "fair_store_matrix_reloc-tcp"}}
        for platform in (gcp, None):
            with patch.object(controller, "platform_module", return_value=platform):
                # The TCP arm of the store matrix uses the competitors' network.
                self.assertEqual(controller.live_data_address_field(
                    matrix, transport="tcp", live=True), "rdma_address")
        self.assertEqual(rdma["backend"], "tidehunter_nvme_rdma")
        self.assertEqual(tcp["backend"], "tidehunter_nvme_tcp")
        self.assertEqual(native["backend"], "native")

    def test_nic_snapshot_routes_to_the_rdma_data_address(self):
        fleet = {"data_root": "/mnt/x",
                 "coordinator": {"address": "10.0.0.1", "rdma_address": "10.1.0.1"},
                 "nodes": [{"index": 0, "address": "10.0.0.2", "rdma_address": "10.1.0.2"},
                           {"index": 1, "address": "10.0.0.3", "rdma_address": "10.1.0.3"}]}
        config = {"fleet": fleet}
        live = {"backend": "tidehunter_nvme_rdma", "nvmeof_route": "live"}
        seen = []
        def route(argv, **kwargs):
            seen.append(argv[-1])
            return json.dumps([{"dev": "irdma0", "type": "unicast"}])
        def fake_read_text(self):
            return "42\n"
        def fake_resolve(self):
            return types.SimpleNamespace(stat=lambda: types.SimpleNamespace(st_dev=1, st_ino=2))
        with patch.object(controller, "platform_module", return_value=object()), \
                patch.object(controller, "command", side_effect=route), \
                patch.object(controller.Path, "read_text", new=fake_read_text), \
                patch.object(controller.Path, "resolve", new=fake_resolve):
            snapshot = controller.nic_counter_snapshot(0, config, live)
        # A live RDMA worker captures its data peers, not the control network.
        self.assertEqual(snapshot["address_field"], "rdma_address")
        self.assertEqual(sorted(seen), ["10.1.0.1", "10.1.0.3"])
        self.assertEqual(snapshot["interfaces"][0]["peers"], ["10.1.0.1", "10.1.0.3"])
        # Live NVMe/TCP and an off-platform RDMA run both bind the private address.
        seen.clear()
        tcp = {"backend": "tidehunter_nvme_tcp", "nvmeof_route": "live"}
        with patch.object(controller, "platform_module", return_value=object()), \
                patch.object(controller, "command", side_effect=route), \
                patch.object(controller.Path, "read_text", new=fake_read_text), \
                patch.object(controller.Path, "resolve", new=fake_resolve):
            tcp_snapshot = controller.nic_counter_snapshot(0, config, tcp)
        self.assertEqual(tcp_snapshot["address_field"], "address")
        self.assertEqual(sorted(seen), ["10.0.0.1", "10.0.0.3"])
        seen.clear()
        with patch.object(controller, "platform_module", return_value=None), \
                patch.object(controller, "command", side_effect=route), \
                patch.object(controller.Path, "read_text", new=fake_read_text), \
                patch.object(controller.Path, "resolve", new=fake_resolve):
            local_snapshot = controller.nic_counter_snapshot(0, config, live)
        self.assertEqual(local_snapshot["address_field"], "address")
        self.assertEqual(sorted(seen), ["10.0.0.1", "10.0.0.3"])
        seen.clear()
        with patch.object(controller, "platform_module", return_value=object()), \
                patch.object(controller, "command", side_effect=route), \
                patch.object(controller.Path, "read_text", new=fake_read_text), \
                patch.object(controller.Path, "resolve", new=fake_resolve):
            control = controller.nic_counter_snapshot(-1, config, {"backend": "native"})
        self.assertEqual(control["address_field"], "address")
        self.assertEqual(sorted(seen), ["10.0.0.2", "10.0.0.3"])

    def test_nic_counter_delta_is_identity_bound(self):
        before = {"schema_version": 1, "available": True, "interfaces": [
            {"name": "eth0", "sysfs_path": "/sys/class/net/eth0/statistics",
             "identity": [1, 2], "peers": ["10.0.0.2"],
             "tx_bytes": 100, "rx_bytes": 200, "tx_packets": 3, "rx_packets": 4}]}
        after = {"schema_version": 1, "available": True, "interfaces": [
            {**before["interfaces"][0], "tx_bytes": 400, "rx_bytes": 900,
             "tx_packets": 13, "rx_packets": 24}]}
        row = controller.nic_counter_delta(before, after)["interfaces"][0]
        self.assertTrue(row["available"])
        self.assertEqual((row["tx_bytes"], row["rx_bytes"], row["tx_packets"], row["rx_packets"]),
                         (300, 700, 10, 20))
        after["interfaces"][0]["identity"] = [1, 3]
        row = controller.nic_counter_delta(before, after)["interfaces"][0]
        self.assertIn("identity changed", row["reason"])

    def test_measurement_counter_deltas_bind_every_host(self):
        def host(boot, nic_tx, voluntary):
            return {
                "nvme": {"host_identity": {"boot_id": boot}},
                "nic": {"schema_version": 1, "available": True, "interfaces": [
                    {"name": "eth0", "sysfs_path": "/sys/class/net/eth0/statistics",
                     "identity": [1, 2], "peers": ["10.0.0.2"],
                     "tx_bytes": nic_tx, "rx_bytes": 0, "tx_packets": 0, "rx_packets": 0}]},
                "context_switches": {"schema_version": 1, "processes": [
                    {"process_role": "client", "cgroup": "/system.slice/client.service",
                     "available": True, "pids": [11], "voluntary": voluntary,
                     "nonvoluntary": 0}]},
                "rdma_diagnostics": {"ports": []},
            }
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            binding = controller.measurement_counter_deltas(
                directory, [host("boot-1", 1000, 10)], [host("boot-1", 4000, 40)])
            self.assertEqual(binding["path"], "measurement-counter-deltas.json")
            stored = json.loads((directory / binding["path"]).read_text())
            self.assertEqual(stored["hosts"][0]["host_index"], -1)
            nic = stored["hosts"][0]["nic"]["interfaces"][0]
            self.assertEqual(nic["tx_bytes"], 3000)
            self.assertEqual(stored["hosts"][0]["context_switches"]["processes"][0]["voluntary"], 30)
            with self.assertRaisesRegex(ValueError, "host boot identity changed"):
                controller.measurement_counter_deltas(
                    directory, [host("boot-1", 0, 0)], [host("boot-2", 0, 0)])

class FleetBlockSizesTests(unittest.TestCase):
    artifact = {"schema_version": 1, "scope": "fleet_readiness", "hosts": [
        {"name": "h0", "index": 0, "role": "coordinator", "available": True,
         "source": "sysfs_read_only", "devices": []}]}

    def clients(self, artifact):
        class Objects:
            def get(self, key, max_bytes=None):
                if artifact is None:
                    error = RuntimeError("missing")
                    error.status = 404
                    raise error
                return json.dumps(artifact).encode()
        return {"objects": Objects()}

    def test_absent_artifact_leaves_the_case_without_one(self):
        with tempfile.TemporaryDirectory() as temporary:
            controller.write_block_sizes({"prefix": "runs/1"}, temporary,
                                              clients=self.clients(None))
            self.assertFalse((Path(temporary) / "result" / "block-sizes.json").exists())

    def test_present_artifact_is_copied_verbatim_for_the_receipt_binding(self):
        with tempfile.TemporaryDirectory() as temporary:
            controller.write_block_sizes({"prefix": "runs/1"}, temporary,
                                              clients=self.clients(self.artifact))
            stored = json.loads((Path(temporary) / "result" / "block-sizes.json").read_text())
            self.assertEqual(stored, self.artifact)

    def test_invalid_artifact_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaisesRegex(ValueError, "invalid fleet block-size artifact"):
                controller.write_block_sizes({"prefix": "runs/1"}, temporary,
                                                  clients=self.clients({"scope": "wrong"}))

class FloorRouteAdmissionTests(unittest.TestCase):
    def test_generated_floors_pass_the_real_route_validator(self):
        engine = controller.cloud_campaign
        native = engine.floor_cells(engine.FLOOR_TWIN_CELLS_V1, prefix="5n-", backend="native")
        self.assertEqual(len(native), 2)
        for job in native:
            self.assertNotIn("nvmeof_route", job, job["case_id"])
            controller.require_supported_nvme_route(job)
            engine.validate_floor_job(job)
        owners = engine.floor_cells(engine.FLOOR_CELLS_V1, prefix="5o-",
                                    backend="tidehunter_nvme_rdma", owner_count=5)
        for job in owners:
            if job["backend"] in engine.NVME_BACKENDS:
                self.assertEqual(job.get("nvmeof_route"), "live", job["case_id"])
                controller.require_supported_nvme_route(job)

class AbortedExportBoundTests(unittest.TestCase):
    def test_aborted_report_reads_receipts_only(self):
        import cloud_campaign
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            jobs = [{"case_id": "done"}, {"case_id": "failed"}, {"case_id": "later"}]
            (root / "matrix.json").write_text(json.dumps({"jobs": jobs}))
            for case_id, status, error in (("done", "completed", None),
                                           ("failed", "failed", "SafetyError: admission")):
                directory = root / "cases" / case_id
                directory.mkdir(parents=True)
                (directory / "receipt.json").write_text(json.dumps(
                    {"status": status, "error": error}))
                # A sample row that would break any full analysis: the bounded
                # report must never open it.
                (directory / "result").mkdir()
                (directory / "result" / "samples.csv").write_text("not,a,valid\nrow")
            with patch.object(cloud_campaign, "summarize_case",
                                   side_effect=AssertionError("must not analyze")):
                report = cloud_campaign.aborted_report(root)
        self.assertFalse(report["complete"])
        self.assertTrue(report["aborted"])
        self.assertEqual(report["planned_cases"], 3)
        self.assertEqual(report["completed_cases"], 1)
        self.assertEqual([row["status"] for row in report["cases"]],
                         ["completed", "failed", "not_run"])
        self.assertIn("admission", report["cases"][1]["error"])

    def test_archive_lists_a_checkpointed_payload_instead_of_copying_it(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "results"
            case = root / "cases" / "c1"
            (case / "result").mkdir(parents=True)
            (root / "matrix.json").write_text("{}")
            payload = case / "result" / "samples.csv"
            payload.write_bytes(b"phase,operation\n" + b"x" * 4096)
            key = "p/results/case-checkpoints/c1.tar.gz"
            covered = {"cases/c1/result/samples.csv": {
                "bytes": payload.stat().st_size,
                "sha256": hashlib.sha256(payload.read_bytes()).hexdigest(), "archive": key}}
            archive = root.parent / (root.name + ".tar.gz")
            try:
                records = controller.archive_results(root, archive, covered=covered)
                with tarfile.open(archive) as bundle:
                    names = bundle.getnames()
            finally:
                archive.unlink(missing_ok=True)
        self.assertNotIn("cases/c1/result/samples.csv", names)
        self.assertEqual(records["cases/c1/result/samples.csv"], {**covered[
            "cases/c1/result/samples.csv"]})
        self.assertIn("matrix.json", records)

    def test_archive_keeps_a_checkpointed_payload_that_changed(self):
        import tarfile
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "results"
            case = root / "cases" / "c1"
            case.mkdir(parents=True)
            (case / "samples.csv").write_bytes(b"x" * 32)
            archive = root.parent / (root.name + ".tar.gz")
            covered = {"cases/c1/samples.csv": {"bytes": 31, "sha256": "0" * 64,
                                                "archive": "p/results/case-checkpoints/c1.tar.gz"}}
            try:
                records = controller.archive_results(root, archive, covered=covered)
                with tarfile.open(archive) as bundle:
                    names = bundle.getnames()
            finally:
                archive.unlink(missing_ok=True)
        self.assertIn("cases/c1/samples.csv", names)
        self.assertEqual(records["cases/c1/samples.csv"],
                         {"bytes": 32, "sha256": hashlib.sha256(b"x" * 32).hexdigest()})

    def test_export_publishes_checkpoint_coverage_in_its_receipt(self):
        instance = controller.Controller.__new__(controller.Controller)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "controller"
            (root / "cases" / "c1").mkdir(parents=True)
            (root / "matrix.json").write_text("{}")
            (root / "comparison.json").write_text("{}")
            instance.root = root
            instance.root_owned = True
            instance.config = {"spec": {}, "prefix": "p", "source_sha256": "a" * 64,
                               "binary_blake2b512": "b" * 128}
            instance.clients = {}
            instance.monitoring_attempted = False
            instance.monitoring_complete = False
            instance.monitoring_events = []
            instance.remaining = Mock(return_value=100)
            instance.resource_io_complete = False
            instance.local_mode = None
            instance.case_checkpoints = {"c1": {
                "archive": {"key": "p/results/case-checkpoints/c1.tar.gz", "sha256": "b" * 64},
                "files": {"result/samples.csv": {"bytes": 10, "sha256": "c" * 64},
                          "receipt.json": {"bytes": 1, "sha256": "e" * 64}}}}
            seen = {}

            def archive(root, archive, **kwargs):
                seen.update(kwargs)
                Path(archive).write_bytes(b"archive")
                return {"cases/c1/result/samples.csv": {
                    "bytes": 10, "sha256": "c" * 64,
                    "archive": "p/results/case-checkpoints/c1.tar.gz"}}

            with patch.object(controller, "CHECKPOINT_PAYLOAD_BYTES", 2), \
                 patch.object(controller.cloud_campaign, "report",
                              return_value={"complete": True}), \
                 patch.object(controller, "archive_results", side_effect=archive), \
                 patch.object(controller, "upload_object"), \
                 patch.object(controller, "digest", return_value="d" * 64), \
                 patch.object(instance, "monitoring_receipt", return_value={"complete": True}), \
                 patch.object(controller, "persist_json", return_value={"generation": "1"}), \
                 patch.object(instance, "persist") as persisted:
                instance.export(None)
            receipt = persisted.call_args.args[1]
        # Only the payload is delegated to the checkpoint; the small receipt
        # stays in the controller archive.
        self.assertEqual(seen["covered"], {"cases/c1/result/samples.csv": {
            "bytes": 10, "sha256": "c" * 64,
            "archive": "p/results/case-checkpoints/c1.tar.gz"}})
        self.assertEqual(receipt["export_checkpointed"], {"files": 1, "bytes": 10})
        self.assertEqual(receipt["status"], "completed")

    def test_failure_archive_bound_omits_payloads_but_keeps_metadata(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "matrix.json").write_text("{}")
            (root / "receipt.json").write_text("{}")
            (root / "big.csv").write_bytes(b"x" * 4096)
            omitted = []
            archive = root.parent / (root.name + ".tar.gz")
            try:
                records = controller.archive_results(
                    root, archive, maximum_bytes=1024, omitted=omitted)
            finally:
                archive.unlink(missing_ok=True)
        self.assertNotIn("big.csv", records)
        self.assertEqual(omitted, [{"path": "big.csv", "bytes": 4096}])
        self.assertIn("matrix.json", records)
        self.assertIn("receipt.json", records)

    def test_failed_export_uses_the_bounded_report(self):
        instance = controller.Controller.__new__(controller.Controller)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "controller"
            root.mkdir()
            (root / "matrix.json").write_text("{}")
            instance.root = root
            instance.root_owned = True
            instance.config = {"spec": {}, "prefix": "p", "source_sha256": "a" * 64,
                               "binary_blake2b512": "b" * 128}
            instance.clients = {}
            instance.monitoring_attempted = False
            instance.monitoring_complete = False
            instance.monitoring_events = []
            instance.remaining = Mock(return_value=100)
            instance.resource_io_complete = False
            instance.local_mode = None
            instance.case_checkpoints = {}
            sentinel = {"complete": False, "aborted": True}
            with patch.object(controller.cloud_campaign, "report",
                                   side_effect=AssertionError("full report on failure")), \
                 patch.object(controller.cloud_campaign, "aborted_report",
                                   return_value=sentinel) as bounded, \
                 patch.object(controller, "archive_results",
                              side_effect=lambda root, archive, **kw: (
                                  Path(archive).write_bytes(b"archive") and {})), \
                 patch.object(controller, "upload_object"), \
                 patch.object(controller, "digest", return_value="d" * 64), \
                 patch.object(instance, "monitoring_receipt",
                              return_value={"complete": False}), \
                 patch.object(controller, "persist_json",
                              return_value={"generation": "1"}), \
                 patch.object(instance, "persist", return_value={}):
                report = instance.export("SafetyError: admission")
        self.assertIs(report, sentinel)
        bounded.assert_called_once_with(root)


class FairPackControllerMatrixTests(unittest.TestCase):
    """The guest matrix applies the spec's recorded drop set and its digest."""

    SELECTION = "fair_parallelpack_dist"
    NATIVE = "fair_parallelpack_native"
    DROPS = ("dist-16k", "native-16k", "dist-4k-off")

    def _spec(self, selection=None, drops=DROPS):
        import parallel_pack_campaign as pack
        return pack.cloud_spec(selection or self.SELECTION, drops)

    def test_controller_matrix_applies_the_recorded_drops(self):
        import fair_campaign
        import parallel_pack_campaign as pack
        spec = self._spec()
        jobs = controller.controller_matrix(spec)
        dropped = pack.fleet_cells(self.SELECTION, self.DROPS)
        self.assertEqual([job["case_id"] for job in jobs],
                         [job["case_id"] for job in dropped])
        self.assertEqual(len(jobs), spec["job_count"])
        self.assertEqual(fair_campaign._canonical(jobs), spec["matrix_sha256"])
        self.assertNotEqual(sorted(job["case_id"] for job in jobs),
                            sorted(job["case_id"] for job in
                                   pack.fleet_cells(self.SELECTION)))

    def test_native_window_runs_no_dropped_value_size(self):
        spec = self._spec(self.NATIVE)
        jobs = controller.controller_matrix(spec)
        self.assertEqual(len(jobs), spec["job_count"])
        self.assertFalse(any(job["value_size"] == 16384 for job in jobs))

    def test_controller_matrix_refuses_a_foreign_digest(self):
        spec = self._spec()
        spec["matrix_sha256"] = "0" * 64
        with self.assertRaises(controller.SafetyError):
            controller.controller_matrix(spec)

    def test_controller_matrix_refuses_a_wrong_job_count(self):
        spec = self._spec()
        spec["job_count"] = spec["job_count"] + 1
        with self.assertRaises(controller.SafetyError):
            controller.controller_matrix(spec)

    def test_focused_selection_keeps_its_reviewed_matrix(self):
        jobs = controller.controller_matrix(
            {"selection": "campaign_b_w1", "mode": "focused"})
        self.assertTrue(jobs)

    def test_undropped_spec_still_matches_its_digest(self):
        import fair_campaign
        spec = self._spec(drops=())
        jobs = controller.controller_matrix(spec)
        self.assertEqual(len(jobs), spec["job_count"])
        self.assertEqual(fair_campaign._canonical(jobs), spec["matrix_sha256"])


class LogicalOwnerRouteAdmissionTests(unittest.TestCase):
    def test_archive_reader_route_admitted_and_archive_writer_route_refused(self):
        cloud = controller.cloud_campaign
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
        expected = {owner["host_nqn"]: owner}
        controller.admit_logical_owner_routes([reader_archive, writer_current], expected)
        with self.assertRaisesRegex(controller.SafetyError, "writer route is not the current subsystem"):
            controller.admit_logical_owner_routes([writer_archive], expected)
