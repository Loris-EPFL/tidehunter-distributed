"""Offline gates for the parallel-regime profile: three fleets, one dataset.

No fleet, no cloud, no client binary: the plan, the reviewed window documents,
the case list and the per-machine price are checked against the plan table.
"""
import json
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "gcp-rdma"))
import cloud_campaign
import cloud_controller
import fair_campaign
import manual_campaign
import parallel_campaign
import paper_campaign
import gcp_runtime
import replay_memory
import replay_review

GIB = 1024**3


def _package_fixture(directory, *, full=True):
    """A minimal sealed package tree for the emission tests."""
    import gcp_qualify_bootstrap
    root = Path(directory) / "package-fixture"
    package = root / "package"
    package.mkdir(parents=True)
    qualification = root / "qualification"
    qualification.mkdir(parents=True)
    (qualification / "qualified.json").write_text("{}\n")
    files = ["build.json"]
    if full:
        files += list(gcp_qualify_bootstrap.FULL_PROFILE_RUNTIME_FILES)
    for name in files:
        path = package / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}\n")
    (package / "manifest.json").write_text(
        json.dumps({"files": {name: {"sha256": "0" * 64} for name in files}}))
    (root / "package-receipt.json").write_text("{}\n")
    return str(root)


class PlanTest(unittest.TestCase):
    def test_plan_matches_the_reviewed_windows(self):
        document = fair_campaign.plan("parallel")
        self.assertEqual(document["cells"], 81)
        self.assertEqual(document["harness_cases"], 20)
        self.assertEqual(document["rehearsal_cases"], 2)
        self.assertEqual(document["launchable_windows"], 4)
        by_window = {row["window"]: row for row in document["windows"]}
        # window, workloads, harness cases, ceiling cents, reservation hours
        expected = {0: (0, 2, 807, 1), 1: (27, 6, 9668, 4),
                    2: (31, 10, 1612, 4), 3: (23, 2, 4834, 4)}
        for number, (workloads, cases, ceiling, hours) in expected.items():
            row = by_window[number]
            self.assertEqual(row["workloads"], workloads)
            self.assertEqual(row["case_count"], cases)
            self.assertEqual(row["budget"]["ceiling_cents"], ceiling)
            self.assertEqual(row["reservation_hours"], hours)
        self.assertEqual(document["total_ceiling_cents"],
                         807 + 9668 + 1612 + 4834)
        self.assertTrue(document["budget"]["fits"])

    def test_launch_order_is_the_distributed_then_the_48_window(self):
        document = fair_campaign.plan("parallel")
        self.assertEqual(document["launch_order"],
                         [parallel_campaign.REHEARSAL,
                          parallel_campaign.DIST, parallel_campaign.NATIVE48,
                          parallel_campaign.NATIVE])
        self.assertEqual(document["image_receipt"]["minted_by"],
                         parallel_campaign.REHEARSAL)

    def test_gate_uses_the_measured_spend(self):
        # All ranks fit up to USD 773.91 at the approved USD 900 stop; at
        # 773.92 window 3's gate crosses 900.
        for spent in (0, 15865, 26500, 35300, 57391, 77391):
            document = fair_campaign.plan("parallel", spent_cents=spent)
            self.assertTrue(document["budget"]["fits"], spent)
            self.assertIsNone(document["first_refused_window"], spent)
            for row in document["windows"]:
                self.assertLessEqual(
                    row["budget"]["spent_cents"] + row["budget"]["ceiling_cents"],
                    90000, (spent, row["window"]))
        refused = fair_campaign.plan("parallel", spent_cents=77392)
        self.assertFalse(refused["budget"]["fits"])
        self.assertEqual(refused["first_refused_window"]["window"], 3)
        self.assertEqual(refused["first_refused_window"]["fleet"],
                         parallel_campaign.NATIVE48)

    def test_report_rates_match_the_route_tables(self):
        campaign = fair_campaign.fair_budget_document()["campaign"]
        for machine in ("z4m-highmem-16", "z4m-highmem-48"):
            self.assertEqual(paper_campaign.PARALLEL_MACHINE_RATES[machine],
                             manual_campaign.MACHINE_RATE_NANODOLLARS[machine])
            self.assertEqual(paper_campaign.PARALLEL_MACHINE_RATES[machine],
                             parallel_campaign._rate(campaign, machine))

    def test_replay_cells_admit_the_packaged_trace(self):
        replay = [job for job in parallel_campaign.matrix()
                  if job.get("case_kind") == "mainnet_replay"]
        self.assertEqual(len(replay), 12)
        fixture = Path(fair_campaign.__file__).resolve().parents[1] / cloud_campaign.REPLAY_FIXTURE
        repetitions = fair_campaign.CONCURRENT_REPLAY_REPETITIONS
        exact = {key: value * repetitions
                 for key, value in cloud_campaign.replay_trace_cost(fixture).items()}
        self.assertEqual(exact, {"keys": 6_328_320, "operations": 9_443_328,
                                 "bytes": 4_487_651_328})
        with tempfile.TemporaryDirectory() as directory:
            for job in replay:
                limits = cloud_campaign.replay_limits(job["repetitions"], fixture)
                config = cloud_campaign.make_run_config(
                    job, Path(directory), {}, "a" * 40)
                for key, value in exact.items():
                    name = "max_" + key
                    self.assertGreaterEqual(limits[name] * 10, value * 11)
                    self.assertGreaterEqual(config["limits"][name], value)
                    self.assertEqual(config["limits"][name], limits[name])
            with self.assertRaisesRegex(ValueError, "positive integer"):
                cloud_campaign.apply_case_limits(
                    {}, {"case_limits": {"max_operations": 0}})

    def test_emit_refuses_a_package_without_the_full_profile(self):
        template = {"repo": "/repo", "config": {"machine_type": "z4m-highmem-16"},
                    "package_dir": "/pkg", "revision": "a" * 40, "wheels": [],
                    "base_image": "projects/x/global/images/y", "base_image_id": "1",
                    "rdma_device": "irdma0",
                    "qualified_package": {"sha256": "b" * 64},
                    "source_tree_sha256": "c" * 64, "output_root": "/out"}
        with tempfile.TemporaryDirectory() as directory:
            template["package_dir"] = _package_fixture(directory, full=False)
            with self.assertRaisesRegex(ValueError, "full-profile"):
                fair_campaign.emit_launch(
                    Path(directory) / "launch", "parallel", template,
                    admission_binary="/bin/true")
            self.assertFalse((Path(directory) / "launch").exists())

    def test_emit_refuses_a_package_without_qualification(self):
        template = {"repo": "/repo", "config": {"machine_type": "z4m-highmem-16"},
                    "package_dir": "/pkg", "revision": "a" * 40, "wheels": [],
                    "base_image": "projects/x/global/images/y", "base_image_id": "1",
                    "rdma_device": "irdma0",
                    "qualified_package": {"sha256": "b" * 64},
                    "source_tree_sha256": "c" * 64, "output_root": "/out"}
        with tempfile.TemporaryDirectory() as directory:
            template["package_dir"] = _package_fixture(directory)
            qualification = Path(template["package_dir"]) / "qualification"
            (qualification / "qualified.json").unlink()
            qualification.rmdir()
            with self.assertRaisesRegex(ValueError, "lacks: qualification"):
                fair_campaign.emit_launch(
                    Path(directory) / "launch", "parallel", template,
                    admission_binary="/bin/true")
            self.assertFalse((Path(directory) / "launch").exists())

    def test_emit_plan_uses_the_measured_spend(self):
        template = {"repo": "/repo", "config": {"machine_type": "z4m-highmem-16"},
                    "package_dir": "/pkg", "revision": "a" * 40, "wheels": [],
                    "base_image": "projects/x/global/images/y", "base_image_id": "1",
                    "rdma_device": "irdma0",
                    "qualified_package": {"sha256": "b" * 64},
                    "source_tree_sha256": "c" * 64, "output_root": "/out"}
        with tempfile.TemporaryDirectory() as directory:
            template["package_dir"] = _package_fixture(directory)
            with mock.patch.object(fair_campaign, "admit_replay_cells",
                                   return_value=[]), \
                    mock.patch.object(manual_campaign, "_admit_package",
                                      return_value=None):
                paths = fair_campaign.emit_launch(
                    Path(directory) / "launch", "parallel", template,
                    spent_cents=77392, admission_binary="/bin/true")
                document = json.loads(
                    (Path(directory) / "launch" / "plan.json").read_text())
                self.assertEqual(document["budget"]["spent_before_usd"], 773.92)
                self.assertFalse(document["budget"]["fits"])
                self.assertEqual(document["first_refused_window"]["fleet"],
                                 parallel_campaign.NATIVE48)
                # Window 3 is refused at 573.92; the rehearsal, window 1 and the
                # cheaper native window remain launchable.
                self.assertEqual(len(paths), 3)
                self.assertFalse(any("native48" in path for path in paths))
                budget = json.loads(
                    Path(json.loads(Path(paths[0]).read_text())["budget_document"]).read_text())
                self.assertEqual(budget["campaign"]["spent_usd"], 773.92)

    def test_cli_sets_the_sealed_drop_ranks(self):
        import contextlib
        import io
        saved = paper_campaign.PARALLEL_DROPPED_RANKS
        try:
            buffer = io.StringIO()
            with contextlib.redirect_stdout(buffer):
                fair_campaign.main(["--profile", "parallel", "--plan",
                                    "--parallel-dropped-ranks", "1,2,3"])
            document = json.loads(
                [line for line in buffer.getvalue().splitlines()
                 if line.startswith("{")][-1])["plan"]
            self.assertEqual(document["dropped_ranks"], [1, 2, 3])
            self.assertEqual(document["cells"], 63)
            self.assertEqual(paper_campaign.PARALLEL_DROPPED_RANKS, (1, 2, 3))
            with contextlib.redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit):
                fair_campaign.main(["--profile", "parallel", "--plan",
                                    "--parallel-dropped-ranks", "1,4"])
        finally:
            paper_campaign.PARALLEL_DROPPED_RANKS = saved
            parallel_campaign._CACHE.clear()
            fair_campaign._reviewed_index.cache_clear()

    def test_emit_admits_the_parallel_replay_cells(self):
        template = {"repo": "/repo", "config": {"machine_type": "z4m-highmem-16"},
                    "package_dir": "/pkg", "revision": "a" * 40, "wheels": [],
                    "base_image": "projects/x/global/images/y", "base_image_id": "1",
                    "rdma_device": "irdma0",
                    "qualified_package": {"sha256": "b" * 64},
                    "source_tree_sha256": "c" * 64, "output_root": "/out"}
        with tempfile.TemporaryDirectory() as directory:
            template["package_dir"] = _package_fixture(directory)
            with mock.patch.object(fair_campaign, "admit_replay_cells",
                                   return_value=[]) as admitted,                     mock.patch.object(manual_campaign, "_admit_package",
                                      return_value=None):
                paths = fair_campaign.emit_launch(
                    Path(directory) / "launch", "parallel", template,
                    spent_cents=27200, admission_binary="/bin/true")
            admitted.assert_called_once_with(["parallel"], "/bin/true")
            self.assertEqual(len(paths), 4)
            for path in paths:
                go = json.loads(Path(path).read_text())
                self.assertEqual(go["arguments"]["config"]["machine_type"],
                                 go["arguments"]["spec"]["machine_type"])
                root = Path(go["arguments"]["package_dir"])
                self.assertTrue(root.is_dir())
                self.assertFalse((root / "package").is_symlink())
                self.assertTrue((root / "package" / "build.json").is_file())
                self.assertGreaterEqual(
                    (root / "package" / "build.json").stat().st_nlink, 2)
                self.assertFalse((root / "package-receipt.json").is_symlink())
                self.assertTrue((root / "qualification" / "qualified.json").is_file())
                self.assertEqual(json.loads((root / "spec.json").read_text()),
                                 go["arguments"]["spec"])
            first = json.loads(Path(paths[0]).read_text())
            budget = json.loads(Path(first["budget_document"]).read_text())
            self.assertEqual(budget["campaign"]["spent_usd"], 272.0)

    def test_drop_switch_moves_the_counts_and_cap(self):
        saved = paper_campaign.PARALLEL_DROPPED_RANKS
        try:
            paper_campaign.PARALLEL_DROPPED_RANKS = (1, 2)
            parallel_campaign._CACHE.clear()
            fair_campaign._reviewed_index.cache_clear()
            document = fair_campaign.plan("parallel", spent_cents=35700)
            self.assertEqual(document["cells"], 75)
            self.assertEqual(document["dropped_ranks"], [1, 2])
            self.assertTrue(document["budget"]["fits"])
            refused = fair_campaign.plan("parallel", spent_cents=77719)
            self.assertFalse(refused["budget"]["fits"])
            paper_campaign.PARALLEL_DROPPED_RANKS = (1, 2, 3)
            parallel_campaign._CACHE.clear()
            fair_campaign._reviewed_index.cache_clear()
            document = fair_campaign.plan("parallel", spent_cents=36200)
            self.assertEqual(document["cells"], 63)
            self.assertTrue(document["budget"]["fits"])
        finally:
            paper_campaign.PARALLEL_DROPPED_RANKS = saved
            parallel_campaign._CACHE.clear()
            fair_campaign._reviewed_index.cache_clear()

    def test_memory_cap_admits_the_page_cache_reservation(self):
        dist = parallel_campaign.cloud_spec(parallel_campaign.DIST)
        self.assertEqual(dist["fleet_memory_mib"],
                         (paper_campaign.PARALLEL_COORDINATOR_CACHE_BYTES
                          + 4 * 1024**3) // 1024**2)
        native48 = parallel_campaign.cloud_spec(parallel_campaign.NATIVE48)
        self.assertEqual(native48["fleet_memory_mib"],
                         (paper_campaign.PARALLEL_NATIVE48_CACHE_BYTES
                          + 4 * 1024**3) // 1024**2)
        self.assertGreaterEqual(native48["fleet_memory_mib"],
                                paper_campaign.PARALLEL_NATIVE48_CACHE_BYTES // 1024**2)
        self.assertNotIn("fleet_memory_mib",
                         parallel_campaign.cloud_spec(parallel_campaign.REHEARSAL))

    def test_48_window_prices_at_the_three_x_rate(self):
        document = fair_campaign.plan("parallel")
        row = next(item for item in document["windows"]
                   if item["fleet"] == parallel_campaign.NATIVE48)
        self.assertEqual(row["machine"], "z4m-highmem-48")
        # 4 h x 1 host x 3.287109973 x 3 = USD 39.45 compute, x 1.2253 ceiling.
        self.assertGreater(row["budget"]["ceiling_cents"], 4800)
        self.assertLess(row["budget"]["ceiling_cents"], 4900)

    def test_format_plan_states_windows_and_ceilings(self):
        text = fair_campaign.format_plan(fair_campaign.plan("parallel"))
        self.assertIn("fair_parallel_dist", text)
        self.assertIn("z4m-highmem-48", text)
        self.assertIn("81 cells", text)


class SpecTest(unittest.TestCase):
    def test_distributed_caps(self):
        spec = parallel_campaign.cloud_spec(parallel_campaign.DIST)
        setup = spec["host_setup"]
        self.assertEqual(spec["machine_type"], "z4m-highmem-16")
        self.assertEqual(spec["owner_hosts"], 5)
        self.assertEqual(setup["coordinator_page_cache_bytes"], 112 * GIB)
        self.assertEqual(setup["owner_page_cache_bytes"], 80 * GIB)
        self.assertIsNone(setup["twin_page_cache_bytes"])
        self.assertEqual(spec["mode"], "standard-with-live-nvmeof")

    def test_native_caps(self):
        spec = parallel_campaign.cloud_spec(parallel_campaign.NATIVE)
        setup = spec["host_setup"]
        self.assertEqual(spec["owner_hosts"], 0)
        self.assertEqual(setup["twin_page_cache_bytes"], 112 * GIB)
        self.assertIsNone(setup["owner_page_cache_bytes"])
        self.assertEqual(spec["native_twin"],
                         {"native_wal_geometry":
                          cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY})

    def test_48_cap_and_ssds(self):
        spec = parallel_campaign.cloud_spec(parallel_campaign.NATIVE48)
        self.assertEqual(spec["machine_type"], "z4m-highmem-48")
        self.assertEqual(spec["host_setup"]["twin_page_cache_bytes"], 350 * GIB)
        window = next(row for row in parallel_campaign.plan()["windows"]
                      if row["fleet"] == parallel_campaign.NATIVE48)
        self.assertEqual(window["local_ssds"], 3)
        self.assertEqual(window["local_ssd_gib"], 42_000)

    def test_replay_windows_carry_the_reviewed_memory_policy(self):
        source = Path(replay_review.__file__).resolve().parents[2]
        for selection in parallel_campaign.SELECTIONS:
            spec = parallel_campaign.cloud_spec(selection)
            cells = parallel_campaign.fleet_cells(selection)
            replay = [job for job in cells if job.get("case_kind") == "mainnet_replay"]
            policy = spec.get("replay_memory", {}).get("workloads", {})
            if not replay:
                self.assertFalse(policy)
                continue
            digests = {replay_memory.memory_workload_sha256(
                job, replay_review.fixture_sha256(source)) for job in replay}
            self.assertEqual(set(policy), digests)
            replay_memory.admit(policy, cells, source, 32 * GIB)

    def test_admit_spec_accepts_the_reviewed_document(self):
        for selection in parallel_campaign.SELECTIONS:
            spec = parallel_campaign.cloud_spec(selection)
            cells = parallel_campaign.admit_spec(spec)
            self.assertEqual(len(cells), spec["job_count"])
            self.assertEqual(fair_campaign.admit_spec(spec), cells)

    def test_admit_spec_refuses_a_changed_cap_or_window(self):
        spec = parallel_campaign.cloud_spec(parallel_campaign.DIST)
        changed = json.loads(json.dumps(spec))
        changed["host_setup"]["owner_page_cache_bytes"] = 72 * GIB
        with self.assertRaises(ValueError):
            parallel_campaign.admit_spec(changed)
        changed = json.loads(json.dumps(spec))
        changed["reservation_hours"] = 5
        changed["hard_deadline_seconds"] = 5 * 3600
        with self.assertRaises(ValueError):
            parallel_campaign.admit_spec(changed)
        changed = json.loads(json.dumps(spec))
        shape = next(iter(changed["replay_memory"]["workloads"]))
        changed["replay_memory"]["workloads"][shape]["qualified_peak_bytes"] += 1
        with self.assertRaisesRegex(ValueError, "exact reviewed"):
            parallel_campaign.admit_spec(changed)

    def test_reviewed_specs_use_the_window_documents(self):
        for selection in parallel_campaign.SELECTIONS:
            self.assertEqual(manual_campaign.REVIEWED_SPECS[selection],
                             parallel_campaign.cloud_spec(selection))
            self.assertEqual(
                manual_campaign.MACHINE_RATE_NANODOLLARS[
                    manual_campaign.REVIEWED_SPECS[selection]["machine_type"]],
                parallel_campaign._rate(
                    fair_campaign.fair_budget_document()["campaign"],
                    manual_campaign.REVIEWED_SPECS[selection]["machine_type"]))


class CaseListTest(unittest.TestCase):
    def test_one_paper_case_per_value_size(self):
        for selection, cases in ((parallel_campaign.DIST, 6),
                                 (parallel_campaign.NATIVE48, 2),
                                 (parallel_campaign.NATIVE, 10)):
            jobs = parallel_campaign.fleet_cells(selection)
            self.assertEqual(len(jobs), cases)
            paper = [job for job in jobs if job["case_kind"] == "paper_case"]
            self.assertEqual([job["value_size"] for job in paper], [1024, 65536])
            for job in paper:
                self.assertEqual(job["paper"]["write_threads"], 12)
                self.assertEqual(job["paper"]["cooldown_seconds"], 0)
                self.assertEqual(job["paper"]["measurement_seconds"], 60)
                self.assertEqual(job["paper"]["gap_seconds"], 30)
                self.assertTrue(job["paper"]["measure_open"])

    def test_replay_cells_carry_the_reviewed_count_and_gate(self):
        jobs = [job for job in parallel_campaign.fleet_cells(parallel_campaign.NATIVE)
                if job["case_kind"] == "mainnet_replay"]
        self.assertEqual(len(jobs), 8)
        self.assertEqual({job["checkpoint_pipeline_depth"] for job in jobs}, {4, 16})
        self.assertEqual({job["concurrency"] for job in jobs}, {8, 16, 32, 64})
        for job in jobs:
            self.assertEqual(job["backend"], "native")
            self.assertNotIn("owner_count", job)
            self.assertEqual(job["repetitions"],
                             fair_campaign.CONCURRENT_REPLAY_REPETITIONS)
            self.assertEqual(job["repetitions"], 6144)
            self.assertEqual(job["minimum_measurement_seconds"], 2)

    def test_cells_pass_the_fair_review(self):
        for selection in parallel_campaign.SELECTIONS:
            for job in parallel_campaign.fleet_cells(selection):
                cloud_campaign.validate_focused_job(job)
                self.assertEqual(
                    cloud_campaign.make_focused_matrix(selection),
                    parallel_campaign.fleet_cells(selection))

    def test_replay_shapes_are_identical_across_rebuilds(self):
        first = parallel_campaign.fleet_cells(parallel_campaign.NATIVE)
        second = parallel_campaign.fleet_cells(parallel_campaign.NATIVE)
        self.assertEqual(json.dumps(first, sort_keys=True),
                         json.dumps(second, sort_keys=True))


class RouteTest(unittest.TestCase):
    def test_each_window_requires_the_paper_client(self):
        for selection in parallel_campaign.SELECTIONS:
            self.assertTrue(cloud_campaign.requires_paper_client(selection))
        self.assertFalse(cloud_campaign.requires_paper_client("fair_parallel_other"))
        self.assertFalse(cloud_campaign.requires_paper_client("fair_cloud_mem_5"))


class DryRunTest(unittest.TestCase):
    def test_rehearsal_dry_run_is_one_hour(self):
        import parallel_campaign
        document = manual_campaign.dry_run(
            parallel_campaign.cloud_spec(parallel_campaign.REHEARSAL))
        self.assertEqual(document["reservation_hours"], 1)
        self.assertEqual(document["ceiling_cents"], 807)
        self.assertEqual(document["cells"], 0)
        self.assertEqual(document["harness_cases"], 2)
        self.assertTrue(document["fits_window"])

    def test_route_dry_run_states_the_window(self):
        document = manual_campaign.dry_run(
            parallel_campaign.cloud_spec(parallel_campaign.DIST))
        self.assertEqual(document["cells"], 27)
        self.assertEqual(document["harness_cases"], 6)
        self.assertEqual(document["ceiling_cents"], 9668)
        self.assertEqual(document["reservation_hours"], 4)
        self.assertTrue(document["fits_window"])


class DispatchTest(unittest.TestCase):
    def _controller(self, selection):
        controller = cloud_controller.Controller.__new__(cloud_controller.Controller)
        controller.config = {"spec": {"selection": selection}}
        return controller

    def test_parallel_paper_case_reaches_the_paper_runner(self):
        job = next(job for job in parallel_campaign.fleet_cells(
            parallel_campaign.NATIVE) if job["case_kind"] == "paper_case")
        controller = self._controller(parallel_campaign.NATIVE)
        with mock.patch.object(paper_campaign, "run_case",
                               return_value={"paper": True}) as run:
            self.assertEqual(cloud_controller.Controller.run_case(controller, job),
                             {"paper": True})
        run.assert_called_once()

    def test_parallel_replay_case_takes_the_normal_path(self):
        job = next(job for job in parallel_campaign.fleet_cells(
            parallel_campaign.NATIVE) if job["case_kind"] == "mainnet_replay")
        controller = self._controller(parallel_campaign.NATIVE)
        with mock.patch.object(cloud_controller, "admit_case_setup",
                               side_effect=RuntimeError("normal path")):
            with self.assertRaisesRegex(RuntimeError, "normal path"):
                cloud_controller.Controller.run_case(controller, job)


class MachineTest(unittest.TestCase):
    def test_48_has_three_local_ssds_and_a_memory_floor(self):
        self.assertEqual(gcp_runtime.LOCAL_SSD_COUNTS["z4m-highmem-48"], 3)
        self.assertGreater(gcp_runtime.MACHINE_RAM_MIB["z4m-highmem-48"], 340_000)
        self.assertGreater(
            gcp_runtime.replay_client_memory_mib("z4m-highmem-48"), 0)

    def test_budget_carries_the_48_rate(self):
        campaign = fair_campaign.fair_budget_document()["campaign"]
        self.assertEqual(campaign["machine_nanodollars_per_host_hour"]
                         ["z4m-highmem-48"], 9861329919)
        self.assertEqual(parallel_campaign._rate(campaign, "z4m-highmem-48"),
                         3 * parallel_campaign._rate(campaign, "z4m-highmem-16"))


if __name__ == "__main__":
    unittest.main()
