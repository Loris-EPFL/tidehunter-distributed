import unittest
from unittest import mock

import cloud_campaign
import cloud_controller
import fair_campaign
import manual_campaign
import paper_campaign
import parallel_campaign
import parallel_pack_campaign
import device_tier_campaign
import device_ra_campaign


# The fill logs of these fakes carry no probe line; InlineWriteProofTest covers it.
@mock.patch.object(paper_campaign.matched_settings, "require_inline_writes", new=lambda log_text, controllers: None)
class ParallelPackProfileTest(unittest.TestCase):
    def test_pack_selections_map_to_the_pack_profile(self):
        for selection in (parallel_pack_campaign.DIST,
                          parallel_pack_campaign.NATIVE,
                          parallel_pack_campaign.REHEARSAL):
            self.assertEqual(fair_campaign.selection_profile(selection),
                             "parallel-pack")
        for selection in (parallel_pack_campaign.WIDE_DIST,
                          parallel_pack_campaign.WIDE_NATIVE):
            self.assertEqual(fair_campaign.selection_profile(selection),
                             "parallel-pack-wide")
        for selection in parallel_pack_campaign.SELECTIONS:
            self.assertTrue(cloud_campaign.requires_paper_client(selection))
            self.assertTrue(cloud_campaign.is_parallel_selection(selection))

    def test_wide_cells_have_the_exact_fill_and_workload_order(self):
        names = ["read-c16", "read-c8", "read-c4", "read-c1",
                 "mix50-c8", "mix50-c16", "write-c8", "write-c16"]
        callers = [16, 8, 4, 1, 8, 16, 8, 16]
        expected = (
            (parallel_pack_campaign.WIDE_DIST, "pack",
             "tidehunter_nvme_rdma", 5,
             ["117330", "100000", "60000"],
             ["paper-wide-dist-1024-pack", "paper-wide-dist-4096-pack",
              "paper-wide-dist-16384-pack"]),
            (parallel_pack_campaign.WIDE_NATIVE, "off", "native", 0,
             [str(paper_campaign.PARALLEL_FILL_RATES[("native", 1024)]),
              "265251", "74411"],
             ["paper-wide-native-1024-off", "paper-wide-native-4096-off",
              "paper-wide-native-16384-off"]),
        )
        for selection, packing, backend, owners, rates, labels in expected:
            cells = parallel_pack_campaign.fleet_cells(selection)
            self.assertEqual([cell["value_size"] for cell in cells],
                             [1024, 4096, 16384])
            self.assertEqual([cell["frame_packing"] for cell in cells],
                             [packing, packing, packing])
            self.assertEqual([cell["fair_label"] for cell in cells], labels)
            self.assertEqual([str(cell["paper"]["fill_rate"]) for cell in cells],
                             rates)
            self.assertTrue(all(cell["selection"] == selection for cell in cells))
            self.assertTrue(all(cell["backend"] == backend for cell in cells))
            for cell in cells:
                self.assertEqual(cell["paper"]["mode"], "case")
                self.assertEqual(cell["paper"]["measurement_seconds"], 60)
                workloads = cell["paper"]["workloads"]
                self.assertEqual([workload["name"] for workload in workloads],
                                 names)
                self.assertEqual([workload["callers"] for workload in workloads],
                                 callers)
                self.assertFalse(any(workload["callers"] > 16
                                     for workload in workloads))
                for workload in workloads:
                    if workload["kind"] != "read":
                        self.assertEqual(workload["overwrite_ratio"], 1.0)
                self.assertFalse(cell["paper"].get("cache_off_workloads"))
                self.assertNotIn("cache_off_after_workloads", cell["paper"])
                if owners:
                    self.assertEqual(cell["owner_count"], owners)
                else:
                    self.assertNotIn("owner_count", cell)
        self.assertEqual(
            parallel_pack_campaign.cloud_spec(
                parallel_pack_campaign.WIDE_DIST)["host_setup"],
            parallel_pack_campaign.cloud_spec(
                parallel_pack_campaign.DIST)["host_setup"])
        self.assertEqual(
            parallel_pack_campaign.cloud_spec(
                parallel_pack_campaign.WIDE_NATIVE)["host_setup"],
            parallel_pack_campaign.cloud_spec(
                parallel_pack_campaign.NATIVE)["host_setup"])
        with self.assertRaisesRegex(ValueError, "no drop order"):
            parallel_pack_campaign.fleet_cells(
                parallel_pack_campaign.WIDE_DIST, ("dist-16k",))

    def test_wide_plan_admits_at_measured_spend_under_640_cap(self):
        document = fair_campaign.plan("parallel-pack-wide",
                                      spent_cents=37705)
        self.assertEqual(document["profile"], "parallel-pack-wide")
        self.assertEqual(document["applied_drops"], [])
        self.assertEqual(document["launch_order"],
                         [parallel_pack_campaign.WIDE_DIST,
                          parallel_pack_campaign.WIDE_NATIVE])
        self.assertTrue(document["budget"]["fits"])
        self.assertEqual(document["budget"]["cap_usd"], 900.0)
        self.assertEqual(document["budget"]["stop_usd"], 900.0)
        self.assertEqual(document["cells"], 48)
        self.assertEqual(document["harness_cases"], 6)
        self.assertEqual([row["fleet"] for row in document["windows"]],
                         [parallel_pack_campaign.WIDE_DIST,
                          parallel_pack_campaign.WIDE_NATIVE])
        self.assertEqual([row["hosts"] for row in document["windows"]],
                         [6, 1])
        self.assertEqual([row["reservation_hours"]
                          for row in document["windows"]], [3.5, 2])
        self.assertLessEqual(document["windows"][0]["reservation_hours"], 4)
        self.assertLessEqual(document["windows"][1]["reservation_hours"], 3)
        self.assertLessEqual(document["windows"][0]["budget"]["ceiling_cents"],
                             8460)
        fair = fair_campaign.fair_budget_document()
        for row in document["windows"]:
            self.assertTrue(row["launchable"])
            self.assertLessEqual(
                row["modeled_seconds"]
                + parallel_pack_campaign.PLAN_FLEET_OVERHEAD_SECONDS,
                row["reservation_hours"] * 3600)
            self.assertLess(row["budget"]["ceiling_cents"], 70000)
            budget = {"campaign": {
                **fair["campaign"],
                "spent_usd": row["budget"]["spent_cents"] / 100}}
            admitted = fair_campaign.admit_window_budget(
                row["spec"], row["skip_case_ids"], budget,
                document["budget"]["stop_usd"])
            self.assertEqual(admitted["spent_usd"],
                             row["budget"]["spent_cents"] / 100)
        formatted = fair_campaign.format_plan(document)
        self.assertIn("fair_parallelpack_wide_dist", formatted)
        self.assertIn("fair_parallelpack_wide_native", formatted)
        with self.assertRaisesRegex(ValueError, "no drop order"):
            fair_campaign.plan("parallel-pack-wide", spent_cents=37705,
                               forced_drops=("dist-16k",))

    def test_wide_guest_dry_admission_accepts_every_emitted_job(self):
        cells_by_selection = {}
        for selection in (parallel_pack_campaign.WIDE_DIST,
                          parallel_pack_campaign.WIDE_NATIVE):
            spec = fair_campaign.cloud_spec(selection)
            self.assertEqual(spec["drops"], [])
            cells = parallel_pack_campaign.fleet_cells(selection)
            cells_by_selection[selection] = {cell["case_id"] for cell in cells}
            jobs = fair_campaign.admit_guest_spec(spec)
            self.assertEqual([job["case_id"] for job in jobs],
                             [cell["case_id"] for cell in cells])
            self.assertEqual(len(jobs), spec["job_count"])
            self.assertEqual(fair_campaign._canonical(jobs),
                             spec["matrix_sha256"])
            controller_jobs = cloud_controller.controller_matrix(spec)
            self.assertEqual([job["case_id"] for job in controller_jobs],
                             [cell["case_id"] for cell in cells])
            self.assertEqual(fair_campaign._canonical(controller_jobs),
                             spec["matrix_sha256"])
            for job in jobs:
                fair_campaign.admit_reviewed_case(job)
                self.assertIs(cloud_campaign.validate_case_job(job), job)
        self.assertFalse(cells_by_selection[parallel_pack_campaign.WIDE_DIST]
                         & cells_by_selection[parallel_pack_campaign.WIDE_NATIVE])

    def test_old_pack_cells_and_digests_are_unchanged(self):
        expected = {
            parallel_pack_campaign.DIST: (4, "05754f7895283d737e38d4b1a5beb6ef53034d04b9407fbfea3ee9d54f242efe"),
            parallel_pack_campaign.NATIVE: (2, "4effc146faa84c4c1cc740a3a8589459c8cd976b4799890c0075d692aec40dbb"),
            parallel_pack_campaign.REHEARSAL: (2, "67abcc693e47f1f49e6ce15b112400e3ee74cda6511b0713556a4f4972861b9f"),
        }
        for selection, (count, digest) in expected.items():
            cells = parallel_pack_campaign.fleet_cells(selection)
            self.assertEqual(len(cells), count)
            self.assertEqual(fair_campaign._canonical(cells), digest)
            self.assertEqual(
                parallel_pack_campaign.cloud_spec(selection)["matrix_sha256"],
                digest)

    def test_pack_plan_applies_the_reviewed_drop_order(self):
        document = fair_campaign.plan("parallel-pack", spent_cents=32696)
        self.assertEqual(document["profile"], "parallel-pack")
        self.assertEqual(document["applied_drops"],
                         ["native-16k", "dist-4k-off"])
        self.assertTrue(document["budget"]["fits"])
        by_key = {row["fleet"]: row for row in document["windows"]}
        self.assertEqual(by_key[parallel_pack_campaign.DIST]["workloads"], 17)
        self.assertEqual(by_key[parallel_pack_campaign.NATIVE]["workloads"], 5)
        self.assertEqual(by_key[parallel_pack_campaign.REHEARSAL]["workloads"], 0)
        self.assertEqual(document["cells"], 22)
        self.assertEqual(document["harness_cases"], 6)
        native_cases = [case for case in by_key[parallel_pack_campaign.NATIVE]["cases"]]
        self.assertEqual(len(native_cases), 1)
        self.assertIn("4096", native_cases[0])
        dist_cases = by_key[parallel_pack_campaign.DIST]["cases"]
        self.assertEqual(len(dist_cases), 3)
        self.assertFalse(any(case.endswith("4096-off") for case in dist_cases))
        # The c1 rows survive: the drop order stopped after the 4 KiB OFF fill.
        cells = parallel_pack_campaign.fleet_cells(
            parallel_pack_campaign.DIST,
            ("native-16k", "dist-4k-off"))
        names = [workload["name"]
                 for job in cells if job["paper"]["mode"] == "case"
                 for workload in job["paper"]["workloads"]]
        self.assertIn("read-c1", names)

    def test_every_pack_job_carries_its_packing_arm(self):
        cells = parallel_pack_campaign.fleet_cells(parallel_pack_campaign.DIST)
        pack = [job for job in cells if job["frame_packing"] == "pack"]
        off = [job for job in cells if job["frame_packing"] == "off"]
        self.assertEqual(len(pack), 3)
        self.assertEqual(len(off), 1)
        for job in pack + off:
            self.assertNotIn("durability_tier", job)
            self.assertEqual(job["fair_question"], "parallel-pack")
        one_kib = next(job for job in pack if job["value_size"] == 1024)
        shapes = [workload["name"] for workload in one_kib["paper"]["workloads"]]
        self.assertEqual(shapes,
                         ["read-c16", "read-c64", "write-c64", "mix50-c16",
                          "read-c1"])
        self.assertEqual(one_kib["paper"]["cache_off_after_workloads"], 2)
        self.assertEqual([workload["name"] for workload
                          in one_kib["paper"]["cache_off_workloads"]],
                         ["read-c16-cacheoff", "read-c64-cacheoff"])
        names = ([workload["name"] for workload in one_kib["paper"]["workloads"]]
                 + [workload["name"]
                    for workload in one_kib["paper"]["cache_off_workloads"]])
        self.assertEqual(len(names), len(set(names)))
        self.assertEqual(one_kib["coordinator_cache_bytes"],
                         paper_campaign.PAPER_COORDINATOR_CACHE_BYTES)
        for job in cells:
            for workload in job["paper"]["workloads"]:
                if workload["kind"] != "read":
                    self.assertEqual(workload["overwrite_ratio"], 1.0)

    def test_pack_spec_round_trips_with_its_drops(self):
        drops = ("native-16k", "dist-4k-off")
        spec = parallel_pack_campaign.cloud_spec(
            parallel_pack_campaign.DIST, drops)
        self.assertEqual(spec["drops"], list(drops))
        self.assertEqual(spec["machine_type"], "z4m-highmem-16")
        self.assertEqual(spec["reservation_hours"], 2.5)
        self.assertEqual(spec["host_setup"]["owner_page_cache_bytes"],
                         80 * 1024**3)
        self.assertEqual(spec["host_setup"]["coordinator_page_cache_bytes"],
                         112 * 1024**3)
        cells = parallel_pack_campaign.admit_spec(spec)
        self.assertEqual(len(cells), 3)
        self.assertEqual([job["value_size"] for job in cells], [1024, 4096, 16384])
        tampered = dict(spec, drops=[])
        with self.assertRaisesRegex(ValueError, "exact reviewed"):
            parallel_pack_campaign.admit_spec(tampered)

    def test_every_window_passes_the_launcher_admission(self):
        document = fair_campaign.plan("parallel-pack", spent_cents=32696)
        for window in document["windows"]:
            jobs = manual_campaign._reviewed_jobs(window["spec"])
            self.assertEqual(len(jobs), window["case_count"])
            duration, _, _ = manual_campaign.reservation_quote(
                window["spec"], window["machine"])
            self.assertEqual(duration,
                             int(round(window["reservation_hours"] * 3600)))
        dist_spec = next(window["spec"] for window in document["windows"]
                         if window["fleet"] == parallel_pack_campaign.DIST)
        with self.assertRaises(ValueError):
            manual_campaign._reviewed_jobs(dict(dist_spec, drops=[]))

    def test_the_plan_margin_and_unmeasured_rates_are_explicit(self):
        document = fair_campaign.plan("parallel-pack", spent_cents=32696)
        dist = next(window for window in document["windows"]
                    if window["fleet"] == parallel_pack_campaign.DIST)
        self.assertGreaterEqual(
            dist["reservation_hours"] - dist["modeled_hours_with_overhead"],
            0.05)
        self.assertIn("planning bounds", document["fill_rate_basis"])
        self.assertIn(["dist", 4096], document["unmeasured_fill_rates"])

    def test_owner_cache_residency_reads_meminfo(self):
        class Controller:
            def request(self, index, request, case, timeout):
                return {"meminfo": {"Cached": 1024}}

        self.assertEqual(
            paper_campaign._host_cache_bytes(Controller(), {"case_id": "c"}, [0]),
            {0: 1024 * 1024})

    def test_a_forced_dist16k_drop_removes_that_fill(self):
        document = fair_campaign.plan(
            "parallel-pack", spent_cents=32696, forced_drops=("dist-16k",))
        self.assertEqual(document["applied_drops"],
                         ["dist-16k", "native-16k", "dist-4k-off"])
        dist = next(window for window in document["windows"]
                    if window["fleet"] == parallel_pack_campaign.DIST)
        sizes = [next(part for part in case.split("-")
                      if part in ("1024", "4096"))
                 for case in dist["cases"]]
        self.assertEqual(sizes, ["1024", "4096"])
        self.assertEqual(dist["workloads"], 12)
        self.assertTrue(document["budget"]["fits"])

    def test_a_forced_drop_emission_admits_its_own_windows(self):
        document = fair_campaign.plan(
            "parallel-pack", spent_cents=32964, forced_drops=("dist-16k",))
        fair = fair_campaign.fair_budget_document()
        stop = fair["campaign"]["watch_stop_usd"]
        for window in document["windows"]:
            budget = {"campaign": {**fair["campaign"],
                                   "spent_usd": window["budget"]["spent_cents"] / 100}}
            admitted = fair_campaign.admit_window_budget(
                window["spec"], window["skip_case_ids"], budget, stop)
            self.assertEqual(admitted["spent_usd"], budget["campaign"]["spent_usd"])
        # Planning again from the recorded drop names gives the same specs.
        again = fair_campaign.plan(
            "parallel-pack", spent_cents=32964,
            forced_drops=tuple(document["windows"][1]["spec"]["drops"]))
        self.assertEqual([w["spec"] for w in again["windows"]],
                         [w["spec"] for w in document["windows"]])

    def test_a_trimmed_1kib_window_prices_at_two_hours(self):
        drops = ("dist-16k", "dist-4k", "dist-4k-off", "mix50", "c1",
                 "native-16k")
        spec = parallel_pack_campaign.cloud_spec(
            parallel_pack_campaign.DIST, drops)
        cells = parallel_pack_campaign.fleet_cells(
            parallel_pack_campaign.DIST, drops)
        self.assertEqual(len(cells), 1)
        self.assertEqual(cells[0]["value_size"], 1024)
        self.assertEqual(cells[0]["frame_packing"], "pack")
        self.assertEqual([workload["name"]
                          for workload in cells[0]["paper"]["workloads"]],
                         ["read-c16", "read-c64", "write-c64"])
        self.assertEqual(
            [workload["name"]
             for workload in cells[0]["paper"]["cache_off_workloads"]],
            ["read-c16-cacheoff", "read-c64-cacheoff"])
        self.assertEqual(spec["reservation_hours"], 2)
        self.assertEqual(spec["hard_deadline_seconds"], 7200)
        self.assertEqual(spec["job_count"], 1)
        self.assertEqual(spec["drops"], list(drops))
        document = fair_campaign.plan(
            "parallel-pack", spent_cents=34703, forced_drops=drops)
        self.assertTrue(document["budget"]["fits"])
        self.assertFalse(set(drops) - set(document["applied_drops"]))
        dist = next(row for row in document["windows"]
                    if row["fleet"] == parallel_pack_campaign.DIST)
        self.assertEqual(dist["reservation_hours"], 2)
        self.assertEqual(dist["workloads"], 5)
        self.assertLessEqual(
            dist["modeled_seconds"] + parallel_pack_campaign.PLAN_FLEET_OVERHEAD_SECONDS,
            dist["reservation_hours"] * 3600)
        quote = parallel_campaign.quote(dist)
        self.assertLessEqual(quote["ceiling_cents"], 5297)

    def test_the_trimmed_cell_passes_the_guest_review(self):
        drops = ("dist-16k", "dist-4k", "dist-4k-off", "mix50", "c1",
                 "native-16k")
        spec = parallel_pack_campaign.cloud_spec(
            parallel_pack_campaign.DIST, drops)
        jobs = fair_campaign.admit_guest_spec(spec)
        self.assertEqual(len(jobs), 1)
        self.assertEqual(fair_campaign.admit_reviewed_case(jobs[0]), 5)
        untrimmed = parallel_pack_campaign.fleet_cells(
            parallel_pack_campaign.DIST)[0]
        self.assertEqual(fair_campaign.admit_reviewed_case(untrimmed), 5)

    def test_the_guest_review_refuses_a_foreign_cell(self):
        drops = ("dist-16k", "dist-4k", "dist-4k-off", "mix50", "c1",
                 "native-16k")
        spec = parallel_pack_campaign.cloud_spec(
            parallel_pack_campaign.DIST, drops)
        job = fair_campaign.admit_guest_spec(spec)[0]
        changed = dict(job)
        changed["paper"] = dict(job["paper"],
                                workloads=list(job["paper"]["workloads"])[:1])
        with self.assertRaises(ValueError) as raised:
            fair_campaign.admit_reviewed_case(changed)
        self.assertIn("fair cell differs", str(raised.exception))

    def test_the_emission_guest_dry_admission_refuses_the_undropped_matrix(self):
        drops = ("dist-16k", "dist-4k", "dist-4k-off", "mix50", "c1",
                 "native-16k")
        spec = parallel_pack_campaign.cloud_spec(
            parallel_pack_campaign.DIST, drops)
        wrong = dict(spec, matrix_sha256=fair_campaign._canonical(
            parallel_pack_campaign.fleet_cells(parallel_pack_campaign.DIST)))
        with self.assertRaises(Exception) as raised:
            fair_campaign.admit_guest_spec(wrong)
        self.assertIn("digest differs", str(raised.exception))
        wrong_count = dict(spec, job_count=2)
        with self.assertRaises(Exception) as raised:
            fair_campaign.admit_guest_spec(wrong_count)
        self.assertIn("length differs", str(raised.exception))

    def test_an_unreviewed_forced_drop_is_refused(self):
        with self.assertRaisesRegex(ValueError, "unreviewed parallel-pack drop"):
            fair_campaign.plan("parallel-pack", forced_drops=("dist-1k",))

    def test_cache_off_rows_run_after_the_two_priority_reads(self):
        import json
        import tempfile
        from pathlib import Path
        from unittest import mock

        workloads = paper_campaign.parallel_pack_workloads()
        paper = {"client_backend": "dist", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 4096, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0,
                 "measure_open": False, "fill_rate": 100000, "parallel": True,
                 "workloads": workloads,
                 "cache_off_workloads":
                     paper_campaign.parallel_pack_cache_off_workloads(),
                 "cache_off_after_workloads": 2}
        job = {"case_id": "PPD-case-r0-order",
               "selection": parallel_pack_campaign.DIST,
               "backend": "tidehunter_nvme_rdma", "owner_count": 5,
               "value_size": 4096}
        controller = mock.MagicMock()
        controller.prepare_tide.side_effect = lambda jb, directory: {
            "external_remote_config":
                dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES),
            "path": str(Path(directory) / "database")}
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        api.dump.side_effect = lambda path, value: Path(path).write_text(
            json.dumps(value, default=str))
        order = []

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text("")
            order.append((kwargs.get("cache_off"), "".join(argv)))
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 1.0,
                    "coordinator_cache_bytes":
                        0 if kwargs.get("cache_off") else 1 << 30}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark", Path(tmp), api)
        names = [phase["workload"]["name"] for phase in result["phases"]]
        self.assertEqual(names, ["read-c16", "read-c64", "read-c16-cacheoff",
                                 "read-c64-cacheoff", "write-c64", "mix50-c16",
                                 "read-c1"])
        off = [phase for phase in result["phases"]
               if phase["workload"]["name"].endswith("-cacheoff")]
        self.assertTrue(all(phase["coordinator_cache_bytes"] == 0 for phase in off))
        self.assertTrue(all(phase["coordinator_cache_bytes"] != 0
                            for phase in result["phases"]
                            if not phase["workload"]["name"].endswith("-cacheoff")))

    def test_lifecycle_records_the_pack_fill_rate(self):
        import tempfile
        from pathlib import Path
        from unittest import mock

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(
                    paper_campaign, "_prepared_document",
                    return_value=(None, {"path": str(Path(tmp) / "db")})), \
                    mock.patch.object(paper_campaign, "run_phase",
                                      return_value={"ops_per_second": 12345.0}):
                controller = mock.MagicMock()
                controller.root = tmp
                api = mock.MagicMock()
                api.digest.return_value = "sha"
                result = paper_campaign.run_lifecycle(
                    controller,
                    {"case_id": "PPREH-lifecycle", "selection": "s", "backend": "b"},
                    {"client_backend": "dist", "threads": 12,
                     "write_threads": 12, "writes_per_thread": 10,
                     "value_size": 64, "key_len": 32, "max_maps": 3,
                     "entries": 1000, "fill_rate": 100000, "cycles": 2},
                    "/bin/paper-benchmark", Path(tmp), api)
        self.assertEqual(result["fill_ops_per_second"], 12345.0)

    def test_rehearsal_proves_packing_before_the_priced_windows(self):
        cells = parallel_pack_campaign.fleet_cells(
            parallel_pack_campaign.REHEARSAL)
        self.assertEqual({job["paper"]["mode"] for job in cells},
                         {"lifecycle", "digest"})
        self.assertTrue(all(job["frame_packing"] == "pack" for job in cells))
        self.assertEqual(cells[0]["owner_count"], 1)

    def test_pack_paper_rows_carry_owner_footprint_and_residency(self):
        row = paper_campaign._paper_phase_rows(
            {"fill": {},
             "phases": [{
                 "workload": {"name": "write-c64", "kind": "write"},
                 "callers": 64, "ops_per_second": 1000.0,
                 "owner_footprint_bytes_per_value_byte": 1.5,
                 "owner_cache_residency_bytes": 4096}]},
            {"machine_type": "z4m-highmem-16", "owner_hosts": 5},
            {"case_id": "case", "backend": "tidehunter_nvme_rdma",
             "value_size": 4096})
        self.assertEqual(row[0]["owner_footprint_bytes_per_value_byte"], 1.5)
        self.assertEqual(row[0]["owner_cache_residency_bytes"], 4096)
        self.assertEqual(row[0]["per_host_ops_per_second"], 1000.0 / 6)
        self.assertEqual(row[0]["hosts"], 6)

class DeviceTierProfileTest(unittest.TestCase):
    NAMES = ["read-c16", "read-c8", "read-c4", "read-c1",
             "mix50-c8", "mix50-c16",
             "write-batch-k4-c16", "write-batch-k16-c16", "write-batch-k64-c16",
             "write-batch-k16-c1",
             "read-c16-post",
             "read-batch-k4-c16", "read-batch-k16-c16", "read-batch-k64-c16",
             "read-batch-k16-c1"]
    CALLERS = [16, 8, 4, 1, 8, 16,
               16, 16, 16, 1, 16,
               16, 16, 16, 1]
    WINDOW_NAMES = ["write-window-k1-c16", "write-window-k16-c16"]

    def test_device_selections_map_to_the_device_profile(self):
        for selection in device_tier_campaign.SELECTIONS:
            self.assertEqual(fair_campaign.selection_profile(selection),
                             "device-tier")
            self.assertTrue(cloud_campaign.requires_paper_client(selection))
            self.assertTrue(cloud_campaign.is_parallel_selection(selection))

    def test_device_cells_have_the_exact_rows_caps_and_packing(self):
        for selection, backend, sizes, packings, owners, cap_key, cap in (
                (device_tier_campaign.DIST, "tidehunter_nvme_rdma",
                 [4096, 16384, 1024, 1024], ["pack", "pack", "pack", "off"],
                 5, "owner_page_cache_bytes", 16 * 1024**3),
                (device_tier_campaign.NATIVE, "native",
                 [4096, 16384, 1024], ["off", "off", "off"], 0,
                 "twin_page_cache_bytes", 80 * 1024**3)):
            cells = device_tier_campaign.fleet_cells(selection)
            self.assertEqual([cell["value_size"] for cell in cells], sizes)
            self.assertEqual([cell["frame_packing"] for cell in cells], packings)
            self.assertTrue(all(cell["backend"] == backend for cell in cells))
            spec = device_tier_campaign.cloud_spec(selection)
            self.assertEqual(spec["host_setup"][cap_key], cap)
            if selection == device_tier_campaign.DIST:
                self.assertEqual(
                    device_tier_campaign.DEVICE_FILL_RATES[("dist", 1024, "pack")],
                    116_299)
                self.assertEqual(
                    device_tier_campaign.DEVICE_FILL_RATES[("dist", 1024, "off")],
                    paper_campaign.PARALLEL_FILL_RATES[("dist", 1024)])
            for position, cell in enumerate(cells):
                self.assertEqual(cell["paper"]["mode"], "case")
                self.assertEqual(cell["paper"]["measurement_seconds"], 60)
                self.assertTrue(cell["paper"]["device_read_evidence"])
                self.assertEqual(
                    cell["paper"]["fill_rate"],
                    device_tier_campaign.DEVICE_FILL_RATES[
                        (device_tier_campaign.FLEET_BY_SELECTION[selection]["key"],
                         cell["value_size"], cell["frame_packing"])])
                window = (selection == device_tier_campaign.DIST and position == 0)
                workloads = cell["paper"]["workloads"]
                self.assertEqual([w["name"] for w in workloads],
                                 self.NAMES + (self.WINDOW_NAMES if window else []))
                self.assertEqual([w["callers"] for w in workloads],
                                 self.CALLERS + ([16, 16] if window else []))
                self.assertFalse(any(w["callers"] > 16 for w in workloads))
                self.assertTrue(all(w["zipf"] == 0.0 for w in workloads))
                for workload in workloads:
                    if workload["kind"] != "read":
                        self.assertEqual(workload["overwrite_ratio"], 1.0)
                bound = device_tier_campaign.batch_k_bound(cell["value_size"])
                for workload in workloads:
                    for field in ("write_batch_size", "read_batch_size"):
                        if field in workload:
                            self.assertLessEqual(workload[field], bound)
                    if workload["name"].startswith("read-batch-"):
                        self.assertEqual(workload["read_mode"], "get")
                        self.assertIn("read_batch_size", workload)
                    if workload["name"].startswith("write-window-"):
                        self.assertEqual(workload["leased_write_window"], 1)
                if selection == device_tier_campaign.DIST:
                    self.assertEqual(cell["batch_limits"],
                                     device_tier_campaign.DEVICE_BATCH_LIMITS)
                else:
                    self.assertNotIn("batch_limits", cell)
                if owners:
                    self.assertEqual(cell["owner_count"], owners)
                    self.assertEqual(cell["coordinator_cache_bytes"], 0)
                    self.assertNotIn("durability_tier", cell)
                else:
                    self.assertNotIn("owner_count", cell)
        dist_spec = device_tier_campaign.cloud_spec(device_tier_campaign.DIST)
        native_spec = device_tier_campaign.cloud_spec(device_tier_campaign.NATIVE)
        self.assertEqual(dist_spec["host_setup"]["owner_page_cache_bytes"],
                         16 * 1024**3)
        self.assertIsNone(dist_spec["host_setup"]["coordinator_page_cache_bytes"])
        self.assertIsNone(dist_spec["host_setup"]["twin_page_cache_bytes"])
        self.assertEqual(native_spec["host_setup"]["twin_page_cache_bytes"],
                         80 * 1024**3)
        self.assertEqual(native_spec["host_setup"]["owner_page_cache_bytes"], None)
        self.assertEqual(device_tier_campaign.NATIVE_PROCESS_RESERVE_BYTES,
                         17 * 1024**3)
        self.assertEqual(device_tier_campaign.OWNER_PROCESS_RESERVE_BYTES,
                         177_889_280)
        self.assertEqual(dist_spec["fleet_memory_mib"], 108 * 1024)
        self.assertEqual(native_spec["fleet_memory_mib"], 101 * 1024)
        self.assertEqual(dist_spec["client_memory_mib"], 101 * 1024)
        self.assertEqual(native_spec["client_memory_mib"], 101 * 1024)
        self.assertEqual(dist_spec["host_setup"]["owner_process_reserve_bytes"],
                         device_tier_campaign.OWNER_PROCESS_RESERVE_BYTES)
        self.assertEqual(native_spec["host_setup"]["twin_process_reserve_bytes"],
                         device_tier_campaign.NATIVE_PROCESS_RESERVE_BYTES)
        self.assertEqual([device_tier_campaign.batch_k_bound(size)
                          for size in (1024, 4096, 16384)], [256, 256, 191])
        with mock.patch.object(device_tier_campaign, "batch_k_bound", return_value=32):
            with self.assertRaisesRegex(ValueError, "exceeds the owner frame bound 32"):
                device_tier_campaign._fill_workloads(
                    device_tier_campaign.FLEET_BY_KEY["dist"], 4096,
                    device_tier_campaign.PACK)

    def test_device_storage_hosts_leave_read_ahead_at_host_default(self):
        dist = device_tier_campaign.cloud_spec(device_tier_campaign.DIST)
        native = device_tier_campaign.cloud_spec(device_tier_campaign.NATIVE)
        floor = device_tier_campaign.cloud_spec(device_tier_campaign.FLOOR)
        for spec in (dist, native, floor):
            self.assertNotIn("read_ahead_kb", spec["host_setup"])
        self.assertNotIn(
            "read_ahead_kb",
            parallel_pack_campaign.cloud_spec(parallel_pack_campaign.DIST)["host_setup"])
        self.assertIsNone(cloud_controller.host_setup_read_ahead(
            dist["host_setup"], False, -1))
        self.assertIsNone(cloud_controller.host_setup_read_ahead(
            dist["host_setup"], False, 0))
        self.assertIsNone(cloud_controller.host_setup_read_ahead(
            native["host_setup"], True, -1))
        # The explicit per-case arm remains available but no selection sets it.
        self.assertEqual(cloud_controller.host_setup_read_ahead(
            {"read_ahead_kb": 0}, False, 0), 0)
        self.assertIsNone(cloud_controller.host_setup_read_ahead(
            floor["host_setup"], False, 0))

    def test_device_dry_run_dispatches_one_window(self):
        document = manual_campaign.dry_run(
            device_tier_campaign.cloud_spec(device_tier_campaign.DIST))
        self.assertEqual(document["selection"], device_tier_campaign.DIST)
        self.assertEqual(document["reservation_hours"], 6)
        self.assertEqual(document["harness_cases"], 4)

    def test_device_floor_cells_are_six_read_floors_with_direct_remote_target(self):
        cells = device_tier_campaign.fleet_cells(device_tier_campaign.FLOOR)
        self.assertEqual(len(cells), 6)
        self.assertEqual([cell["fio"]["queue_depth"] for cell in cells],
                         [1, 4, 16, 1, 4, 16])
        self.assertEqual([cell["fio"]["location"] for cell in cells],
                         ["local_file"] * 3 + ["nvmeof_namespace"] * 3)
        self.assertTrue(all(cell["fio"]["pattern"] == "randread" for cell in cells))
        self.assertTrue(all(cell["fio"]["block_bytes"] == 4096 for cell in cells))
        self.assertTrue(all(cell["fio"]["direct"] is True for cell in cells))
        self.assertTrue(all(cell["device_counters"] is True for cell in cells))
        for cell in cells:
            cloud_campaign.validate_floor_job(cell)
            if cell["fio"]["location"] == "nvmeof_namespace":
                self.assertEqual(cell["target_io"], "direct")
            else:
                self.assertNotIn("target_io", cell)
        spec = device_tier_campaign.cloud_spec(device_tier_campaign.FLOOR)
        self.assertEqual(spec["owner_hosts"], 1)
        self.assertEqual(spec["backends"], ["tidehunter_nvme_rdma"])

    def test_device_plan_admits_at_measured_spend_under_640_cap(self):
        document = fair_campaign.plan("device-tier", spent_cents=44013)
        self.assertEqual(document["profile"], "device-tier")
        self.assertEqual(document["applied_drops"], [])
        self.assertEqual(document["launch_order"],
                         [device_tier_campaign.DIST,
                          device_tier_campaign.NATIVE,
                          device_tier_campaign.FLOOR])
        self.assertTrue(document["budget"]["fits"])
        self.assertEqual(document["budget"]["cap_usd"], 900.0)
        self.assertEqual(document["budget"]["stop_usd"], 900.0)
        self.assertEqual(document["cells"], 107)
        self.assertEqual(document["harness_cases"], 13)
        self.assertEqual(document["total_ceiling_usd"], 173.22)
        self.assertEqual(document["estimated_usd"], 97.33)
        self.assertEqual([row["fleet"] for row in document["windows"]],
                         [device_tier_campaign.DIST,
                          device_tier_campaign.NATIVE,
                          device_tier_campaign.FLOOR])
        self.assertEqual([row["hosts"] for row in document["windows"]],
                         [6, 1, 2])
        self.assertEqual([row["reservation_hours"]
                          for row in document["windows"]], [6, 3, 2])
        fair = fair_campaign.fair_budget_document()
        for row in document["windows"]:
            self.assertTrue(row["launchable"])
            self.assertGreaterEqual(row["reservation_margin"], 1.3)
            self.assertLessEqual(row["modeled_hours_with_overhead"],
                                 row["reservation_hours"] / 1.3)
            self.assertLessEqual(
                row["modeled_seconds"] + device_tier_campaign.PLAN_FLEET_OVERHEAD_SECONDS,
                row["reservation_hours"] * 3600)
            self.assertLess(row["budget"]["ceiling_cents"], 70000)
            budget = {"campaign": {**fair["campaign"],
                                   "spent_usd": row["budget"]["spent_cents"] / 100}}
            admitted = fair_campaign.admit_window_budget(
                row["spec"], row["skip_case_ids"], budget,
                document["budget"]["stop_usd"])
            self.assertEqual(admitted["spent_usd"],
                             row["budget"]["spent_cents"] / 100)
        dist = document["windows"][0]
        self.assertEqual(dist["workloads"], 62)
        self.assertEqual(dist["case_count"], 4)
        self.assertEqual(document["windows"][1]["workloads"], 45)
        self.assertEqual(document["windows"][1]["case_count"], 3)
        self.assertEqual(dist["host_setup"]["owner_page_cache_bytes"], 16 * 1024**3)
        self.assertIsNone(dist["host_setup"]["coordinator_page_cache_bytes"])
        native = document["windows"][1]
        self.assertEqual(native["host_setup"]["twin_page_cache_bytes"], 80 * 1024**3)
        formatted = fair_campaign.format_plan(document)
        for selection in device_tier_campaign.SELECTIONS:
            self.assertIn(selection, formatted)
        self.assertIn("margin", formatted)
        with self.assertRaisesRegex(ValueError, "no drop order"):
            fair_campaign.plan("device-tier", spent_cents=44013,
                               forced_drops=("dist-16k",))

    def test_device_guest_dry_admission_accepts_every_emitted_job(self):
        ids = set()
        for selection in device_tier_campaign.SELECTIONS:
            spec = fair_campaign.cloud_spec(selection)
            self.assertEqual(spec["drops"], [])
            cells = device_tier_campaign.fleet_cells(selection)
            jobs = fair_campaign.admit_guest_spec(spec)
            self.assertEqual([job["case_id"] for job in jobs],
                             [cell["case_id"] for cell in cells])
            self.assertEqual(fair_campaign._canonical(jobs), spec["matrix_sha256"])
            controller_jobs = cloud_controller.controller_matrix(spec)
            self.assertEqual([job["case_id"] for job in controller_jobs],
                             [cell["case_id"] for cell in cells])
            for job in jobs:
                fair_campaign.admit_reviewed_case(job)
                self.assertIs(cloud_campaign.validate_case_job(job), job)
                if job.get("case_kind") == "paper_case":
                    self.assertFalse(any(w["callers"] > 16
                                         for w in job["paper"]["workloads"]))
                if selection == device_tier_campaign.DIST:
                    self.assertIn(job["frame_packing"], ("pack", "off"))
                    self.assertEqual(job["owner_count"], 5)
                    self.assertEqual(job["coordinator_cache_bytes"], 0)
                if selection == device_tier_campaign.FLOOR:
                    self.assertEqual(job["case_kind"], "fio_floor")
                    self.assertTrue(job["device_counters"])
                    self.assertEqual(job["owner_count"], 1)
                    if job["fio"]["location"] == "nvmeof_namespace":
                        self.assertEqual(job["target_io"], "direct")
                    else:
                        self.assertNotIn("target_io", job)
            ids.update(job["case_id"] for job in jobs)
            with self.assertRaisesRegex(ValueError, "exact reviewed"):
                device_tier_campaign.admit_spec(dict(spec, job_count=99))
            if selection == device_tier_campaign.DIST:
                shapes = {(job["value_size"], job["frame_packing"])
                          for job in jobs if job.get("case_kind") == "paper_case"}
                self.assertEqual(shapes, {(4096, "pack"), (16384, "pack"),
                                          (1024, "pack"), (1024, "off")})
                for job in jobs:
                    if job.get("case_kind") != "paper_case":
                        continue
                    self.assertEqual(job["batch_limits"],
                                     device_tier_campaign.DEVICE_BATCH_LIMITS)
                    names = [w["name"] for w in job["paper"]["workloads"]]
                    window = (job["value_size"] == 4096
                              and job["frame_packing"] == device_tier_campaign.PACK)
                    self.assertEqual(len(names), 17 if window else 15)
                    self.assertIn("write-batch-k64-c16", names)
                    self.assertIn("read-c16-post", names)
                    self.assertIn("read-batch-k64-c16", names)
                    self.assertEqual("write-window-k16-c16" in names, window)
            if selection == device_tier_campaign.NATIVE:
                shapes = {(job["value_size"], job["frame_packing"])
                          for job in jobs if job.get("case_kind") == "paper_case"}
                self.assertEqual(shapes, {(4096, "off"), (16384, "off"),
                                          (1024, "off")})
                self.assertTrue(all("batch_limits" not in job for job in jobs))
        self.assertEqual(len(ids), 13)

    def test_old_selections_digests_are_unchanged(self):
        expected = {
            parallel_pack_campaign.DIST: (4, "05754f7895283d737e38d4b1a5beb6ef53034d04b9407fbfea3ee9d54f242efe"),
            parallel_pack_campaign.NATIVE: (2, "4effc146faa84c4c1cc740a3a8589459c8cd976b4799890c0075d692aec40dbb"),
            parallel_pack_campaign.REHEARSAL: (2, "67abcc693e47f1f49e6ce15b112400e3ee74cda6511b0713556a4f4972861b9f"),
        }
        for selection, (count, digest) in expected.items():
            cells = parallel_pack_campaign.fleet_cells(selection)
            self.assertEqual(len(cells), count)
            self.assertEqual(fair_campaign._canonical(cells), digest)


class DeviceReadaheadProfileTest(unittest.TestCase):
    BASE_NAMES = [
        "read-c16", "read-c8", "read-c4", "read-c1",
        "mix50-c8", "mix50-c16",
        "write-batch-k4-c16", "write-batch-k16-c16",
        "write-batch-k64-c16", "write-batch-k16-c1",
        "read-c16-post",
        "read-batch-k4-c16", "read-batch-k16-c16",
        "read-batch-k64-c16", "read-batch-k16-c1"]
    BASE_CALLERS = [16, 8, 4, 1, 8, 16, 16, 16, 16, 1, 16,
                    16, 16, 16, 1]
    BASE_KINDS = ["read", "read", "read", "read", "mix50", "mix50",
                  "write", "write", "write", "write", "read",
                  "read", "read", "read", "read"]
    WINDOW_NAMES = ["write-c16-k1", "write-c16-k1-window1",
                    "write-batch-c16-k16", "write-batch-c16-k16-window1"]

    def test_readahead_selections_map_to_device_ra_profile(self):
        for selection in device_ra_campaign.SELECTIONS:
            self.assertEqual(fair_campaign.selection_profile(selection),
                             "device-ra")
            self.assertTrue(cloud_campaign.requires_paper_client(selection))
            self.assertTrue(cloud_campaign.is_parallel_selection(selection))

    def test_readahead_cells_have_default_layout_rows_order_and_caps(self):
        for selection, backend, packings, cap_key, cap in (
                (device_ra_campaign.DIST, "tidehunter_nvme_rdma",
                 ["pack"] * 3, "owner_page_cache_bytes", 16 * 1024**3),
                (device_ra_campaign.NATIVE, "native", ["off"] * 3,
                 "twin_page_cache_bytes", 80 * 1024**3)):
            cells = device_ra_campaign.fleet_cells(selection)
            self.assertEqual(len(cells), 3)
            self.assertEqual([cell["value_size"] for cell in cells],
                             [1024, 4096, 16384])
            self.assertEqual([cell["frame_packing"] for cell in cells],
                             packings)
            self.assertTrue(all(cell["backend"] == backend for cell in cells))
            self.assertTrue(all(cell["paper"]["device_read_evidence"]
                                for cell in cells))
            for cell in cells:
                self.assertNotIn("read_ahead_kb", cell)
                self.assertNotIn("read_ahead_arm", cell)
                self.assertEqual(cell["paper"]["pause_between_phases_seconds"],
                                 3)
            spec = device_ra_campaign.cloud_spec(selection)
            self.assertEqual(spec["host_setup"][cap_key], cap)
            self.assertNotIn("read_ahead_kb", spec["host_setup"])
            self.assertEqual(spec["host_setup"]["owner_page_cache_bytes"]
                             if not device_ra_campaign.FLEET_BY_SELECTION[selection]["native"]
                             else spec["host_setup"]["twin_page_cache_bytes"],
                             cap)
            if selection == device_ra_campaign.DIST:
                self.assertEqual(spec["host_setup"]["coordinator_page_cache_bytes"], None)
                self.assertEqual(spec["fleet_memory_mib"], 108 * 1024)
            else:
                self.assertEqual(spec["host_setup"]["owner_page_cache_bytes"], None)
                self.assertEqual(spec["fleet_memory_mib"], 101 * 1024)
            for position, cell in enumerate(cells):
                names = [w["name"] for w in cell["paper"]["workloads"]]
                has_window = (selection == device_ra_campaign.DIST
                              and position == 1)
                self.assertEqual(names, (self.WINDOW_NAMES if has_window else [])
                                 + self.BASE_NAMES)
                workloads = cell["paper"]["workloads"]
                self.assertEqual([w["callers"] for w in workloads],
                                 ([16] * 4 if has_window else [])
                                 + self.BASE_CALLERS)
                self.assertFalse(any(w["callers"] > 16 for w in workloads))
                self.assertTrue(all(w["zipf"] == 0.0 for w in workloads))
                self.assertEqual([w["kind"] for w in workloads],
                                 (["write"] * 4 if has_window else [])
                                 + self.BASE_KINDS)
                bound = device_tier_campaign.batch_k_bound(cell["value_size"])
                for workload in workloads:
                    for field in ("write_batch_size", "read_batch_size"):
                        if field in workload:
                            self.assertLessEqual(workload[field], bound)
                    if workload["kind"] != "read":
                        self.assertEqual(workload["overwrite_ratio"], 1.0)
                    if workload["name"].startswith("read-batch-"):
                        self.assertEqual(workload["read_mode"], "get")
                        self.assertIn("read_batch_size", workload)
                if has_window:
                    controls = workloads[:4]
                    self.assertTrue(all(w["window_control"] is True
                                        for w in controls))
                    self.assertEqual([w["write_batch_size"] for w in controls],
                                     [1, 1, 16, 16])
                    self.assertNotIn("leased_write_window", controls[0])
                    self.assertEqual(controls[1]["leased_write_window"], 1)
                    self.assertNotIn("leased_write_window", controls[2])
                    self.assertEqual(controls[3]["leased_write_window"], 1)
                else:
                    self.assertFalse(any(w.get("window_control")
                                         for w in workloads))
                if selection == device_ra_campaign.DIST:
                    self.assertEqual(cell["owner_count"], 5)
                    self.assertEqual(cell["coordinator_cache_bytes"], 0)
                    self.assertEqual(cell["batch_limits"],
                                     device_ra_campaign.DEVICE_BATCH_LIMITS)
                else:
                    self.assertNotIn("owner_count", cell)
                    self.assertNotIn("batch_limits", cell)

    def test_readahead_plan_admits_at_measured_spend_under_700_cap(self):
        # Measured device-tier spend before this follow-up: USD 549.75
        # (the launch budget uses the post-floor measured spend).
        document = fair_campaign.plan("device-ra", spent_cents=54975)
        self.assertEqual(document["profile"], "device-ra")
        self.assertEqual(document["launch_order"],
                         [device_ra_campaign.DIST, device_ra_campaign.NATIVE])
        self.assertTrue(document["budget"]["fits"])
        self.assertEqual(document["budget"]["cap_usd"], 900.0)
        self.assertEqual(document["budget"]["stop_usd"], 900.0)
        self.assertEqual(document["cells"], 94)
        self.assertEqual(document["harness_cases"], 6)
        self.assertEqual(document["launchable_windows"], 2)
        self.assertEqual(document["windows"][0]["workloads"], 49)
        self.assertEqual(document["windows"][1]["workloads"], 45)
        self.assertEqual([row["reservation_hours"]
                          for row in document["windows"]], [5, 3])
        self.assertEqual([row["hosts"] for row in document["windows"]], [6, 1])
        for row in document["windows"]:
            self.assertTrue(row["launchable"])
            self.assertGreaterEqual(row["reservation_margin"], 1.3)
            self.assertLess(row["budget"]["ceiling_cents"], 70000)
        formatted = fair_campaign.format_plan(document)
        for selection in device_ra_campaign.SELECTIONS:
            self.assertIn(selection, formatted)
        self.assertIn("margin", formatted)
        with self.assertRaisesRegex(ValueError, "no drop order"):
            fair_campaign.plan("device-ra", spent_cents=54975,
                               forced_drops=("dist-16k",))

    def test_window_extension_budget_gate_prices_full_extension_allowance(self):
        spec = device_ra_campaign.cloud_spec(device_ra_campaign.DIST)
        base = fair_campaign.fair_budget_document()["campaign"]
        budget = {"campaign": {**base, "spent_usd": 549.75}}
        decision = fair_campaign.admit_window_extension(
            spec, (), budget_value=budget,
            watch_stop_usd=base["watch_stop_usd"], extension_seconds=600)
        expected = manual_campaign.reservation_quote(
            spec, "z4m-highmem-16",
            seconds=int(spec["reservation_hours"] * 3600)
            + spec["max_extension_seconds"])
        self.assertEqual(decision["extended_duration_seconds"],
                         expected[0])
        self.assertEqual(decision["extended_ceiling_cents"], expected[2])
        self.assertEqual(decision["max_extension_seconds"], 1800)
        with self.assertRaisesRegex(ValueError, "maximum"):
            fair_campaign.admit_window_extension(
                spec, (), budget_value=budget,
                watch_stop_usd=base["watch_stop_usd"],
                extension_seconds=1801)
        expensive = {"campaign": {**budget["campaign"], "spent_usd": 800.0}}
        with self.assertRaisesRegex(ValueError, "extended ceiling"):
            fair_campaign.admit_window_extension(
                spec, (), budget_value=expensive,
                watch_stop_usd=base["watch_stop_usd"],
                extension_seconds=600)

    def test_readahead_guest_dry_admission_accepts_every_job(self):
        for selection in device_ra_campaign.SELECTIONS:
            spec = fair_campaign.cloud_spec(selection)
            cells = device_ra_campaign.fleet_cells(selection)
            self.assertEqual(fair_campaign.admit_spec(spec), cells)
            jobs = fair_campaign.admit_guest_spec(spec)
            self.assertEqual([job["case_id"] for job in jobs],
                             [cell["case_id"] for cell in cells])
            self.assertEqual(fair_campaign._canonical(jobs), spec["matrix_sha256"])
            self.assertEqual(cloud_controller.controller_matrix(spec)[0]["case_id"],
                             cells[0]["case_id"])
            for job in jobs:
                fair_campaign.admit_reviewed_case(job)
                self.assertIs(cloud_campaign.validate_case_job(job), job)
                self.assertEqual(job["fair_question"], "device-ra")
                if job.get("case_kind") == "paper_case":
                    self.assertFalse(any(w["callers"] > 16
                                         for w in job["paper"]["workloads"]))
            dry = manual_campaign.dry_run(spec)
            self.assertEqual(dry["selection"], selection)
            self.assertEqual(dry["harness_cases"], 3)
            self.assertEqual(dry["cells"],
                             49 if selection == device_ra_campaign.DIST else 45)
            with self.assertRaisesRegex(ValueError, "exact reviewed"):
                device_ra_campaign.admit_spec(dict(spec, job_count=99))


if __name__ == "__main__":
    unittest.main()
