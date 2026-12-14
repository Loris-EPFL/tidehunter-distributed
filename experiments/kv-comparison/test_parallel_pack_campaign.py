import unittest

import cloud_campaign
import fair_campaign
import manual_campaign
import paper_campaign
import parallel_pack_campaign


class ParallelPackProfileTest(unittest.TestCase):
    def test_pack_selections_map_to_the_pack_profile(self):
        for selection in parallel_pack_campaign.SELECTIONS:
            self.assertEqual(fair_campaign.selection_profile(selection),
                             "parallel-pack")
            self.assertTrue(cloud_campaign.requires_paper_client(selection))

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
            self.assertEqual(job["durability_tier"], "native")
            self.assertEqual(job["fair_question"], "parallel-pack")
        one_kib = next(job for job in pack if job["value_size"] == 1024)
        shapes = [workload["name"] for workload in one_kib["paper"]["workloads"]]
        self.assertEqual(shapes,
                         ["read-c1", "read-c16", "read-c64", "write-c64",
                          "mix50-c16"])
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

if __name__ == "__main__":
    unittest.main()
