#!/usr/bin/env python3
"""W4-K selection tests: the matrix contract, the caps and the rehearsal scale."""
import unittest

import cloud_campaign
import w4_campaign

GIB = 1024**3


class W4SelectionTests(unittest.TestCase):
    def test_matrix_counts_match_the_reviewed_registry(self):
        main = cloud_campaign.make_focused_matrix("campaign_b_w4_k")
        rehearsal = cloud_campaign.make_focused_matrix("campaign_b_w4_k_rehearsal")
        self.assertEqual(len(main), 26)
        self.assertEqual(len(rehearsal), 21)
        self.assertEqual(cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k"], 26)
        self.assertEqual(cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_rehearsal"], 21)
        self.assertEqual(main, w4_campaign.matrix(w4_campaign.SELECTION))
        self.assertEqual(rehearsal, w4_campaign.matrix(w4_campaign.REHEARSAL_SELECTION))
        self.assertEqual(cloud_campaign.selection_owner_hosts("campaign_b_w4_k"), 5)

    def test_no_cell_requests_a_cold_trace(self):
        # The admitted base image predates the trace boot argument, so the
        # launcher refuses any cold-trace job before the lease.
        import cloud_controller
        for selection in (w4_campaign.SELECTION, w4_campaign.REHEARSAL_SELECTION):
            for job in w4_campaign.matrix(selection):
                if "backend" in job:
                    with self.subTest(case=job["case_id"]):
                        self.assertFalse(cloud_controller.requests_cold_trace(job))

    def test_every_cell_carries_the_e4_dispatch_and_its_arm(self):
        for job in w4_campaign.matrix(w4_campaign.SELECTION):
            with self.subTest(case=job["case_id"]):
                self.assertIs(job["caller_dispatch"], True)
                self.assertEqual(job["client_shards"], job["concurrency"])
                self.assertIsNone(job["offered_ops_per_second"])
                overrides = job["remote_config_overrides"]
                self.assertTrue(overrides)
                if job["arm"] == "P":
                    self.assertEqual(overrides, cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES)
                else:
                    expected = cloud_campaign.CAMPAIGN_B_ARM_D_OVERRIDES
                    self.assertEqual(overrides, expected)
                cloud_campaign.validate_focused_job(job)

    def test_timed_ceilings_follow_the_e10_rule(self):
        profiles = {job["profile"]: job for job in w4_campaign.matrix(w4_campaign.SELECTION)}
        # W1 measured rates x the 3x margin x the measured seconds.
        self.assertEqual(profiles["CB4K-put64-c8-d-r0"]["measurement_operations"],
                         3 * 84_000 * 60)
        self.assertEqual(profiles["CB4K-put64-c8-p-r0"]["measurement_operations"],
                         3 * 104_000 * 60)
        self.assertEqual(profiles["CB4K-many64-4k-base-r0"]["measurement_operations"],
                         3 * 7_400 * 60)
        self.assertEqual(profiles["CB4K-read1k-c8-hot-off-r0"]["measurement_operations"],
                         3 * 168_000 * 60)
        # An unmeasured kind carries the campaign-B assumption.
        self.assertEqual(profiles["CB4K-put1k-c36-p-r0"]["measurement_operations"],
                         3 * cloud_campaign.CAMPAIGN_B_TIMED_CALLS_PER_SECOND * 60)
        for job in w4_campaign.matrix(w4_campaign.SELECTION):
            with self.subTest(case=job["profile"]):
                expected = None if job.get("cache") == "on" else 60
                self.assertEqual(job.get("measurement_seconds"), expected)

    def test_count_bound_cells_fit_the_raw_sample_budget(self):
        # A cache-on K3 cell and a native twin can offer more than 4 GiB of
        # samples.csv rows in 60 s; they run count-bound within the budget.
        profiles = {job["profile"]: job for job in w4_campaign.matrix(w4_campaign.SELECTION)}
        self.assertEqual(profiles["CB4K-read1k-c8-hot-on-r0"]["measurement_operations"],
                         w4_campaign.W4K_RAW_SAMPLE_ROWS - w4_campaign.W4K_K3_KEYS
                         - w4_campaign.W4K_HOT_WARMUP_C8)
        self.assertEqual(profiles["CB4K-read1k-c1-hot-on-r0"]["measurement_operations"],
                         w4_campaign.W4K_CALLS_PER_CALLER)
        cells = (w4_campaign.matrix(w4_campaign.SELECTION)
                 + w4_campaign.matrix(w4_campaign.TWIN_SELECTION)
                 + w4_campaign.matrix(w4_campaign.TWIN_K3_SELECTION))
        bounded = [job for job in cells if job.get("measurement_seconds") is None]
        self.assertEqual(len(bounded), 3 + 11 + 6)
        for job in bounded:
            with self.subTest(case=job["case_id"]):
                self.assertLessEqual(job["keys"] + job["warmup_operations"]
                                     + job["measurement_operations"],
                                     w4_campaign.W4K_RAW_SAMPLE_ROWS)
        with self.assertRaises(ValueError):
            w4_campaign.sample_bounded_calls(
                {"keys": w4_campaign.W4K_RAW_SAMPLE_ROWS, "concurrency": 8})

    def test_cache_cohort_cells_state_their_caches(self):
        profiles = {job["profile"]: job for job in w4_campaign.matrix(w4_campaign.SELECTION)}
        for label, cold, cache_on, warmup in (
                ("CB4K-read1k-c8-cold-on-r0", True, True, 0),
                ("CB4K-read1k-c8-cold-off-r0", True, False, 0),
                ("CB4K-read1k-c8-hot-on-r0", False, True, w4_campaign.W4K_HOT_WARMUP_C8),
                ("CB4K-read1k-c8-hot-off-r0", False, False, w4_campaign.W4K_HOT_WARMUP_C8),
                ("CB4K-read1k-c1-hot-on-r0", False, True, w4_campaign.W4K_HOT_WARMUP_C1),
                ("CB4K-read1k-c1-hot-off-r0", False, False, w4_campaign.W4K_HOT_WARMUP_C1)):
            job = profiles[label]
            with self.subTest(case=label):
                self.assertIs(job["owner_sampler"], True)
                self.assertIs(job["drop_os_caches"], cold)
                self.assertEqual(job["warmup_operations"], warmup)
                self.assertEqual(job["keys"], w4_campaign.W4K_K3_KEYS)
                if cache_on:
                    self.assertEqual(job["cache"], "on")
                    self.assertEqual(job["coordinator_cache_bytes"],
                                     cloud_campaign.COORDINATOR_READ_CACHE_BYTES)
                else:
                    self.assertEqual(job["coordinator_cache_bytes"], 0)

    def test_owner_scaling_cells_state_their_owner_count(self):
        profiles = {job["profile"]: job for job in w4_campaign.matrix(w4_campaign.SELECTION)}
        for label, owners in (("CB4K-read1k-c16-o1-r0", 1), ("CB4K-put1k-c16-o1-r0", 1),
                              ("CB4K-read1k-c16-o5-r0", 5), ("CB4K-put1k-c16-o5-r0", 5)):
            with self.subTest(case=label):
                self.assertEqual(profiles[label]["owner_count"], owners)
                self.assertEqual(profiles[label]["keys"], w4_campaign.W4K_K5_KEYS)
                self.assertEqual(profiles[label]["concurrency"], 16)
        # The read_lanes and io_queues A/B cells differ in exactly one knob.
        base = profiles["CB4K-many64-4k-base-r0"]
        self.assertEqual(base["read_lanes"], 4)
        self.assertEqual(base["live_io_queues"], 1)
        self.assertEqual(profiles["CB4K-many64-4k-lanes8-r0"]["read_lanes"], 8)
        self.assertEqual(profiles["CB4K-many64-4k-ioq4-r0"]["live_io_queues"], 4)

    def test_host_setup_caps_are_the_window_contract(self):
        setup = w4_campaign.host_setup()
        self.assertEqual(setup["owner_page_cache_bytes"],
                         8 * GIB // 5 // 4 + w4_campaign.W4K_OWNER_ANON_BYTES - 4 * GIB)
        self.assertEqual(setup["coordinator_page_cache_bytes"], 32 * GIB - 4 * GIB)
        # Both caps stay positive, and the owner cache is exactly one quarter
        # of the integer owner data share of the 8 GiB K3 dataset (the 4:1
        # data to cache ratio).
        self.assertGreater(setup["owner_page_cache_bytes"], 0)
        self.assertGreater(setup["coordinator_page_cache_bytes"], 0)
        self.assertEqual(setup["owner_page_cache_bytes"], (8 * GIB // 5) // 4)

    def test_non_k3_cells_fit_the_window_owner_cache(self):
        # Every non-K3 cell stays page-cache-resident like W1: its dataset
        # fits the window owner page cache of its owner_count hosts with at
        # least a 25% margin. K3 is the oversubscribed cache cohort: its
        # 8 GiB dataset is the 4:1 data-to-cache ratio by construction.
        cache = w4_campaign.W4K_OWNER_PAGE_CACHE_BYTES
        for job in w4_campaign.matrix(w4_campaign.SELECTION):
            with self.subTest(case=job["case_id"]):
                if job["keys"] == w4_campaign.W4K_K3_KEYS and job["value_size"] == 1024:
                    continue
                budget = job.get("owner_count", 5) * cache
                self.assertLessEqual(job["keys"] * job["value_size"] * 4, budget * 3)
        k3 = w4_campaign.W4K_K3_KEYS * 1024
        self.assertEqual(k3, 8 * GIB)
        self.assertLessEqual(k3, 4 * 5 * cache + 16)

    def test_rehearsal_scales_every_pick_and_includes_the_floors(self):
        rehearsal = w4_campaign.matrix(w4_campaign.REHEARSAL_SELECTION)
        kinds = [job for job in rehearsal if job["case_kind"] not in
                 cloud_campaign.FLOOR_CASE_KINDS]
        floors_cells = [job for job in rehearsal if job["case_kind"] in
                        cloud_campaign.FLOOR_CASE_KINDS]
        self.assertEqual(len(kinds), 12)
        self.assertEqual(len(floors_cells), 9)
        for job in kinds:
            with self.subTest(case=job["case_id"]):
                self.assertEqual(job["keys"], w4_campaign.W4K_REHEARSAL_KEYS)
                if job.get("measurement_seconds") is not None:
                    self.assertEqual(job["measurement_seconds"], 5)
                self.assertLessEqual(job["warmup_operations"], 512)
        # The ceiling of a timed rehearsal cell cannot be reached in 5 s at the
        # campaign-B assumption.
        for job in kinds:
            if job.get("measurement_seconds") is not None:
                self.assertGreaterEqual(job["measurement_operations"],
                                        cloud_campaign.CAMPAIGN_B_TIMED_CALLS_PER_SECOND * 5)
        by_kind = {}
        for job in floors_cells:
            by_kind.setdefault(job["case_kind"], []).append(job)
            cloud_campaign.validate_floor_job(job)
        self.assertEqual(len(by_kind["fio_floor"]), 5)
        self.assertEqual(len(by_kind["net_floor"]), 4)
        depths = sorted(job["fio"]["queue_depth"] for job in by_kind["fio_floor"])
        self.assertEqual(depths, [1, 4, 16, 32, 32])
        controller_counts = sorted(job["fio"]["controllers"] for job in by_kind["fio_floor"])
        self.assertEqual(controller_counts, [1, 1, 1, 1, 4])
        qps = sorted(job["net"]["qps"] for job in by_kind["net_floor"])
        self.assertEqual(qps, [1, 1, 4, 4])

    def test_run_config_admits_every_cell(self):
        for job in w4_campaign.matrix(w4_campaign.SELECTION):
            with self.subTest(case=job["case_id"]):
                options = {"external_remote_config": {}}
                if job.get("cache") == "on":
                    options["coordinator_read_cache_bytes"] = job["coordinator_cache_bytes"]
                config = cloud_campaign.make_run_config(
                    job, "/tmp/w4k/" + job["case_id"], options, "a" * 40)
                self.assertEqual(config["dataset"]["keys"], job["keys"])
                self.assertEqual(config["dataset"]["value_size"], job["value_size"])
                self.assertTrue(config["execution"]["caller_dispatch"])
                self.assertEqual(config["execution"]["client_shards"], job["concurrency"])
                self.assertEqual(config["phases"]["measurement_operations"],
                                 job["measurement_operations"])
                self.assertEqual(config["phases"].get("measurement_seconds"),
                                 job.get("measurement_seconds"))
                remote = config["backend"]["options"]["external_remote_config"]
                for key, value in job["remote_config_overrides"].items():
                    self.assertEqual(remote[key], value)

    def test_twin_matrices_split_the_cache_cohort(self):
        twin = w4_campaign.matrix(w4_campaign.TWIN_SELECTION)
        k3 = w4_campaign.matrix(w4_campaign.TWIN_K3_SELECTION)
        self.assertEqual((len(twin), len(k3)), (12, 6))
        self.assertEqual(cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_twin"], 12)
        self.assertEqual(cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_twin_k3"], 6)
        for selection in ("campaign_b_w4_k_twin", "campaign_b_w4_k_twin_k3"):
            self.assertEqual(cloud_campaign.selection_owner_hosts(selection), 0)
        self.assertEqual({job["profile"].removeprefix("CB4KT-").removesuffix("-r0")
                          for job in twin},
                         {"put64-c8-16m", "put64-c36", "put1k-c36",
                          "many64-4k-base", "many8-1k", "mixed-scalar-many",
                          "read64-c8", "put64-c8", "read128-c8", "put128-c8",
                          "read64k-c8", "put64k-c8"})
        self.assertEqual({job["profile"].removeprefix("CB4KT-").removesuffix("-r0")
                          for job in k3},
                         {"read1k-c8-cold-on", "read1k-c8-cold-off",
                          "read1k-c8-hot-on", "read1k-c8-hot-off",
                          "read1k-c1-hot-on", "read1k-c1-hot-off"})
        for job in twin + k3:
            with self.subTest(case=job["case_id"]):
                self.assertEqual(job["backend"], "native")
                self.assertEqual(job["native_durability"], "page_cache")
                self.assertEqual(job["native_wal_geometry"], "native_default")
                for name in ("arm", "remote_config_overrides", "owner_count",
                             "owner_sampler", "cache", "coordinator_cache_bytes",
                             "read_lanes", "live_io_queues", "diagnostics"):
                    self.assertNotIn(name, job)
                self.assertIs(job["caller_dispatch"], True)
                self.assertEqual(job["client_shards"], job["concurrency"])
                label = job["profile"].removeprefix("CB4KT-").removesuffix("-r0")
                self.assertTrue(job["case_id"].startswith(f"CB4KT-{label}-r0-"))

    def test_twin_ceilings_and_value_caches_follow_the_native_rule(self):
        cells = (w4_campaign.matrix(w4_campaign.TWIN_SELECTION)
                 + w4_campaign.matrix(w4_campaign.TWIN_K3_SELECTION))
        timed = [job for job in cells if job.get("measurement_seconds") is not None]
        # Only the disk-bound 64 KiB put keeps its 60 s window.
        self.assertEqual([job["profile"] for job in timed], ["CB4KT-put64k-c8-r0"])
        self.assertEqual(timed[0]["measurement_operations"],
                         3 * w4_campaign.W4K_NATIVE_PUT_CALLS_PER_SECOND * 60)
        k3 = {job["profile"].removeprefix("CB4KT-").removesuffix("-r0"): job
              for job in w4_campaign.matrix(w4_campaign.TWIN_K3_SELECTION)}
        for label in ("read1k-c8-cold-on", "read1k-c8-hot-on", "read1k-c1-hot-on"):
            job = k3[label]
            self.assertEqual(job["keys"], w4_campaign.W4K_K3_KEYS)
            self.assertEqual(job["value_cache_size"],
                             w4_campaign.W4K_NATIVE_VALUE_CACHE_ENTRIES)
        for label in ("read1k-c8-cold-off", "read1k-c8-hot-off", "read1k-c1-hot-off"):
            self.assertNotIn("value_cache_size", k3[label])
        # The K3 twin window caps the host page cache at 6 GiB; the other
        # twin window is uncapped (its spec states twin_page_cache_bytes
        # None).
        self.assertEqual(w4_campaign.W4K_TWIN_K3_PAGE_CACHE_BYTES, 6 * GIB)

    def test_twin_non_k3_cells_stay_w1_sized(self):
        # The uncapped twin window runs the W1-sized cells: each dataset is
        # at most 1 GiB and stays page-cache-resident on the host like W1.
        for job in w4_campaign.matrix(w4_campaign.TWIN_SELECTION):
            with self.subTest(case=job["case_id"]):
                self.assertLessEqual(job["keys"] * job["value_size"], GIB)

    def test_run_config_admits_every_twin_cell(self):
        for job in (w4_campaign.matrix(w4_campaign.TWIN_SELECTION)
                    + w4_campaign.matrix(w4_campaign.TWIN_K3_SELECTION)):
            with self.subTest(case=job["case_id"]):
                config = cloud_campaign.make_run_config(
                    job, "/tmp/w4kt/" + job["case_id"],
                    {"external_remote_config": {}}, "a" * 40)
                self.assertEqual(config["dataset"]["keys"], job["keys"])
                self.assertEqual(config["dataset"]["value_size"], job["value_size"])
                self.assertTrue(config["execution"]["caller_dispatch"])
                self.assertEqual(config["phases"]["measurement_operations"],
                                 job["measurement_operations"])
                if job.get("value_cache_size"):
                    self.assertEqual(
                        config["backend"]["options"]["value_cache_size"],
                        job["value_cache_size"])


if __name__ == "__main__":
    unittest.main()
