"""Matrix selectors of the five-owner pairing run, exercised on the generator alone."""
import unittest

import cloud_campaign as campaign


def spec(**overrides):
    value = {
        "schema_version": 1, "seed": 1775, "repeats": 1,
        "value_sizes": [64, 256, 1024, 8192, 65536],
        "backends": ["tidehunter_nvme_rdma"], "keys": 4096, "max_cases": 200,
        "offered_rates": [1000, 10000, 50000], "offered_seconds": 8,
        "case_deadline_seconds": 600, "hard_deadline_seconds": 21600,
        "export_reserve_seconds": 900, "mode": "standard-with-live-nvmeof",
    }
    value.update(overrides)
    return value


class CellDimensionTests(unittest.TestCase):
    def test_default_matrix_keeps_the_historical_cells(self):
        jobs = campaign.make_matrix(spec())
        self.assertEqual(len(jobs), 32)
        for index, job in enumerate(jobs):
            self.assertEqual(job["case_id"],
                             f"{index:04d}-{job['backend']}-{job['value_size']}-"
                             f"{job['profile']}-{job['cohort']}-r0-live-nvmeof")
            for name in ("tiers", "cache", "client_shards", "oracle_presence", "value_cache_size",
                         "visibility", "recovery"):
                self.assertNotIn(name, job)

    def test_tiers_repeat_every_cell_once_per_tier(self):
        jobs = campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                         cohorts=["primary_rf1", "cold_os_cache"]))
        self.assertEqual(len(jobs), 60)
        self.assertEqual([job["durability_tier"] for job in jobs], ["synchronous"] * 30 + ["native"] * 30)
        self.assertEqual({job["value_size"] for job in jobs}, {64, 256, 1024, 8192, 65536})
        self.assertNotIn("cache", jobs[0])
        self.assertTrue(jobs[0]["case_id"].endswith("-primary_rf1-synchronous-r0-live-nvmeof"))

    def test_cache_on_adds_only_the_read_families_at_the_selected_tier(self):
        jobs = campaign.make_matrix(spec(tiers=["synchronous", "native"], cohorts=["primary_rf1", "cold_os_cache"],
                                         cache=["off", "on"], cache_on_tiers=["native"]))
        self.assertEqual(len(jobs), 76)
        off = [job for job in jobs if job["cache"] == "off"]
        on = [job for job in jobs if job["cache"] == "on"]
        self.assertEqual((len(off), len(on)), (60, 16))
        self.assertEqual({job["profile"] for job in on},
                         {"point-mixed", "read-concurrent", "read-many32", "zipf-read"})
        self.assertEqual({job["durability_tier"] for job in on}, {"native"})
        for job in on:
            self.assertEqual(job["value_cache_size"], 1000)
            self.assertEqual(job["coordinator_cache_bytes"], 1024**3)
            self.assertTrue(job["case_id"].endswith("-cache-on"))
        for job in off:
            self.assertNotIn("value_cache_size", job)
            self.assertEqual(job["coordinator_cache_bytes"], 0)
        only_on = campaign.make_matrix(spec(tiers=["synchronous", "native"], cache=["on"],
                                            cache_on_tiers=["native"]))
        self.assertEqual(len(only_on), 16)
        self.assertEqual({job["cache"] for job in only_on}, {"on"})

    def test_cache_on_can_cover_both_tiers(self):
        jobs = campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                         cohorts=["primary_rf1", "cold_os_cache"],
                                         cache=["off", "on"],
                                         cache_on_tiers=["synchronous", "native"]))
        self.assertEqual(len(jobs), 92)
        self.assertEqual({job["durability_tier"] for job in jobs if job["cache"] == "on"},
                         {"synchronous", "native"})

    def test_selectors_stamp_shards_and_presence(self):
        jobs = campaign.make_matrix(spec(tiers=["synchronous"], cohorts=["primary_rf1", "cold_os_cache"],
                                         client_shards=1, oracle_presence="legacy"))
        self.assertEqual({job["client_shards"] for job in jobs}, {1})
        for job in jobs:
            self.assertEqual(job.get("oracle_presence"), "legacy" if job["mix"]["delete"] else None)
        self.assertEqual(sum(job.get("oracle_presence") == "legacy" for job in jobs), 5)

    def test_legacy_numbers_name_every_base_cell_once(self):
        jobs = campaign.make_matrix(spec(tiers=["synchronous"], cohorts=["primary_rf1", "cold_os_cache"]))
        numbers = {f"{job['backend']}-{job['value_size']}-{job['profile']}-{job['cohort']}-r0": 100 + index
                   for index, job in enumerate(jobs)}
        named = campaign.make_matrix(spec(tiers=["synchronous"], cohorts=["primary_rf1", "cold_os_cache"],
                                          legacy_case_ids={"prefix": "5o-", "numbers": numbers}))
        self.assertEqual([job["case_id"] for job in named],
                         [f"5o-{100 + index:04d}-{job['backend']}-{job['value_size']}-"
                          f"{job['profile']}-{job['cohort']}-synchronous-r0"
                          for index, job in enumerate(jobs)])

    def test_selectors_reject_inconsistent_specifications(self):
        cases = (
            {"tiers": ["synchronous"], "native_durability_cohort": True},
            {"tiers": ["synchronous"], "durability_tier": "native"},
            {"tiers": []},
            {"tiers": ["durable"]},
            {"cohorts": ["sealed"]},
            {"cohorts": ["native_pagecache"], "tiers": ["synchronous"]},
            {"cache": ["both"]},
            {"cache": ["on"], "cache_on_tiers": ["synchronous"], "tiers": ["native"]},
            {"client_shards": 0},
            {"oracle_presence": "lenient"},
            {"oracle_presence": "legacy", "tiers": ["synchronous"], "cohorts": ["primary_rf1"],
             "backends": ["tidehunter_nvme_rdma"],
             "legacy_case_ids": {"prefix": "5o-", "numbers": {}}},
        )
        for overrides in cases:
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                campaign.make_matrix(spec(**overrides))

    def test_headline_repeats_append_without_moving_the_r0_cells(self):
        base = campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                         cohorts=["primary_rf1", "cold_os_cache"]))
        selector = {"profiles": ["read-concurrent", "write-concurrent"],
                    "value_size": 8192, "concurrency": 16, "repeats": [1, 2]}
        jobs = campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                         cohorts=["primary_rf1", "cold_os_cache"],
                                         headline_repeats=selector))
        self.assertEqual(len(base), 60)
        self.assertEqual(len(jobs), 68)
        self.assertEqual(jobs[:60], base)
        self.assertEqual({job["repeat"] for job in jobs[60:]}, {1, 2})
        self.assertEqual(len({job["case_id"] for job in jobs}), 68)
        for job in jobs[60:]:
            source = next(other for other in base
                          if other["profile"] == job["profile"]
                          and other["value_size"] == job["value_size"]
                          and other["durability_tier"] == job["durability_tier"])
            self.assertEqual(job["case_id"],
                             source["case_id"].replace("-r0", f"-r{job['repeat']}", 1))

    def test_queue_cells_clone_their_r0_cells(self):
        base = campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                         cohorts=["primary_rf1", "cold_os_cache"]))
        selector = {"profiles": ["read-concurrent", "read-many32"],
                    "value_size": 8192, "concurrency": 16,
                    "tier": "native", "io_queues": [8, 16]}
        jobs = campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                         cohorts=["primary_rf1", "cold_os_cache"],
                                         queue_cells=selector))
        self.assertEqual(len(jobs), 64)
        self.assertEqual(jobs[:60], base)
        probes = jobs[60:]
        self.assertEqual([job["live_io_queues"] for job in probes], [8, 16, 8, 16])
        self.assertEqual([job["profile"] for job in probes],
                         ["read-concurrent", "read-concurrent",
                          "read-many32", "read-many32"])
        for job in probes:
            source = next(other for other in base
                          if other["profile"] == job["profile"]
                          and other["value_size"] == job["value_size"]
                          and other["concurrency"] == job["concurrency"]
                          and other["durability_tier"] == job["durability_tier"])
            self.assertEqual(source["case_id"] + f"-q{job['live_io_queues']}",
                             job["case_id"])
            self.assertEqual({key: value for key, value in job.items()
                              if key not in ("case_id", "live_io_queues")},
                             {key: value for key, value in source.items()
                              if key not in ("case_id", "live_io_queues")})

    def test_queue_cells_require_reviewed_r0_selection(self):
        cases = (
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16, "tier": "native", "io_queues": [0]},
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16, "tier": "native", "io_queues": [17]},
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16, "tier": "native", "io_queues": [8, 8]},
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16, "tier": "durable", "io_queues": [8]},
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16, "tier": "native"},
        )
        for selector in cases:
            with self.subTest(selector=selector), self.assertRaises(ValueError):
                campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                          cohorts=["primary_rf1", "cold_os_cache"],
                                          queue_cells=selector))

    def test_native_twin_never_mirrors_the_queue_cells(self):
        selector = {"profiles": ["read-concurrent", "read-many32"],
                    "value_size": 8192, "concurrency": 16,
                    "tier": "native", "io_queues": [8, 16]}
        source = campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                           cohorts=["primary_rf1", "cold_os_cache"],
                                           queue_cells=selector))
        twin = campaign.native_twin_jobs(source, {
            "source_spec": {"legacy_case_ids": {"prefix": ""}},
            "durability": campaign.NATIVE_TWIN_DURABILITY,
            "case_labels": campaign.NATIVE_TWIN_CASE_LABELS,
            "case_prefix": campaign.NATIVE_TWIN_CASE_PREFIX,
            "native_wal_geometry": campaign.NATIVE_TWIN_WAL_GEOMETRY})
        self.assertEqual(len(twin), len(source) - 4)
        self.assertFalse(any("live_io_queues" in job for job in twin))
        self.assertFalse(any(job["case_id"].endswith(("-q8", "-q16")) for job in twin))

    def test_headline_repeats_require_an_exact_r0_selection(self):
        cases = (
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16, "repeats": [0]},
            {"profiles": ["unknown"], "value_size": 8192,
             "concurrency": 16, "repeats": [1]},
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16, "repeats": [1, 1]},
            {"profiles": ["read-concurrent"], "value_size": 8192,
             "concurrency": 16},
        )
        for selector in cases:
            with self.subTest(selector=selector), self.assertRaises(ValueError):
                campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                          cohorts=["primary_rf1", "cold_os_cache"],
                                          headline_repeats=selector))
        with self.assertRaises(ValueError):
            campaign.make_matrix(spec(tiers=["synchronous", "native"],
                                      cohorts=["primary_rf1", "cold_os_cache"],
                                      max_cases=63,
                                      headline_repeats={"profiles": ["read-concurrent"],
                                                        "value_size": 8192,
                                                        "concurrency": 16, "repeats": [1, 2]}))

    def test_legacy_presence_is_labelled_in_the_case_id(self):
        jobs = campaign.make_matrix(spec(tiers=["synchronous"], cohorts=["primary_rf1", "cold_os_cache"],
                                         oracle_presence="legacy"))
        legacy = [job["case_id"] for job in jobs if job.get("oracle_presence") == "legacy"]
        self.assertEqual(len(legacy), 5)
        self.assertTrue(all(name.endswith("-legacy-presence") for name in legacy))
        self.assertTrue(all("point-mixed" in name for name in legacy))




class ContractModeArmTests(unittest.TestCase):
    def test_default_spec_never_writes_the_mode_keys(self):
        for job in campaign.make_matrix(spec()):
            self.assertNotIn("visibility", job)
            self.assertNotIn("recovery", job)
            self.assertEqual(campaign.visibility_mode(job), "native")
            self.assertEqual(campaign.recovery_contract(job), "native")

    def test_a_native_run_config_keeps_the_archive_schema(self):
        from pathlib import Path
        job = campaign.make_matrix(spec())[0]
        config = campaign.make_run_config(job, Path("/tmp/contract-native"), {}, "revision")
        options = config["backend"]["options"]
        self.assertNotIn("visibility", options)
        self.assertNotIn("recovery", options)
        self.assertIn("durability_tier", options)

    def test_a_spec_arm_reaches_every_tidehunter_job_and_the_run_config(self):
        jobs = campaign.make_matrix(spec(visibility="global_prefix",
                                         recovery="committed_witness"))
        self.assertTrue(jobs)
        for job in jobs:
            self.assertEqual(job["visibility"], "global_prefix")
            self.assertEqual(job["recovery"], "committed_witness")
            self.assertTrue(job["case_id"].endswith(
                "-vis-global_prefix-rec-committed_witness"),
                "an opt-in arm must not share a case id with its native twin: " + job["case_id"])
        from pathlib import Path
        config = campaign.make_run_config(jobs[0], Path("/tmp/contract-arm"), {}, "revision")
        options = config["backend"]["options"]
        self.assertEqual(options["visibility"], "global_prefix")
        self.assertEqual(options["recovery"], "committed_witness")
        self.assertEqual(options["durability_tier"], "native")

    def test_unknown_and_reviewed_spec_arms_are_refused(self):
        with self.assertRaisesRegex(ValueError, "invalid spec visibility"):
            campaign.make_matrix(spec(visibility="owner_prefix"))
        with self.assertRaisesRegex(ValueError, "invalid spec recovery"):
            campaign.make_matrix(spec(recovery="witness"))
        with self.assertRaisesRegex(ValueError, "no contract-mode arm"):
            campaign.make_matrix(spec(perf_variant="basic", visibility="global_prefix"))

    def test_admission_requires_the_recorded_mode_receipt(self):
        import json
        import tempfile
        from pathlib import Path
        job = campaign.make_matrix(spec(visibility="global_prefix",
                                        recovery="committed_witness"))[0]
        with tempfile.TemporaryDirectory() as tmp:
            manifest = Path(tmp) / "manifest.json"
            run = {"visibility": {"mode": "global_prefix",
                                  "confirmed_by_backend_receipt": "global_prefix"},
                   "recovery": {"contract": "committed_witness",
                                "confirmed_by_backend_receipt": "committed_witness"}}
            manifest.write_text(json.dumps({
                "durability": {"confirmed_by_backend_receipt": "native"},
                "run": run}))
            options = {"durability_tier": "native",
                       "visibility": "global_prefix", "recovery": "committed_witness"}
            campaign.admit_durability_tier(job, options, manifest)
            for key in ("visibility", "recovery"):
                broken = dict(run)
                broken[key] = {**run[key], "confirmed_by_backend_receipt": "native"}
                manifest.write_text(json.dumps({
                    "durability": {"confirmed_by_backend_receipt": "native"},
                    "run": broken}))
                with self.assertRaisesRegex(ValueError, key):
                    campaign.admit_durability_tier(job, options, manifest)


if __name__ == "__main__":
    unittest.main()
