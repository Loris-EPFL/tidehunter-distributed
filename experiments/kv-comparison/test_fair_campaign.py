import copy
import json
import tempfile
import unittest
from pathlib import Path

import cloud_campaign
import fair_campaign


class FairMatrix(unittest.TestCase):
    def test_native_twins_match_every_matched_field(self):
        for profile in ("desktop", "cloud"):
            jobs = fair_campaign.matrix(profile)
            sources = {job["case_id"]: job for job in jobs
                       if job["fair_role"] == "source"}
            twins = [job for job in jobs if job["fair_role"] == "native_twin"]
            self.assertTrue(twins)
            for twin in twins:
                source = sources[twin["fair_twin_source"]]
                for name, value in fair_campaign.TWIN_REPLACED.items():
                    self.assertEqual(twin[name], value, profile + " " + name)
                for name in fair_campaign.TWIN_DROPPED:
                    self.assertNotIn(name, twin, profile + " kept " + name)
                for name, value in source.items():
                    if (name in fair_campaign.TWIN_DROPPED
                            or name in fair_campaign.TWIN_REPLACED
                            or name in fair_campaign.TWIN_IDENTITY):
                        continue
                    self.assertEqual(twin.get(name), value,
                                     f"{profile} twin differs in {name}")
                extra = (set(twin) - set(source)
                         - set(fair_campaign.TWIN_REPLACED)
                         - fair_campaign.TWIN_IDENTITY
                         - fair_campaign.TWIN_OPTIONAL)
                self.assertEqual(extra, set(), profile)

    def test_a_twin_that_changes_a_matched_field_is_refused(self):
        jobs = fair_campaign.matrix("desktop")
        tampered = copy.deepcopy(jobs)
        twin = next(job for job in tampered if job["fair_role"] == "native_twin")
        twin["concurrency"] += 1
        with self.assertRaisesRegex(ValueError, "matched field"):
            fair_campaign.validate_matrix("desktop", tampered)

    def test_native_cells_need_no_twin_and_distributed_cells_need_one(self):
        jobs = fair_campaign.matrix("desktop")
        source = next(job for job in jobs
                      if job["fair_role"] == "source" and job["backend"] != "native")
        removed = [job for job in jobs if job.get("fair_twin_source") != source["case_id"]]
        with self.assertRaisesRegex(ValueError, "native twin"):
            fair_campaign.validate_matrix("desktop", removed)

    def test_desktop_profile_stays_inside_its_bounds(self):
        profile = fair_campaign.PROFILES["desktop"]
        jobs = fair_campaign.matrix("desktop")
        for job in jobs:
            self.assertEqual(job["repeat"], 0)
            if job.get("case_kind") == "mainnet_replay":
                self.assertIn(job["checkpoint_pipeline_depth"],
                              profile["replay_depths"])
                self.assertIn(job["backend"], ("tidehunter", "native"))
                continue
            self.assertLessEqual(job["keys"] * job["value_size"],
                                 fair_campaign.DESKTOP_IN_MEMORY_BYTES)
            if "owner_count" in job:
                self.assertIn(job["owner_count"], profile["owners"])
            if job["measurement_seconds"]:
                self.assertEqual(job["measurement_seconds"],
                                 profile["ladder_measurement_seconds"])
                self.assertEqual(job["warmup_seconds"],
                                 profile["ladder_warmup_seconds"])
                self.assertGreater(job["measurement_operations"],
                                   job["offered_ops_per_second"]
                                   * job["measurement_seconds"])

    def test_cloud_matrix_covers_every_question_and_is_not_launchable(self):
        jobs = fair_campaign.matrix("cloud")
        self.assertEqual({job["fair_question"] for job in jobs},
                         {"q1", "q2", "q3", "q4", "q5", "q6"})
        self.assertFalse(fair_campaign.PROFILES["cloud"]["launchable"])
        sealed = [job for job in jobs if job.get("dataset_kind") == "sealed_image"]
        self.assertTrue(sealed)
        for job in sealed:
            self.assertIn("prepared_image", job)
        self.assertFalse(hasattr(fair_campaign, "SELECTION"))

    def test_cloud_profile_is_not_registered_in_the_launcher(self):
        for name in ("CAMPAIGN_B_SELECTIONS", "FOCUSED_SELECTIONS"):
            self.assertNotIn("fair_benchmark", getattr(cloud_campaign, name))
        self.assertNotIn("fair", " ".join(cloud_campaign.CAMPAIGN_B_SELECTIONS))

    def test_desktop_configs_are_emitted_for_every_cell(self):
        jobs = fair_campaign.matrix("desktop")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "configs"
            cells = fair_campaign.emit_desktop_configs(root)
            self.assertEqual(len(cells), len(jobs))
            self.assertEqual({cell["case_id"] for cell in cells},
                             {job["case_id"] for job in jobs})
            for cell in cells:
                if cell["config"] is None:
                    self.assertEqual(cell["reason"],
                                     "prepared by the campaign controller")
                    continue
                config = json.loads(Path(cell["config"]).read_text())
                self.assertEqual(config["schema_version"], 1)
                if config["workload"]["kind"] == "sui_mainnet_replay":
                    self.assertIn(config["workload"]["checkpoint_pipeline_depth"],
                                  (1, 4))
                elif config["execution"]["mode"] == "open_loop":
                    self.assertEqual(config["phases"]["measurement_seconds"],
                                     fair_campaign.PROFILES["desktop"]["ladder_measurement_seconds"])
                    self.assertEqual(config["phases"]["warmup_seconds"],
                                     fair_campaign.PROFILES["desktop"]["ladder_warmup_seconds"])
                    self.assertGreater(
                        config["phases"]["measurement_operations"],
                        config["execution"]["offered_ops_per_second"]
                        * config["phases"]["measurement_seconds"])
                else:
                    self.assertNotIn("measurement_seconds", config["phases"])
                self.assertLessEqual(config["dataset"]["keys"]
                                     if "dataset" in config else 0,
                                     fair_campaign.DESKTOP_IN_MEMORY_KEYS_MAX)

    def test_put_batch_cells_admit_their_owner_batch(self):
        jobs = fair_campaign.matrix("desktop")
        batches = [job for job in jobs if job.get("mix", {}).get("put_batch")]
        self.assertTrue(batches)
        for job in batches:
            self.assertGreaterEqual(job["batch_limits"]["max_operations"],
                                    job["batch_size"])
            # Matched member-work: a call carries `batch_size` members, so the
            # call budget shrinks with the width.
            self.assertLessEqual(job["measurement_operations"] * job["batch_size"],
                                 fair_campaign.PROFILES["desktop"]["closed_loop_calls"])
            self.assertGreater(job["warmup_operations"], 0)
        source = next(job for job in batches
                      if job["fair_role"] == "source" and job["batch_size"] == 256)
        broken = copy.deepcopy(source)
        del broken["batch_limits"]
        jobs = [job for job in jobs if job["case_id"] != broken["case_id"]] + [broken]
        with self.assertRaisesRegex(ValueError, "admit its batch"):
            fair_campaign.validate_matrix("desktop", jobs)

    def test_native_geometry_comes_from_the_cell(self):
        jobs = fair_campaign.matrix("desktop")
        replay = [job for job in jobs if job.get("case_kind") == "mainnet_replay"
                  and job["backend"] == "native"]
        self.assertTrue(replay)
        distributed_replay = [job for job in jobs
                              if job.get("case_kind") == "mainnet_replay"
                              and job["backend"] != "native"]
        self.assertTrue(distributed_replay)
        for job in jobs:
            if job.get("fair_role") == "native_twin" and job.get("case_kind") == "mainnet_replay":
                self.assertEqual(
                    fair_campaign.backend_options(job, "/tmp/x")["native_wal_geometry"],
                    "small")
        twin = next(job for job in jobs if job.get("fair_role") == "native_twin")
        self.assertEqual(fair_campaign.backend_options(twin, "/tmp/x")["native_wal_geometry"],
                         twin["native_wal_geometry"])


    def test_emit_refuses_a_dirty_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "configs"
            root.mkdir()
            (root / "stale").write_text("x")
            with self.assertRaises(FileExistsError):
                fair_campaign.emit_desktop_configs(root)


if __name__ == "__main__":
    unittest.main()
