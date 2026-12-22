"""Every pre-fleet admission of one cloud-fit window, exercised offline.

`manual_campaign.run` performs these checks before it mints credentials, writes
the output tree, takes a lease or reserves a fleet: the reviewed fair spec, the
case count, the configuration, the observer matrix, the image-trace
precondition and the fair budget gate. The dry run and the package admission
cover the money and the sealed artifacts only; this test covers the rest.
"""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments/gcp-rdma"))

import cloud_campaign
import fair_campaign
import manual_campaign
import qualify_observer_matrix

CONFIG = {
    "bucket": "mysten-research-bench-artifacts",
    "candidates": [{
        "network_profile": "projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon",
        "ordinary_subnet": "projects/mysten-research/regions/us-central1/subnetworks/default",
        "rdma_subnet": "projects/mysten-research/regions/us-central1/subnetworks/falcon-rdma-us-central1-a",
        "zone": "us-central1-a"}],
    "machine_type": "z4m-highmem-16",
    "max_distance": 3,
    "project_id": "mysten-research",
    "project_number": "514867804006",
    "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com",
    "version": 1,
}


def window_jobs(spec):
    return cloud_campaign.make_matrix(
        {key: value for key, value in spec.items()
         if key not in ("suite", "reservation_hours")})


class FairPreFleetAdmission(unittest.TestCase):
    def test_every_cloud_fit_window_passes_the_pre_fleet_checks(self):
        document = fair_campaign.plan("cloud-fit")
        self.assertTrue(document["budget"]["fits"])
        spent = 0
        for window in document["windows"]:
            if not window["launchable"]:
                continue
            spec = window["spec"]
            with self.subTest(window=window["fleet"], reservation=window["reservation_hours"]):
                reviewed = manual_campaign._reviewed_jobs(spec)
                self.assertEqual(len(reviewed), spec["job_count"])
                self.assertEqual(manual_campaign.expected_case_count(spec), spec["job_count"])
                jobs = window_jobs(spec)
                self.assertEqual([job["case_id"] for job in jobs],
                                 [job["case_id"] for job in reviewed])
                proof = qualify_observer_matrix.qualify_jobs(jobs)
                self.assertEqual(proof["planned_cases"], spec["job_count"])
                costs = fair_campaign.quote(window)
                manual_campaign._check_config(
                    CONFIG, spec, costs["ceiling_cents"] - costs["compute_cents"])
                # The image-trace admission is inert on this matrix: no fair
                # cell requests a cold trace, so no image recipe is needed.
                self.assertIsNone(manual_campaign.admit_image_trace(jobs, None))
                budget = {**fair_campaign.fair_budget_document()["campaign"],
                          "spent_usd": spent / 100}
                fair_campaign.admit_window_budget(
                    spec, window["skip_case_ids"], {"campaign": budget},
                    fair_campaign.fair_budget_document()["campaign"]["watch_stop_usd"])
                spent += window["budget"]["estimated_cents"]

    def test_every_fair_cell_carries_its_controller_setup_fields(self):
        import cloud_controller
        reference = cloud_campaign.make_focused_matrix("campaign_b_w1")[0]
        justified = {
            "case_kind": "synthetic fair cells infer their kind; only the replay cell states mainnet_replay",
            "drop_os_caches": None,
            "durability_tier": "native twins replace it with native_durability=page_cache",
            "execution": "floor/interference branches only",
            "net": "floor branches only",
            "read_lanes": "optional; the engine resolves a default when absent",
            "nvmeof_route": "native twins pop it; distributed cells state it",
            "owner_count": "native twins pop it",
            "native_durability": "distributed sources have no native tier",
        }
        document = fair_campaign.plan("cloud-fit")
        for window in document["windows"]:
            if not window.get("launchable"):
                continue
            spec = window["spec"]
            jobs = cloud_campaign.make_matrix(
                {key: value for key, value in spec.items()
                 if key not in ("suite", "reservation_hours")})
            for job in jobs:
                with self.subTest(window=window["fleet"], case=job["case_id"]):
                    cloud_controller.admit_case_setup({}, job)
                    missing = set(reference) - set(job)
                    unexplained = missing - set(justified)
                    self.assertEqual(unexplained, set())

    def test_external_prepare_input_reads_every_live_cell(self):
        import cloud_controller

        def config(spec, owners):
            run = "th-0123456789abcdef"
            return {"account": cloud_controller.ACCOUNT, "bucket": "test-comparison-bucket",
                    "bucket_region": "us-east-1", "prefix": run,
                    "source_revision": "a" * 40, "source_sha256": "b" * 64,
                    "binary_sha256": "c" * 64, "binary_blake2b512": "d" * 128,
                    "repository_root": "/opt/test-comparison/source",
                    "binary": "/opt/test-comparison/runtime/bin/kv-research",
                    "fdb_library_dir": "/opt/test-comparison/runtime/lib",
                    "deadline_utc": "2099-01-01T02:00:00Z", "spec": spec,
                    "fleet": {"schema_version": 1, "run_id": run, "region": "us-east-1",
                              "data_root": "/mnt/tidehunter-kv-comparison/" + run,
                              "coordinator": {"instance_id": "i-00000000000000001", "address": "10.0.0.1"},
                              "nodes": [{"index": i, "instance_id": f"i-{i + 2:017x}",
                                         "address": f"10.0.0.{i + 2}"} for i in range(owners)],
                              "server_cpus": 4, "server_memory_mib": 16384,
                              "client_cpus": 4, "client_memory_mib": 16384,
                              "replication_factor": 1}}

        document = fair_campaign.plan("cloud-fit")
        for window in document["windows"]:
            if not window.get("launchable"):
                continue
            # The replay memory admission is a GCP pre-launch input; this
            # fixture has no platform module.
            spec = {key: value for key, value in window["spec"].items()
                    if key not in ("suite", "reservation_hours", "replay_memory")}
            owners = 5 if window["spec"].get("owner_hosts", 0) else 0
            if not owners:
                continue
            runtime = cloud_controller.Controller(config(spec, owners), {})
            with tempfile.TemporaryDirectory() as tmp:
                jobs = cloud_campaign.make_matrix(
                    {key: value for key, value in window["spec"].items()
                     if key not in ("suite", "reservation_hours", "replay_memory")})
                for job in jobs:
                    if job["backend"] == "native":
                        continue
                    with self.subTest(window=window["fleet"], case=job["case_id"]):
                        prep = cloud_controller.external_prepare_input(
                            runtime.config, job,
                            str(Path(tmp) / "cells" / job["case_id"]),
                            storage_batches=cloud_controller.planned_write_batches_per_partition(job))
                        self.assertEqual(prep["coordinator_cache_bytes"], 0)
                        self.assertEqual(prep["durability_tier"], "native")

    def test_setup_admission_names_every_missing_field(self):
        import cloud_controller
        document = fair_campaign.plan("cloud-fit")
        spec = document["windows"][0]["spec"]
        job = cloud_campaign.make_matrix(
            {key: value for key, value in spec.items()
             if key not in ("suite", "reservation_hours")})[0]
        for name in ("coordinator_cache_bytes", "value_cache_size", "drop_os_caches"):
            broken = {key: value for key, value in job.items() if key != name}
            with self.assertRaisesRegex(ValueError, name):
                cloud_controller.admit_case_setup({}, broken)

    def test_the_full_cloud_matrix_passes_the_observer(self):
        jobs = fair_campaign.matrix("cloud")
        proof = qualify_observer_matrix.qualify_jobs(jobs)
        self.assertEqual(proof["planned_cases"], len(jobs))

    def test_sui_restore_window_passes_frozen_observer_qualification(self):
        import next_fleet_campaign
        spec = next_fleet_campaign.cloud_spec(next_fleet_campaign.W2)
        jobs = window_jobs(spec)
        self.assertEqual(jobs, manual_campaign._reviewed_jobs(spec))
        self.assertNotIn("value_size", jobs[0])
        proof = qualify_observer_matrix.qualify_jobs(jobs)
        self.assertEqual(proof["planned_cases"], 1)
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory) / "qualified"
            source = package / "package/source"
            source.mkdir(parents=True)
            (source / "experiments").symlink_to(ROOT / "experiments", target_is_directory=True)
            frozen = manual_campaign._qualify_observer(package, spec)
        self.assertEqual(frozen, proof)


if __name__ == "__main__":
    unittest.main()
