"""Every pre-fleet admission of one cloud-fit window, exercised offline.

`manual_campaign.run` performs these checks before it mints credentials, writes
the output tree, takes a lease or reserves a fleet: the reviewed fair spec, the
case count, the configuration, the observer matrix, the image-trace
precondition and the fair budget gate. The dry run and the package admission
cover the money and the sealed artifacts only; this test covers the rest.
"""
import sys
import unittest
from pathlib import Path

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

    def test_the_full_cloud_matrix_passes_the_observer(self):
        jobs = fair_campaign.matrix("cloud")
        proof = qualify_observer_matrix.qualify_jobs(jobs)
        self.assertEqual(proof["planned_cases"], len(jobs))


if __name__ == "__main__":
    unittest.main()
