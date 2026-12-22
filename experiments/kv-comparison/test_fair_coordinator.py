"""Offline coordinator and owner admission of every emitted fair window.

The cloud coordinator, its owners and the native process run checks that only
start on GCP: the controller config admission, the per-case run config, the
logical owner layout and the compact one-owner branch. This test builds the
exact controller config from fake GCE identities and runs those checks over
every cell of the emitted `cloud-fit` windows before the first cell.
"""
import copy
import datetime as dt
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments/gcp-rdma"))

import cloud_campaign
import cloud_controller
import fair_campaign
import gcp_runtime
import manual_campaign

CONFIG = {
    "project_id": "mysten-research", "bucket": "mysten-research-bench-artifacts",
    "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com",
    "machine_type": "z4m-highmem-16", "max_distance": 1,
    "candidates": [{
        "zone": "us-central1-a",
        "ordinary_subnet": "projects/mysten-research/regions/us-central1/subnetworks/default",
        "rdma_subnet": "projects/mysten-research/regions/us-central1/subnetworks/falcon-rdma-us-central1-a",
        "network_profile": "projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon"}],
}

REVISION = "9" * 40
SOURCE = "a" * 64
BINARY = "b" * 64
BINARY_BLAKE = "c" * 128


def package_stage(directory):
    stage = Path(directory) / "stage"
    (stage / "source").mkdir(parents=True)
    (stage / "runtime/bin").mkdir(parents=True)
    (stage / "runtime/lib").mkdir(parents=True)
    manifest = {
        "source_sha256": SOURCE, "revision": REVISION,
        "binary_sha256": BINARY, "binary_blake2b512": BINARY_BLAKE,
        "features": ["tikv", "cassandra", "foundationdb", "valkey-tcp",
                     "garnet", "kvrocks", "fabric", "test-utils", "valkey-rdma"],
        "files": {"source/experiments/kv-comparison/nvme_campaign_owner.py": {},
                  "runtime/bin/kv-research": {}, "runtime/lib/libfdb_c.so": {}},
    }
    (stage / "manifest.json").write_text(json.dumps(manifest))
    (stage / "source.json").write_text(json.dumps({"revision": REVISION}))
    return stage


def runtime_config(stage, spec, run_id="th-0123456789abcdef"):
    owners = spec.get("owner_hosts", 0)
    hosts = [{
        "name": f"bench-{run_id[3:]}-{index}",
        "id": 2000 + index,
        "index": index,
        "role": "coordinator" if index == 0 else "owner",
        "internal_ip": f"10.20.0.{10 + index}",
        "rdma_ip": f"10.20.1.{10 + index}",
        "zone": "us-central1-a",
    } for index in range(owners + 1)]
    now = dt.datetime.now(dt.timezone.utc)
    live = {
        "image": "projects/mysten-research/global/images/bench-img-3012611b9ce24218-image",
        "image_qualification": {
            "bucket": "mysten-research-bench-artifacts",
            "object": "runs/bench-0123456789abcdef/qualification/image-receipt.json",
            "generation": "1", "sha256": "e" * 64},
        "pair_hosts": [
            {"name": "bench-0123456789abcdef-0", "id": 3000, "zone": "us-central1-a",
             "internal_ip": "10.30.0.10", "rdma_ip": "10.30.1.10"},
            {"name": "bench-0123456789abcdef-1", "id": 3001, "zone": "us-central1-a",
             "internal_ip": "10.30.0.11", "rdma_ip": "10.30.1.11"}],
        "rdma_device": "irdma0",
        "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com",
    }
    return {
        "run_id": run_id, "project_id": "mysten-research",
        "project_number": "514867804006", "bucket": "mysten-research-bench-artifacts",
        "source_sha256": SOURCE, "fleet": hosts, "machine_type": "z4m-highmem-16",
        "spec": spec, "package_root": f"/mnt/tidehunter/{run_id}/package",
        "live_qualification": live,
        "package": {"source_revision": REVISION, "source_sha256": SOURCE,
                    "sha256": "d" * 64, "object_key": f"runs/{run_id}/package.tar",
                    "generation": "1"},
        "deadline_utc": (now + dt.timedelta(hours=5)).isoformat().replace("+00:00", "Z"),
        "campaign_deadline_utc": (now + dt.timedelta(hours=4, minutes=50)).isoformat().replace("+00:00", "Z"),
    }


class FairControllerAdmission(unittest.TestCase):
    def test_every_window_passes_coordinator_and_owner_admission(self):
        document = fair_campaign.plan("cloud-fit")
        with tempfile.TemporaryDirectory() as tmp:
            stage = package_stage(tmp)
            for index, window in enumerate(document["windows"], start=1):
                if not window.get("launchable"):
                    continue
                spec = window["spec"]
                runtime = runtime_config(stage, spec)
                config = gcp_runtime._controller_config(runtime, package_root=stage)
                cloud_controller.validate_config(config)
                costs = fair_campaign.quote(window)
                for distance in (1, 2, 3):
                    manual_campaign._check_config(
                        {**CONFIG, "max_distance": distance}, spec,
                        costs["ceiling_cents"] - costs["compute_cents"])
                with self.assertRaisesRegex(ValueError, "single zonal"):
                    manual_campaign._check_config(
                        {**CONFIG, "max_distance": 4}, spec,
                        costs["ceiling_cents"] - costs["compute_cents"])
                jobs = cloud_campaign.make_matrix({key: value for key, value in spec.items()
                                                   if key not in ("suite", "reservation_hours")})
                self.assertEqual(len(jobs), spec["job_count"])
                for job in jobs:
                    with self.subTest(window=window["fleet"], case=job["case_id"]):
                        if cloud_controller.native_twin_fleet(config):
                            self.assertEqual(len(config["fleet"]["nodes"]), 0)
                            self.assertEqual(job["backend"], "native")
                            self.assertNotIn("owner_count", job)
                            self.assertNotIn("owner_topology", job)
                            continue
                        cloud_controller.admit_case_fleet(config, job)
                        if "case_kind" in job:
                            cloud_campaign.validate_case_job(job)
                        case = Path(tmp) / "cases" / job["case_id"]
                        case.mkdir(parents=True, exist_ok=True)
                        cloud_campaign.make_run_config(
                            job, case, {}, config["source_revision"],
                            spec["case_deadline_seconds"])
                        cloud_controller.logical_owner_hosts(config, job)
                        cloud_controller.owner_process_budget(config, job, 0)
                        if job["backend"] in cloud_campaign.NVME_BACKENDS:
                            settings = cloud_controller.owner_control_settings(job)
                            self.assertIn("owner_transport", settings)
                            cloud_controller.planned_write_batches_per_partition(job)


    def test_fleet_runtime_carries_the_recorded_placement(self):
        with tempfile.TemporaryDirectory() as tmp:
            stage = package_stage(tmp)
            spec = {"selection": "fair_cloudfit_mem_native", "owner_hosts": 0,
                    "mode": "native-twin", "native_twin": {"native_wal_geometry": "native_default"},
                    "backends": ["native"]}
            runtime = runtime_config(stage, spec)
            state = {"run_id": runtime["run_id"], "deadline": runtime["deadline_utc"],
                     "policy": {"name": "p", "id": "1"},
                     "placement_max_distance": 1,
                     "placement_instances": {"bench-0": {
                         "instance_id": "200", "physical_host": "physical-0",
                         "physical_host_topology": {"block": "b", "subBlock": "s"}}}}
            config = {"project_id": "mysten-research", "project_number": "514867804006",
                      "bucket": "mysten-research-bench-artifacts", "machine_type": "z4m-highmem-16",
                      "max_distance": 1}
            package = runtime["package"]
            with mock.patch.object(gcp_runtime, "build_runtime_config",
                                   side_effect=lambda *a, **k: {"placement": k["placement"]}):
                result = manual_campaign._fleet_runtime(config, runtime["fleet"], package, spec, state)
            self.assertEqual(result["placement"]["max_distance"], 1)
            self.assertEqual(result["placement"]["policy"], {"name": "p", "id": "1"})
            self.assertIn("bench-0", result["placement"]["instances"])

    def test_controller_config_copies_placement(self):
        with tempfile.TemporaryDirectory() as tmp:
            stage = package_stage(tmp)
            spec = fair_campaign.plan("cloud-fit")["windows"][0]["spec"]
            runtime = runtime_config(stage, spec)
            placement = {"max_distance": 1, "policy": {"name": "p", "id": "1"},
                         "instances": {"bench-0": {"instance_id": "200", "physical_host": "physical-0",
                                                    "physical_host_topology": {"block": "b"}}}}
            runtime["placement"] = placement
            config = gcp_runtime._controller_config(runtime, package_root=stage)
            self.assertEqual(config["placement"], placement)

if __name__ == "__main__":
    unittest.main()
