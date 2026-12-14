"""Run one fair cell per family through the real Controller.run_case path."""
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from contextlib import ExitStack

import cloud_controller as controller

RUN = "th-0123456789abcdef"


def config_for(spec, owners):
    return {
        "account": controller.ACCOUNT, "bucket": "test-comparison-bucket",
        "bucket_region": "us-east-1", "prefix": RUN,
        "source_revision": "a" * 40, "source_sha256": "b" * 64,
        "binary_sha256": "c" * 64, "binary_blake2b512": "d" * 128,
        "repository_root": "/opt/test-comparison/source",
        "binary": "/opt/test-comparison/runtime/bin/kv-research",
        "fdb_library_dir": "/opt/test-comparison/runtime/lib",
        "deadline_utc": "2099-01-01T02:00:00Z", "spec": spec,
        "fleet": {"schema_version": 1, "run_id": RUN, "region": "us-east-1",
                  "data_root": "/mnt/tidehunter-kv-comparison/" + RUN,
                  "coordinator": {"instance_id": "i-00000000000000001", "address": "10.0.0.1"},
                  "nodes": [{"index": i, "instance_id": f"i-{i + 2:017x}",
                             "address": f"10.0.0.{i + 2}"} for i in range(owners)],
                  "instance_type": "z4m-highmem-16", "server_cpus": 4, "server_memory_mib": 16384,
                  "client_cpus": 4, "client_memory_mib": 16384,
                  "replication_factor": 1}}


def clients_for(config):
    return {"ec2": Mock(), "ssm": Mock(), "s3": Mock(), "sts": Mock()}


class FairControllerRun(unittest.TestCase):
    def run_cell(self, spec, owners, job, *, platform=True, native=False):
        # The replay memory admission is a GCP pre-launch input; this fixture
        # runs the controller without a platform module and sets the cap by hand.
        config = config_for({key: value for key, value in spec.items()
                             if key != "replay_memory"}, owners)
        if native:
            config["fleet"]["native_twin"] = True
            config["fleet"]["provider"] = "gcp"
            config["fleet"]["nodes"] = []
        runtime = controller.Controller(config, clients_for(config))
        if platform:
            runtime.config["platform"] = {"name": "gcp", "runtime": {}}
        runtime.replay_memory_cap_mib = 1024
        runtime.monitoring_complete = True
        runtime.select_monitoring = Mock()
        runtime.finish_monitoring = Mock()
        runtime.guard = Mock()
        runtime.live_boundaries = Mock(return_value=[])
        runtime.live_boundary_deltas = Mock(return_value=[])
        def hosts(request, **kwargs):
            return [{"media_device": {"device": "/dev/nvme0n1", "read_ops": 0},
                     "resource_accounting": {},
                     "cgroup": {"memory.max": str(1024 * 1024**2)}, "directory": "/tmp/cgroup"} for _ in range(owners + 1)]
        runtime.all_hosts = Mock(side_effect=hosts)
        runtime.observe_resource_interval = Mock(return_value={})
        identities = [controller.uuid.uuid4() for _ in range(5)]
        runtime.prepare_tide = Mock(return_value={"external_remote_config": {"live_nvme": {
            "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:12345678-1234-4234-8234-123456789abc",
            "host_id": list(controller.uuid.UUID("12345678-1234-4234-8234-123456789abc").bytes),
            "owner_identities": {str(i): {"host_id": list(identity.bytes),
                "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:" + str(identity)}
                for i, identity in enumerate(identities)}}}})
        runtime.stop_tide = Mock()
        admitted = {"dataset": {"keys": 2}, "phases": {"preload": True, "warmup_operations": 0,
            "aging_operations": 0, "measurement_operations": 1},
            "execution": {"concurrency": 1}}
        terminal = {"SubState": "exited", "ActiveState": "inactive", "Result": "success",
                    "ExecMainStatus": "0"}
        active = {"SubState": "running", "ActiveState": "active"}
        stopped = {"LoadState": "loaded", "ActiveState": "inactive", "MainPID": "0"}
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            directory = runtime.root / "cases" / job["case_id"]

            def run_command(argv, **kwargs):
                if argv[0] == "systemd-run":
                    result = directory / "result"
                    result.mkdir()
                    backend = {"configuration": {"database": "aa" * 16}}
                    controller.dump(result / "manifest.json", {"schema_version": 1,
                        "status": "completed", "backend_info": backend, "raw_samples_complete": True, "run": {}})
                    controller.dump(result / "summary.json", {"status": "completed", "backend": backend})
                    (result / "samples.csv").write_text(
                        "phase,operation,outcome,error_kind\nmeasurement,get,success,\n")
                    (result / "metrics.prom").write_text("")
                    evidence = directory / "read-evidence" / "read-evidence.json"
                    evidence.parent.mkdir()
                    evidence.write_text("{}")
                    (directory / "measurement.ready").touch()
                    (directory / "measurement.complete").touch()
                return ""

            counts = {"preload": 2, "warmup": 0, "aging": 0, "measurement": 1}
            with ExitStack() as stack:
                def mock(obj, name, **kwargs):
                    return stack.enter_context(patch.object(obj, name, **kwargs))
                if platform:
                    mock(controller, "platform_module", return_value=Mock())
                mock(controller, "live_nvme_preparation", return_value={
                    "addresses": ["10.0.0." + str(i + 2) for i in range(owners)],
                    "service": 4420})
                mock(controller.cloud_campaign, "make_run_config",
                     return_value={"backend": {"options": {}}, "limits": {"deadline_seconds": 30},
                                   "workload": {"batch_size": 1, "repetitions": 1,
                                                "manifest_sha256": "aa" * 32}})
                mock(controller.campaign, "admit_config", return_value=admitted)
                mock(controller.analyze, "verify_normalization")
                mock(controller.campaign, "verify_run_identity")
                mock(controller.campaign, "verify_timing_result", return_value=counts)
                for name in ("admit_wal_eviction_evidence", "admit_write_diagnostics",
                             "admit_read_diagnostics", "admit_valkey_diagnostics", "admit_write_timeline",
                             "admit_measurement_read_evidence"):
                    mock(controller.cloud_campaign, name, return_value=None)
                mock(controller, "command", side_effect=run_command)
                mock(controller, "unit_status", side_effect=[active, terminal, stopped] + [stopped] * 20)
                mock(controller, "snapshot", return_value={"cgroup": {"memory.max": str(1024 * 1024**2)}, "directory": "/tmp/cgroup"})
                mock(controller.resource_accounting, "interval", return_value={})
                mock(controller, "host_cpu_interval", return_value={})
                mock(controller.cloud_campaign, "qualify_live_nvme_route", return_value={"qualified": True})
                mock(controller.cloud_campaign, "admit_live_write_contract")
                mock(controller, "verify_counter_evidence")
                receipt = runtime.run_case(copy.deepcopy(job))
            self.assertEqual(receipt["status"], "completed", receipt.get("error"))
            controller.cloud_campaign.write_csv_report(
                runtime.root, [{"case_id": job["case_id"], "job": job, "status": "completed"}])
            with (runtime.root / "comparison.csv").open() as stream:
                row = next(iter(controller.cloud_campaign.csv.DictReader(stream)))
            self.assertEqual(row["status"], "completed")
            for column in ("coordinator_cache_bytes", "value_cache_size",
                           "placement_max_distance", "placement_instances"):
                self.assertIn(column, row)
            return receipt, row

    def test_native_twin_families_reach_completed(self):
        import fair_campaign
        import cloud_campaign
        document = fair_campaign.plan("cloud-fit")
        for window in document["windows"]:
            if window["spec"].get("owner_hosts", 0) != 0:
                continue
            spec = {key: value for key, value in window["spec"].items()
                    if key not in ("suite", "reservation_hours")}
            jobs = cloud_campaign.make_matrix(spec)
            families = {}
            for job in jobs:
                if job["backend"] != "native":
                    continue
                mix = job.get("mix", {})
                family = ("replay" if job.get("case_kind") == "mainnet_replay" else
                          "get_many" if mix.get("get_many") else "mixed"
                          if mix.get("put") and mix.get("read") else "put" if mix.get("put") else "read")
                families.setdefault(family, job)
            for family, job in families.items():
                with self.subTest(window=window["fleet"], family=family):
                    receipt, row = self.run_cell(spec, 0, job, platform=False, native=True)
                    if job.get("native_wal_sampling") and family == "put":
                        self.assertIsNotNone(receipt.get("native_wal_evidence"))

    def test_native_twin_setup_and_run_config(self):
        import fair_campaign
        import cloud_campaign
        document = fair_campaign.plan("cloud-fit")
        for window in document["windows"]:
            if window["spec"].get("owner_hosts", 0) != 0:
                continue
            spec = {key: value for key, value in window["spec"].items()
                    if key not in ("suite", "reservation_hours")}
            jobs = cloud_campaign.make_matrix(spec)
            with tempfile.TemporaryDirectory() as tmp:
                for job in jobs:
                    if job["backend"] != "native":
                        continue
                    with self.subTest(window=window["fleet"], case=job["case_id"]):
                        controller.admit_case_setup({}, job)
                        directory = Path(tmp) / job["case_id"]
                        directory.mkdir()
                        cloud_campaign.make_run_config(
                            job, directory, {}, spec["source_revision"] if "source_revision" in spec else "a" * 40,
                            spec["case_deadline_seconds"])

    def test_one_cell_per_family_in_every_distributed_window(self):
        import fair_campaign
        import cloud_campaign
        document = fair_campaign.plan("cloud-fit")
        for window in document["windows"]:
            if not window.get("launchable"):
                continue
            spec = {key: value for key, value in window["spec"].items()
                    if key not in ("suite", "reservation_hours")}
            jobs = cloud_campaign.make_matrix(spec)
            families = {}
            for job in jobs:
                if job["backend"] == "native":
                    continue
                if job.get("fair_role") == "pack_arm":
                    family = "pack"
                elif job.get("case_kind") == "mainnet_replay":
                    family = "replay"
                elif job.get("offered_ops_per_second") is not None:
                    family = "open-loop"
                elif job.get("batch_size", 1) > 1 and job.get("mix", {}).get("put_batch"):
                    family = "put_batch"
                elif job.get("mix", {}).get("get_many"):
                    family = "get_many"
                elif job.get("mix", {}).get("put") and job.get("mix", {}).get("read"):
                    family = "mixed"
                elif job.get("mix", {}).get("put"):
                    family = "put"
                else:
                    family = "read"
                families.setdefault(family, job)
            for family, job in families.items():
                if family == "replay":
                    # The distributed replay cgroup-memory sampler is
                    # guest-side owner_ftrace state (cloud_controller.py:6336-
                    # 6350, 6618-6640); the all_hosts mock bypasses that guest
                    # boundary. The native replay twin below exercises the
                    # replay run/evidence path without the GCP sampler.
                    continue
                with self.subTest(window=window["fleet"], family=family):
                    self.run_cell(spec, window["spec"]["owner_hosts"], job)


if __name__ == "__main__":
    unittest.main()
