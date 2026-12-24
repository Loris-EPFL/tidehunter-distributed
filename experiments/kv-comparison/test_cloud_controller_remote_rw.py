import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import cloud_controller as controller


class CompactReadLifecycleTests(unittest.TestCase):

    def test_live_anchor_preparation_receipt_and_emitted_transport_match(self):
        from test_cloud_controller import config_fixture
        for selection in ("nvmeof_reads_geometry", "nvmeof_reads_geometry_rest", "valkey_rdma_reads"):
            jobs = [job for job in controller.cloud_campaign.make_focused_matrix(selection)
                    if job.get("nvmeof_route") == "live"]
            for job in jobs:
                with self.subTest(selection=selection, case=job["case_id"]), tempfile.TemporaryDirectory() as tmp:
                    config = config_fixture()
                    # The reviewed cells reserve up to 6 GiB of read cache, so
                    # they need the reviewed 16 GiB coordinator host.
                    config["fleet"]["client_memory_mib"] = 16384
                    config["spec"].update(mode="focused", selection=selection,
                                          backends=["native", "tidehunter_nvme_rdma"])
                    runtime = controller.Controller.__new__(controller.Controller)
                    runtime.config = config
                    runtime.remaining = lambda: 600
                    with patch.object(controller, "command", side_effect=RuntimeError("preparation captured")), \
                         patch.object(controller, "environment", return_value={}):
                        with self.assertRaisesRegex(RuntimeError, "preparation captured"):
                            runtime.prepare_tide(job, Path(tmp))
                    prep = json.loads((Path(tmp) / "prepare-input.json").read_text())
                    emitted = controller.cloud_campaign.make_run_config(job, tmp, {}, "a" * 40)
                    transport = emitted["backend"]["options"]["transport"]
                    # run_case adds this exact record to the case receipt.
                    receipt = controller.owner_control_settings(job)
                    self.assertEqual(prep["transport"], transport)
                    self.assertEqual(receipt["owner_transport"], transport)
                    self.assertEqual(receipt["owner_transport_security_label"], "mutual_tls")
                    self.assertEqual(transport, {"kind": "tcp"})
                    self.assertNotIn("read_lanes", prep)
                    self.assertNotIn("pin_read_lanes", prep)
                    self.assertNotIn("inline_reads", prep.get("live_nvmeof", {}))
                    self.assertNotIn("owner_read_workers", prep)

    def test_cache_coordinator_allowance_is_independent_of_owner_allowance(self):
        # A declared coordinator allowance rides with any live read job.
        jobs = [dict(job, coordinator_read_memory_allowance_bytes=2048 * 1024**2)
                for job in controller.cloud_campaign.make_focused_matrix("nvmeof_reads_geometry")[:2]]
        self.assertEqual(len(jobs), 2)
        for job in jobs:
            self.assertNotIn("owner_read_memory_allowance_bytes", job)
            evidence = {"schema_version": 1, "backend": "tidehunter_live_nvmeof",
                        "coordinator": {"read_rpc_count": 0, "cache": {"budget_bytes": job["coordinator_cache_bytes"]}},
                        "owner_read_configuration": [{"partition": 0, "read_memory_allowance_bytes": 512 * 1024**2}],
                        "effective_configuration": {"coordinator": {
                            "read_memory_allowance_bytes": job["coordinator_read_memory_allowance_bytes"]}}}
            self.assertEqual(controller.verify_counter_evidence(job, evidence), evidence)
            evidence["effective_configuration"]["coordinator"]["read_memory_allowance_bytes"] -= 1
            with self.assertRaisesRegex(controller.SafetyError, "coordinator read allowance"):
                controller.verify_counter_evidence(job, evidence)
    def test_cache_coordinator_allowance_bounds(self):
        from test_cloud_controller import config_fixture
        runtime = controller.Controller.__new__(controller.Controller)
        runtime.config = config_fixture()
        runtime.config["spec"].update(mode="focused", selection="nvmeof_reads_geometry",
                                      backends=["native", "tidehunter_nvme_rdma"])
        job = dict(controller.cloud_campaign.make_focused_matrix("nvmeof_reads_geometry")[0],
                   coordinator_read_memory_allowance_bytes=2048 * 1024**2)
        for value in (True, 512 * 1024**2 - 1, 16 * 1024**3 + 1):
            with self.subTest(value=value), self.assertRaisesRegex(controller.SafetyError, "512 MiB"):
                runtime.prepare_tide(dict(job, coordinator_read_memory_allowance_bytes=value), Path("/tmp"))


    def test_live_request_bound_preparation(self):
        from test_cloud_controller import config_fixture
        config = config_fixture()
        config["spec"].update(mode="focused", selection="nvmeof_reads_geometry")
        config["spec"]["backends"] = ["native", "tidehunter_nvme_rdma"]
        jobs = controller.cloud_campaign.make_focused_matrix("nvmeof_reads_geometry")
        prep = controller.live_nvme_preparation(config, jobs[0]["case_id"], "rdma")
        self.assertEqual(prep["max_inflight_requests"], 128)
        self.assertEqual(prep["max_inflight_bytes"], 64 * 1024**2)
        for value in (0, 1025, True, None):
            with patch.object(controller.cloud_campaign, "make_focused_matrix",
                              return_value=[dict(jobs[0], live_max_inflight_requests=value)]):
                with self.assertRaises(controller.SafetyError):
                    controller.live_nvme_preparation(config, jobs[0]["case_id"], "rdma")

    def test_cold_device_ratio_requires_nine_reads_per_ten_calls(self):
        before = [{'owner_index': 0, 'major': 259, 'minor': 1, 'read_ops': 10,
                   'read_sectors': 0, 'write_ops': 0, 'write_sectors': 0}]
        after = [{**before[0], 'read_ops': 18}]
        result = controller.qualify_media_evidence(
            'case', {'expected': 'cold', 'history': 'normal'}, before, after, 10, True)
        self.assertEqual(result['status'], 'unqualified')
        self.assertIn('cold_read_ratio_below_threshold', result['reason_codes'])
