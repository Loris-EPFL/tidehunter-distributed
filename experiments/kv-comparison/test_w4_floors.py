#!/usr/bin/env python3
"""W4 measurement tests: the E2a fio floor, the E8 owner sampler and their evidence."""
import base64
import hashlib
import json
import os
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock, patch

import analyze
import cloud_campaign
import cloud_controller as controller
import floors
import owner_ftrace
from test_cloud_controller import clients_fixture, config_fixture

GIB = 1024**3


def fio_job(controllers=1, queue_depth=32, case_id="t-floor-fio"):
    entries = [{"suffix": "floor-fio",
                "fio": {"location": "nvmeof_namespace", "block_bytes": 4096,
                        "queue_depth": queue_depth, "runtime_seconds": 10,
                        "direct": True, "pattern": "randread",
                        "controllers": controllers}}]
    return cloud_campaign.floor_cells(entries, prefix="t-",
                                      backend="tidehunter_nvme_rdma", owner_count=5)[0]


def fio_raw_bytes(queue_depth=32, ios=4096):
    return json.dumps({"jobs": [{
        "read": {"total_ios": ios, "io_bytes": ios * 4096, "runtime": 10000,
                 "clat_ns": {"percentile": {"50.000000": 10, "90.000000": 15,
                                            "99.000000": 20, "99.900000": 30},
                             "mean": 12}},
        "write": {"total_ios": 0}, "error": 0,
        "iodepth_level": {str(queue_depth): 100.0}, "elapsed": 10.0}]}).encode()


def export_receipt(controllers=1, image_bytes=4096 * 256, direct=False):
    exports, manifests = [], []
    policy = ({"target_cache": "direct_file_no_OS_pagecache",
               "target_cache_verified": True, "buffered_io": 0} if direct else
              {"target_cache": "buffered_file_page_cache",
               "target_cache_verified": True, "buffered_io": 1})
    for slot in range(controllers):
        manifest = {"version": 1,
                    "nqn": f"nqn.2026-12.org.tidehunter:fio-floor-test-{slot}",
                    "nsid": 1, "image_len": image_bytes, "block_size": 4096,
                    "export_uuid": list(uuid.UUID(int=slot).bytes)}
        raw = json.dumps(manifest, sort_keys=True).encode()
        exports.append({"manifest_path": f"/mnt/floors/case/export-{slot}/manifest.json",
                        "export_uuid": manifest["export_uuid"], "nqn": manifest["nqn"],
                        "nsid": 1, "image_len": image_bytes, "block_size": 4096})
        manifests.append({"name": f"export-{slot}",
                          "sha256": hashlib.sha256(raw).hexdigest(),
                          "base64": base64.b64encode(raw).decode("ascii")})
    return {"exports": exports, "manifests": manifests,
            "targets": {"version": 1, "kind": "campaign-target", "phase": "published",
                        "transport": "rdma", "export_root": "/mnt/floors/case",
                        "exports": [{"target_receipt": dict(policy)}
                                    for _ in range(controllers)]},
            "image_bytes": image_bytes}


def connect_receipt(controllers=1, direct=False):
    target = "kernel_direct" if direct else "kernel"
    return {"phase": "connected", "transport": "rdma",
            "bindings": [{"export_uuid": list(uuid.UUID(int=index).bytes),
                          "namespace_path": f"/dev/nvme{index}n1",
                          "transport": "rdma", "target": target}
                         for index in range(controllers)]}


class FakeOS:
    """Redirects /dev opens to a scratch file so the replay never needs a device."""

    O_RDONLY = os.O_RDONLY
    O_NOFOLLOW = os.O_NOFOLLOW
    O_CLOEXEC = os.O_CLOEXEC

    def __init__(self, redirect):
        self.redirect = redirect

    def open(self, path, flags, *args, **kwargs):
        if isinstance(path, str) and path.startswith("/dev/"):
            path = self.redirect
        return os.open(path, flags, *args, **kwargs)

    fstat = staticmethod(os.fstat)
    close = staticmethod(os.close)
    major = staticmethod(os.major)
    minor = staticmethod(os.minor)


class FloorSchemaTests(unittest.TestCase):
    def test_fio_floor_admits_the_new_dimensions(self):
        cloud_campaign.validate_floor_job(fio_job(controllers=4, queue_depth=32))
        cloud_campaign.validate_floor_job(fio_job(queue_depth=4))
        for bad in ({**fio_job(), "fio": {**fio_job()["fio"], "queue_depth": 8}},
                    {**fio_job(), "fio": {**fio_job()["fio"], "controllers": 5}},
                    {**fio_job(), "fio": {**fio_job()["fio"], "controllers": 0}},
                    {**fio_job(controllers=2),
                     "fio": {**fio_job(controllers=2)["fio"], "location": "local_file"}}):
            with self.subTest(fio=bad["fio"]), self.assertRaises(ValueError):
                cloud_campaign.validate_floor_job(bad)

    def test_fio_read_command_admits_the_new_depths(self):
        for depth in (1, 4, 16, 32):
            argv = controller.fio_read_command("/usr/bin/fio", "/dev/nvme0n1",
                                               {"location": "nvmeof_namespace",
                                                "block_bytes": 4096, "queue_depth": depth,
                                                "runtime_seconds": 10, "direct": True,
                                                "pattern": "randread"},
                                               4096 * 1024)
            self.assertIn(f"--iodepth={depth}", argv)
        with self.assertRaises(ValueError):
            controller.fio_read_command("/usr/bin/fio", "/dev/nvme0n1",
                                        {"location": "nvmeof_namespace", "block_bytes": 4096,
                                         "queue_depth": 8, "runtime_seconds": 10,
                                         "direct": True, "pattern": "randread"},
                                        4096 * 1024)

    def test_net_floor_bandwidth_schema(self):
        net = {"tool": "ib_read_bw", "mode": "polled", "interface": "rdma0",
               "provider": None, "endpoint": None, "sizes": [4096], "iterations": 100,
               "warmup": 0, "peer_index": 0, "qps": 4}
        job = {"case_id": "t-floor-bw", "case_kind": "net_floor", "backend": "x",
               "profile": "floor", "cohort": "floors", "value_size": 4096, "repeat": 0,
               "owner_count": 5, "net": net}
        cloud_campaign.validate_floor_job(job)
        without_qps = {**job, "net": {key: value for key, value in net.items() if key != "qps"}}
        with self.assertRaises(ValueError):
            cloud_campaign.validate_floor_job(without_qps)
        lat = {"tool": "ib_read_lat", **{key: value for key, value in net.items()
                                         if key != "tool"}}
        lat_job = {**job, "net": lat}
        with self.assertRaises(ValueError):
            cloud_campaign.validate_floor_job(lat_job)
        bad_qps = {**job, "net": {**net, "qps": 0}}
        with self.assertRaises(ValueError):
            cloud_campaign.validate_floor_job(bad_qps)

    def test_perftest_bandwidth_argv_and_parser(self):
        net = {"tool": "ib_send_bw", "mode": "polled", "interface": "rdma0",
               "provider": None, "endpoint": None, "sizes": [4096], "iterations": 100,
               "warmup": 0, "peer_index": 0, "qps": 4}
        server = floors.server_argv(net, 4096, 18700, "10.0.0.2", None)
        self.assertIn("-q", server)
        self.assertEqual(server[server.index("-q") + 1], "4")
        client = floors.client_argv(net, 4096, 18700, "10.0.0.1", "10.0.0.2", None)
        self.assertEqual(client[-1], "10.0.0.2")
        lat = {**net, "tool": "ib_send_lat"}
        lat.pop("qps")
        self.assertNotIn("-q", floors.server_argv(lat, 4096, 18700, "10.0.0.2", None))
        table = ("----------------------------------------------------------------------------\n"
                 "#bytes     #iterations    BW peak[MB/sec]    BW average[MB/sec]   MsgRate[Mps]\n"
                 "----------------------------------------------------------------------------\n"
                 "4096       100            12345.67           12345.67             3.141592\n")
        parsed = floors.parse_perftest_bw(table, 4096, 100, qps=4)
        self.assertEqual(parsed["average_mbps"], 12345.67)
        self.assertEqual(parsed["iterations_observed"], 100)
        aggregate = table.replace("100            ", "400            ")
        self.assertEqual(floors.parse_perftest_bw(aggregate, 4096, 100, qps=4)["iterations_observed"], 400)
        with self.assertRaises(ValueError):
            floors.parse_perftest_bw("no table here", 4096, 100)

    def test_floor_image_sizing(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(controller.floor_image_bytes(tmp, 1),
                             min(2 * GIB, 8 * GIB) // 4096 * 4096)
            (Path(tmp) / "host-setup.json").write_text(json.dumps(
                {"page_cache_bytes": 3 * GIB + 512 * 1024**2}))
            self.assertEqual(controller.floor_image_bytes(tmp, 4),
                             (3 * GIB + 512 * 1024**2) // 4 // 4096 * 4096)
            (Path(tmp) / "host-setup.json").write_text(json.dumps({"page_cache_bytes": None}))
            self.assertEqual(controller.floor_image_bytes(tmp, 2), min(2 * GIB, 4 * GIB) // 4096 * 4096)
            image = Path(tmp) / "image.wal"
            controller.write_floor_image(image, 8192)
            self.assertEqual(image.stat().st_size, 8192)
            self.assertEqual(image.read_bytes(), bytes([0xA5]) * 8192)


class FioLiveFloorReplayTests(unittest.TestCase):
    """The E2a acceptance: a live fio floor replays offline without KeyError."""

    def test_direct_fio_floor_export_uses_kernel_direct_without_preheat(self):
        config = config_fixture()
        config["spec"]["mode"] = "focused"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config["fleet"]["data_root"] = str(root)
            job = {"case_kind": "fio_floor", "case_id": "floor-direct",
                   "backend": "tidehunter_nvme_rdma", "profile": "floor",
                   "cohort": "floors", "repeat": 0, "value_size": 4096,
                   "owner_count": 1, "nvmeof_route": "live",
                   "target_io": "direct", "device_counters": True,
                   "fio": {"location": "nvmeof_namespace", "block_bytes": 4096,
                           "queue_depth": 4, "runtime_seconds": 10,
                           "direct": True, "pattern": "randread",
                           "controllers": 1}}
            cloud_campaign.validate_floor_job(job)
            request = {"index": 0, "action": "nvmeof_floor_export",
                       "case_id": "floor-direct", "job": job, "quiescent": True,
                       "timeout": 60, "address": "10.0.0.2"}
            calls = []

            def write_image(path, size, **kwargs):
                calls.append((Path(path), size, kwargs))

            with patch.object(controller, "verify_local_identity",
                              return_value={"instanceId": "i-1"}), \
                    patch.object(controller, "guarded",
                                 side_effect=lambda path, root, **kw: Path(path)), \
                    patch.object(controller, "write_floor_image",
                                 side_effect=write_image), \
                    patch.object(controller, "command",
                                 return_value=json.dumps({"phase": "published"})) as command:
                result = controller.guest_operation(config, request, {})
            argv = command.call_args[0][0]
            self.assertEqual(argv[argv.index("--target-kind") + 1], "kernel_direct")
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][2], {"preheat": False})
            self.assertEqual(result["targets"], {"phase": "published"})

    def replay(self, job, controllers, scratch, direct=False):
        config = config_fixture()
        config["spec"].update(mode="standard-with-live-nvmeof")
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.root = Path(scratch)
        runtime.select_monitoring = Mock()
        runtime.finish_monitoring = Mock()
        runtime.guard = Mock()
        runtime.stop_tide = Mock()
        runtime.remaining = Mock(return_value=600)
        runtime.run_fio_live_nvme = Mock(wraps=runtime.run_fio_live_nvme)
        requests = []

        def request(index, request_body, **kwargs):
            requests.append((index, request_body))
            if request_body["action"] == "nvmeof_floor_export":
                return export_receipt(controllers, direct=direct)
            if request_body["action"] == "case_telemetry":
                return {"diskstats_nvme": [
                    "259 0 nvme0n1 10 0 20 300 11 0 40 500 600 700"]}
            return {"cleaned": True, "case_id": job["case_id"]}

        runtime.request = Mock(side_effect=request)

        def command(argv, **kwargs):
            self.assertIn("host-connect", argv)
            return json.dumps(connect_receipt(controllers, direct=direct))

        scratch_file = Path(scratch) / "scratch.bin"
        scratch_file.write_bytes(b"x" * 64)
        with patch.object(controller, "command", side_effect=command), \
                patch.object(controller.shutil, "which", return_value="/usr/bin/fio"), \
                patch.object(controller, "run_readonly_fio",
                             return_value=(fio_raw_bytes(job["fio"]["queue_depth"]),
                                           {"read_only": True, "direct": True})), \
                patch.object(controller, "os", FakeOS(str(scratch_file))):
            receipt = runtime.run_fio_case(job)
        return receipt, requests

    def test_live_fio_floor_completes_without_a_sealed_dataset(self):
        job = fio_job(controllers=1, queue_depth=32)
        self.assertNotIn("sealed_dataset", job)
        with tempfile.TemporaryDirectory() as tmp:
            receipt, requests = self.replay(job, 1, tmp)
            self.assertEqual(receipt["status"], "completed", receipt.get("error"))
            actions = [body["action"] for _, body in requests]
            self.assertEqual(actions, ["nvmeof_floor_export", "nvmeof_floor_cleanup"])
            self.assertEqual(requests[1][1]["proof"], None)
            case_dir = Path(tmp) / "cases" / job["case_id"]
            evidence = json.loads((case_dir / "fio_result.json").read_text())
            self.assertEqual(evidence["schema_version"], 1)
            self.assertEqual(evidence["requested_depth"], 32)
            self.assertEqual(evidence["effective_depth"], 32)
            self.assertTrue((case_dir / "fio_raw.json").is_file())
            command = json.loads((case_dir / "fio_command.json").read_text())
            self.assertIn("--iodepth=32", command)
            analyze.admit_focused_artifacts(case_dir, job, receipt, completed=True)

    def test_multi_controller_floor_records_one_point_per_controller(self):
        job = fio_job(controllers=2, queue_depth=32)
        with tempfile.TemporaryDirectory() as tmp:
            receipt, requests = self.replay(job, 2, tmp)
            self.assertEqual(receipt["status"], "completed", receipt.get("error"))
            case_dir = Path(tmp) / "cases" / job["case_id"]
            evidence = json.loads((case_dir / "fio_result.json").read_text())
            self.assertEqual(evidence["schema_version"], 2)
            self.assertEqual(evidence["controllers"], 2)
            self.assertEqual([point["controller_index"] for point in evidence["points"]], [0, 1])
            self.assertTrue((case_dir / "fio_raw-0.json").is_file())
            self.assertTrue((case_dir / "fio_raw-1.json").is_file())
            commands = json.loads((case_dir / "fio_command.json").read_text())
            self.assertEqual(len(commands), 2)
            analyze.admit_focused_artifacts(case_dir, job, receipt, completed=True)

    def test_direct_remote_floor_records_buffered_io_zero_and_counters(self):
        job = fio_job(controllers=1, queue_depth=4)
        job["target_io"] = "direct"
        job["device_counters"] = True
        cloud_campaign.validate_floor_job(job)
        with tempfile.TemporaryDirectory() as tmp:
            receipt, requests = self.replay(job, 1, tmp, direct=True)
            self.assertEqual(receipt["status"], "completed", receipt.get("error"))
            case_dir = Path(tmp) / "cases" / job["case_id"]
            evidence = json.loads((case_dir / "fio_result.json").read_text())
            self.assertEqual(evidence["target_buffered_io"], 0)
            self.assertTrue((case_dir / "device_counters.json").is_file())
            admitted = analyze.admit_focused_artifacts(
                case_dir, job, receipt, completed=True)
            self.assertTrue(admitted["fio_result"]["qualification"]["qualified"])
            self.assertTrue(admitted["device_counters"]["before"])
            actions = [body["action"] for _, body in requests]
            self.assertEqual(actions[0], "case_telemetry")
            self.assertIn("nvmeof_floor_export", actions)
            self.assertEqual(actions[-1], "case_telemetry")

    def test_direct_target_is_refused_on_a_local_file_floor(self):
        job = fio_job()
        job["fio"]["location"] = "local_file"
        job["target_io"] = "direct"
        with self.assertRaises(ValueError):
            cloud_campaign.validate_floor_job(job)
        job = fio_job()
        job["target_io"] = "other"
        with self.assertRaises(ValueError):
            cloud_campaign.validate_floor_job(job)

    def test_floor_target_policy_requires_direct_readback(self):
        job = fio_job()
        job["target_io"] = "direct"
        self.assertEqual(controller.floor_target_policy(
            job, export_receipt(direct=True)), 0)
        with self.assertRaises(controller.SafetyError):
            controller.floor_target_policy(job, export_receipt(direct=False))
        buffered = fio_job()
        self.assertEqual(controller.floor_target_policy(
            buffered, export_receipt(direct=False)), 1)

    def test_a_sealed_fio_job_still_routes_to_the_sealed_path(self):
        job = {**fio_job(), "sealed_dataset": {"source_id": "s", "data_id": "d"},
               "nvmeof_route": "sealed_read"}
        config = config_fixture()
        config["spec"].update(mode="standard-with-live-nvmeof")
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.run_fio_live_nvme = Mock()
        runtime.prepared_tide_options = Mock(
            side_effect=controller.SafetyError("sealed path taken"))
        with tempfile.TemporaryDirectory() as tmp:
            runtime.root = Path(tmp)
            with self.assertRaisesRegex(controller.SafetyError, "sealed path taken"):
                runtime.run_fio_case(job)
        runtime.run_fio_live_nvme.assert_not_called()


class OwnerSamplerTests(unittest.TestCase):
    def test_snapshot_reads_the_bounded_proc_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp)
            (proc / "diskstats").write_text(
                " 259   0 nvme0n1 10 0 20 300 11 0 40 500 600 700\n"
                " 259   1 nvme0n1p1 1 0 2 30 1 0 4 50 60 70\n"
                "   8       0 sda 1 0 2 30 1 0 4 50 60 70\n")
            (proc / "vmstat").write_text(
                "workingset_refault_file 1234\npgmajfault 7\nnr_inactive_file 89\n"
                "nr_active_file 90\nnr_file_pages 91\nother_counter 5\n")
            (proc / "meminfo").write_text(
                "MemTotal:       100000 kB\nCached:  50000 kB\nMemAvailable:  60000 kB\n"
                "Dirty: 100 kB\n")
            snapshot = owner_ftrace.owner_cache_snapshot(proc=proc)
            self.assertEqual(len(snapshot["diskstats_nvme"]), 2)
            self.assertEqual(snapshot["vmstat"], {"workingset_refault_file": 1234,
                                                  "pgmajfault": 7, "nr_inactive_file": 89,
                                                  "nr_active_file": 90, "nr_file_pages": 91})
            self.assertEqual(snapshot["meminfo"], {"Cached": 50000, "MemAvailable": 60000})

    def test_start_and_stop_round_trip_one_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            started = owner_ftrace.start_cache(tmp, 30)
            self.assertIn("directory", started, started)
            time.sleep(2.2)
            artifact = owner_ftrace.stop_cache(started)
            time.sleep(0.5)  # let the sampler process exit before the run ends
            self.assertIs(artifact["available"], True, artifact.get("reason"))
            self.assertGreaterEqual(len(artifact["samples"]), 1)
            sample = artifact["samples"][0]
            self.assertIn("diskstats_nvme", sample)
            self.assertEqual(set(sample["vmstat"]),
                             set(owner_ftrace.OWNER_CACHE_VMSTAT_KEYS))
            self.assertEqual(set(sample["meminfo"]),
                             set(owner_ftrace.OWNER_CACHE_MEMINFO_KEYS))

    def test_guest_gates_refuse_bad_sampler_requests(self):
        config = config_fixture()
        config["spec"].update(mode="standard-with-live-nvmeof")
        clients = clients_fixture(config)
        base = {"index": 0, "action": "owner_sampler_start", "case_id": "case",
                "duration_seconds": 60}
        for bad in ({**base, "index": -1}, {**base, "duration_seconds": 0},
                    {**base, "duration_seconds": 7201}, {**base, "case_id": "bad id"},
                    {key: value for key, value in base.items() if key != "duration_seconds"}):
            with self.subTest(request=bad), \
                    patch.object(controller, "guarded", side_effect=lambda p, *a, **kw: Path(p)), \
                    patch.object(controller, "verify_local_identity", return_value={}):
                with self.assertRaises(controller.SafetyError):
                    controller.guest_operation(config, bad, clients)

    def test_controller_fan_out_covers_every_owner(self):
        config = config_fixture()
        runtime = controller.Controller(config, clients_fixture(config))
        runtime.request = Mock(side_effect=[{"directory": "/a"}, {"directory": "/b"}])
        rows = runtime.owner_sampler("start", {"case_id": "case"}, 2, 60)
        self.assertEqual([row["index"] for row in rows], [0, 1])
        runtime.request = Mock(side_effect=RuntimeError("unreachable"))
        rows = runtime.owner_sampler("stop", {"case_id": "case"}, 1)
        self.assertIs(rows[0]["available"], False)


class AnalysisValidationTests(unittest.TestCase):
    def point(self, index):
        return {"controller_index": index, "device_identity": "0:0",
                "namespace_uuid": str(uuid.UUID(int=index)), "effective_depth": 32,
                "actual_direct": True, "read_only": True, "elapsed_seconds": 10.0,
                "read_bytes": 4096 * 100, "read_ios": 4096, "errors": 0,
                "latency_ns": {"p50": 10.0, "p99": 20.0, "p999": 30.0},
                "latency_buckets": [], "fio_sha256": hashlib.sha256(b"raw").hexdigest(),
                "raw_fio_path": f"fio_raw-{index}.json", "region_bytes": 4096 * 256,
                "write_ios": 0, "opened_read_only": True, "quiescent": True,
                "target_buffered_io": 1}

    def test_fio_v2_document_validates(self):
        job = fio_job(controllers=2, queue_depth=32)
        document = {"schema_version": 2, "case_id": job["case_id"],
                    "location": "nvmeof_namespace", "controllers": 2,
                    "queue_depth": 32, "block_bytes": 4096,
                    "points": [self.point(0), self.point(1)]}
        analyze._validate_focused_artifact("fio_result", document, job, {})
        for bad in ({**document, "controllers": 3},
                    {**document, "points": [self.point(0)]},
                    {**document, "points": [self.point(1), self.point(0)]},
                    {**document, "queue_depth": 4},
                    {**document, "points": [{**self.point(0), "write_ios": 1}, self.point(1)]}):
            with self.subTest(document=bad), self.assertRaises(ValueError):
                analyze._validate_focused_artifact("fio_result", bad, job, {})

    def test_net_floor_bandwidth_run_validates(self):
        net = {"tool": "ib_read_bw", "mode": "polled", "interface": "rdma0",
               "provider": None, "endpoint": None, "sizes": [4096], "iterations": 100,
               "warmup": 0, "peer_index": 0, "qps": 1}
        job = {"case_id": "t-floor-bw", "case_kind": "net_floor", "net": net}
        raw_client = "client-output"
        run = {"size_bytes": 4096, "iterations": 100, "status": "completed",
               "argv_client": ["ib_read_bw"], "argv_server": ["ib_read_bw"],
               "latency_semantics": "round_trip",
               "latency_us": dict.fromkeys(floors.LATENCY_FIELDS), "setsockopt": None,
               "raw_client_output": raw_client, "raw_server_output": "",
               "raw_sha256": hashlib.sha256(raw_client.encode()).hexdigest(),
               "error": None, "qps": 1,
               "bandwidth": {"peak_mbps": 100.0, "average_mbps": 99.0,
                             "msgrate_mps": 0.5, "iterations_observed": 100}}
        data = {"schema_version": 1, "case_id": job["case_id"], "tool": net["tool"],
                "mode": net["mode"], "interface": net["interface"], "provider": None,
                "endpoint": None, "client_host": 0, "server_host": 1,
                "client_address": "10.0.0.1", "server_address": "10.0.0.2",
                "device": "irdma0", "build": None, "runs": [run]}
        analyze._validate_focused_artifact("net_floor_result", data, job, {})
        without = {key: value for key, value in run.items() if key not in ("qps", "bandwidth")}
        broken = {**data, "runs": [without]}
        with self.assertRaises(ValueError):
            analyze._validate_focused_artifact("net_floor_result", broken, job, {})
        bad_bandwidth = {**data, "runs": [{**run, "bandwidth": {
            "peak_mbps": -1.0, "average_mbps": 99.0, "msgrate_mps": 0.5,
            "iterations_observed": 100}}]}
        with self.assertRaises(ValueError):
            analyze._validate_focused_artifact("net_floor_result", bad_bandwidth, job, {})


if __name__ == "__main__":
    unittest.main()
