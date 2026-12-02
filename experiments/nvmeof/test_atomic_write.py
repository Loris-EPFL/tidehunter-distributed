import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import atomic_write as aw

FIXTURES = Path(__file__).parent / "fixtures"


def load(name):
    return json.loads((FIXTURES / name).read_text())


def make_block(root, name, lba=512, physical=512, atomic=512, boundary=0):
    queue = Path(root) / name / "queue"
    queue.mkdir(parents=True)
    values = {
        "logical_block_size": lba,
        "physical_block_size": physical,
        "atomic_write_max_bytes": atomic,
        "atomic_write_unit_min_bytes": atomic,
        "atomic_write_unit_max_bytes": atomic,
        "atomic_write_boundary_bytes": boundary,
    }
    for key, value in values.items():
        (queue / key).write_text(f"{value}\n")


def make_configfs(root, nqn="nqn.2026-01.example:test", nsid="1",
                  device_path="/var/lib/tidehunter/wal.img", buffered=1,
                  port=True):
    subsystem = Path(root) / "subsystems" / nqn
    namespace = subsystem / "namespaces" / nsid
    namespace.mkdir(parents=True)
    (namespace / "device_path").write_text(device_path + "\n")
    (namespace / "buffered_io").write_text(f"{buffered}\n")
    (namespace / "enable").write_text("1\n")
    if port:
        linked = Path(root) / "ports" / "1" / "subsystems"
        linked.mkdir(parents=True)
        os.symlink(subsystem, linked / nqn)
        (Path(root) / "ports" / "1" / "addr_trtype").write_text("tcp\n")
        (Path(root) / "ports" / "1" / "addr_traddr").write_text("192.0.2.10\n")
        (Path(root) / "ports" / "1" / "addr_trsvcid").write_text("4420\n")


class CapturedDeviceTests(unittest.TestCase):
    def check_capture(self, ctrl, ns):
        target = aw.offline_target(FIXTURES / ctrl, FIXTURES / ns, "capture")
        self.assertEqual(target["source"], "captured JSON")
        self.assertEqual(target["lba_bytes"], 512)
        self.assertEqual(target["effective"]["awupf_blocks"], 1)
        self.assertEqual(target["effective"]["power_fail_bytes"], 512)
        self.assertEqual(target["effective"]["power_fail_source"], "AWUPF")
        self.assertEqual(target["r1"]["512"]["verdict"], "PASS")
        self.assertEqual(target["r1"]["4096"]["verdict"], "FAIL")
        self.assertIn("2.1.4.3", target["r1"]["4096"]["basis"])
        return target

    def test_samsung_pm9a1_capture(self):
        target = self.check_capture("id-ctrl-samsung-pm9a1.json",
                                    "id-ns-samsung-pm9a1.json")
        self.assertEqual(target["identify"]["awun"], 1023)
        self.assertEqual(target["identify"]["awupf"], 0)
        self.assertFalse(target["identify"]["nsabp"])

    def test_micron_p510_capture(self):
        target = self.check_capture("id-ctrl-micron-p510.json",
                                    "id-ns-micron-p510.json")
        self.assertEqual(target["identify"]["awun"], 255)
        self.assertEqual(target["identify"]["awupf"], 0)

    def test_synthetic_four_kib_unit_passes_both(self):
        target = aw.offline_target(FIXTURES / "synthetic-awupf8-id-ctrl.json",
                                   FIXTURES / "synthetic-awupf8-id-ns.json",
                                   "synthetic")
        self.assertEqual(target["effective"]["awupf_blocks"], 8)
        self.assertEqual(target["effective"]["power_fail_bytes"], 4096)
        self.assertEqual(target["r1"]["4096"]["verdict"], "PASS")

    def test_four_kib_lba_with_one_block_unit(self):
        target = aw.offline_target(FIXTURES / "synthetic-awupf8-id-ctrl.json",
                                   FIXTURES / "synthetic-4k-lba-id-ns.json",
                                   "4k-lba")
        self.assertEqual(target["lba_bytes"], 4096)
        self.assertEqual(target["effective"]["power_fail_bytes"], 32768)
        self.assertEqual(target["r1"]["512"]["verdict"], "PASS")
        self.assertEqual(target["r1"]["4096"]["verdict"], "PASS")


class EncodingTests(unittest.TestCase):
    def test_zero_based_controller_field(self):
        facts = aw.atomic_facts({"awupf": 7, "awun": 15}, {"nsfeat": 0}, 512)
        self.assertEqual(facts["awupf_blocks"], 8)
        self.assertEqual(facts["power_fail_bytes"], 4096)
        self.assertEqual(facts["awun_blocks"], 16)

    def test_namespace_override_with_zero_based_value(self):
        facts = aw.atomic_facts({"awupf": 0}, {"nsfeat": 2, "nawupf": 7}, 512)
        self.assertEqual(facts["awupf_blocks"], 8)
        self.assertEqual(facts["power_fail_source"], "NAWUPF")
        self.assertEqual(facts["power_fail_bytes"], 4096)

    def test_namespace_zero_means_use_controller_field(self):
        facts = aw.atomic_facts({"awupf": 7}, {"nsfeat": 2, "nawupf": 0}, 512)
        self.assertEqual(facts["awupf_blocks"], 8)
        self.assertEqual(facts["power_fail_source"], "AWUPF (NAWUPF=0)")

    def test_nsabp_clear_makes_namespace_fields_reserved(self):
        facts = aw.atomic_facts({"awupf": 0}, {"nsfeat": 0, "nawupf": 7}, 512)
        self.assertFalse(facts["nsabp"])
        self.assertIsNone(facts["nawupf"])
        self.assertEqual(facts["awupf_blocks"], 1)

    def test_lba_format_selection_uses_flbas_index(self):
        namespace = {"flbas": 1, "lbafs": [{"ds": 9}, {"ds": 12}]}
        self.assertEqual(aw.active_lba_bytes(namespace), 4096)
        self.assertEqual(aw.active_lba_bytes({"lbaf": [{"ds": 9}]}), 512)
        self.assertIsNone(aw.active_lba_bytes({"flbas": 1, "lbafs": []}))

    def test_boundary_smaller_than_page_fails(self):
        facts = aw.atomic_facts({"awupf": 7},
                                {"nsfeat": 2, "nawupf": 0, "nabspf": 3, "nabo": 0},
                                512)
        verdicts = aw.classify(facts["power_fail_bytes"], 512,
                               facts["boundary_bytes"],
                               facts["boundary_offset_bytes"])
        self.assertEqual(facts["boundary_bytes"], 2048)
        self.assertEqual(verdicts["512"]["verdict"], "PASS")
        self.assertEqual(verdicts["4096"]["verdict"], "FAIL")
        self.assertIn("boundary", verdicts["4096"]["basis"])

    def test_boundary_offset_that_breaks_alignment_fails(self):
        verdicts = aw.classify(4096, 512, 4096, 256)
        self.assertEqual(verdicts["512"]["verdict"], "FAIL")
        self.assertEqual(verdicts["4096"]["verdict"], "FAIL")


class MissingDataTests(unittest.TestCase):
    def test_missing_identify_reports_unknown_not_pass(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_block(tmp, "nvme9n1", lba=512, atomic=512)
            target = aw.local_target("/dev/nvme9n1", {}, None,
                                     "permission denied", sys_block_root=tmp)
        self.assertEqual(target["lba_bytes"], 512)
        self.assertEqual(target["source"], "sysfs queue limits")
        self.assertEqual(target["identify"]["awupf"], None)
        self.assertEqual(target["r1"]["512"]["verdict"], "UNKNOWN")
        self.assertEqual(target["r1"]["4096"]["verdict"], "UNKNOWN")
        self.assertEqual(target["identify_error"], "permission denied")

    def test_live_permission_denied_uses_sysfs(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_block(tmp, "nvme9n1", lba=512, atomic=512)
            with mock.patch.object(aw, "nvme_json",
                                   side_effect=RuntimeError("Permission denied")):
                targets = aw.collect_local(["/dev/nvme9n1"], sys_block_root=tmp)
        self.assertEqual(len(targets), 1)
        self.assertEqual(targets[0]["source"], "sysfs queue limits")
        self.assertIn("Permission denied", targets[0]["identify_error"])
        self.assertEqual(targets[0]["r1"]["512"]["verdict"], "UNKNOWN")


class NvmetTests(unittest.TestCase):
    def test_file_backed_export_depends_on_backing(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_configfs(tmp, buffered=1)
            exports = aw.scan_nvmet(tmp, host_lookup=False)
        self.assertEqual(len(exports), 1)
        export = exports[0]
        self.assertEqual(export["backing"]["kind"], "file")
        self.assertTrue(export["buffered_io"])
        self.assertEqual(export["ports"][0]["trtype"], "tcp")
        self.assertEqual(export["r1"]["512"]["verdict"], "UNKNOWN")
        self.assertEqual(export["r1"]["4096"]["verdict"], "UNKNOWN")
        self.assertIn("page cache", export["r1"]["512"]["basis"])

    def test_loop_backed_export_is_unknown(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_configfs(tmp, device_path="/dev/loop7", buffered=0)
            loop_dir = Path(tmp) / "loop7" / "loop"
            loop_dir.mkdir(parents=True)
            (loop_dir / "backing_file").write_text("/var/lib/wal.img\n")
            (loop_dir / "direct_io").write_text("0\n")
            make_block(tmp, "loop7", atomic=0)
            exports = aw.scan_nvmet(tmp, host_lookup=False,
                                    sys_block_root=tmp)
        export = exports[0]
        self.assertEqual(export["backing"]["kind"], "loop")
        self.assertEqual(export["backing"]["backing_file"], "/var/lib/wal.img")
        self.assertEqual(export["r1"]["512"]["verdict"], "UNKNOWN")

    def test_block_backed_export_uses_backing_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_configfs(tmp, device_path="/dev/nvme9n1", buffered=0)
            make_block(tmp, "nvme9n1", lba=512, atomic=512)
            exports = aw.scan_nvmet(tmp, host_lookup=False,
                                    sys_block_root=tmp)
        export = exports[0]
        self.assertEqual(export["backing"]["kind"], "block")
        self.assertEqual(export["r1"]["512"]["verdict"], "PASS")
        self.assertEqual(export["r1"]["4096"]["verdict"], "FAIL")

    def test_block_backing_without_queue_limit_is_unknown(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_configfs(tmp, device_path="/dev/nvme9n1", buffered=0)
            make_block(tmp, "nvme9n1", lba=512, atomic=0)
            exports = aw.scan_nvmet(tmp, host_lookup=False,
                                    sys_block_root=tmp)
        self.assertEqual(exports[0]["backing"]["kind"], "block")
        self.assertEqual(exports[0]["r1"]["512"]["verdict"], "UNKNOWN")

    def test_host_view_reads_identify_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_block(tmp, "nvme9n1", lba=512, atomic=512)
            with mock.patch.object(
                    aw, "nvme_json",
                    side_effect=[{"awun": 1023, "awupf": 0},
                                 {"nsfeat": 8, "nawupf": 0, "flbas": 0,
                                  "lbafs": [{"ds": 9}]}]):
                view = aw.host_view("/dev/nvme9n1", sys_block_root=tmp)
        self.assertEqual(view["identify"]["awupf"], 0)
        self.assertEqual(view["power_fail_bytes"], 512)
        self.assertEqual(view["r1"]["512"]["verdict"], "PASS")
        self.assertEqual(view["r1"]["4096"]["verdict"], "FAIL")

    def test_null_blk_export_is_not_power_fail_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            make_configfs(tmp, device_path="/dev/nullb0", buffered=0)
            make_block(tmp, "nullb0", atomic=0)
            exports = aw.scan_nvmet(tmp, host_lookup=False,
                                    sys_block_root=tmp)
        self.assertEqual(exports[0]["backing"]["kind"], "null_blk")
        self.assertEqual(exports[0]["r1"]["512"]["verdict"], "UNKNOWN")
        self.assertIn("simulated crash", exports[0]["r1"]["512"]["basis"])


class CliTests(unittest.TestCase):
    def run_main(self, *argv):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = aw.main([str(item) for item in argv])
        return code, json.loads(output.getvalue())

    def test_captured_json_report_and_require_exit_code(self):
        args = ["--id-ctrl-json", FIXTURES / "id-ctrl-micron-p510.json",
                "--id-ns-json", FIXTURES / "id-ns-micron-p510.json",
                "--no-nvmet", "--label", "micron"]
        code, report = self.run_main(*args, "--require", "512")
        self.assertEqual(code, 0)
        self.assertEqual(report["schema"], 1)
        self.assertEqual(report["targets"][0]["label"], "micron")
        self.assertEqual(report["summary"]["counts"]["512"]["PASS"], 1)
        self.assertIs(report["summary"]["ok"], True)
        code, report = self.run_main(*args, "--require", "4096")
        self.assertEqual(code, 1)
        self.assertIs(report["summary"]["ok"], False)


if __name__ == "__main__":
    unittest.main()
