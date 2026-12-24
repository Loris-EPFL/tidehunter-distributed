"""Read-only NVMe block-size capture: parsing, bounds and fleet assembly."""
import json
from pathlib import Path
import tempfile
import unittest

import mailbox_exec


LOCAL = ("device\tnvme0n1\tpcie\t4096\t4096\t4096\t0\t1024\tGoogle EphemeralDisk\t"
         "nvme-card-fw\n")
FABRIC = ("device\tnvme1n1\trdma\t512\t4096\t4096\t131072\t2048\tTidehunter WAL\t1.0\n")


class BlockSizeParserTests(unittest.TestCase):
    def test_local_and_fabric_devices_are_classified_by_transport(self):
        artifact = mailbox_exec.parse_block_sizes(LOCAL + FABRIC)
        self.assertEqual([row["name"] for row in artifact["devices"]], ["nvme0n1", "nvme1n1"])
        local, fabric = artifact["devices"]
        self.assertEqual((local["kind"], local["transport"]), ("local", "pcie"))
        self.assertEqual((fabric["kind"], fabric["transport"]), ("fabric", "rdma"))
        self.assertEqual(fabric["logical_block_size"], 512)
        self.assertEqual(fabric["optimal_io_size"], 131072)
        self.assertEqual(fabric["max_hw_sectors_kb"], 2048)
        self.assertEqual(local["model"], "Google EphemeralDisk")
        self.assertIsNone(local["lba_formats"])

    def test_lba_format_lines_attach_to_their_device_and_are_bounded(self):
        text = LOCAL + "lba\tnvme0n1\tLBA Format  0 : Metadata Size: 0   bytes\n"
        device = mailbox_exec.parse_block_sizes(text)["devices"][0]
        self.assertEqual(len(device["lba_formats"]), 1)
        self.assertIn("LBA Format", device["lba_formats"][0])
        many = LOCAL + "".join(f"lba\tnvme0n1\tLBA Format {index}\n" for index in range(20))
        self.assertEqual(len(mailbox_exec.parse_block_sizes(many)["devices"][0]["lba_formats"]), 16)

    def test_malformed_or_oversized_values_are_refused(self):
        for text in (LOCAL.replace("4096\t4096", "4096\tabc"),
                     LOCAL.replace("nvme0n1", "sda1"),
                     LOCAL.replace("\tpcie\t", "\tnvme\t"),
                     "garbage line\n"):
            with self.subTest(text=text[:40]), self.assertRaises(ValueError):
                mailbox_exec.parse_block_sizes(text)
        with self.assertRaisesRegex(ValueError, "too many devices"):
            mailbox_exec.parse_block_sizes("".join(
                f"device\tnvme{index}n1\tpcie\t512\t512\t512\t0\t1024\tm\tf\n"
                for index in range(65)))

    def test_trimmed_whitespace_in_identity_fields(self):
        text = LOCAL.replace("Google EphemeralDisk", "  Google   EphemeralDisk  ")
        self.assertEqual(mailbox_exec.parse_block_sizes(text)["devices"][0]["model"],
                         "Google EphemeralDisk")


class CaptureScriptTests(unittest.TestCase):
    """Run the real script against a sysfs fixture; parser tests cannot see it."""

    def sysfs(self, root):
        block = root / "block"
        nvme = root / "nvme"
        nvme.mkdir()
        for name, transport in (("nvme0n1", "pcie"), ("nvme1n1", "rdma")):
            queue = block / name / "queue"
            queue.mkdir(parents=True)
            for field, value in (("logical_block_size", 4096 if name == "nvme0n1" else 512),
                                 ("physical_block_size", 4096), ("minimum_io_size", 4096),
                                 ("optimal_io_size", 0), ("max_hw_sectors_kb", 1024)):
                (queue / field).write_text(str(value))
            (block / name / "device").mkdir()
            (block / name / "device" / "model").write_text("Model " + name)
            (block / name / "device" / "firmware_rev").write_text("fw1")
            (nvme / name[:-2]).mkdir()
            (nvme / name[:-2] / "transport").write_text(transport)
        partition = block / "nvme1n1p1" / "queue"
        partition.mkdir(parents=True)
        return block, nvme

    def test_script_reads_the_controller_transport_and_skips_partitions(self):
        import subprocess
        with tempfile.TemporaryDirectory() as temporary:
            block, nvme = self.sysfs(Path(temporary))
            completed = subprocess.run(
                ["/bin/sh", "-eu", "-c", mailbox_exec.BLOCK_SIZES_SCRIPT],
                env={"TH_BLOCK_ROOT": str(block), "TH_SYS_NVME": str(nvme), "PATH": "/usr/bin:/bin"},
                capture_output=True, text=True, timeout=30, check=False)
            self.assertEqual(completed.returncode, 0, completed.stderr)
        artifact = mailbox_exec.parse_block_sizes(completed.stdout)
        transports = {row["name"]: row["transport"] for row in artifact["devices"]}
        # ${name%n*} keeps nvme0 from nvme0n1; a longest-suffix strip would
        # yield an empty controller and report transport "unknown" for both.
        self.assertEqual(transports, {"nvme0n1": "pcie", "nvme1n1": "rdma"})
        self.assertEqual([row["kind"] for row in artifact["devices"]], ["local", "fabric"])
        self.assertEqual(artifact["devices"][0]["model"], "Model nvme0n1")


class FakeMailbox:
    def __init__(self, outputs):
        self.outputs = outputs
        self.submitted = []

    def submit(self, index, argv, *, operation_id, timeout_seconds):
        self.submitted.append((index, operation_id))
        return {"index": index, "operation_id": operation_id}

    def wait(self, reference, *, timeout_seconds):
        index = reference["index"]
        code, stdout = self.outputs[index]
        return {"exit_code": code, "stdout": stdout, "stderr": "" if code == 0 else "nvme missing"}


class FleetCaptureTests(unittest.TestCase):
    fleet = [{"name": "h0", "index": 0}, {"name": "h1", "index": 1}]

    def test_every_host_is_captured_once_and_the_artifact_is_bound(self):
        mailbox = FakeMailbox({0: (0, LOCAL), 1: (1, "")})
        with tempfile.TemporaryDirectory() as temporary:
            artifact = mailbox_exec.capture_block_sizes(mailbox, self.fleet, temporary)
            self.assertEqual(mailbox.submitted, [(0, "block-sizes-0"), (1, "block-sizes-1")])
            self.assertEqual(artifact["scope"], "fleet_readiness")
            coordinator, owner = artifact["hosts"]
            self.assertEqual(coordinator["role"], "coordinator")
            self.assertEqual(coordinator["devices"][0]["name"], "nvme0n1")
            self.assertEqual(owner["role"], "owner-0")
            self.assertFalse(owner["available"])
            self.assertIn("nvme missing", owner["reason"])
            stored = json.loads((Path(temporary) / "block-sizes.json").read_text())
            self.assertEqual(stored, artifact)
            self.assertEqual(artifact["limitations"], [
                "campaign NVMe-oF namespaces are created per case after readiness and "
                "are not in this artifact",
                "kernel NVMe-oF RDMA read latency is measured from Tidehunter read_io / "
                "read_io_inline stage counters (submit to CQE) in every read cell, and "
                "from the per-flight trace in the two diagnostic cells"])


if __name__ == "__main__":
    unittest.main()
