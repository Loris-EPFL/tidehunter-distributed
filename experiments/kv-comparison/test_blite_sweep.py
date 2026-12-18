"""Contract tests for the B-lite sweep harness and target accounting fixture.

No hardware, target processes or kernel objects are started.
"""
import json
from pathlib import Path
import unittest
from unittest.mock import patch

import blite_controller_kill as kill
import blite_sweep as sweep
import desktop_counter_ab as base

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "target-queue-accounting.json"


def controller_resources(geometry):
    queues = geometry["io_queues"] + geometry["poll_queues"] + 1
    return queues * geometry["queue_size"], queues


class TargetQueueAccountingFixtureTests(unittest.TestCase):
    def setUp(self):
        self.fixture = json.loads(FIXTURE.read_text())

    def test_irdma_limits_and_reserves(self):
        self.assertEqual(self.fixture["device"], "irdma0")
        self.assertEqual(self.fixture["limits"], {"max_mr": 16383, "max_qp": 2044})
        self.assertEqual(self.fixture["reserves"], {"mr": 0, "qp": 1})

    def test_every_recorded_row_matches_the_queue_cost_formula(self):
        for row in self.fixture["rows"]:
            mr, qp = controller_resources(row["geometry"])
            self.assertEqual(
                (mr, qp), (row["mr"], row["qp"]),
                f"recorded row {row['geometry']} differs from the queue cost")

    def test_required_write_and_archive_geometries_are_present(self):
        geometries = {
            (row["geometry"]["io_queues"], row["geometry"]["poll_queues"],
             row["geometry"]["queue_size"])
            for row in self.fixture["rows"]
        }
        for required in ((4, 0, 128), (4, 1, 128), (3, 0, 32), (2, 1, 32),
                         (1, 0, 128), (1, 1, 128)):
            self.assertIn(required, geometries,
                          f"missing recorded geometry {required}")

    def test_worked_example_fits_the_irdma_budget(self):
        limits = self.fixture["limits"]
        reserves = self.fixture["reserves"]
        write = {"io_queues": 4, "poll_queues": 0, "queue_size": 128}
        archive = {"io_queues": 1, "poll_queues": 0, "queue_size": 128}
        write_mr, write_qp = controller_resources(write)
        archive_mr, archive_qp = controller_resources(archive)
        # One current shard, one extra current reserve, one archive shard,
        # one old attached controller and the reconnect reserve.
        used_mr = 2 * write_mr + archive_mr + write_mr + max(write_mr, archive_mr)
        used_qp = 2 * write_qp + archive_qp + write_qp + max(write_qp, archive_qp)
        self.assertLessEqual(used_mr, limits["max_mr"] - reserves["mr"])
        self.assertLessEqual(used_qp, limits["max_qp"] - reserves["qp"])

    def test_overflow_is_refused(self):
        limits = self.fixture["limits"]
        reserves = self.fixture["reserves"]
        write = {"io_queues": 4, "poll_queues": 0, "queue_size": 128}
        write_mr, write_qp = controller_resources(write)
        # Twenty-two archive shards at write geometry exceed the MR limit.
        used_mr = 2 * write_mr + 22 * write_mr + write_mr + write_mr
        self.assertGreater(used_mr, limits["max_mr"] - reserves["mr"])


class HarnessDefaultsTests(unittest.TestCase):
    def test_default_entries_satisfy_wal_plan(self):
        job = base.make_job("after_writes", sweep.DEFAULT_ENTRIES, 4096,
                            8 * 1024 * 1024)
        self.assertGreater(job["desktop_ab"]["expected_wal_files"], 8)
        self.assertEqual(job["desktop_ab"]["entries"], sweep.DEFAULT_ENTRIES)


class ControllerSamplerTests(unittest.TestCase):
    def test_summary_counts_archive_and_current_peaks(self):
        sampler = sweep.ControllerSampler()
        sampler.samples = [
            {"time": 0.0, "controllers": [
                {"controller": "nvme1", "subsysnqn": "x-sub-arch-0001-s0000",
                 "transport": "tcp", "queue_count": 5, "sqsize": 127,
                 "archive": True},
                {"controller": "nvme2", "subsysnqn": "x-sub-abc",
                 "transport": "tcp", "queue_count": 5, "sqsize": 127,
                 "archive": False},
            ]},
            {"time": 0.25, "controllers": [
                {"controller": "nvme1", "subsysnqn": "x-sub-arch-0001-s0000",
                 "transport": "tcp", "queue_count": 5, "sqsize": 127,
                 "archive": True},
            ]},
        ]
        summary = sampler.summary()
        self.assertEqual(summary["peak_controllers"], 2)
        self.assertEqual(summary["peak_archive_controllers"], 1)
        self.assertEqual(summary["peak_current_controllers"], 1)
        self.assertEqual(len(summary["unique_controllers"]), 2)


class ControllerSelectionTests(unittest.TestCase):
    def test_archive_controller_is_preferred(self):
        rows = [
            {"controller": "nvme1", "subsysnqn": "x-sub-abc", "archive": False},
            {"controller": "nvme2", "subsysnqn": "x-sub-arch-0001-s0000",
             "archive": True},
        ]
        selected, kind = kill._select_archive_controller(rows)
        self.assertEqual(selected["controller"], "nvme2")
        self.assertEqual(kind, "archive")

    def test_base_falls_back_to_an_old_generation_controller(self):
        rows = [
            {"controller": "nvme1", "subsysnqn": "x-sub-abc", "archive": False},
            {"controller": "nvme2", "subsysnqn": "x-sub-def", "archive": False},
        ]
        selected, kind = kill._select_archive_controller(rows)
        self.assertEqual(selected["controller"], "nvme1")
        self.assertEqual(kind, "old-generation")

    def test_old_generation_selection_uses_numeric_controller_order(self):
        rows = [
            {"controller": "nvme10", "subsysnqn": "x-sub-abc", "archive": False},
            {"controller": "nvme2", "subsysnqn": "x-sub-def", "archive": False},
        ]
        selected, kind = kill._select_archive_controller(rows)
        self.assertEqual(selected["controller"], "nvme2")
        self.assertEqual(kind, "old-generation")

    def test_single_controller_is_not_selected(self):
        rows = [{"controller": "nvme1", "subsysnqn": "x-sub-abc",
                 "archive": False}]
        selected, kind = kill._select_archive_controller(rows)
        self.assertIsNone(selected)
        self.assertIsNone(kind)

    def test_archive_marker_is_required_only_with_expect_archive(self):
        base_checks = kill.required_checks(False)
        head_checks = kill.required_checks(True)
        self.assertNotIn("archive_marker_present", base_checks)
        self.assertIn("archive_marker_present", head_checks)
        self.assertIn("disappeared", base_checks)
        self.assertEqual(set(head_checks) - set(base_checks),
                         {"archive_marker_present"})

    def test_enomem_counts_are_baseline_relative(self):
        before = kill._count_patterns("boot ok\n", kill.ENOMEM_PATTERNS)
        after = kill._count_patterns("boot ok\nENOMEM in nvme\n",
                                     kill.ENOMEM_PATTERNS)
        new = {pattern: after[pattern] - before[pattern]
               for pattern in kill.ENOMEM_PATTERNS
               if after[pattern] > before[pattern]}
        self.assertEqual(new, {"ENOMEM": 1})

    def test_exists_callers_stay_within_the_filled_keyspace(self):
        self.assertEqual(kill.effective_callers(16, 4), 4)
        self.assertEqual(kill.effective_callers(2, 4), 2)

    def test_controllers_ready_for_head_and_base(self):
        archive = {"controller": "nvme1", "archive": True}
        current = {"controller": "nvme2", "archive": False}
        # Head read-only: one controller per archive shard.
        self.assertTrue(kill.controllers_ready(
            [archive], 1, expect_archive=True))
        self.assertFalse(kill.controllers_ready(
            [current], 1, expect_archive=True))
        self.assertTrue(kill.controllers_ready(
            [archive, archive], 2, expect_archive=True))
        self.assertFalse(kill.controllers_ready(
            [archive], 2, expect_archive=True))
        # Head read-write: archive shards plus the current controller.
        self.assertTrue(kill.controllers_ready(
            [archive, current], 1, expect_archive=True, read_write=True))
        self.assertFalse(kill.controllers_ready(
            [archive], 1, expect_archive=True, read_write=True))
        self.assertFalse(kill.controllers_ready(
            [current], 1, expect_archive=True, read_write=True))
        # Base: two non-archive controllers for the old-generation fallback.
        self.assertTrue(kill.controllers_ready(
            [current, current], 1, expect_archive=False))
        self.assertFalse(kill.controllers_ready(
            [current], 1, expect_archive=False))


class SweepComparisonTests(unittest.TestCase):
    def _arm(self, controllers, archive=0):
        return {"steps": [
            {"step": f"gen-{index:02d}", "kind": "generation",
             "controllers": {"peak_controllers": count,
                             "peak_archive_controllers": archive},
             "ops_per_second": 100.0, "p50_micros": 1.0,
             "p99_micros": 2.0, "p999_micros": 3.0}
            for index, count in enumerate(controllers)
        ]}

    def test_controller_growth_is_reported_per_arm(self):
        base = self._arm([2, 3, 4])
        head = self._arm([2, 2, 2])
        comparison = sweep.compare_arms(base, head)
        self.assertEqual(comparison["base_controller_growth"],
                         {"first_generation_controllers": 2,
                          "last_generation_controllers": 4,
                          "generations": 3})
        self.assertEqual(comparison["head_controller_growth"],
                         {"first_generation_controllers": 2,
                          "last_generation_controllers": 2,
                          "generations": 3})
        self.assertEqual(len(comparison["rows"]), 3)
        self.assertEqual(comparison["rows"][0]["base_controllers"], 2)
        self.assertEqual(comparison["rows"][0]["head_controllers"], 2)
        self.assertIn("correctness-only", comparison["timing_scope"])
        gcp = sweep.compare_arms(base, head, "gcp")
        self.assertIn("full speed", gcp["timing_scope"])
        self.assertNotIn("desktop", gcp["rows"][0]["timing_scope"])

    def test_sweep_gate_requires_base_growth_and_flat_head(self):
        base = self._arm([2, 3, 4])
        head = self._arm([2, 2, 2], archive=1)
        checks = sweep.sweep_checks(base, head, expect_archive=True)
        self.assertEqual(checks, {"base_grows": True, "head_flat": True,
                                  "head_archive_present": True})

    def test_sweep_gate_fails_when_head_grows_or_lacks_archive(self):
        base = self._arm([2, 3, 4])
        growing_head = self._arm([2, 3, 4], archive=1)
        checks = sweep.sweep_checks(base, growing_head, expect_archive=True)
        self.assertFalse(checks["head_flat"])
        self.assertTrue(checks["head_archive_present"])
        flat_no_archive = self._arm([2, 2, 2], archive=0)
        checks = sweep.sweep_checks(base, flat_no_archive, expect_archive=True)
        self.assertTrue(checks["head_flat"])
        self.assertFalse(checks["head_archive_present"])

    def test_sweep_gate_base_only_requires_growth(self):
        base = self._arm([2, 3, 4])
        checks = sweep.sweep_checks(base, None, expect_archive=False)
        self.assertEqual(checks, {"base_grows": True})
        flat_base = self._arm([2, 2, 2])
        checks = sweep.sweep_checks(flat_base, None, expect_archive=False)
        self.assertFalse(checks["base_grows"])

    def test_head_flat_uses_the_archive_bound(self):
        # The archive controller appears after the first generation: 1 -> 2
        # is still bounded by 1 current + 1 archive shard.
        head = self._arm([1, 2, 2], archive=1)
        checks = sweep.sweep_checks(None, head, expect_archive=True)
        self.assertTrue(checks["head_flat"])
        self.assertTrue(checks["head_archive_present"])
        # Growing beyond 1 current + archive shards fails.
        growing = self._arm([2, 3, 4], archive=1)
        checks = sweep.sweep_checks(None, growing, expect_archive=True)
        self.assertFalse(checks["head_flat"])

    def test_head_flat_fails_when_archive_count_grows(self):
        # One archive controller per generation: peak 22 <= 1 + 21 would pass
        # a bound based on the observed archive count, but the expected shard
        # count for this dataset is 1.
        head = {"entries": 32768, "wal_file_bytes": 8 * 1024 * 1024,
                "steps": [
                    {"step": f"gen-{index:02d}", "kind": "generation",
                     "controllers": {"peak_controllers": 1 + index,
                                     "peak_archive_controllers": index},
                     "ops_per_second": 100.0, "p50_micros": 1.0,
                     "p99_micros": 2.0, "p999_micros": 3.0}
                    for index in range(1, 22)
                ]}
        checks = sweep.sweep_checks(None, head, expect_archive=True)
        self.assertFalse(checks["head_flat"])
        self.assertTrue(checks["head_archive_present"])


class HostSetupTests(unittest.TestCase):
    def test_host_setup_records_limits_and_io_caps(self):
        setup = sweep.host_setup()
        self.assertIn("expected_desktop_limits", setup)
        self.assertIn("io_caps", setup["expected_desktop_limits"])
        self.assertIn("20 MB/s", setup["expected_desktop_limits"]["io_caps"])
        self.assertIn("300 IOPS", setup["expected_desktop_limits"]["io_caps"])
        self.assertIn("actual_cgroup", setup)
        self.assertIn("caps_ok", setup)
        self.assertIn("full_speed", setup)
        self.assertIn("vm_dirty", setup)
        self.assertIn("loop_direct_io", setup)
        self.assertIn("filesystem_stack", setup)
        self.assertIn("lab_image", setup)

    def test_caps_ok_uses_effective_ancestor_limits(self):
        capped = {
            "cgroup": "/th.slice/th-lab.slice/docker-x.scope",
            "values": {"io.max": "", "memory.high": "max", "cpu.weight": "100"},
            "ancestors": {
                "th.slice/th-lab.slice": {
                    "io.max": "7:0 rbps=100000000 wbps=100000000 riops=2000 wiops=2000",
                    "memory.high": "8589934592",
                    "cpu.weight": "1",
                },
            },
        }
        self.assertTrue(sweep._caps_ok(capped))
        uncapped = {
            "cgroup": "/th.slice/th-lab.slice/docker-x.scope",
            "values": {"io.max": "", "memory.high": "max"},
            "ancestors": {"th.slice/th-lab.slice": {"io.max": "", "memory.high": "max"}},
        }
        self.assertFalse(sweep._caps_ok(uncapped))
        no_bandwidth = {
            "cgroup": "/x",
            "values": {"io.max": "7:0 riops=2000 wiops=2000",
                       "memory.high": "8589934592"},
            "ancestors": {},
        }
        self.assertFalse(sweep._caps_ok(no_bandwidth))
        no_iops = {
            "cgroup": "/x",
            "values": {"io.max": "7:0 rbps=100000000 wbps=100000000",
                       "memory.high": "8589934592"},
            "ancestors": {},
        }
        self.assertFalse(sweep._caps_ok(no_iops))

    def test_full_speed_rejects_any_finite_io_or_memory_limit(self):
        free = {
            "cgroup": "/system.slice/docker-x.scope",
            "values": {"io.max": "", "memory.high": "max", "memory.max": "max"},
            "ancestors": {"system.slice": {
                "io.max": "259:0 rbps=max wbps=max riops=max wiops=max",
                "memory.high": "max"}},
        }
        self.assertTrue(sweep._full_speed(free))
        sweep.check_host_limits({"full_speed": True}, "gcp")
        io_capped = {
            "cgroup": "/x", "values": {"io.max": "", "memory.high": "max"},
            "ancestors": {"th.slice/th-lab.slice": {
                "io.max": "259:0 rbps=max wbps=20000000 riops=max wiops=max"}},
        }
        self.assertFalse(sweep._full_speed(io_capped))
        two_devices = {
            "cgroup": "/x", "values": {"io.max": (
                "259:0 rbps=max wbps=max riops=max wiops=max\n"
                "7:0 rbps=max wbps=max riops=300 wiops=max")},
            "ancestors": {},
        }
        self.assertFalse(sweep._full_speed(two_devices))
        memory_capped = {
            "cgroup": "/x", "values": {"io.max": "", "memory.max": "8589934592"},
            "ancestors": {},
        }
        self.assertFalse(sweep._full_speed(memory_capped))
        with self.assertRaisesRegex(RuntimeError, "GCP host is limited"):
            sweep.check_host_limits({"full_speed": False}, "gcp")
        with self.assertRaisesRegex(RuntimeError, "desktop caps not applied"):
            sweep.check_host_limits({"caps_ok": False, "full_speed": True}, "desktop")

    def test_caps_ok_accepts_finite_memory_max_with_memory_high_max(self):
        io = "7:0 rbps=100000000 wbps=100000000 riops=2000 wiops=2000"
        process_max = {
            "cgroup": "/x",
            "values": {"io.max": io, "memory.high": "max",
                       "memory.max": "8589934592"},
            "ancestors": {},
        }
        self.assertTrue(sweep._caps_ok(process_max))
        ancestor_max = {
            "cgroup": "/x",
            "values": {"io.max": io, "memory.high": "max", "memory.max": "max"},
            "ancestors": {"th.slice/th-lab.slice": {
                "memory.high": "max", "memory.max": "8589934592"}},
        }
        self.assertTrue(sweep._caps_ok(ancestor_max))

    def test_loop_device_is_resolved_from_mounts_and_reads_loop_dio(self):
        mounts = "/dev/loop7 /var/lib/th-reh/ext4 ext4 rw,relatime 0 0\n"
        values = {
            "/proc/mounts": mounts,
            "/sys/block/loop7/loop/dio": "0",
            "/sys/block/loop7/loop/backing_file": "/var/lib/th-reh/img/lab-ext4.img",
            "/sys/block/loop7/queue/discard_max_bytes": "4294966784",
        }

        def fake_read(path, default=None):
            return values.get(str(path), default)

        with patch.object(sweep, "_read_text", side_effect=fake_read):
            setup = sweep.host_setup()
        self.assertEqual(setup["loop_device"], "loop7")
        self.assertEqual(setup["loop_direct_io"]["loop7"]["direct_io"], "0")
        self.assertEqual(setup["loop_direct_io"]["loop7"]["backing_file"],
                         "/var/lib/th-reh/img/lab-ext4.img")


if __name__ == "__main__":
    unittest.main()
