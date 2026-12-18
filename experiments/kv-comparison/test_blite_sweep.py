"""Contract tests for the B-lite sweep harness and target accounting fixture.

No hardware, target processes or kernel objects are started.
"""
import json
from pathlib import Path
import unittest

import blite_controller_kill as kill
import blite_sweep as sweep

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
        self.assertEqual(set(head_checks) - set(base_checks),
                         {"archive_marker_present"})


class SweepComparisonTests(unittest.TestCase):
    def _arm(self, controllers):
        return {"steps": [
            {"step": f"gen-{index:02d}", "kind": "generation",
             "controllers": {"peak_controllers": count,
                             "peak_archive_controllers": 0},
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


class HostSetupTests(unittest.TestCase):
    def test_host_setup_records_desktop_limits_and_io_caps(self):
        setup = sweep.host_setup()
        self.assertIn("desktop_limits", setup)
        self.assertIn("io_caps", setup["desktop_limits"])
        self.assertIn("100 MB/s", setup["desktop_limits"]["io_caps"])
        self.assertIn("2000 IOPS", setup["desktop_limits"]["io_caps"])
        self.assertIn("vm_dirty", setup)
        self.assertIn("loop_direct_io", setup)
        self.assertIn("filesystem_stack", setup)
        self.assertIn("lab_image", setup)


if __name__ == "__main__":
    unittest.main()
