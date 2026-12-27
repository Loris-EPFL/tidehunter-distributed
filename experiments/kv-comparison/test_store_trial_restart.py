import tempfile
import unittest
from pathlib import Path
from unittest import mock

import cloud_controller
import store_trial
import store_trial_case
import store_trial_restart as restart
import test_store_trial as harness

KILL = 1000.0


def timeline(start, end, rates, skip=()):
    """One line a second; `rates(t)` gives the good reads and writes of it."""
    rows = []
    for second in range(start, end):
        t = second + 1.0
        if any(low < t <= high for low, high in skip):
            continue
        reads, writes = rates(t)
        rows.append({"t": t, "seconds": 1.0, "reads_ok": reads, "writes_ok": writes,
                     "reads_failed": 0, "writes_failed": 0, "not_sent": 0})
    return rows


class Analyze(unittest.TestCase):
    def test_recovery_is_when_the_rates_come_back_and_hold(self):
        # Down from the kill, back at 1020 for less than the time they must
        # hold, good from 1040, one stall long after.
        def rates(t):
            good = t <= KILL or 1020 < t <= 1030 or 1040 < t <= 1070 or t > 1072
            return (100, 100) if good else (100, 0)

        found = restart.analyze(timeline(900, 1080, rates), [], KILL, False)
        self.assertEqual(found["writes_per_s_before"], 100)
        self.assertEqual(found["rates_recovered_s"], 40)
        self.assertTrue(found["rates_fell_again"])

    def test_a_short_outage_of_one_servers_keys_is_not_averaged_away(self):
        rows = timeline(900, 1040, lambda t: (100, 100) if not 1000 < t <= 1002 else (100, 67))
        found = restart.analyze(rows, [], KILL, False)
        self.assertEqual(found["rates_recovered_s"], 2)

    def test_lines_that_are_not_a_second_long_lose_no_call(self):
        rows = [{"t": 900 + 1.3 * number, "seconds": 1.3, "reads_ok": 130, "writes_ok": 130,
                 "reads_failed": 0, "writes_failed": 0, "not_sent": 0}
                for number in range(1, 120)]
        found = restart.analyze(rows, [], KILL, False)
        self.assertAlmostEqual(found["reads_per_s_before"], 100, delta=1)
        self.assertEqual(found["rates_recovered_s"], 0)

    def test_a_dead_application_counts_as_no_calls(self):
        rows = timeline(900, 1060, lambda t: (100, 100), skip=[(KILL, 1012)])
        found = restart.analyze(rows, [{"first_read": 1012.4}], KILL, True)
        self.assertEqual(found["first_read_s"], 12.4)
        self.assertEqual(found["rates_recovered_s"], 12)

    def test_first_read_is_of_a_key_whose_reads_had_failed(self):
        events = [{"probe": 0, "up": 930.0}, {"probe": 1, "up": 930.0}, {"probe": 2, "up": 930.0},
                  {"probe": 1, "down": 999.5}, {"probe": 2, "down": 1000.2},
                  # A key that never failed, logged by a new run of the application.
                  {"probe": 0, "up": 1000.5},
                  {"probe": 1, "up": 1007.0}, {"probe": 1, "down": 1008.0},
                  {"probe": 1, "up": 1011.0}, {"probe": 2, "up": 1009.0}]
        found = restart.analyze(timeline(900, 1060, lambda t: (100, 100)), events, KILL, False)
        self.assertEqual(found["probe_keys_with_failed_reads"], 2)
        self.assertEqual(found["first_read_s"], 7)
        self.assertEqual(found["failed_reads_back_s"], 11)

    def test_a_key_that_stays_unreadable_leaves_no_time_back(self):
        events = [{"probe": 1, "down": 1000.2}, {"probe": 2, "down": 1000.2},
                  {"probe": 1, "up": 1007.0}]
        found = restart.analyze(timeline(900, 1060, lambda t: (100, 100)), events, KILL, False)
        self.assertIsNone(found["failed_reads_back_s"])
        self.assertFalse(restart.finished({**found, "first_read_s": None}, KILL, 1100, 45))


class Keys(unittest.TestCase):
    def test_no_run_writes_a_key_of_another_or_a_probe_key(self):
        ranges, probes = [], set()
        for test in range(len(restart.TESTS)):
            found, probe = restart.key_ranges(87_890_625, test, 300)
            ranges += found
            probes.add(probe)
        self.assertEqual(len(probes), 1)
        ordered = sorted(ranges + list(probes))
        self.assertTrue(all(high <= low for (_, high), (low, _) in zip(ordered, ordered[1:])))
        self.assertLessEqual(ordered[-1][1], 87_890_625)
        # At 10,000 writes a second a run of the application lasts 10 minutes
        # before it writes a key twice.
        self.assertGreater(ranges[0][1] - ranges[0][0], 6_000_000)


class OwnersNotStopped(unittest.TestCase):
    """A stop of TideHunter that fails after the case's cells were checked."""

    def run_case(self, temporary, restart_test, forbidden=False):
        job = store_trial_case.reopened(store_trial_case.make_job(
            "test", "C4096-tidehunter", "tidehunter", 4096, 1000,
            [store_trial.RECENT_READ]))
        if restart_test:
            # The fleets' cases with the test are the max-throughput ones.
            job.update(restart_test=True, max_throughput=False)

        def stop_tide():
            controller.tide_cleanup_forbidden = "Tidehunter exact unit cleanup incomplete"
            raise cloud_controller.InfrastructureError("live owner did not exit gracefully")

        def recovery_test(*arguments):
            arguments[-1]["restart_test"] = {"tests": []}

        with (mock.patch.object(cloud_controller, "command", harness.fake_host),
              mock.patch.object(cloud_controller, "guarded", lambda path, *_, **__: Path(path)),
              mock.patch.object(cloud_controller, "case_owner_job", lambda *_: {}),
              mock.patch.object(store_trial_case, "run_client", harness.fake_client),
              mock.patch.object(store_trial_case, "traffic", lambda *_: ({}, None)),
              mock.patch.object(store_trial_case.time, "sleep", lambda _: None),
              mock.patch.object(restart, "run", recovery_test)):
            harness.FAKE_VALUE_SIZE[0] = job["value_size"]
            controller = harness.FleetController(Path(temporary), "test", job)
            controller.tide_cleanup_forbidden = forbidden
            controller.prepare_tide = lambda *_: {"external_remote_config": {"live_nvme": {}}}
            controller.stop_tide = stop_tide
            return store_trial_case.run_case(controller, job, cloud_controller)

    def test_a_completed_case_with_a_recovery_test_records_it_and_does_not_fail(self):
        with tempfile.TemporaryDirectory() as temporary:
            receipt = self.run_case(temporary, restart_test=True)
        self.assertEqual(receipt["status"], "completed")
        self.assertIn("did not exit gracefully", receipt["restart_test"]["teardown_error"])
        self.assertNotIn("teardown_error", receipt)

    def test_without_a_recovery_test_the_case_fails_as_before(self):
        with (tempfile.TemporaryDirectory() as temporary,
              self.assertRaises(cloud_controller.InfrastructureError)):
            self.run_case(temporary, restart_test=False)

    def test_no_further_tidehunter_case_starts_on_owners_left_behind(self):
        with (tempfile.TemporaryDirectory() as temporary,
              self.assertRaisesRegex(RuntimeError, "not started")):
            self.run_case(temporary, restart_test=False, forbidden="cleanup incomplete")


class Completeness(unittest.TestCase):
    def test_a_part_without_a_check_or_a_test_is_incomplete(self):
        checked = {"verify": {"missing": 0}}
        self.assertEqual(restart.status([checked, checked]), "complete")
        self.assertIn("k1-server: the verify client refused",
                      restart.status([{"error": "the verify client refused"}, checked]))
        self.assertIn("k2-application: no check", restart.status([checked, {}]))
        self.assertIn("k2-application: not run", restart.status([checked]))


class Settings(unittest.TestCase):
    def test_a_fleet_changes_nothing_but_the_injection_and_garnets_flag(self):
        self.assertEqual(restart.settings({"restart_test": True}), restart.DEFAULTS)
        self.assertTrue(restart.settings({"restart_test": {"garnet_recover": True}})["garnet_recover"])
        with self.assertRaises(ValueError):
            restart.settings({"restart_test": {"pre_seconds": 10}})
        with self.assertRaises(ValueError):
            restart.settings({"restart_test": {"seconds": 10}, "test_limits": {}})


if __name__ == "__main__":
    unittest.main()
