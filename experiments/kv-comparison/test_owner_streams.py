"""Several owner processes per storage server: the fleet `owner-streams`."""
import itertools
import json
from pathlib import Path
import tempfile
import types
import unittest
from unittest import mock

import cloud_campaign
import cloud_controller
import fair_campaign
import next_fleet_campaign
import store_trial_case
import store_trial_restart
import test_store_trial

SELECTION = cloud_controller.OWNER_STREAMS_SELECTION


def config(jobs):
    nodes = [{"index": index} for index in range(3)]
    return {"spec": {"selection": SELECTION}, "prefix": "run",
            "fleet": {"nodes": nodes, "server_cpus": 16,
                      "server_memory_mib": jobs[0]["server_memory_mib"], "data_root": "/data"}}


class TideController(test_store_trial.FleetController):
    """The stand-in fleet with TideHunter's owners already running."""

    def prepare_tide(self, job, directory):
        return {"path": str(directory / "database"), "external_remote_config": {"live_nvme": {}}}

    def stop_tide(self):
        pass


def host_with_idle_disk(epochs):
    """`fake_host`, and a data SSD that has written 1,000 sectors."""
    def command(argv, **options):
        if argv[-2] != "disk_state":
            return test_store_trial.fake_host(argv, **options)
        return json.dumps({"epoch": next(epochs),
                           "diskstats": ["259 1 nvme0n1 0 0 0 0 0 0 1000 0 0 0 0"]})
    return command


class OwnerStreamsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.jobs = next_fleet_campaign.fleet_cells(SELECTION)
        cls.one, cls.two = cls.jobs

    def test_two_owners_share_each_server(self):
        found = config(self.jobs)
        case = self.two["case_id"]
        job = cloud_controller.case_owner_job(found, case)
        hosts = [cloud_controller.owner_host_index(found, job, owner) for owner in range(6)]
        self.assertEqual(hosts, [0, 1, 2, 0, 1, 2])
        self.assertEqual(cloud_campaign.job_owner_hosts(job), 3)
        # Half the server's memory each, and half of its queues.
        self.assertEqual(cloud_controller.owner_process_budget(found, job, 4),
                         (16, self.one["server_memory_mib"] // 2))
        self.assertEqual((job["live_io_queues"] * 2, job["archive_io_queues"] * 2),
                         (self.one["live_io_queues"], 16))

    def test_one_owner_is_the_present_design(self):
        found = config(self.jobs)
        self.assertEqual(cloud_controller.case_owner_job(found, self.one["case_id"]), {})
        self.assertEqual(self.one["owner_count"], 3)
        self.assertNotIn("owner_topology", self.one)

    def test_every_case_is_admitted_and_measures_the_writes_between_idle_disks(self):
        for job in self.jobs:
            fair_campaign.admit_reviewed_case(job)
            written = [again for again in job["rereads"] if again.get("drain")]
            self.assertEqual(len(written), 1)
            # A session without a read-back admits no cell that reads.
            self.assertTrue(all(store_trial_case.writes(cell) and not cell["mix"]["read"]
                                for cell in written[0]["cells"]))
            self.assertEqual(len(written[0]["cells"]), 12)

    def test_both_cases_reach_their_end_and_record_the_ssd_writes(self):
        for job in self.jobs:
            with (self.subTest(job["case_id"]), tempfile.TemporaryDirectory() as temporary,
                  mock.patch.object(cloud_controller, "command", host_with_idle_disk(itertools.count())),
                  mock.patch.object(cloud_controller, "guarded", lambda path, *_, **__: Path(path)),
                  mock.patch.object(cloud_controller, "case_owner_job", lambda *_: {}),
                  mock.patch.object(store_trial_case, "run_client", test_store_trial.fake_client),
                  mock.patch.object(store_trial_case, "traffic", lambda *_: ({}, None)),
                  mock.patch.object(store_trial_case.time, "sleep", lambda _: None),
                  # The recovery test starts applications and kills processes.
                  mock.patch.object(store_trial_restart, "run", lambda *_: None)):
                test_store_trial.FAKE_VALUE_SIZE[0] = job["value_size"]
                controller = TideController(Path(temporary), SELECTION, job)
                receipt = store_trial_case.run_case(controller, dict(job), cloud_controller)
                self.assertEqual(receipt["status"], "completed")
                drained, = receipt["drained"].values()
                self.assertTrue(drained["before"]["idle"] and drained["after"]["idle"])
                self.assertEqual(drained["server_written_bytes"], [0, 0, 0])
                written = {cell["name"] for cell in receipt["cells"]}
                self.assertLessEqual({cell["name"] for again in job["rereads"]
                                      for cell in again["cells"]}, written)

    def test_the_kill_takes_one_of_the_servers_two_processes(self):
        calls = []

        class Hosts:
            servers = ["a", "b", "c"]

            def call(self, index, operation, **request):
                calls.append((index, request["unit"], request["node"]))
                return {}

        controller = types.SimpleNamespace(local_mode=None, config=config(self.jobs))
        for owner in (0, 3):
            store_trial_restart.restart_owner(controller, self.two, Hosts(), owner)
        self.assertEqual([index for index, _, _ in calls], [0, 0])
        self.assertNotEqual(calls[0][1:], calls[1][1:])


if __name__ == "__main__":
    unittest.main()
