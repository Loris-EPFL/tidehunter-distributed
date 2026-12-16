import unittest
from pathlib import Path
from unittest import mock

import cloud_campaign
import fair_campaign
import manual_campaign
import next_fleet_campaign as campaign
import paper_campaign


class NextFleetCampaignTest(unittest.TestCase):
    def test_selections_profiles_and_row_layouts(self):
        self.assertEqual(fair_campaign.selection_profile(campaign.W1), "next-fleet")
        self.assertEqual(fair_campaign.selection_profile(campaign.W3), "next-fleet")
        self.assertEqual(fair_campaign.selection_profile(campaign.W2), "sui-restore")
        self.assertTrue(cloud_campaign.is_parallel_selection(campaign.W1))
        self.assertTrue(cloud_campaign.is_parallel_selection(campaign.W3))
        self.assertFalse(cloud_campaign.requires_paper_client(campaign.W2))
        w1 = campaign.fleet_cells(campaign.W1)
        self.assertEqual([len(job["paper"]["workloads"]) for job in w1], [47, 43, 17])
        self.assertEqual(len(w1), 3)
        w3 = campaign.fleet_cells(campaign.W3)
        self.assertEqual([len(job["paper"]["workloads"]) for job in w3], [39, 35, 15])
        self.assertEqual(len(campaign.fleet_cells(campaign.W2)), 1)

    def test_part_a_part_b_order_and_native_replacement(self):
        w1_4k = campaign.fleet_cells(campaign.W1)[0]["paper"]["workloads"]
        names = [w["name"] for w in w1_4k]
        self.assertEqual(names[:4], [
            "write-c16-k1", "write-c16-k1-window1",
            "write-batch-c16-k16", "write-batch-c16-k16-window1"])
        self.assertTrue(all(w.get("window_control") for w in w1_4k[:4]))
        self.assertLess(names.index("read-c16-post"), names.index("read-batch-k4-c16"))
        self.assertLess(names.index("read-c1"), names.index("write-c8"))
        sweep_reads = [i for i, n in enumerate(names) if n.startswith("sweep-read-c")]
        sweep_writes = [i for i, n in enumerate(names)
                        if n.startswith(("sweep-write-c", "sweep-mix50-c"))]
        self.assertLess(max(sweep_reads[:6]), min(sweep_writes))
        self.assertEqual(sum(1 for n in names if "-lanes" in n), 4)
        self.assertEqual(sum(1 for n in names if n.endswith(("-interrupt", "-polled"))), 4)

        w3_4k = campaign.fleet_cells(campaign.W3)[0]["paper"]["workloads"]
        self.assertEqual(len(w3_4k), 39)
        self.assertEqual([w["name"] for w in w3_4k[:4]], [
            "state-match-write-c16-k1-a", "state-match-write-c16-k1-b",
            "state-match-write-batch-c16-k16-a",
            "state-match-write-batch-c16-k16-b"])
        self.assertTrue(all(w.get("state_matching") for w in w3_4k[:4]))
        self.assertFalse(any(w.get("window_control") or w.get("read_lanes")
                             or w.get("live_poll_queues") is not None
                             for w in w3_4k))
        # Native keeps the same Part A and Part B names/order after its four
        # state-matching rows, minus the distributed-only lanes/polled rows.
        w1_1k = campaign.fleet_cells(campaign.W1)[1]["paper"]["workloads"]
        w3_1k = campaign.fleet_cells(campaign.W3)[1]["paper"]["workloads"]
        self.assertEqual([w["name"] for w in w3_1k],
                         [w["name"] for w in w1_1k if not (
                             w["name"].endswith(("-interrupt", "-polled"))
                             or "-lanes" in w["name"])])

    def test_job_settings_and_pricing(self):
        for job in campaign.fleet_cells(campaign.W1):
            self.assertEqual(job["frame_packing"], "pack")
            self.assertEqual(job["coordinator_cache_bytes"], 0)
            self.assertEqual(job["backend"], "tidehunter_nvme_rdma")
            self.assertEqual(job["owner_count"], 5)
            self.assertEqual(job["coordinator_read_memory_allowance_bytes"], 10804527104)
            self.assertFalse(job.get("read_lanes"))
            self.assertFalse(job.get("live_poll_queues"))
        w3 = campaign.fleet_cells(campaign.W3)
        self.assertEqual([job["value_size"] for job in w3], [4096, 1024, 16384])
        for job in w3:
            self.assertEqual(job["backend"], "native")
            self.assertEqual(job["frame_packing"], "off")
        self.assertEqual(
            [w["name"] for w in w3[2]["paper"]["workloads"]],
            [w["name"] for w in paper_campaign.parallel_device_workloads()])
        w2 = campaign.fleet_cells(campaign.W2)[0]
        self.assertEqual(w2["case_kind"], "sui_restore")
        self.assertEqual(w2["selection"], campaign.W2)
        self.assertEqual(w2["epoch"], 1287)
        self.assertEqual(w2["owners_per_database"], 5)
        self.assertEqual(w2["databases"], [
            "live/store/perpetual", "live/checkpoints",
            "live/store/epoch_1287", "live/store/epoch_1288"])
        prices = {}
        for selection in (campaign.W1, campaign.W3, campaign.W2):
            spec = campaign.cloud_spec(selection)
            dry = campaign.dry_run(spec)
            prices[selection] = (dry["reservation_hours"], dry["ceiling_cents"],
                                 dry["campaign"]["estimated_cents"])
            self.assertTrue(dry["fits_window"])
            self.assertEqual(campaign.admit_spec(spec), campaign.fleet_cells(selection))
        self.assertEqual(prices[campaign.W1], (6, 14500, 8766))
        self.assertEqual(prices[campaign.W3], (5, 2015, 1048))
        self.assertEqual(prices[campaign.W2], (4, 9668, 5589))
        dry = manual_campaign.dry_run(campaign.cloud_spec(campaign.W1))
        self.assertEqual(dry["reservation_hours"], 6)

    def test_workload_document_overrides_lanes_and_polled_queues(self):
        options = {"path": "/tmp/db", "external_remote_config": {
            "read_lanes": 8,
            "live_nvme": {"queue_geometry": {"io_queues": 4, "queue_size": 128,
                                              "poll_queues": 0},
                           "polled_writes": False}}}
        calls = []
        api = mock.MagicMock()
        api.dump.side_effect = lambda path, value: calls.append((path, value))
        workload = {"name": "sweep-read-c64-lanes16", "read_lanes": 16}
        path = paper_campaign._workload_config_document(
            Path("/tmp/case"), None, options, workload, api)
        self.assertEqual(path.name, "paper-config-row-sweep-read-c64-lanes16.json")
        document = calls[-1][1]
        self.assertEqual(document["external_remote_config"]["read_lanes"], 16)
        self.assertEqual(
            document["external_remote_config"]["live_nvme"]["queue_geometry"]["poll_queues"], 0)
        workload = {"name": "sweep-write-c1-polled", "live_poll_queues": 1,
                    "live_polled_writes": True}
        paper_campaign._workload_config_document(
            Path("/tmp/case"), None, options, workload, api)
        live = calls[-1][1]["external_remote_config"]["live_nvme"]
        self.assertEqual(live["queue_geometry"]["poll_queues"], 1)
        self.assertTrue(live["polled_writes"])


if __name__ == "__main__":
    unittest.main()
