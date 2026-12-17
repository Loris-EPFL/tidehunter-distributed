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
        self.assertEqual(fair_campaign.selection_profile(campaign.W2N), "sui-restore")
        self.assertTrue(cloud_campaign.is_parallel_selection(campaign.W1))
        self.assertTrue(cloud_campaign.is_parallel_selection(campaign.W3))
        self.assertFalse(cloud_campaign.requires_paper_client(campaign.W2))
        self.assertFalse(cloud_campaign.requires_paper_client(campaign.W2N))
        self.assertEqual(cloud_campaign.selection_owner_hosts(campaign.W2N), 0)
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

    def test_host_setup_min_free_is_owner_only(self):
        w1 = campaign.FLEET_BY_SELECTION[campaign.W1]["host_setup"]
        self.assertEqual(w1["owner_min_free_bytes"], 1024**3)
        self.assertIsNone(w1["coordinator_min_free_bytes"])
        self.assertIsNone(w1["twin_min_free_bytes"])
        for selection in (campaign.W3, campaign.W2N):
            setup = campaign.FLEET_BY_SELECTION[selection]["host_setup"]
            self.assertIsNone(setup.get("owner_min_free_bytes"))
            self.assertIsNone(setup.get("twin_min_free_bytes"))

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
        self.assertEqual(w2["num_verify_threads"], 16)
        self.assertEqual(w2["num_parallel_ingest"], 8)
        self.assertEqual(w2["sui_tool_sha256"], campaign.W2_SUI_TOOL_SHA256)
        self.assertEqual(w2["databases"], [
            "live/store/perpetual", "live/checkpoints",
            "live/store/epoch_1287", "live/store/epoch_1288"])
        w2n = campaign.fleet_cells(campaign.W2N)[0]
        self.assertEqual(w2n["case_kind"], "sui_restore")
        self.assertEqual(w2n["selection"], campaign.W2N)
        self.assertEqual(w2n["backend"], "native")
        self.assertNotIn("owner_count", w2n)
        self.assertNotIn("owner_hosts", w2n)
        self.assertNotIn("owner_topology", w2n)
        self.assertEqual(w2n["num_verify_threads"], 16)
        self.assertEqual(w2n["num_parallel_ingest"], 8)
        self.assertEqual(w2n["sui_tool_sha256"], campaign.W2N_SUI_TOOL_SHA256)
        self.assertNotEqual(campaign.W2_SUI_TOOL_SHA256, campaign.W2N_SUI_TOOL_SHA256)
        self.assertEqual(w2n["databases"], w2["databases"])
        prices = {}
        for selection in (campaign.W2, campaign.W2N):
            spec = campaign.cloud_spec(selection)
            dry = campaign.dry_run(spec)
            prices[selection] = (dry["reservation_hours"], dry["ceiling_cents"],
                                 dry["campaign"]["estimated_cents"])
            self.assertTrue(dry["fits_window"])
            self.assertEqual(campaign.admit_spec(spec), campaign.fleet_cells(selection))
        # The measured next-fleet model prices W1 and W3 above the 6 h route
        # ceiling: the specs stay constructible, dry_run reports the non-fit
        # and admission refuses the window.
        for selection in (campaign.W1, campaign.W3):
            spec = campaign.cloud_spec(selection)
            self.assertEqual(campaign.admit_spec(spec), campaign.fleet_cells(selection))
            self.assertGreater(spec["reservation_hours"], campaign.MAX_RESERVATION_HOURS)
            fleet = campaign.FLEET_BY_SELECTION[selection]
            for value_size, _ in fleet["fills"]:
                self.assertGreaterEqual(
                    spec["case_deadline_seconds"],
                    campaign.modeled_case_seconds(selection, value_size))
            dry = campaign.dry_run(spec)
            self.assertFalse(dry["fits_window"])
            self.assertIn("route admits at most 6 h", dry["campaign"]["error"])
        self.assertEqual(prices[campaign.W2], (4, 9668, 3616))
        self.assertEqual(prices[campaign.W2N], (4, 1612, 603))
        n2 = campaign.cloud_spec(campaign.W2N)
        self.assertEqual(n2["mode"], cloud_campaign.NATIVE_TWIN_MODE)
        self.assertEqual(n2["owner_hosts"], 0)
        self.assertEqual(n2["backends"], ["native"])
        self.assertIsNotNone(n2["native_twin"])
        self.assertEqual(campaign.cloud_spec(campaign.W2)["owner_hosts"], 5)
        dry = manual_campaign.dry_run(campaign.cloud_spec(campaign.W2N))
        self.assertEqual(dry["reservation_hours"], 4)
        plan = campaign.plan(spent_cents=72503)
        self.assertEqual([row["fleet"] for row in plan["windows"]],
                         [campaign.W1, campaign.W3, campaign.W2, campaign.W2N])
        self.assertEqual([row["launchable"] for row in plan["windows"]],
                         [False, False, True, True])
        self.assertEqual(plan["first_refused_window"]["fleet"], campaign.W1)
        text = campaign.format_plan(plan)
        self.assertIn("NOT LAUNCHABLE fair_nextfleet_w1:", text)
        self.assertIn("NOT LAUNCHABLE fair_nextfleet_w3:", text)
        self.assertIn("route admits at most 6 h", text)
        base = fair_campaign.fair_budget_document()["campaign"]
        self.assertEqual((base["cap_usd"], base["watch_stop_usd"]), (900.0, 900.0))
        for selection in (campaign.W1, campaign.W3):
            self.assertEqual(fair_campaign.fair_budget_document(selection=selection)["campaign"],
                             base)
        for selection in (campaign.W2, campaign.W2N):
            budget = fair_campaign.fair_budget_document(selection=selection)["campaign"]
            self.assertEqual((budget["cap_usd"], budget["watch_stop_usd"]), (1000.0, 1000.0))
        rows = {row["fleet"]: row for row in plan["windows"]}
        for selection in (campaign.W1, campaign.W3):
            self.assertEqual((rows[selection]["budget"]["cap_cents"],
                              rows[selection]["budget"]["stop_cents"]), (90000, 90000))
        for selection in (campaign.W2, campaign.W2N):
            self.assertEqual((rows[selection]["budget"]["cap_cents"],
                              rows[selection]["budget"]["stop_cents"]), (100000, 100000))

    def test_restore_selection_caps_admit_only_at_1000(self):
        base = fair_campaign.fair_budget_document()["campaign"]
        for selection in (campaign.W2, campaign.W2N):
            spec = campaign.cloud_spec(selection)
            budget = fair_campaign.fair_budget_document(selection=selection)["campaign"]
            self.assertNotEqual(base["cap_usd"], budget["cap_usd"])
            with self.assertRaisesRegex(ValueError, "reviewed budget"):
                fair_campaign.admit_window_budget(
                    spec, (), {"campaign": {**base, "spent_usd": 823.17}}, 1000.0)
            admitted = fair_campaign.admit_window_budget(
                spec, (), {"campaign": {**budget, "spent_usd": 823.17}}, 1000.0)
            self.assertEqual((admitted["cap_usd"], admitted["watch_stop_usd"]),
                             (1000.0, 1000.0))
        fresh_plan = campaign.plan(spent_cents=0)
        rows = {row["fleet"]: row for row in fresh_plan["windows"]}
        self.assertEqual(rows[campaign.W2]["budget"]["spent_cents"], 0)
        self.assertEqual(rows[campaign.W2N]["budget"]["spent_cents"], 3616)
        fresh = fair_campaign.admit_window_budget(
            campaign.cloud_spec(campaign.W2), (),
            {"campaign": {**fair_campaign.fair_budget_document(
                selection=campaign.W2)["campaign"], "spent_usd": 0}}, 1000.0)
        self.assertEqual((fresh["cap_usd"], fresh["watch_stop_usd"]), (1000.0, 1000.0))
        for selection in (campaign.W1, campaign.W3):
            spec = campaign.cloud_spec(selection)
            with self.assertRaisesRegex(ValueError, "watch stop"):
                fair_campaign.admit_window_budget(
                    spec, (), {"campaign": {**fair_campaign.fair_budget_document(
                        selection=selection)["campaign"], "spent_usd": 725.03}}, 1000.0)

    def test_duration_model_matches_measured_next_window(self):
        # out-next-w1w3-cec86c89 measured wall time: completed phase elapsed
        # plus the 30 s gap before each row.
        w1 = campaign.fleet_cells(campaign.W1)[0]["paper"]["workloads"]
        measured_w1_32 = 986.98 + 24.916 + 4948.2 + 32 * 30
        modeled_w1_32 = campaign.modeled_case_seconds(campaign.W1, 4096, w1[:32])
        self.assertLess(abs(modeled_w1_32 - measured_w1_32) / measured_w1_32, 0.01)

        measured_w3_4k = 7549.8
        modeled_w3_4k = campaign.modeled_case_seconds(campaign.W3, 4096)
        self.assertLess(abs(modeled_w3_4k - measured_w3_4k) / measured_w3_4k, 0.01)
        self.assertGreater(modeled_w3_4k, 7000)

        w3_1k = campaign.fleet_cells(campaign.W3)[1]["paper"]["workloads"]
        # The partial run completed matrix rows 0..10 and 12..18 (row 11 was
        # skipped by the 200 s reopen bound, then the window deadline stopped
        # it at row 19).
        completed = [w for i, w in enumerate(w3_1k) if i <= 18 and i != 11]
        self.assertEqual(len(completed), 18)
        measured_w3_1k = 465.368 + 80.035 + 7030.9 + 18 * 30
        modeled_w3_1k = campaign.modeled_case_seconds(campaign.W3, 1024, completed)
        self.assertLess(abs(modeled_w3_1k - measured_w3_1k) / measured_w3_1k, 0.02)

        # The measured model also exposes the full-window overrun: neither
        # W1 nor W3 fits one six-hour reservation.
        self.assertGreater(campaign.modeled_case_seconds(campaign.W1, 1024) / 3600, 2.5)
        for selection in (campaign.W1, campaign.W3):
            modeled = sum(campaign.modeled_case_seconds(selection, value_size)
                          for value_size, _ in campaign.FLEET_BY_SELECTION[selection]["fills"])
            self.assertGreater((modeled + campaign.PLAN_FLEET_SECONDS) / 3600, 6.0)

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
