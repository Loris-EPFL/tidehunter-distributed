import copy
import json
import tempfile
import unittest
import next_fleet_campaign
from pathlib import Path
from unittest import mock

import cloud_campaign
import fair_campaign
import gcp_qualify_bootstrap
import manual_campaign
import matched_settings
import next_fleet_campaign as campaign


def _measured(selection):
    """The cells of one window without its probe case."""
    return [job for job in campaign.fleet_cells(selection) if not job.get("probe")]
import paper_campaign


def _package_fixture(directory):
    """A sealed package tree that carries the full-profile runtime files."""
    root = Path(directory) / "package-fixture"
    package = root / "package"
    package.mkdir(parents=True)
    qualification = root / "qualification"
    qualification.mkdir(parents=True)
    (qualification / "qualified.json").write_text("{}\n")
    files = ["build.json", "runtime/bin/kv-research",
             *gcp_qualify_bootstrap.FULL_PROFILE_RUNTIME_FILES]
    for name in files:
        path = package / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/bin/sh\nexit 0\n" if name.endswith("kv-research")
                        else "{}\n")
        if name.endswith("kv-research"):
            path.chmod(0o755)
    (package / "manifest.json").write_text(
        json.dumps({"files": {name: {"sha256": "0" * 64} for name in files}}))
    (root / "package-receipt.json").write_text("{}\n")
    return str(root)


def setUpModule():
    # The run's single-node batch reads are off here: these tests hold the
    # six-window set, whose two arms run the same rows.
    for patch in (mock.patch.object(next_fleet_campaign, "NATIVE_BATCH_READS", False),
                  mock.patch.dict(next_fleet_campaign.NATIVE_FLEET,
                                  {"fills": ((4096, True), (16384, False))}),
                  mock.patch.dict(next_fleet_campaign._CACHE, clear=True)):
        patch.start()
        unittest.addModuleCleanup(patch.stop)


class NextFleetCampaignTest(unittest.TestCase):
    def test_selections_profiles_and_row_layouts(self):
        for selection in campaign.PAPER_SELECTIONS:
            self.assertEqual(fair_campaign.selection_profile(selection),
                             "next-fleet")
            self.assertTrue(cloud_campaign.is_parallel_selection(selection))
            self.assertTrue(cloud_campaign.requires_paper_client(selection))
        self.assertEqual(fair_campaign.selection_profile(campaign.W2),
                         "sui-restore")
        self.assertEqual(fair_campaign.selection_profile(campaign.W2N),
                         "sui-restore")
        self.assertFalse(cloud_campaign.requires_paper_client(campaign.W2))
        self.assertFalse(cloud_campaign.requires_paper_client(campaign.W2N))
        self.assertEqual(cloud_campaign.selection_owner_hosts(campaign.W2), 5)
        self.assertEqual(cloud_campaign.selection_owner_hosts(campaign.W2N), 0)
        self.assertEqual(cloud_campaign.selection_owner_hosts(campaign.W1A), 5)
        self.assertEqual(cloud_campaign.selection_owner_hosts(campaign.W1B), 5)
        self.assertEqual(cloud_campaign.selection_owner_hosts(campaign.W3A), 0)
        self.assertEqual(cloud_campaign.selection_owner_hosts(campaign.W3B), 0)
        # A distributed paper window starts with its probe case.
        self.assertTrue(campaign.fleet_cells(campaign.W1A)[0]["probe"])
        self.assertEqual([job["value_size"] for job in _measured(campaign.W1A)],
                         [4096, 16384])
        self.assertEqual([job["value_size"] for job in campaign.fleet_cells(campaign.W3A)],
                         [4096, 16384])
        self.assertEqual(len(campaign.fleet_cells(campaign.W2)), 1)
        self.assertEqual(len(campaign.fleet_cells(campaign.W2N)), 1)
        self.assertEqual(campaign.LAUNCH_ORDER,
                         ("w2", "w2n", "w1a", "w1b", "w3a", "w3b"))

    def test_both_arms_run_the_same_rows_in_the_same_order(self):
        wide = ["read-c1", "read-c4", "read-c8", "read-c16", "read-c1-again",
                "read-c16-again", "sweep-read-c64", "sweep-read-c256", "write-c1",
                "write-c8", "write-c16", "mix50-c8", "mix50-c16", "sweep-write-c64",
                "write-batch-k16-c16", "read-c16-post", "read-batch-k16-c16",
                "read-batch-k16-c1"]
        narrow = [name for name in wide if not name.startswith("sweep-")]
        for dist, native, size in ((campaign.W1A, campaign.W3A, 4096),
                                   (campaign.W1A, campaign.W3A, 16384),
                                   (campaign.W1B, campaign.W3B, 1024)):
            jobs = {selection: next(job for job in _measured(selection)
                                    if job["value_size"] == size)
                    for selection in (dist, native)}
            names = {selection: [row["name"] for row in job["paper"]["workloads"]]
                     for selection, job in jobs.items()}
            expected = narrow if size == 16384 else wide
            self.assertEqual(names[native], expected)
            # The polled read is a distributed transport option beside read-c1.
            self.assertEqual(names[dist], expected if size == 16384 else
                             expected[:1] + ["sweep-read-c1-polled"] + expected[1:])
            matched_settings.compare_arm_jobs(jobs[native], jobs[dist])
        jobs[campaign.W3B]["paper"]["workloads"].pop()
        with self.assertRaisesRegex(matched_settings.MatchedSettingsError, "rows or their order"):
            matched_settings.compare_arm_jobs(jobs[campaign.W3B], jobs[campaign.W1B])

    def test_a_repeat_window_runs_only_the_listed_rows(self):
        full = _measured(campaign.W1A)
        keep = {4096: ["write-c1", "write-c8"]}
        drops = sorted(f"{cell['value_size']}:{row['name']}" for cell in full
                       for row in cell["paper"]["workloads"]
                       if row["name"] not in keep.get(cell["value_size"], ()))
        spec = campaign.cloud_spec(campaign.W1A, drops)
        cells = fair_campaign.admit_guest_spec(spec)
        self.assertTrue(cells[0]["probe"])
        self.assertEqual([(cell["value_size"], [row["name"] for row in cell["paper"]["workloads"]])
                          for cell in cells[1:]], [(4096, keep[4096])])
        self.assertNotEqual(cells[1]["case_id"], full[0]["case_id"])
        self.assertEqual(campaign.admit_spec(spec), cells)
        budget = {**fair_campaign.fair_budget_document(selection=campaign.W1A)["campaign"],
                  "spent_usd": 1975.31}
        fair_campaign.admit_window_budget(spec, (), {"campaign": budget}, 2400.0)
        # The guest refuses a cell that is not the reviewed one with fewer rows.
        other = copy.deepcopy(cells[1])
        other["paper"]["measurement_seconds"] = 1
        with self.assertRaisesRegex(ValueError, "differs from the reviewed"):
            fair_campaign.admit_reviewed_case(other)
        with self.assertRaisesRegex(ValueError, "reviewed rows"):
            campaign.cloud_spec(campaign.W1A, ["4096:no-such-row"])

    def test_host_setup_min_free_is_owner_only(self):
        w1 = campaign.FLEET_BY_SELECTION[campaign.W1A]["host_setup"]
        self.assertEqual(w1["owner_min_free_bytes"], 1024 ** 3)
        self.assertIsNone(w1["coordinator_min_free_bytes"])
        self.assertIsNone(w1["twin_min_free_bytes"])
        self.assertEqual(campaign.FLEET_BY_SELECTION[campaign.W1B]["host_setup"], w1)
        for selection in (campaign.W3A, campaign.W3B, campaign.W2N):
            setup = campaign.FLEET_BY_SELECTION[selection]["host_setup"]
            self.assertIsNone(setup.get("owner_min_free_bytes"))
            self.assertIsNone(setup.get("twin_min_free_bytes"))

    def test_job_settings_and_pricing(self):
        for job in (campaign.fleet_cells(campaign.W1A)
                    + campaign.fleet_cells(campaign.W1B)):
            self.assertEqual(job["frame_packing"], "pack")
            self.assertEqual(job["coordinator_cache_bytes"], 0)
            self.assertEqual(job["backend"], "tidehunter_nvme_rdma")
            self.assertEqual(job["owner_count"], 5)
            self.assertEqual(job["coordinator_read_memory_allowance_bytes"], 512 * 1024**2)
            self.assertFalse(job.get("read_lanes"))
            self.assertFalse(job.get("live_poll_queues"))
        for job in (campaign.fleet_cells(campaign.W3A)
                    + campaign.fleet_cells(campaign.W3B)):
            self.assertEqual(job["backend"], "native")
            self.assertEqual(job["frame_packing"], "off")
        w2 = campaign.fleet_cells(campaign.W2)[0]
        self.assertEqual(w2["case_kind"], "sui_restore")
        self.assertEqual(w2["selection"], campaign.W2)
        self.assertEqual(w2["epoch"], 1287)
        self.assertEqual(w2["owners_per_database"], 5)
        self.assertEqual(w2["num_verify_threads"], 16)
        self.assertEqual(w2["num_parallel_ingest"], 14)
        self.assertEqual(w2["sui_tool_sha256"], campaign.W2_SUI_TOOL_SHA256)
        self.assertEqual(w2["databases"], [
            "live/store/perpetual", "live/checkpoints",
            "live/store/epoch_1287", "live/store/epoch_1288"])
        self.assertNotIn(
            "memory_gauge_interval_secs", w2,
            "the W2 sharded config keeps the native default memory-gauge interval")
        w2n = campaign.fleet_cells(campaign.W2N)[0]
        self.assertEqual(w2n["case_kind"], "sui_restore")
        self.assertEqual(w2n["selection"], campaign.W2N)
        self.assertEqual(w2n["backend"], "native")
        self.assertNotIn("owner_count", w2n)
        self.assertNotIn("owner_hosts", w2n)
        self.assertNotIn("owner_topology", w2n)
        self.assertEqual(w2n["num_verify_threads"], 16)
        self.assertEqual(w2n["num_parallel_ingest"], 14)
        self.assertEqual(w2n["sui_tool_sha256"], campaign.W2N_SUI_TOOL_SHA256)
        self.assertNotEqual(campaign.W2_SUI_TOOL_SHA256, campaign.W2N_SUI_TOOL_SHA256)
        self.assertEqual(w2n["databases"], w2["databases"])
        self.assertNotIn(
            "memory_gauge_interval_secs", w2n,
            "the W2N native run keeps the engine default memory-gauge interval")
        prices = {}
        for selection in (campaign.W2, campaign.W1A, campaign.W1B,
                          campaign.W3A, campaign.W3B, campaign.W2N):
            spec = campaign.cloud_spec(selection)
            dry = campaign.dry_run(spec)
            prices[selection] = (dry["reservation_hours"], dry["ceiling_cents"],
                                 dry["campaign"]["estimated_cents"])
            self.assertTrue(dry["fits_window"])
            self.assertEqual(campaign.admit_spec(spec), campaign.fleet_cells(selection))
            self.assertEqual(spec["client_memory_mib"], 101 * 1024)
            self.assertEqual(spec["fleet_memory_mib"],
                             101 * 1024 if selection in (campaign.W2N, campaign.W3A, campaign.W3B)
                             else 108 * 1024)
        self.assertEqual(prices[campaign.W2], (4, 9668, 3616))
        self.assertEqual(prices[campaign.W1A], (4, 9668, 5858))
        self.assertEqual(prices[campaign.W1B], (4, 9668, 5189))
        self.assertEqual(prices[campaign.W3A], (4, 1612, 984))
        self.assertEqual(prices[campaign.W3B], (3, 1210, 672))
        self.assertEqual(prices[campaign.W2N], (4, 1612, 603))
        for selection in (campaign.W1B, campaign.W3A, campaign.W3B):
            self.assertEqual(
                campaign.cloud_spec(selection)["image_receipt_from"], campaign.W1A)
        for selection in (campaign.W2, campaign.W1A):
            self.assertNotIn("image_receipt_from", campaign.cloud_spec(selection))
        self.assertEqual(
            campaign.cloud_spec(campaign.W2N)["image_receipt_from"], campaign.W2)
        n2 = campaign.cloud_spec(campaign.W2N)
        self.assertEqual(n2["mode"], cloud_campaign.NATIVE_TWIN_MODE)
        self.assertEqual(n2["owner_hosts"], 0)
        self.assertEqual(n2["backends"], ["native"])
        self.assertIsNotNone(n2["native_twin"])
        self.assertEqual(campaign.cloud_spec(campaign.W2)["owner_hosts"], 5)
        dry = manual_campaign.dry_run(campaign.cloud_spec(campaign.W2N))
        self.assertEqual(dry["reservation_hours"], 4)
        plan = campaign.plan(spent_cents=80542)
        self.assertEqual([row["fleet"] for row in plan["windows"]],
                         [campaign.W2, campaign.W2N, campaign.W1A,
                          campaign.W1B, campaign.W3A, campaign.W3B])
        self.assertEqual([row["launchable"] for row in plan["windows"]],
                         [True] * 6)
        self.assertEqual([row["budget"]["spent_cents"] for row in plan["windows"]],
                         [80542, 84158, 84761, 90619, 95808, 96792])
        self.assertEqual([row["budget"]["estimated_cents"] for row in plan["windows"]],
                         [3616, 603, 5858, 5189, 984, 672])
        self.assertEqual([row["budget"]["ceiling_cents"] for row in plan["windows"]],
                         [9668, 1612, 9668, 9668, 1612, 1210])
        self.assertEqual(plan["image_receipt"], {
            "minted_by": campaign.W1A,
            "pinned_by": [campaign.W1B, campaign.W3A, campaign.W3B]})
        self.assertEqual(plan["restore_image_receipt"], {
            "minted_by": campaign.W2, "pinned_by": [campaign.W2N]})
        self.assertEqual((plan["budget"]["cap_usd"], plan["budget"]["stop_usd"]),
                         (2500.0, 2400.0))
        self.assertEqual((plan["estimated_cents"], plan["admitted_ceiling_cents"]),
                         (16922, 33438))
        self.assertEqual(plan["launchable_windows"], 6)
        text = campaign.format_plan(plan)
        self.assertNotIn("NOT LAUNCHABLE", text)
        refused = campaign.format_plan(campaign.plan(spent_cents=250000))
        self.assertIn("NOT LAUNCHABLE fair_sui_restore:", refused)

    def test_caps_and_admission_for_all_six_windows(self):
        base = fair_campaign.fair_budget_document()["campaign"]
        self.assertEqual((base["cap_usd"], base["watch_stop_usd"]),
                         (900.0, 900.0))
        for selection in (campaign.W2, campaign.W1A, campaign.W1B,
                          campaign.W3A, campaign.W3B, campaign.W2N):
            budget = fair_campaign.fair_budget_document(
                selection=selection)["campaign"]
            self.assertEqual((budget["cap_usd"], budget["watch_stop_usd"]),
                             (2500.0, 2400.0))
        for row in campaign.plan(spent_cents=0)["windows"]:
            selection = row["fleet"]
            spec = campaign.cloud_spec(selection)
            budget = {**fair_campaign.fair_budget_document(
                selection=selection)["campaign"],
                "spent_usd": row["budget"]["spent_cents"] / 100}
            admitted = fair_campaign.admit_window_budget(
                spec, (), {"campaign": budget}, 2400.0)
            self.assertEqual((admitted["cap_usd"], admitted["watch_stop_usd"]),
                             (2500.0, 2400.0))
        fresh_budget = {**fair_campaign.fair_budget_document(
            selection=campaign.W2)["campaign"], "spent_usd": 0.0}
        admitted = fair_campaign.admit_window_budget(
            campaign.cloud_spec(campaign.W2), (),
            {"campaign": fresh_budget}, 2400.0)
        self.assertEqual((admitted["cap_usd"], admitted["watch_stop_usd"]),
                         (2500.0, 2400.0))
        with self.assertRaisesRegex(ValueError, "watch stop"):
            fair_campaign.admit_window_budget(
                campaign.cloud_spec(campaign.W2), (),
                {"campaign": fresh_budget}, 1000.0)

    def test_duration_model_matches_measured_next_window(self):
        # out-next-w1w3-cec86c89 measured wall time: completed phase elapsed
        # plus the 30 s gap before each row.
        w1 = _measured(campaign.W1A)[0]["paper"]["workloads"] * 2
        measured_w1_32 = 986.98 + 24.916 + 4948.2 + 32 * 30
        modeled_w1_32 = campaign.modeled_case_seconds(campaign.W1A, 4096, w1[:32])
        self.assertLess(abs(modeled_w1_32 - measured_w1_32) / measured_w1_32, 0.01)

        # The 23 rows W3 4 KiB ran then, by kind: the model charges no more.
        write, read, mix = {"kind": "write"}, {"kind": "read"}, {"kind": "mix50"}
        measured_rows = [write] * 4 + [read] * 4 + [write] * 2 + [mix] * 6 + [read] * 13
        measured_w3_4k = 7549.8
        modeled_w3_4k = campaign.modeled_case_seconds(campaign.W3A, 4096, measured_rows)
        self.assertLess(abs(modeled_w3_4k - measured_w3_4k) / measured_w3_4k, 0.01)
        self.assertGreater(campaign.modeled_case_seconds(campaign.W1B, 1024) / 3600,
                           1.5)
        for selection in campaign.PAPER_SELECTIONS:
            spec = campaign.cloud_spec(selection)
            fleet = campaign.FLEET_BY_SELECTION[selection]
            for value_size, _ in fleet["fills"]:
                self.assertGreaterEqual(
                    spec["case_deadline_seconds"],
                    campaign.modeled_case_seconds(selection, value_size))

    def test_emit_five_draft_windows_with_caps_and_pins(self):
        template = {
            "repo": "/repo", "package_dir": "/package", "revision": "a" * 40,
            "wheels": [], "base_image": "projects/p/global/images/i",
            "base_image_id": "1", "rdma_device": "irdma0",
            "qualified_package": {"sha256": "b" * 64,
                                  "manifest_sha256": "c" * 64,
                                  "source_sha256": "d" * 64,
                                  "binary_sha256": "e" * 64},
            "source_tree_sha256": "f" * 64, "output_root": "/out",
            "config": {
                "project_id": "mysten-research",
                "bucket": "mysten-research-bench-artifacts",
                "service_account":
                    "bench-guest@mysten-research.iam.gserviceaccount.com",
                "machine_type": "z4m-highmem-16", "max_distance": 3,
                "image": "", "image_qualification": None,
                "candidates": [{"zone": "us-central1-a",
                                "ordinary_subnet": "o", "rdma_subnet": "r",
                                "network_profile": "n"}]}}
        with tempfile.TemporaryDirectory() as tmp:
            template["package_dir"] = _package_fixture(tmp)
            with mock.patch.object(manual_campaign, "_admit_package",
                                   return_value=None):
                paths = fair_campaign.emit_launch(
                    Path(tmp) / "launch", "next-fleet", template,
                    spent_cents=80542)
            expected = [
                ("01-fair_sui_restore", False),
                ("02-fair_sui_restore_native", True),
                ("03-fair_nextfleet_w1a", False),
                ("04-fair_nextfleet_w1b", True),
                ("05-fair_nextfleet_w3a", True),
                ("06-fair_nextfleet_w3b", True),
            ]
            self.assertEqual([Path(path).name for path in paths],
                             [stem + "-go.json" for stem, _ in expected])
            for path, (stem, pinned) in zip(paths, expected):
                go = json.loads(Path(path).read_text())
                self.assertEqual(go["execution_status"], "DRAFT")
                self.assertEqual(go["watch_stop_usd"], 2400.0)
                budget = json.loads(Path(go["budget_document"]).read_text())
                self.assertEqual((budget["campaign"]["cap_usd"],
                                  budget["campaign"]["watch_stop_usd"]),
                                 (2500.0, 2400.0))
                self.assertEqual(go["arguments"]["config"]["max_distance"], 1)
                config = go["arguments"]["config"]
                if pinned:
                    self.assertEqual(config["image"], template["base_image"])
                    self.assertEqual(config["qualification_profile"], "full")
                    self.assertIsNone(config["image_qualification"])
                else:
                    self.assertEqual(config["image"], "")
            document = json.loads(
                (Path(tmp) / "launch" / "plan.json").read_text())
            self.assertEqual(document["image_receipt"], {
                "minted_by": campaign.W1A,
                "pinned_by": [campaign.W1B, campaign.W3A, campaign.W3B]})
            self.assertEqual(document["launch_order"],
                             [campaign.W2, campaign.W2N, campaign.W1A,
                              campaign.W1B, campaign.W3A, campaign.W3B])
            self.assertEqual(document["restore_image_receipt"], {
                "minted_by": campaign.W2, "pinned_by": [campaign.W2N]})
            self.assertEqual((document["budget"]["cap_usd"],
                              document["budget"]["stop_usd"]),
                             (2500.0, 2400.0))

    def test_each_restore_window_pins_its_own_sui_tool(self):
        self.assertNotEqual(campaign.W2_SUI_TOOL_SHA256, campaign.W2N_SUI_TOOL_SHA256)
        self.assertEqual(campaign.fleet_cells(campaign.W2)[0]["sui_tool_sha256"],
                         campaign.W2_SUI_TOOL_SHA256)
        self.assertEqual(campaign.fleet_cells(campaign.W2N)[0]["sui_tool_sha256"],
                         campaign.W2N_SUI_TOOL_SHA256)

    def test_workload_document_overrides_polled_queues(self):
        options = {"path": "/tmp/db", "external_remote_config": {
            "live_nvme": {"queue_geometry": {"io_queues": 4, "queue_size": 128,
                                             "poll_queues": 0},
                          "polled_writes": False}}}
        calls = []
        api = mock.MagicMock()
        api.dump.side_effect = lambda path, value: calls.append((path, value))
        workload = {"name": "sweep-write-c1-interrupt", "live_poll_queues": 0,
                    "live_polled_writes": False}
        paper_campaign._workload_config_document(
            Path("/tmp/case"), None, options, workload, api)
        self.assertEqual(calls[-1][0].name,
                         "paper-config-row-sweep-write-c1-interrupt.json")
        workload = {"name": "sweep-write-c1-polled", "live_poll_queues": 1,
                    "live_polled_writes": True}
        paper_campaign._workload_config_document(
            Path("/tmp/case"), None, options, workload, api)
        live = calls[-1][1]["external_remote_config"]["live_nvme"]
        self.assertEqual(live["queue_geometry"]["poll_queues"], 1)
        self.assertTrue(live["polled_writes"])
        self.assertNotIn("read_lanes", calls[-1][1]["external_remote_config"])


class NativeBatchReadTest(unittest.TestCase):
    def test_the_run_reads_each_batch_sequentially_and_in_parallel(self):
        with mock.patch.object(next_fleet_campaign, "NATIVE_BATCH_READS", True), \
             mock.patch.dict(next_fleet_campaign._CACHE, clear=True):
            cell = next_fleet_campaign.fleet_cells(next_fleet_campaign.W3A)[0]
        rows = {row["name"]: row.get("native_read_width")
                for row in cell["paper"]["workloads"]}
        self.assertEqual(rows["read-batch-k16-c16"], None)
        self.assertEqual((rows["read-batch-k16-c16-w4"], rows["read-batch-k16-c1-w16"]),
                         (4, 16))
        self.assertEqual(len(rows), 7)


if __name__ == "__main__":
    unittest.main()
