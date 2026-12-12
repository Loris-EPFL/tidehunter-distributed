"""Exact write-engine arms and perpetual replay deployment contracts."""
import copy
import csv
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import analyze
import campaign as runner
import cloud_campaign as campaign
import cloud_controller as controller
import cloud_package

SELECTION = "nvmeof_p9_write_engine"


class WriteEngineTests(unittest.TestCase):
    def test_p13_keeps_controls_and_put_workload_shape(self):
        selection = "nvmeof_p13_write_engine"
        legacy = campaign.make_focused_matrix(SELECTION)
        jobs = campaign.make_focused_matrix(selection)
        self.assertEqual(len({job["case_id"] for job in jobs}), 50)
        for arm, prewrite in (("file", False), ("prewritten", True)):
            spec = {"mode": "focused", "selection": selection, "owner_hosts": 2, "arms": [arm]}
            selected = controller.controller_matrix(spec)
            self.assertEqual(selected, [job for job in jobs if job["arm"] == arm])
            self.assertEqual(len(selected), 25)
            self.assertTrue(all("checkpoint_pipeline_depth" not in job for job in selected[:-6]))
            self.assertEqual([(job["checkpoint_pipeline_depth"], job["durability_tier"]) for job in selected[-6:]],
                             [(depth, tier) for depth in (2, 4, 8) for tier in ("synchronous", "native")])
            puts = [job for job in selected if job["case_kind"] == "remote_put"]
            self.assertEqual(len(puts), 8)
            self.assertEqual({(job["concurrency"], job["durability_tier"]) for job in puts},
                             {(c, t) for c in (8, 16, 32, 64) for t in ("synchronous", "native")})
            replay = [job for job in selected if job["case_kind"] == "mainnet_replay"]
            self.assertEqual(len(replay), 16)
            self.assertEqual({(job["concurrency"], job["durability_tier"]) for job in replay},
                             {(n, t) for n in (4, 8, 16, 32, 64) for t in ("synchronous", "native")})
            self.assertEqual(sum(job["case_kind"] == "live_read" for job in selected), 1)
            for job in selected:
                self.assertIs(job["owner_wal_prewrite"], prewrite)
                self.assertEqual(campaign.job_owner_hosts(job), 2)
                if job in puts:
                    self.assertEqual(job["value_size"], 512)
                if job in replay:
                    source_c = 16
                else:
                    source_c = {8: 16, 32: 64}.get(job["concurrency"], job["concurrency"])
                source = next(j for j in legacy if j["arm"] == arm and j["case_kind"] == job["case_kind"]
                              and j["durability_tier"] == job["durability_tier"] and j["concurrency"] == source_c)
                expected = dict(source, case_id=job["case_id"], selection=selection,
                                concurrency=job["concurrency"], profile=job["profile"])
                if job in replay:
                    n = job["concurrency"]
                    deadline, estimate = {4: (1000, 480), 8: (800, 240)}.get(n, (600, 120))
                    depth = job.get("checkpoint_pipeline_depth")
                    expected["measurement_sizing"] = dict(
                        source["measurement_sizing"], case_deadline_seconds=deadline, expected_case_seconds=estimate)
                    profile = (source["profile"] if n == 16
                               else f"G35S-mainnet-perpetual-c{n}-separate-o2")
                    if depth is not None:
                        expected["checkpoint_pipeline_depth"] = depth
                        profile = f"G35S-mainnet-perpetual-c16-k{depth}-separate-o2"
                    self.assertEqual(job["profile"], profile)
                    options = {"path": "/tmp/perpetual-db",
                               "external_remote_config": {"storage": {"database": [7] * 16}}}
                    config = campaign.make_run_config(job, Path("/tmp/replay-case"), options, "a" * 40, deadline)
                    self.assertEqual(config["execution"]["concurrency"], n)
                    if depth is None:
                        self.assertNotIn("checkpoint_pipeline_depth", config["workload"])
                    else:
                        self.assertEqual(n, 16)
                        self.assertEqual(config["workload"]["checkpoint_pipeline_depth"], depth)
                        summary = {"status": "completed", "phase_counts": {
                            "scope": "archive-derivable node KV subset, node databases: perpetual",
                            "counts": {name: 4096 * count for name, count in
                                       campaign.PERPETUAL_REPLAY_PER_REPETITION.items()},
                            "unknown_outcomes": 0, "unresolved_workers": 0,
                            "profile": {"functional_qualification": True, "case_identity": {"K": depth},
                                        "pipeline": {"checkpoint_pipeline_depth": depth}}}}
                        campaign.admit_replay_summary(config, summary)
                        summary["phase_counts"]["profile"]["case_identity"]["K"] = 1
                        with self.assertRaisesRegex(ValueError, "pipeline depth differs"):
                            campaign.admit_replay_summary(config, summary)
                    self.assertGreaterEqual(config["execution"]["queue_capacity"], n)
                    self.assertEqual(config["limits"]["deadline_seconds"], deadline)
                    owner_seconds = controller.tide_owner_service_seconds(
                        {"case_deadline_seconds": 600}, job, owner_count=2, remaining=1800)
                    self.assertEqual(owner_seconds, deadline + 300)
                    self.assertEqual(runner.planned_timing_rows(config)["measurement"], 4096 * 510)
                self.assertEqual(job, expected)

    def test_p13_sample_archive_bound_is_separate_from_p9(self):
        selection = "nvmeof_p13_write_engine"
        self.assertNotIn(SELECTION, campaign.WRITE_ENGINE_ARCHIVE_LIMIT_BYTES)
        expected = 11_703_701_504
        with patch.dict(campaign.WRITE_ENGINE_ARCHIVE_LIMIT_BYTES, {selection: expected - 1}):
            with self.assertRaisesRegex(ValueError, "drop cells, not measurement seconds"):
                campaign._write_engine_matrix(selection)

    def test_p16_same_workload_reversed_order_and_diagnostic_isolation(self):
        jobs = campaign.make_focused_matrix(campaign.REDRAIN_AB_SELECTION)
        self.assertEqual(len({j["case_id"] for j in jobs}), 20)
        self.assertEqual(len({j["profile"] for j in jobs}), 20)
        baseline = {(j["durability_tier"], j["concurrency"]): j
                    for j in campaign.make_focused_matrix("nvmeof_p13_write_engine")
                    if j["group"] == "G35W" and j["arm"] == "prewritten"}
        first, second, attribution = jobs[:8], jobs[8:16], jobs[16:]
        def cell(job):
            return job["durability_tier"], job["concurrency"], job["arm"]
        expected = {(tier, c, arm) for tier in ("native", "synchronous") for c in (16, 64)
                    for arm in ("B", "C")}
        self.assertEqual({cell(j) for j in first}, expected)
        self.assertEqual(list(map(cell, first)), list(map(cell, reversed(second))))
        self.assertEqual({j["repeat"] for j in first}, {0})
        self.assertEqual({j["repeat"] for j in second}, {1})
        self.assertEqual({cell(j) for j in attribution}, {row for row in expected if row[1] == 64})
        for job in jobs:
            with self.subTest(case=job["case_id"]):
                tier, c, arm = cell(job)
                traced = job in attribution
                self.assertEqual(job["group"], "G36T" if traced else "G36W")
                self.assertTrue(job["case_id"].startswith(f"{job['group']}-{arm}-r"))
                self.assertIn(f"-{arm}-", job["profile"])
                self.assertNotIn("owner_trace", job)
                omit = {"selection", "group", "profile", "arm", "repeat", "case_id", "remote_config_overrides"}
                if traced:
                    omit.update(("diagnostics", "measurement_sizing"))
                self.assertEqual({k: v for k, v in job.items() if k not in omit},
                                 {k: v for k, v in baseline[tier, c].items() if k not in omit})
                options = {"external_remote_config": {"durable_cut": {"lag_ms": 1234}, "live_nvme": {}}}
                config = campaign.make_run_config(job, Path("/case"), options, "test")
                expected = copy.deepcopy(options["external_remote_config"])
                if arm == "C":
                    expected["leased_submit_redrain"] = False
                self.assertEqual(config["backend"]["options"]["external_remote_config"], expected)
                admission = campaign.make_owner_admission_config(config, 2)
                self.assertEqual(admission["backend"]["options"]["external_remote_config"]["durable_cut"],
                                 expected["durable_cut"])
                self.assertIs(admission["backend"]["options"]["external_remote_config"].get("leased_submit_redrain", True),
                              arm != "C")
                self.assertNotIn("recovery", options["external_remote_config"]["durable_cut"])
                self.assertNotIn("leased_submit_redrain", options["external_remote_config"])
                self.assertEqual(config.get("diagnostics"), {"write_timeline_limit": 2048,
                    "write_timeline_sample_every": 256} if traced else None)
                self.assertNotIn("diagnostics", admission)
                changed = {**job, "remote_config_overrides": {"leased_submit_redrain": True}}
                with self.assertRaisesRegex(ValueError, "exact reviewed M3"):
                    campaign.make_run_config(changed, Path("/case"), options, "test")
                echo = {"configuration": {"client": {"leased_submit_redrain": arm != "C"}}}
                campaign.admit_redrain_arm(job, echo)
                for wrong in (arm == "C", None, int(arm != "C")):
                    echo["configuration"]["client"]["leased_submit_redrain"] = wrong
                    with self.assertRaisesRegex(ValueError, "differs from the reviewed arm"):
                        campaign.admit_redrain_arm(job, echo)

    def test_campaign_b_timed_cells_cannot_reach_their_ceiling_before_their_bound(self):
        # The 2026-11-30 RDMA campaign reached about 200,000 calls/s; a timed
        # cell that hits its ceiling first fails terminal admission.
        # campaign_b_w3 is excluded by decision: its timed write-side cells
        # keep the reviewed five-owner 3,000,000-call ceiling at the 10 s
        # bound (300,000 calls/s, a 1.5x margin over the measured peak),
        # below this test's 400,000 calls/s rule. The assignment pins those
        # operation counts.
        for selection in ("campaign_b_w1", "campaign_b_w2", "campaign_b_twin",
                          "campaign_b_w3_rehearsal"):
            for job in campaign.make_focused_matrix(selection):
                if job.get("measurement_seconds"):
                    with self.subTest(case=job["case_id"]):
                        self.assertGreaterEqual(job["measurement_operations"],
                                                200_000 * 2 * job["measurement_seconds"])

    def test_campaign_b_owner_endpoints_match_the_guest_listener_rule(self):
        # validate_launch on a guest derives each owner's listener from
        # case_owner_job; the prepared document must give the same endpoint.
        import cloud_controller as controller
        for selection in ("campaign_b_w1", "campaign_b_w2", "campaign_b_w3",
                          "campaign_b_w3_rehearsal"):
            jobs = campaign.make_focused_matrix(selection)
            config = {"spec": {"mode": "standard-with-live-nvmeof", "selection": selection,
                               "backends": ["tidehunter_nvme_rdma"]},
                      "jobs": jobs, "fleet": {"data_root": "/data", "nodes": [
                          {"index": i, "address": f"10.0.0.{i + 2}", "rdma_address": f"10.1.0.{i + 2}",
                           "instance_id": f"i-{i + 2:017x}"} for i in range(5)],
                          "coordinator": {"address": "10.0.0.1", "rdma_address": "10.1.0.1"},
                          # The production fleet (gcp_runtime) always names the
                          # client CPU count and memory. Without client_cpus the
                          # prepare budget falls back to the worst case (32
                          # CPUs, 16 automatic read lanes), where the poll-queue
                          # series cells exceed the 16 GiB allowance cap; every
                          # real fleet resolves 8 lanes on the 16-vCPU
                          # coordinator, and the poll cells then derive 10.06
                          # GiB, inside the three-quarter cap of 16384 MiB.
                          "server_cpus": 16, "server_memory_mib": 16384,
                          "client_cpus": 16, "client_memory_mib": 16384}}
            for job in jobs:
                if job.get("profile") == "floor":
                    continue
                with self.subTest(case=job["case_id"]):
                    prep = controller.external_prepare_input(config, job, "/data/cells/" + job["case_id"],
                                                             storage_batches=16384)
                    reviewed = controller.case_owner_job(config, job["case_id"])
                    for index, endpoint in enumerate(prep["addresses"]):
                        host = controller.logical_owner_hosts(config, reviewed)[index]
                        port = 9400 + index if reviewed.get("owner_topology") else 9400
                        self.assertEqual(endpoint, host["address"] + ":" + str(port))

    def test_campaign_b_publication_arm_and_case_limits(self):
        source = campaign.make_focused_matrix(campaign.REDRAIN_AB_SELECTION)[0]
        base = {key: value for key, value in source.items()
                if key != "case_kind" and key != "owner_count"}
        base["owner_count"] = 5
        p_job = {**base, "selection": "campaign_b_w1",
                 "remote_config_overrides": {"parallel_publication": True,
                                             "leased_seal_mode": "work_conserving",
                                             "publication_defer_finalize": True}}
        d_job = {**base, "selection": "campaign_b_w2", "remote_config_overrides": {}}
        executed = {"parallel_publication": True, "leased_seal_mode": "work_conserving",
                    "publication_defer_finalize": True, "read_lanes": 4}
        campaign.admit_publication_arm(p_job, executed)
        for wrong in ({**executed, "parallel_publication": False},
                      {key: value for key, value in executed.items() if key != "parallel_publication"},
                      {**executed, "leased_seal_mode": "adaptive"},
                      {**executed, "publication_defer_finalize": False}):
            with self.assertRaisesRegex(ValueError,
                    "executed remote config does not match the planned publication arm"):
                campaign.admit_publication_arm(p_job, wrong)
        with self.assertRaisesRegex(ValueError,
                "executed remote config does not match the planned publication arm"):
            campaign.admit_publication_arm(p_job, None)
        campaign.admit_publication_arm(d_job, {"read_lanes": 4})
        campaign.admit_publication_arm(d_job, {"parallel_publication": False})
        campaign.admit_publication_arm(d_job, None)
        for wrong in ({"parallel_publication": True}, {"parallel_publication": 1}):
            with self.assertRaisesRegex(ValueError,
                    "executed remote config does not match the planned publication arm"):
                campaign.admit_publication_arm(d_job, wrong)
        # The gate binds campaign-B selections only; other selections pass through.
        campaign.admit_publication_arm(source, {"parallel_publication": True})
        options = {"external_remote_config": {"durable_cut": {"lag_ms": 1234}, "live_nvme": {}}}
        config = campaign.make_run_config(p_job, Path("/case"), options, "test")
        remote = config["backend"]["options"]["external_remote_config"]
        self.assertEqual(remote["parallel_publication"], True)
        self.assertEqual(remote["leased_seal_mode"], "work_conserving")
        self.assertEqual(remote["publication_defer_finalize"], True)
        self.assertEqual(remote["durable_cut"], {"lag_ms": 1234})
        config_d = campaign.make_run_config(d_job, Path("/case"), options, "test")
        self.assertEqual(config_d["backend"]["options"]["external_remote_config"]["durable_cut"],
                         {"lag_ms": 1234})
        self.assertNotIn("parallel_publication",
                         config_d["backend"]["options"]["external_remote_config"])
        w2 = {**base, "selection": "campaign_b_w2", "keys": 5_242_880, "value_size": 65_536,
              "measurement_seconds": 60,
              "case_limits": {"max_keys": 6_000_000, "max_bytes": 377_957_122_048,
                              "deadline_seconds": 3600}}
        config = campaign.make_run_config(w2, Path("/case"), options, "test", 3600)
        limits = config["limits"]
        self.assertGreaterEqual(limits["max_bytes"], w2["keys"] * w2["value_size"])
        self.assertEqual(limits["max_keys"], 6_000_000)
        self.assertEqual(limits["deadline_seconds"], 3600)
        self.assertGreaterEqual(limits["max_operations"],
                                w2["keys"] + w2["warmup_operations"] + w2["measurement_operations"])
        # A rehearsed failure cell shortens the deadline below the built floor.
        fail = {**w2, "case_limits": {"deadline_seconds": 1}}
        config_fail = campaign.make_run_config(fail, Path("/case"), options, "test", 3600)
        self.assertEqual(config_fail["limits"]["deadline_seconds"], 1)
        for bad in ({"max_bytes": 0}, {"unknown_limit": 5}, {"deadline_seconds": 1.5}, {}, "x"):
            with self.assertRaises(ValueError):
                campaign.make_run_config({**w2, "case_limits": bad}, Path("/case"), options, "test", 3600)

    def test_publication_arm_admits_documents_from_the_new_binary(self):
        # The new binary always serializes the three publication keys into the
        # executed remote document, so both arms verify against a full
        # document: the P arm at the engine default, the D arm at the values
        # it must keep.
        self.assertEqual(campaign.CAMPAIGN_B_ARM_D_OVERRIDES,
                         {"parallel_publication": False, "leased_seal_mode": "adaptive",
                          "publication_defer_finalize": False})
        source = campaign.make_focused_matrix(campaign.REDRAIN_AB_SELECTION)[0]
        base = {key: value for key, value in source.items()
                if key != "case_kind" and key != "owner_count"}
        base["owner_count"] = 5
        p_job = {**base, "selection": "campaign_b_w1",
                 "remote_config_overrides": campaign.CAMPAIGN_B_ARM_P_OVERRIDES}
        p_document = {"parallel_publication": True, "leased_seal_mode": "work_conserving",
                      "publication_defer_finalize": True, "read_lanes": 4}
        campaign.admit_publication_arm(p_job, p_document)
        d_job = {**base, "selection": "campaign_b_w2",
                 "remote_config_overrides": campaign.CAMPAIGN_B_ARM_D_OVERRIDES}
        d_document = {"parallel_publication": False, "leased_seal_mode": "adaptive",
                      "publication_defer_finalize": False, "read_lanes": 4}
        campaign.admit_publication_arm(d_job, d_document)
        # A D cell whose executed document carries the parallel default fails:
        # the gate must not admit a D arm that ran as P.
        for wrong in ({**d_document, "parallel_publication": True},
                      {**d_document, "leased_seal_mode": "work_conserving"},
                      {**d_document, "publication_defer_finalize": True}):
            with self.assertRaisesRegex(ValueError,
                    "executed remote config does not match the planned publication arm"):
                campaign.admit_publication_arm(d_job, wrong)
        # A P cell against a document that lacks the keys (an older binary's
        # output) also fails: the gate verifies the executed document.
        with self.assertRaisesRegex(ValueError,
                "executed remote config does not match the planned publication arm"):
            campaign.admit_publication_arm(p_job, {"read_lanes": 4})

    def test_p16_device_snapshot_keeps_raw_counters_when_free_space_unavailable(self):
        counters = {"owner_index": 1, "major": 259, "minor": 3, "write_sectors": 1048576}
        with patch.object(controller, "media_device_snapshot", side_effect=lambda *_: dict(counters)):
            with patch.object(controller.os, "statvfs", return_value=SimpleNamespace(f_bfree=100, f_frsize=4096)):
                self.assertEqual(controller.owner_case_device_snapshot(Path("/case"), 1),
                                 {**counters, "wal_fs_free_bytes": 409600})
            with patch.object(controller.os, "statvfs", side_effect=OSError("unavailable")):
                self.assertEqual(controller.owner_case_device_snapshot(Path("/case"), 1),
                                 {**counters, "wal_fs_free_bytes": None, "wal_fs_free_error": "unavailable"})
        with patch.object(controller, "media_device_snapshot", side_effect=ValueError("counters unavailable")), \
                patch.object(controller.os, "statvfs", return_value=SimpleNamespace(f_bfree=100, f_frsize=4096)):
            self.assertEqual(controller.owner_case_device_snapshot(Path("/case"), 1),
                             {"owner_index": 1, "device_error": "ValueError: counters unavailable",
                              "wal_fs_free_bytes": 409600})

    def test_exact_arms_and_cells(self):
        jobs = campaign.make_focused_matrix(SELECTION)
        self.assertEqual(len(jobs), 18)
        self.assertEqual(len({job["case_id"] for job in jobs}), 18)
        for arm, prewrite in (("file", False), ("prewritten", True)):
            cells = [job for job in jobs if job["arm"] == arm]
            self.assertEqual(len(cells), 9)
            puts = [job for job in cells if job["case_kind"] == "remote_put"]
            self.assertEqual({(j["value_size"], j["concurrency"], j["durability_tier"]) for j in puts},
                             {(size, concurrency, tier) for size in (512,)
                              for concurrency in (16, 64, 256) for tier in ("native", "synchronous")})
            reads = [job for job in cells if job["case_kind"] == "live_read"]
            self.assertEqual([(j["value_size"], j["concurrency"], j["coordinator_cache_bytes"]) for j in reads],
                             [(1024, 16, 0)])
            replays = [job for job in cells if job["case_kind"] == "mainnet_replay"]
            self.assertEqual({j["durability_tier"] for j in replays}, {"native", "synchronous"})
            for job in cells:
                campaign.validate_focused_job(job)
                self.assertIs(job["owner_wal_prewrite"], prewrite)
                self.assertNotIn("owner_wal_backing", job)
                self.assertNotIn("storage_layout", job)
                self.assertNotIn("diagnostics", job)
                self.assertEqual((job["owner_count"], job["owner_topology"]), (2, "separate"))
                self.assertEqual(campaign.active_owner_count(job), 2)
                self.assertEqual(campaign.job_owner_hosts(job), 2)
        self.assertEqual(campaign.selection_owner_hosts(SELECTION), 2)
        for arms in (["file"], ["prewritten"]):
            selected = controller.controller_matrix({"mode": "focused", "selection": SELECTION, "arms": arms})
            self.assertEqual(len(selected), 9)
            self.assertEqual({job["arm"] for job in selected}, set(arms))
        with self.assertRaises(controller.SafetyError):
            controller.controller_matrix({"mode": "focused", "selection": SELECTION, "arms": ["raw"]})
        with self.assertRaises(controller.SafetyError):
            controller.controller_matrix({"mode": "focused", "selection": SELECTION, "arms": ["file", "prewritten"]})

    def test_two_owner_topology_is_exactly_admitted(self):
        job = campaign.make_focused_matrix(SELECTION)[0]
        for mutation in ({"owner_count": 1}, {"owner_count": 5},
                         {"owner_topology": "colocated"}, {"selection": "unreviewed"}):
            changed = {**copy.deepcopy(job), **mutation}
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                campaign.active_owner_count(changed)
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                campaign.job_owner_hosts(changed)

    def test_c256_only_reduction_and_archive_guard(self):
        sources = campaign._nvmeof_p9_small_put()
        jobs = campaign.make_focused_matrix(SELECTION)
        for job in jobs:
            if job["case_kind"] != "remote_put":
                continue
            source = next(s for s in sources if s["repeat"] == 0 and s["value_size"] == 512
                          and s["concurrency"] == job["concurrency"])
            divisor = 2 if job["concurrency"] == 256 else 1
            self.assertEqual(job["measurement_operations"], source["measurement_operations"] // divisor)
            self.assertEqual(job["warmup_operations"], source["warmup_operations"])
        oversized = copy.deepcopy(sources)
        for job in oversized:
            if job["value_size"] == 512 and job["concurrency"] == 16:
                job["measurement_sizing"]["expected_archive_bytes"] = 3_000_000_001
        with patch.object(campaign, "_nvmeof_p9_small_put", return_value=oversized):
            with self.assertRaisesRegex(ValueError, "archive exceeds3GB"):
                campaign._nvmeof_p9_write_engine()

    def test_native_replay_options_are_flat_and_keep_the_perpetual_scope(self):
        config = {"backend": {"kind": "native",
                               "options": {"path": "/tmp/db",
                                           "durability": "page_cache"}},
                  "workload": {"kind": "sui_mainnet_replay",
                               "node_databases": [0]}}
        self.assertIs(campaign.runtime_options(config), config["backend"]["options"])
        wrong = copy.deepcopy(config)
        wrong["workload"]["node_databases"] = [1]
        with self.assertRaisesRegex(ValueError, "perpetual node database"):
            campaign.runtime_options(wrong)

    def test_replay_config_and_result_counts(self):
        for job in campaign.make_focused_matrix(SELECTION):
            if job["case_kind"] != "mainnet_replay":
                continue
            options = {"path": "/tmp/perpetual-db", "external_remote_config": {"storage": {"database": [7] * 16}}}
            config = campaign.make_run_config(job, Path("/tmp/replay-case"), options, "a" * 40)
            self.assertEqual(config["backend"]["kind"], "tidehunter_tcp")
            self.assertEqual([node["db_id"] for node in config["backend"]["options"]["databases"]], [0])
            self.assertEqual(campaign.runtime_options(config)["durability_tier"], job["durability_tier"])
            self.assertEqual(config["workload"]["node_databases"], [0])
            self.assertEqual(config["workload"]["repetitions"], 4096)
            self.assertEqual(config["workload"]["minimum_measurement_seconds"], 15)
            self.assertEqual(config["execution"]["concurrency"], 16)
            self.assertEqual(runner.planned_timing_rows(config)["measurement"], 4096 * 510)
            # The terminal case summary counts the same rows; replay configs carry no `phases`.
            self.assertNotIn("phases", config)
            self.assertEqual(campaign.planned_measurement_calls(config), 4096 * 510)
            manifest = Path(config["workload"]["manifest_path"])
            self.assertEqual(hashlib.sha256(manifest.read_bytes()).hexdigest(), config["workload"]["manifest_sha256"])
            summary = {"status": "completed", "phase_counts": {
                "scope": "archive-derivable node KV subset, node databases: perpetual",
                "counts": {"checkpoints": 4096, "store_gets": 4096 * 507, "overlay_demands": 4096 * 116,
                           "put_members": 4096 * 654, "write_calls": 4096 * 3, "transactions": 4096 * 45},
                "unknown_outcomes": 0, "unresolved_workers": 0, "profile": {"functional_qualification": True}}}
            campaign.admit_replay_summary(config, summary)
            summary["phase_counts"]["counts"]["put_members"] += 1
            with self.assertRaises(ValueError):
                campaign.admit_replay_summary(config, summary)
            self.assertEqual(controller.planned_write_batches_per_partition(job), 14336)
        for name in cloud_package.REPLAY_FIXTURE_FILES:
            self.assertIn(name, cloud_package.REQUIRED)
            self.assertTrue(cloud_package.allowed(name))
            self.assertTrue((Path(__file__).resolve().parents[2] / name).is_file())

    def test_phase_less_replay_rows_are_admitted_by_every_accounting_entry_point(self):
        """The perpetual replay has no `phases`; every path still counts its rows."""
        job = dict(next(j for j in campaign.make_focused_matrix(SELECTION)
                        if j["case_kind"] == "mainnet_replay"))
        options = {"path": "/tmp/perpetual-db",
                   "external_remote_config": {"storage": {"database": [7] * 16}}}
        planned = 510  # one repetition: 507 store gets and 3 write calls
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            directory = root / "cases" / job["case_id"]
            result = directory / "result"
            result.mkdir(parents=True)
            config = campaign.make_run_config(job, directory, options, "a" * 40)
            config["workload"]["repetitions"] = 1
            self.assertNotIn("phases", config)
            self.assertEqual(runner.planned_timing_rows(config)["measurement"], planned)

            def samples(count):
                fields = ["phase", "operation", "outcome", "scheduled_ns", "dispatched_ns",
                          "dispatch_observed", "completed_ns", "api_ns", "response_ns",
                          "scheduling_ns", "logical_keys", "bytes", "error_kind"]
                with (result / "samples.csv").open("w", newline="") as stream:
                    writer = csv.DictWriter(stream, fieldnames=fields)
                    writer.writeheader()
                    for index in range(count):
                        writer.writerow({"phase": "measurement", "operation": "get",
                            "outcome": "success", "scheduled_ns": index * 1000,
                            "dispatched_ns": index * 1000 + 10, "dispatch_observed": "true",
                            "completed_ns": index * 1000 + 500, "api_ns": 490,
                            "response_ns": 500, "scheduling_ns": 10, "logical_keys": 1,
                            "bytes": 64, "error_kind": ""})

            backend = {"name": "tidehunter_tcp", "acknowledgement": "fixture",
                       "replication_factor": 1}
            binary = "b" * 128
            manifest = {"status": "completed", "backend_info": backend,
                        "raw_samples_complete": True,
                        "durability": {"confirmed_by_backend_receipt": job["durability_tier"]},
                        "run": {"config": config, "binary": {"blake2b512": binary}}}
            counts = {name: count for name, count in campaign.PERPETUAL_REPLAY_PER_REPETITION.items()}
            summary = {"status": "completed", "backend": backend, "phase_counts": {
                "scope": "archive-derivable node KV subset, node databases: perpetual",
                "counts": counts, "unknown_outcomes": 0, "unresolved_workers": 0,
                "profile": {"functional_qualification": True}}}
            (directory / "config.json").write_text(json.dumps(config))
            (directory / "normalized-config.json").write_text(json.dumps(config))
            (result / "manifest.json").write_text(json.dumps(manifest))
            (result / "summary.json").write_text(json.dumps(summary))
            (result / "metrics.prom").write_text("# unit-test fixture\n")
            samples(planned)
            # The terminal case summary uses the native report shape for its job
            # record; the executed config stays the phase-less replay one.
            receipt_job = dict(job, backend="native")
            for extra in ("case_kind", "device_counters", "owner_count", "durability_tier",
                          "selection", "group", "native_durability"):
                receipt_job.pop(extra, None)
            receipt = {"job": receipt_job, "status": "completed", "raw_artifacts_validated": True,
                       "binary_blake2b512": binary,
                       "artifacts_sha256": {name: hashlib.sha256(
                           (result / name).read_bytes()).hexdigest()
                           for name in ("manifest.json", "summary.json", "samples.csv",
                                        "metrics.prom")}}
            (directory / "receipt.json").write_text(json.dumps(receipt))
            (root / "matrix.json").write_text(json.dumps({"jobs": [job]}))
            row = campaign.summarize_case(directory)
            self.assertEqual(row["metrics"]["planned_measurement_calls"], planned)
            self.assertTrue(row["metrics"]["measurement_rows_complete"])
            self.assertEqual(analyze.measurement_row_accounting(
                config, manifest, planned, 3600.0), (planned, True, {}))
            self.assertFalse(analyze.measurement_row_accounting(
                config, manifest, planned - 1, 3600.0)[1])
            counts_, bound = runner.admit_timing_rows(result, config, manifest)
            self.assertEqual(counts_["measurement"], planned)
            self.assertIsNone(bound)

    def test_case_namespace_is_never_added_to_replay_configs(self):
        # The typed replay config denies unknown fields; a namespace would fail admission.
        for job in campaign.make_focused_matrix(SELECTION):
            config = {}
            controller.apply_case_namespace(config, job, "bench-0000000000000000")
            if job["case_kind"] == "mainnet_replay":
                self.assertNotIn("key_namespace_hex", config)
            else:
                self.assertEqual(len(config["key_namespace_hex"]), 32)

    def test_replay_owner_preparation_uses_pinned_domain(self):
        job = next(j for j in campaign.make_focused_matrix(SELECTION) if j["case_kind"] == "mainnet_replay")
        # Current coordinators provision the database identity; only a sealed
        # archive binary still takes the configured one.
        for seal in (None, {"sha256": "0" * 64}):
            with self.subTest(archive=seal is not None), tempfile.TemporaryDirectory() as tmp:
                instance = SimpleNamespace(config={"fleet": {"data_root": tmp, "nodes": [
                    {"index": i, "address": f"10.0.0.{i + 1}", "rdma_address": f"10.1.0.{i + 1}"} for i in range(2)],
                    "server_cpus": 16, "server_memory_mib": 16384}, "binary": "/bin/kv-research"},
                    remaining=lambda: 100)
                with patch.object(controller, "platform_module", return_value=None), \
                     patch.object(controller, "resolve_case_binary", return_value=(Path("/bin/kv-research"), seal)), \
                     patch.object(controller, "live_nvme_preparation", return_value={"service": 4420, "port_id": 1000}), \
                     patch.object(controller, "environment", return_value={}), \
                     patch.object(controller, "command", side_effect=RuntimeError("captured typed preparation")):
                    with self.assertRaisesRegex(RuntimeError, "captured typed preparation"):
                        controller.Controller.prepare_tide(instance, job, Path(tmp))
                prep = json.loads((Path(tmp) / "prepare-input.json").read_text())
                self.assertEqual(len(prep["addresses"]), 2)
                self.assertEqual(prep["replay_node_db_id"], 0)
                if seal is None:
                    self.assertNotIn("database", prep)
                    self.assertNotIn("commissioning_service", prep["live_nvmeof"])
                else:
                    self.assertEqual(prep["database"], list(hashlib.blake2b(
                        job["case_id"].encode(), digest_size=16).digest()))
                    self.assertEqual((prep["live_nvmeof"]["commissioning_service"],
                                      prep["live_nvmeof"]["commissioning_port_id"]), (4421, 1001))
                self.assertEqual(prep["batch_limits"], {"max_operations": 519, "max_encoded_bytes": 500000})
                self.assertEqual(prep["durability_tier"], job["durability_tier"])

    def test_prepared_owner_launch_validates_for_both_arms(self):
        # Whatever the prepared launch carries (the preparer's explicit false, true, or
        # a legacy launch without the key), the loaded launch states the case's choice
        # as an explicit boolean before validate_launch runs.
        config = {"spec": {"selection": SELECTION}, "fleet": {"data_root": "/tmp/engine", "nodes": [{}] * 2}}
        arms = set()
        for job in campaign.make_focused_matrix(SELECTION):
            arms.add((job["arm"], job["owner_wal_prewrite"]))
            node = Path(config["fleet"]["data_root"]) / "cells" / job["case_id"] / "node-0"
            transport = campaign.CONTROL_TRANSPORTS[campaign.OFI_CONTROL]
            self.assertEqual(controller.owner_control_settings(job)["owner_transport"], transport)
            tls = {"transport": transport, "ca": "", "cert": "", "key": ""}
            for prepared_prewrite in (True, False, None):
                prepared = {"ready_file": str(node / "ready"), "stop_file": str(node / "stop"),
                            "listen": "10.0.0.1:9400", "node": {"root": str(node / "storage")}, "tls": tls}
                if prepared_prewrite is not None:
                    prepared["node"]["wal_prewrite"] = prepared_prewrite
                with tempfile.TemporaryDirectory() as tmp:
                    path = Path(tmp) / "launch.yaml"
                    path.write_text(json.dumps(prepared))
                    launch = controller.load_owner_launch(job, path)
                self.assertIs(launch["node"]["wal_prewrite"], job["owner_wal_prewrite"])
                with patch.object(controller, "guarded", side_effect=lambda path, *_args, **_kwargs: Path(path)), \
                     patch.object(controller, "logical_owner_hosts", return_value=[{"address": "10.0.0.1"}]):
                    controller.validate_launch(config, launch, job["case_id"], 0)
                    wrong = dict(launch, tls=dict(tls, transport=campaign.CONTROL_TRANSPORTS[campaign.TCP_CONTROL]))
                    with self.assertRaisesRegex(controller.SafetyError, "planned leased owner control protocol"):
                        controller.validate_launch(config, wrong, job["case_id"], 0)
        self.assertEqual(arms, {("file", False), ("prewritten", True)})

    def test_owner_launch_binds_and_validates_prewrite_boolean(self):
        config = {"spec": {"selection": SELECTION}, "fleet": {"data_root": "/tmp/engine", "nodes": [{}] * 2}}
        for job in campaign.make_focused_matrix(SELECTION):
            for prepared in ({"wal_prewrite": True}, {"wal_prewrite": False}, {}):
                launch = {"node": dict(prepared)}
                controller.bind_owner_wal_prewrite(job, launch)
                self.assertIs(launch["node"]["wal_prewrite"], job["owner_wal_prewrite"])
            invalid = copy.deepcopy(job)
            invalid["owner_wal_prewrite"] = 1
            with self.assertRaises(controller.SafetyError):
                controller.bind_owner_wal_prewrite(invalid, launch)
            node = Path(config["fleet"]["data_root"]) / "cells" / job["case_id"] / "node-0"
            launch.update(ready_file=str(node / "ready"), stop_file=str(node / "stop"))
            launch["node"].update(root=str(node / "storage"), wal_prewrite=not job["owner_wal_prewrite"])
            with self.assertRaisesRegex(controller.SafetyError, "wal_prewrite differs"):
                controller.validate_launch(config, launch, job["case_id"], 0)
            # An absent key would mean "on" to the owner, so the file arm could never
            # be confirmed; any non-boolean is equally ambiguous.
            for ambiguous in (None, 0, "false"):
                if ambiguous is None:
                    launch["node"].pop("wal_prewrite")
                else:
                    launch["node"]["wal_prewrite"] = ambiguous
                with self.assertRaisesRegex(controller.SafetyError, "explicit boolean wal_prewrite"):
                    controller.validate_launch(config, launch, job["case_id"], 0)

    def test_unset_case_binds_explicit_legacy_false(self):
        launch = {"node": {"wal_prewrite": True}}
        controller.bind_owner_wal_prewrite({}, launch)
        self.assertIs(launch["node"]["wal_prewrite"], False)

    def test_historical_selection_owner_launches_carry_explicit_false(self):
        # Older reviewed selections never set owner_wal_prewrite; their owners must keep
        # the legacy behaviour even though an owner reads an absent key as on.
        for selection in ("nvmeof_m3_t1", "nvmeof_m3_t2_2", "nvmeof_m3_t2_5", "nvmeof_p9_small_put"):
            jobs = campaign.make_focused_matrix(selection)
            self.assertTrue(jobs)
            for job in jobs:
                self.assertNotIn("owner_wal_prewrite", job)
                hosts = campaign.job_owner_hosts(job)
                config = {"spec": {"selection": selection},
                          "fleet": {"data_root": "/tmp/engine", "nodes": [{}] * hosts}}
                node = Path(config["fleet"]["data_root"]) / "cells" / job["case_id"] / "node-0"
                transport = campaign.CONTROL_TRANSPORTS[campaign.owner_control_backend(job)]
                trusted = controller.is_trusted(controller.validate_transport(transport))
                tls = {"transport": transport}
                for field, name in (("ca", "ca.der"), ("cert", "tidehunter-node-0.der"),
                                    ("key", "tidehunter-node-0.pk8")):
                    tls[field] = "" if trusted else str(node / "tls" / name)
                for prepared_prewrite in (True, False, None):
                    prepared = {"ready_file": str(node / "ready"), "stop_file": str(node / "stop"),
                                "listen": "10.0.0.1:9400", "node": {"root": str(node / "storage")},
                                "tls": tls}
                    if prepared_prewrite is not None:
                        prepared["node"]["wal_prewrite"] = prepared_prewrite
                    with tempfile.TemporaryDirectory() as tmp:
                        path = Path(tmp) / "launch.yaml"
                        path.write_text(json.dumps(prepared))
                        launch = controller.load_owner_launch(job, path)
                    with self.subTest(selection=selection, case=job["case_id"], prepared=prepared_prewrite):
                        self.assertIs(launch["node"]["wal_prewrite"], False)
                        with patch.object(controller, "guarded",
                                          side_effect=lambda path, *_args, **_kwargs: Path(path)), \
                             patch.object(controller, "logical_owner_hosts",
                                          return_value=[{"address": "10.0.0.1"}]):
                            controller.validate_launch(config, launch, job["case_id"], 0)


class CampaignBW3Tests(unittest.TestCase):
    """W3 re-runs the sealed five-owner matrix under the campaign-B fixes."""

    CAMPAIGN_B_DELTAS = frozenset(("selection", "group", "case_id", "owner_count",
                                   "history_persistence", "live_lease_ahead",
                                   "live_polled_writes", "arm", "remote_config_overrides"))

    @staticmethod
    def _five_owner_kv():
        import campaign_b_w3_source
        jobs = campaign.make_matrix(copy.deepcopy(campaign_b_w3_source.CAMPAIGN_B_W3_SOURCE))
        assert campaign.matrix_digest(jobs) == campaign_b_w3_source.CAMPAIGN_B_W3_SOURCE_MATRIX_SHA256
        return [job for job in jobs if job.get("case_kind") not in campaign.FLOOR_CASE_KINDS]

    @staticmethod
    def _label(case_id, group):
        # "<group>-<label>-r<N>-<20 hex>"; every repeat index is a single digit
        return case_id[len(group) + 1:-24]

    def test_w3_carries_every_five_owner_cell_under_the_campaign_b_fixes(self):
        source = self._five_owner_kv()
        w3 = campaign.make_focused_matrix("campaign_b_w3")
        self.assertEqual(len(source), 103)
        self.assertEqual(len(w3), campaign.FOCUSED_COUNTS["campaign_b_w3"])

        def shape(job):
            return json.dumps({key: value for key, value in job.items()
                               if key not in self.CAMPAIGN_B_DELTAS}, sort_keys=True)

        self.assertEqual(sorted(shape(job) for job in w3),
                         sorted(shape(job) for job in source))
        for job in w3:
            self.assertEqual(job["selection"], "campaign_b_w3")
            self.assertEqual(job["group"], "CB3")
            self.assertEqual(job["arm"], "D")
            self.assertEqual(job["remote_config_overrides"], {})
            self.assertEqual(job["owner_count"], 5)
            self.assertEqual(job["history_persistence"], "wal_replay")
            self.assertTrue(job["live_lease_ahead"])
            self.assertFalse(job["live_polled_writes"])
            self.assertNotIn("case_kind", job)
            self.assertNotIn("owner_topology", job)
            self.assertLessEqual(len(job["case_id"]), 160)
        self.assertEqual(len({job["case_id"] for job in w3}), 103)

    def test_w3_order_runs_the_canaries_first_then_the_profile_groups(self):
        source = self._five_owner_kv()

        def rank(pair):
            index, job = pair
            canary = campaign._campaign_b_w3_canary(job)
            if canary is None:
                return (1, job["profile"], index)
            return (0, *canary, index)

        expected = [campaign._campaign_b_w3_label(job["case_id"])
                    for _, job in sorted(enumerate(source), key=rank)]
        w3 = campaign.make_focused_matrix("campaign_b_w3")
        self.assertEqual([self._label(job["case_id"], "CB3") for job in w3], expected)
        canaries = sum(1 for job in source
                       if campaign._campaign_b_w3_canary(job) is not None)
        self.assertEqual(canaries, 40)
        rest = [job["profile"] for job in w3[canaries:]]
        runs = [profile for index, profile in enumerate(rest)
                if index == 0 or rest[index - 1] != profile]
        self.assertEqual(runs, ["read-concurrent", "read-many32",
                                "write-batch32", "write-concurrent"])
        # the first two cells are the 64 KiB batch writes, synchronous then native
        self.assertEqual((w3[0]["profile"], w3[0]["durability_tier"], w3[0]["value_size"]),
                         ("write-batch32", "synchronous", 65_536))
        self.assertEqual((w3[1]["profile"], w3[1]["durability_tier"], w3[1]["value_size"]),
                         ("write-batch32", "native", 65_536))

    def test_w3_rehearsal_scales_every_kind_once(self):
        rehearsal = campaign.make_focused_matrix("campaign_b_w3_rehearsal")
        self.assertEqual(len(rehearsal), campaign.FOCUSED_COUNTS["campaign_b_w3_rehearsal"])
        self.assertEqual(len(rehearsal), 33)
        kinds = {}
        for job in rehearsal:
            self.assertEqual(job["selection"], "campaign_b_w3_rehearsal")
            self.assertEqual(job["group"], "CB3R")
            self.assertLessEqual(job["keys"], 8192)
            self.assertLessEqual(job["warmup_operations"], 512)
            if job.get("measurement_seconds") is not None:
                self.assertEqual(job["measurement_seconds"], 5)
                self.assertGreaterEqual(job["measurement_operations"], 400_000 * 5)
                if (job.get("mix") or {}).get("missing_read"):
                    # The W3 rehearsal exists cell ran at 800k calls/s.
                    self.assertGreater(job["measurement_operations"], 800_000 * 5 * 2)
            else:
                self.assertLessEqual(job["measurement_operations"], 2048)
            kind = self._label(job["case_id"], "CB3R").split("-", 1)[0]
            kinds[kind] = kinds.get(kind, 0) + 1
        self.assertEqual(kinds, {"plane": 17, "series": 9, "offered": 2,
                                 "cap": 1, "w2": 4})
        l5 = next(job for job in rehearsal
                  if self._label(job["case_id"], "CB3R") == "w2-L5")
        self.assertEqual(l5["arm"], "P")
        self.assertEqual(l5["remote_config_overrides"], campaign.CAMPAIGN_B_ARM_P_OVERRIDES)
        l2 = next(job for job in rehearsal
                  if self._label(job["case_id"], "CB3R") == "w2-L2")
        self.assertEqual(l2["concurrency"], 1)
        self.assertEqual(l2["case_limits"], campaign.CAMPAIGN_B_CASE_LIMITS)


if __name__ == "__main__":
    unittest.main()
