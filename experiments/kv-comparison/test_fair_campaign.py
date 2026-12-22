import copy
import csv
import io
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import cloud_campaign
import fair_campaign
import manual_campaign


def _package_fixture(directory):
    """A sealed package tree that carries the full-profile runtime files."""
    import gcp_qualify_bootstrap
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
        path.write_text("#!/bin/sh\nexit 0\n" if name.endswith("kv-research") else "{}\n")
        if name.endswith("kv-research"):
            path.chmod(0o755)
    (package / "manifest.json").write_text(
        json.dumps({"files": {name: {"sha256": "0" * 64} for name in files}}))
    (root / "package-receipt.json").write_text("{}\n")
    return str(root)


def admission_stub(directory, status=0, capture=None):
    """Stand-in for the packaged kv-research configuration admission."""
    path = Path(directory) / "kv-research"
    script = "#!/bin/sh\n"
    if capture is not None:
        script += f'cp "$2" "{capture}/"$(basename "$(dirname "$2")").json\n'
    script += f"exit {status}\n"
    path.write_text(script)
    path.chmod(0o755)
    return path


class FairMatrix(unittest.TestCase):
    def test_native_twins_match_every_matched_field(self):
        for profile in ("desktop", "cloud"):
            jobs = fair_campaign.matrix(profile)
            sources = {job["case_id"]: job for job in jobs
                       if job["fair_role"] == "source"}
            twins = [job for job in jobs if job["fair_role"] == "native_twin"]
            self.assertTrue(twins)
            for twin in twins:
                source = sources[twin["fair_twin_source"]]
                for name, value in fair_campaign.TWIN_REPLACED.items():
                    self.assertEqual(twin[name], value, profile + " " + name)
                for name in fair_campaign.TWIN_DROPPED:
                    self.assertNotIn(name, twin, profile + " kept " + name)
                for name, value in source.items():
                    if (name in fair_campaign.TWIN_DROPPED
                            or name in fair_campaign.TWIN_REPLACED
                            or name in fair_campaign.TWIN_IDENTITY
                            or name in fair_campaign.TWIN_GATE_ONLY):
                        continue
                    self.assertEqual(twin.get(name), value,
                                     f"{profile} twin differs in {name}")
                extra = (set(twin) - set(source)
                         - set(fair_campaign.TWIN_REPLACED)
                         - fair_campaign.TWIN_IDENTITY
                         - fair_campaign.TWIN_OPTIONAL
                         - fair_campaign.TWIN_GATE_ONLY)
                self.assertEqual(extra, set(), profile)
                if twin.get("case_kind") == "mainnet_replay":
                    # The documented gate-only deviation: same work, lower
                    # native wall-clock minimum, and the leased gate recorded.
                    self.assertEqual(twin["minimum_measurement_seconds"],
                                     fair_campaign.NATIVE_REPLAY_MINIMUM_SECONDS)
                    self.assertEqual(twin["replay_source_minimum_seconds"],
                                     source["minimum_measurement_seconds"])
                else:
                    self.assertEqual(twin.get("minimum_measurement_seconds"),
                                     source.get("minimum_measurement_seconds"))

    def test_native_replay_gate_is_the_only_twin_deviation(self):
        for profile in ("desktop", "cloud", "cloud-fit"):
            self.assertEqual(fair_campaign.twin_parity(profile), {}, profile)
        jobs = fair_campaign.matrix("cloud-fit")
        by_id = {job["case_id"]: job for job in jobs}
        twins = [job for job in jobs if job.get("fair_role") == "native_twin"
                 and job.get("case_kind") == "mainnet_replay"]
        self.assertEqual(len(twins), 12)
        for twin in twins:
            source = by_id[twin["fair_twin_source"]]
            self.assertEqual(twin["minimum_measurement_seconds"],
                             fair_campaign.NATIVE_REPLAY_MINIMUM_SECONDS)
            self.assertEqual(twin["replay_source_minimum_seconds"],
                             source["minimum_measurement_seconds"])
            self.assertEqual(twin["repetitions"], source["repetitions"])
            self.assertEqual(twin["checkpoint_pipeline_depth"],
                             source["checkpoint_pipeline_depth"])
            case = Path("/tmp/replay-gate")
            config = cloud_campaign.make_run_config(
                twin, case, {"path": str(case / "database"),
                             "key_count": max(1048576, twin["keys"]),
                             "durability": twin["native_durability"]}, "revision")
            self.assertEqual(config["workload"]["minimum_measurement_seconds"],
                             fair_campaign.NATIVE_REPLAY_MINIMUM_SECONDS)
            self.assertEqual(config["workload"]["repetitions"], 4096)
            columns = cloud_campaign.replay_gate_columns(twin)
            self.assertEqual(columns["replay_minimum_seconds"],
                             fair_campaign.NATIVE_REPLAY_MINIMUM_SECONDS)
            self.assertIn(f"distributed={source['minimum_measurement_seconds']}",
                          columns["replay_gate_deviation"])
            self.assertIn("repetitions=4096 unchanged",
                          columns["replay_gate_deviation"])
            self.assertIsNone(
                cloud_campaign.replay_gate_columns(source)["replay_gate_deviation"])

    def test_emitted_go_pins_compact_placement(self):
        template = {
            "repo": "/repo", "package_dir": "/package", "revision": "a" * 40,
            "wheels": [], "base_image": "projects/p/global/images/i",
            "base_image_id": "1", "rdma_device": "irdma0",
            "qualified_package": {"sha256": "b" * 64, "manifest_sha256": "c" * 64,
                                  "source_sha256": "d" * 64, "binary_sha256": "e" * 64},
            "source_tree_sha256": "f" * 64, "output_root": "/out",
            "config": {"project_id": "mysten-research",
                       "bucket": "mysten-research-bench-artifacts",
                       "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com",
                       "machine_type": "z4m-highmem-16", "max_distance": 3,
                       "candidates": [{"zone": "us-central1-a",
                                       "ordinary_subnet": "o", "rdma_subnet": "r",
                                       "network_profile": "n"}]},
        }
        with tempfile.TemporaryDirectory() as tmp:
            template["package_dir"] = _package_fixture(tmp)
            with mock.patch.object(manual_campaign, "_admit_package",
                                   return_value=None):
                paths = fair_campaign.emit_launch(
                    Path(tmp) / "launch", "cloud-fit", template,
                    admission_binary=admission_stub(tmp))
            self.assertEqual(len(paths), len([
                row for row in fair_campaign.plan("cloud-fit")["windows"]
                if row.get("launchable")]))
            for path in paths:
                go = json.loads(Path(path).read_text())
                self.assertEqual(go["execution_status"], "DRAFT")
                self.assertEqual(go["arguments"]["config"]["max_distance"], 1)

    def test_a_twin_that_changes_a_matched_field_is_refused(self):
        jobs = fair_campaign.matrix("desktop")
        tampered = copy.deepcopy(jobs)
        twin = next(job for job in tampered if job["fair_role"] == "native_twin")
        twin["concurrency"] += 1
        with self.assertRaisesRegex(ValueError, "matched field"):
            fair_campaign.validate_matrix("desktop", tampered)

    def test_native_cells_need_no_twin_and_distributed_cells_need_one(self):
        jobs = fair_campaign.matrix("desktop")
        source = next(job for job in jobs
                      if job["fair_role"] == "source" and job["backend"] != "native")
        removed = [job for job in jobs if job.get("fair_twin_source") != source["case_id"]]
        with self.assertRaisesRegex(ValueError, "native twin"):
            fair_campaign.validate_matrix("desktop", removed)

    def test_desktop_profile_stays_inside_its_bounds(self):
        profile = fair_campaign.PROFILES["desktop"]
        jobs = fair_campaign.matrix("desktop")
        for job in jobs:
            self.assertEqual(job["repeat"], 0)
            if job.get("case_kind") == "mainnet_replay":
                self.assertIn(job["checkpoint_pipeline_depth"],
                              profile["replay_depths"])
                self.assertIn(job["backend"], ("tidehunter", "native"))
                continue
            self.assertLessEqual(job["keys"] * job["value_size"],
                                 fair_campaign.DESKTOP_IN_MEMORY_BYTES)
            if "owner_count" in job:
                self.assertIn(job["owner_count"], profile["owners"])
            if job["measurement_seconds"]:
                self.assertEqual(job["measurement_seconds"],
                                 profile["ladder_measurement_seconds"])
                self.assertEqual(job["warmup_seconds"],
                                 profile["ladder_warmup_seconds"])
                self.assertGreater(job["measurement_operations"],
                                   job["offered_ops_per_second"]
                                   * job["measurement_seconds"])

    def test_cloud_matrix_covers_every_question_and_is_launchable(self):
        jobs = fair_campaign.matrix("cloud")
        self.assertEqual({job["fair_question"] for job in jobs},
                         {"q1", "q2", "q3", "q4", "q5", "q6"})
        self.assertTrue(fair_campaign.PROFILES["cloud"]["launchable"])
        sealed = [job for job in jobs if job.get("dataset_kind") == "sealed"]
        self.assertTrue(sealed)
        for job in sealed:
            self.assertIn("sealed_dataset", job)
            self.assertIn("source_id", job["sealed_dataset"])
        self.assertFalse(hasattr(fair_campaign, "SELECTION"))

    def test_fair_selections_resolve_through_the_one_matrix_builder(self):
        selections = {job["selection"] for job in fair_campaign.matrix("cloud")}
        for selection in selections:
            self.assertTrue(selection.startswith("fair_"))
            cells = cloud_campaign.make_focused_matrix(selection)
            self.assertEqual(cells, fair_campaign.fleet_cells(selection))
        for name in ("CAMPAIGN_B_SELECTIONS", "FOCUSED_SELECTIONS"):
            self.assertNotIn("fair", " ".join(getattr(cloud_campaign, name)))

    def test_cloud_plan_fits_the_budget_without_the_cut(self):
        cut = fair_campaign.plan("cloud-fit")
        self.assertTrue(cut["budget"]["fits"])
        self.assertLessEqual(cut["estimated_cents"], cut["budget"]["stop_usd"] * 100)
        self.assertLessEqual(cut["total_ceiling_usd"], cut["budget"]["cap_usd"])
        full = fair_campaign.plan("cloud")
        self.assertFalse(full["budget"]["fits"])
        self.assertGreater(full["estimated_cents"], cut["estimated_cents"])
        self.assertIsNotNone(full["first_refused_window"])
        self.assertEqual(sum(entry["cells"] for entry in full["per_question"].values()),
                         full["cells"])

    def test_a_window_reservation_carries_its_modeled_export(self):
        for window in fair_campaign.plan("cloud-fit")["windows"]:
            cells = window["modeled_cells_seconds"]
            export = window["modeled_export_seconds"]
            self.assertEqual(export, fair_campaign.export_seconds(window["case_count"]))
            # The controller stops work at `hard_deadline - export reserve`, so
            # the reservation carries the reserve and the modeled export fits it.
            self.assertLessEqual(export, fair_campaign.EXPORT_RESERVE_SECONDS)
            self.assertEqual(window["modeled_seconds"],
                             cells + fair_campaign.EXPORT_RESERVE_SECONDS)
            self.assertLessEqual(window["modeled_seconds"] + fair_campaign.FLEET_OVERHEAD_SECONDS,
                                 window["reservation_hours"] * 3600)
            self.assertEqual(window["spec"]["export_reserve_seconds"],
                             fair_campaign.EXPORT_RESERVE_SECONDS)
            self.assertEqual(window["spec"]["hard_deadline_seconds"],
                             window["reservation_hours"] * 3600)

    def test_an_export_that_exceeds_its_reserve_is_refused(self):
        fleet = fair_campaign.ordered_fleets("cloud-fit")[0]
        with mock.patch.object(fair_campaign, "export_seconds",
                               return_value=fair_campaign.EXPORT_RESERVE_SECONDS + 1):
            with self.assertRaisesRegex(ValueError, "does not fit its export reserve"):
                fair_campaign.fleet_plan(fleet)

    def test_a_plan_window_crossing_the_stop_is_refused(self):
        window = fair_campaign.fleet_plan(
            fair_campaign.ordered_fleets("cloud-fit")[0])[0]
        stop = fair_campaign.fair_budget_document()["campaign"]["watch_stop_usd"]
        with self.assertRaisesRegex(ValueError, "stop"):
            fair_campaign.admit_window(window, spent_cents=int(stop * 100) - 1)

    def test_fair_budget_admission_is_mandatory_and_exact(self):
        window = fair_campaign.fleet_plan(
            fair_campaign.ordered_fleets("cloud-fit")[0])[0]
        spec = window["spec"]
        skips = window["skip_case_ids"]
        fair = fair_campaign.fair_budget_document()
        stop = fair["campaign"]["watch_stop_usd"]
        with self.assertRaisesRegex(ValueError, "own budget"):
            fair_campaign.admit_window_budget(spec, skips, None, stop)
        with self.assertRaisesRegex(ValueError, "watch stop"):
            fair_campaign.admit_window_budget(spec, skips, fair, stop + 205.0)
        admitted = fair_campaign.admit_window_budget(spec, skips, fair, stop)
        self.assertEqual(admitted["watch_stop_usd"], stop)
        second = fair_campaign.plan("cloud-fit")["windows"][1]
        low = {"campaign": {**fair["campaign"], "spent_usd": 0.0}}
        if second["budget"]["spent_cents"] > 0:
            with self.assertRaisesRegex(ValueError, "below the plan"):
                fair_campaign.admit_window_budget(
                    second["spec"], second["skip_case_ids"], low, stop)
        tampered = json.loads(json.dumps(spec))
        tampered["seed"] = 1776
        with self.assertRaisesRegex(ValueError, "reviewed plan"):
            fair_campaign.admit_window_budget(tampered, skips, fair, stop)

    def test_fair_budget_forgery_is_refused(self):
        window = fair_campaign.fleet_plan(
            fair_campaign.ordered_fleets("cloud-fit")[0])[0]
        spec, skips = window["spec"], window["skip_case_ids"]
        fair = fair_campaign.fair_budget_document()
        stop = fair["campaign"]["watch_stop_usd"]
        for key, value in (("cap_usd", 99999.0),
                           ("nanodollars_per_host_hour", 1),
                           ("ceiling_numer", 1)):
            forged = {"campaign": {**fair["campaign"], key: value}}
            with self.assertRaisesRegex(ValueError, "reviewed budget"):
                fair_campaign.admit_window_budget(spec, skips, forged, stop)

    def test_a_fair_window_spec_is_pinned(self):
        window = fair_campaign.fleet_plan(
            fair_campaign.ordered_fleets("cloud-fit")[0])[0]
        spec = window["spec"]
        self.assertEqual(len(fair_campaign.admit_spec(spec)), spec["job_count"])
        tampered = json.loads(json.dumps(spec))
        tampered["seed"] = 1776
        with self.assertRaisesRegex(ValueError, "exact reviewed"):
            fair_campaign.admit_spec(tampered)
        self.assertEqual(fair_campaign.admit_window(window)["ceiling_cents"],
                         fair_campaign.quote(window)["ceiling_cents"])

    def test_the_cloud_window_carries_the_reviewed_memory_policy(self):
        spec = fair_campaign.cloud_spec("fair_nextreduced_mem_1")
        self.assertIn("replay_memory", spec)
        self.assertEqual(len(spec["replay_memory"]["workloads"]), 1)

    def test_native_twins_share_the_owner_host_type_and_workload(self):
        self.assertEqual(fair_campaign.twin_parity("cloud-fit"), {})
        for fleet in fair_campaign.ordered_fleets("cloud-fit"):
            spec = fair_campaign.cloud_spec(fleet["selection"])
            self.assertEqual(spec["machine_type"], fair_campaign.CLOUD_MACHINE)
            if fleet["native"]:
                self.assertEqual(spec["backends"], ["native"])
            else:
                self.assertEqual(spec["backends"], ["tidehunter_nvme_rdma"])

    def test_replay_builder_takes_the_profile_window(self):
        cloud = [job for job in fair_campaign.matrix("cloud")
                 if job.get("case_kind") == "mainnet_replay"]
        desktop = [job for job in fair_campaign.matrix("desktop")
                   if job.get("case_kind") == "mainnet_replay"]
        self.assertTrue(cloud and desktop)
        for job in cloud:
            config = cloud_campaign.make_run_config(job, Path("/tmp/replay"), {}, "revision")
            self.assertEqual(config["workload"]["minimum_measurement_seconds"],
                             job["minimum_measurement_seconds"])
            self.assertEqual(config["workload"]["repetitions"], 4096)
            if job["backend"] == "native":
                self.assertEqual(job["minimum_measurement_seconds"],
                                 fair_campaign.NATIVE_REPLAY_MINIMUM_SECONDS)
            else:
                self.assertEqual(job["minimum_measurement_seconds"], 60)
        for job in desktop:
            config = cloud_campaign.make_run_config(job, Path("/tmp/replay"), {}, "revision")
            self.assertEqual(config["workload"]["minimum_measurement_seconds"],
                             job["minimum_measurement_seconds"])

    def test_replay_builder_keeps_each_backend_document_typed(self):
        """A native twin is a native document; a leased replay stays a database document."""
        jobs = [job for job in fair_campaign.matrix("cloud-fit")
                if job.get("case_kind") == "mainnet_replay"]
        native = [job for job in jobs if job["backend"] == "native"]
        distributed = [job for job in jobs if job["backend"] != "native"]
        self.assertEqual(len(native), 12)
        self.assertTrue(distributed)
        case = Path("/tmp/replay")
        for job in native:
            options = {"path": str(case / "database"),
                       "key_count": max(1048576, job["keys"]),
                       "durability": job["native_durability"]}
            config = cloud_campaign.make_run_config(job, case, options, "revision")
            backend = config["backend"]
            self.assertEqual(backend["kind"], "native")
            self.assertEqual(backend["options"]["durability"], "page_cache")
            self.assertEqual(backend["options"]["native_wal_geometry"], "small")
            self.assertEqual(backend["options"]["value_cache_size"], 0)
            for key in ("databases", "durability_tier", "transport"):
                self.assertNotIn(key, backend["options"])
            with mock.patch.object(cloud_campaign, "active_owner_count"), \
                    mock.patch.object(cloud_campaign, "validate_case_job"), \
                    self.assertRaisesRegex(ValueError, "no durability_tier"):
                cloud_campaign.make_run_config(
                    job | {"durability_tier": "native"}, case, options, "revision")
        for job in distributed:
            options = {"path": str(case / "database"),
                       "durability_tier": job["durability_tier"],
                       "transport": {"kind": "tcp"}}
            config = cloud_campaign.make_run_config(job, case, options, "revision")
            backend = config["backend"]
            self.assertEqual(backend["kind"], "tidehunter_tcp")
            node = backend["options"]["databases"][0]["options"]
            self.assertEqual(node["durability_tier"], job["durability_tier"])
            self.assertNotIn("durability", node)

    def test_native_replay_remainder_replaces_the_stopped_tail(self):
        document = fair_campaign.plan("cloud-fit")
        remainders = [window for window in document["windows"]
                      if window.get("reviewed_remainder")]
        self.assertEqual(len(remainders), 1)
        window = remainders[0]
        self.assertTrue(window["launchable"])
        jobs = {job["case_id"]: job for job in fair_campaign.matrix("cloud-fit")}
        self.assertEqual(window["case_count"], 12)
        self.assertEqual(len(window["skip_case_ids"]), 80)
        self.assertFalse(set(window["cases"]) & set(window["skip_case_ids"]))
        for case_id in window["cases"]:
            self.assertEqual(jobs[case_id]["fair_question"], "q6")
            self.assertEqual(jobs[case_id]["backend"], "native")
            self.assertEqual(jobs[case_id]["case_kind"], "mainnet_replay")
        native = {case_id for case_id, job in jobs.items() if job["backend"] == "native"}
        self.assertEqual(set(window["skip_case_ids"]), native - set(window["cases"]))
        index = document["windows"].index(window)
        floor = sum(row["budget"]["estimated_cents"]
                    for row in document["windows"][:index])
        self.assertEqual(window["budget"]["spent_cents"], floor)
        # The reviewed skip set admits the window without `resume_from`.
        budget = {"campaign": {
            **fair_campaign.fair_budget_document()["campaign"],
            "spent_usd": floor / 100}}
        admitted = fair_campaign.admit_window_budget(
            window["spec"], window["skip_case_ids"], budget,
            document["budget"]["stop_usd"])
        self.assertEqual(admitted["spent_usd"], floor / 100)

    def test_desktop_configs_are_emitted_for_every_cell(self):
        jobs = fair_campaign.matrix("desktop")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "configs"
            cells = fair_campaign.emit_desktop_configs(root)
            self.assertEqual(len(cells), len(jobs))
            self.assertEqual({cell["case_id"] for cell in cells},
                             {job["case_id"] for job in jobs})
            for cell in cells:
                if cell["config"] is None:
                    self.assertEqual(cell["reason"],
                                     "prepared by the campaign controller")
                    continue
                config = json.loads(Path(cell["config"]).read_text())
                self.assertEqual(config["schema_version"], 1)
                if config["workload"]["kind"] == "sui_mainnet_replay":
                    self.assertIn(config["workload"]["checkpoint_pipeline_depth"],
                                  (1, 4))
                elif config["execution"]["mode"] == "open_loop":
                    self.assertEqual(config["phases"]["measurement_seconds"],
                                     fair_campaign.PROFILES["desktop"]["ladder_measurement_seconds"])
                    self.assertEqual(config["phases"]["warmup_seconds"],
                                     fair_campaign.PROFILES["desktop"]["ladder_warmup_seconds"])
                    self.assertGreater(
                        config["phases"]["measurement_operations"],
                        config["execution"]["offered_ops_per_second"]
                        * config["phases"]["measurement_seconds"])
                else:
                    self.assertNotIn("measurement_seconds", config["phases"])
                self.assertLessEqual(config["dataset"]["keys"]
                                     if "dataset" in config else 0,
                                     fair_campaign.DESKTOP_IN_MEMORY_KEYS_MAX)

    def test_put_batch_cells_admit_their_owner_batch(self):
        jobs = fair_campaign.matrix("desktop")
        batches = [job for job in jobs if job.get("mix", {}).get("put_batch")]
        self.assertTrue(batches)
        for job in batches:
            self.assertGreaterEqual(job["batch_limits"]["max_operations"],
                                    job["batch_size"])
            # Matched member-work: a call carries `batch_size` members, so the
            # call budget shrinks with the width.
            self.assertLessEqual(job["measurement_operations"] * job["batch_size"],
                                 fair_campaign.PROFILES["desktop"]["closed_loop_calls"])
            self.assertGreater(job["warmup_operations"], 0)
        source = next(job for job in batches
                      if job["fair_role"] == "source" and job["batch_size"] == 256)
        broken = copy.deepcopy(source)
        del broken["batch_limits"]
        jobs = [job for job in jobs if job["case_id"] != broken["case_id"]] + [broken]
        with self.assertRaisesRegex(ValueError, "admit its batch"):
            fair_campaign.validate_matrix("desktop", jobs)

    def test_native_geometry_comes_from_the_cell(self):
        jobs = fair_campaign.matrix("desktop")
        replay = [job for job in jobs if job.get("case_kind") == "mainnet_replay"
                  and job["backend"] == "native"]
        self.assertTrue(replay)
        distributed_replay = [job for job in jobs
                              if job.get("case_kind") == "mainnet_replay"
                              and job["backend"] != "native"]
        self.assertTrue(distributed_replay)
        for job in jobs:
            if job.get("fair_role") == "native_twin" and job.get("case_kind") == "mainnet_replay":
                self.assertEqual(
                    fair_campaign.backend_options(job, "/tmp/x")["native_wal_geometry"],
                    "small")
        twin = next(job for job in jobs if job.get("fair_role") == "native_twin")
        self.assertEqual(fair_campaign.backend_options(twin, "/tmp/x")["native_wal_geometry"],
                         twin["native_wal_geometry"])


    def test_pack_arm_differs_only_in_frame_packing_and_has_no_twin(self):
        jobs = fair_campaign.matrix("cloud-fit")
        packs = [job for job in jobs if job.get("fair_role") == "pack_arm"]
        self.assertTrue(packs)
        by_id = {job["case_id"]: job for job in jobs}
        twins = {job["fair_twin_source"] for job in jobs
                 if job.get("fair_role") == "native_twin"}
        for pack in packs:
            self.assertEqual(pack["frame_packing"], "pack")
            self.assertIn(pack["fair_question"], ("q1", "q2"))
            self.assertEqual(pack["mix"], {"read": 0, "put": 100, "delete": 0,
                                           "missing_read": 0, "get_many": 0, "put_batch": 0})
            control = by_id[pack["fair_control_case"]]
            self.assertNotIn("frame_packing", control)
            self.assertIn(control["case_id"], twins)
            self.assertNotIn(pack["case_id"], twins)
            for name, value in control.items():
                if name in fair_campaign.PACK_IDENTITY:
                    continue
                self.assertEqual(pack[name], value, name)
        self.assertEqual(fair_campaign.pack_parity("cloud-fit"), {})
        for job in jobs:
            if job.get("fair_role") != "pack_arm":
                self.assertNotIn("frame_packing", job)
        tampered = copy.deepcopy(packs[0])
        tampered["concurrency"] += 1
        broken = [job for job in jobs if job["case_id"] != packs[0]["case_id"]] + [tampered]
        with self.assertRaisesRegex(ValueError, "matched field"):
            fair_campaign.validate_matrix("cloud-fit", broken)

    def test_write_space_evidence_reports_amplification_and_frames(self):
        job = {"backend": "tidehunter_nvme_rdma", "measurement_operations": 1000,
               "value_size": 1024, "mix": {"put": 100}, "batch_size": 32}
        evidence = {"live_nvmeof": {"counters": {
            "leased_bytes": 2_000_000, "leased_frame_encoded_bytes": 1_500_000,
            "leased_frames": 100,
            "leased_frame_batches": 400, "leased_seal_members": 1000,
            "leased_seal_samples": 100, "leased_slots_in_flight": 750,
            "leased_slots_in_flight_samples": 100}}}
        space = cloud_campaign.write_space_evidence(job, evidence, "/tmp")
        self.assertEqual(space["payload_bytes"], 1000 * 1024)
        self.assertAlmostEqual(space["write_amplification"], 1_500_000 / (1000 * 1024))
        self.assertAlmostEqual(space["leased_amplification"], 2_000_000 / (1000 * 1024))
        self.assertAlmostEqual(space["frame_batches_per_frame"], 4.0)
        self.assertAlmostEqual(space["frame_members_mean"], 10.0)
        self.assertAlmostEqual(space["frame_inflight_mean"], 7.5)
        self.assertIn("space_amplification_gap", space)

    def test_native_write_space_uses_value_wal_file_bytes(self):
        job = {"backend": "native", "measurement_operations": 100,
               "value_size": 1024, "mix": {"put": 100}}
        evidence = {"end": {"file_bytes": 204800}}
        space = cloud_campaign.write_space_evidence(job, evidence, "/tmp")
        self.assertAlmostEqual(space["space_amplification"], 2.0)
        self.assertEqual(space["value_wal_file_bytes"], 204800)

    def test_emit_launch_writes_one_draft_go_per_window(self):
        template = {"repo": "/repo", "config": {"machine_type": "z4m-highmem-16"},
                    "package_dir": "/pkg", "revision": "a" * 40, "wheels": [],
                    "base_image": "projects/x/global/images/y", "base_image_id": "1",
                    "rdma_device": "irdma0",
                    "qualified_package": {"sha256": "b" * 64},
                    "source_tree_sha256": "c" * 64, "output_root": "/out"}
        with tempfile.TemporaryDirectory() as directory:
            template["package_dir"] = _package_fixture(directory)
            with mock.patch.object(manual_campaign, "_admit_package",
                                   return_value=None):
                paths = fair_campaign.emit_launch(
                    Path(directory) / "launch", "cloud-fit", template, spent_cents=1000,
                    admission_binary=admission_stub(directory))
            self.assertTrue(paths)
            go = json.loads(Path(paths[0]).read_text())
            self.assertEqual(go["execution_status"], "DRAFT")
            budget = json.loads(Path(go["budget_document"]).read_text())
            self.assertEqual(budget["campaign"]["spent_usd"], 10.0)
            self.assertLess(go["arguments"]["surcharge_cents"],
                            fair_campaign.quote(fair_campaign.plan("cloud-fit")["windows"][0])["ceiling_cents"])

    def test_write_share_scales_the_payload(self):
        base = {"backend": "tidehunter_nvme_rdma", "measurement_operations": 1000,
                "value_size": 1024}
        fifty = dict(base, mix={"read": 50, "put": 50})
        space = cloud_campaign.write_space_evidence(fifty, {}, "/tmp")
        self.assertEqual(space["payload_bytes"], 1000 * 0.5 * 1024)
        batch = dict(base, mix={"put_batch": 100}, batch_size=32)
        space = cloud_campaign.write_space_evidence(batch, {}, "/tmp")
        self.assertEqual(space["payload_bytes"], 1000 * 32 * 1024)
        read = dict(base, mix={"read": 100})
        self.assertEqual(cloud_campaign.write_space_evidence(read, {}, "/tmp")["payload_bytes"], 0)

    def test_histograms_and_csv_round_trip(self):
        job = {"backend": "tidehunter_nvme_rdma", "measurement_operations": 100,
               "value_size": 1024, "mix": {"put": 100}}
        evidence = {"live_nvmeof": {"counters": {
                        "leased_bytes": 200000, "leased_frames": 10,
                        "leased_packed_overlapped_writes": 4}},
                    "live_nvmeof_histograms": {"buckets": {
                        "leased_frame_member_buckets": [0, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0],
                        "leased_frame_batch_buckets": [1, 0, 0, 0, 0, 0],
                        "leased_frame_last_block_buckets": [0, 0, 0, 0, 0, 0, 0, 0, 1]}}}
        space = cloud_campaign.write_space_evidence(job, evidence, "/tmp")
        row = cloud_campaign.apply_write_space_columns({"case_id": "c"}, space)
        stream = io.StringIO()
        writer = csv.DictWriter(stream, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)
        back = next(csv.DictReader(io.StringIO(stream.getvalue())))
        self.assertEqual(json.loads(back["leased_frame_member_buckets"]),
                         evidence["live_nvmeof_histograms"]["buckets"]["leased_frame_member_buckets"])
        self.assertEqual(json.loads(back["leased_frame_last_block_buckets"]),
                         [0, 0, 0, 0, 0, 0, 0, 0, 1])
        self.assertEqual(back["leased_packed_overlapped_writes"], "4")
        self.assertAlmostEqual(float(back["packed_overlap_share"]), 0.4)

    def test_native_wal_evidence_sets_the_logical_ratio(self):
        job = {"backend": "native", "measurement_operations": 100,
               "value_size": 1024, "mix": {"put": 100}}
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "native-wal-evidence.json").write_text(
                json.dumps({"logical_wal_bytes": 200 * 1024}))
            space = cloud_campaign.write_space_evidence(
                job, {"end": {"file_bytes": 300 * 1024}}, directory)
        self.assertEqual(space["logical_wal_bytes"], 200 * 1024)
        self.assertAlmostEqual(space["write_amplification"], 2.0)
        self.assertAlmostEqual(space["space_amplification"], 3.0)

    def test_no_pack_plan_keeps_the_same_non_pack_cells_and_delta_is_positive(self):
        with_pack = fair_campaign.plan("cloud-fit")
        without = fair_campaign.plan("cloud-fit", include_pack=False)
        self.assertIsNone(without["pack_delta"])
        self.assertGreater(with_pack["pack_delta"]["estimated_cents"], 0)
        self.assertGreater(with_pack["pack_delta"]["estimated_cents"], 0)
        self.assertFalse(any(job.get("fair_role") == "pack_arm"
                             for job in fair_campaign.matrix("cloud-fit", include_pack=False)))
        self.assertEqual(
            {job["case_id"] for job in fair_campaign.matrix("cloud-fit", include_pack=False)},
            {job["case_id"] for job in fair_campaign.matrix("cloud-fit")
             if job.get("fair_role") != "pack_arm"})

    def test_the_final_desktop_profile_covers_owners_and_the_subset(self):
        jobs = fair_campaign.matrix("desktop-final")
        summary = fair_campaign.validate_matrix("desktop-final", jobs)
        self.assertEqual(summary["cells"], len(jobs))
        packs = [job for job in jobs if job.get("fair_role") == "pack_arm"]
        by_owner = {}
        for job in packs:
            by_owner.setdefault(job["fair_question"], set()).add(job["owner_count"])
        self.assertEqual(by_owner["q1"], {1, 2})
        self.assertEqual(by_owner["q2"], {1, 2})
        q1_pack = [job for job in packs if job["fair_question"] == "q1"]
        self.assertEqual(
            {job["concurrency"] for job in q1_pack}, {1, 4, 8, 16})
        self.assertEqual({job["value_size"] for job in q1_pack}, {64, 1024})
        subset = [job for job in jobs if job.get("fair_subset")]
        self.assertEqual({job.get("owner_count") for job in subset
                          if job["backend"] != "native"}, {5})
        self.assertEqual({job["fair_question"] for job in subset}, {"q1", "q5", "q6"})
        twins = {job["fair_twin_source"] for job in jobs
                 if job.get("fair_role") == "native_twin"}
        self.assertTrue({job["case_id"] for job in subset if job["backend"] != "native"}
                        <= twins)
        self.assertEqual(fair_campaign.pack_parity("desktop-final"), {})

    def test_a_pack_arm_at_a_second_owner_has_its_off_control(self):
        jobs = fair_campaign.matrix("desktop-final")
        by_id = {job["case_id"]: job for job in jobs}
        two_owner = [job for job in jobs if job.get("fair_role") == "pack_arm"
                     and job.get("owner_count") == 2]
        self.assertTrue(two_owner)
        for pack in two_owner:
            control = by_id[pack["fair_control_case"]]
            self.assertEqual(control["owner_count"], 2)
            self.assertNotIn("frame_packing", control)

    def test_active_owner_count_refuses_a_tampered_fair_cell(self):
        job = next(job for job in fair_campaign.matrix("cloud-fit")
                   if job["backend"] != "native")
        cloud_campaign.active_owner_count(job)
        tampered = copy.deepcopy(job)
        tampered["keys"] += 1
        with self.assertRaisesRegex(ValueError, "reviewed fair fleet"):
            cloud_campaign.active_owner_count(tampered)

    def test_standard_mode_resolves_the_fleet_without_a_focused_arm(self):
        window = next(row for row in fair_campaign.plan("cloud-fit")["windows"]
                      if not row["native"])
        self.assertEqual(window["spec"]["mode"], "standard-with-live-nvmeof")
        jobs = cloud_campaign.make_matrix(
            {key: value for key, value in window["spec"].items() if key != "suite"})
        self.assertEqual(len(jobs), window["spec"]["job_count"])

    def test_a_replay_cell_is_admitted_before_its_window_is_written(self):
        """A window whose limits cannot cover a cell must never be emitted."""
        template = {"repo": "/repo", "config": {"machine_type": "z4m-highmem-16"},
                    "package_dir": "/pkg", "revision": "a" * 40, "wheels": [],
                    "base_image": "projects/x/global/images/y", "base_image_id": "1",
                    "rdma_device": "irdma0",
                    "qualified_package": {"sha256": "b" * 64},
                    "source_tree_sha256": "c" * 64, "output_root": "/out"}
        with tempfile.TemporaryDirectory() as directory:
            launch = Path(directory) / "launch"
            sealed = _package_fixture(directory)
            template["package_dir"] = sealed
            rejecting = admission_stub(directory, status=1)
            with mock.patch.object(manual_campaign, "_admit_package",
                                   return_value=None), \
                    self.assertRaisesRegex(ValueError, "fails configuration admission"):
                fair_campaign.emit_launch(launch, "cloud-fit", template,
                                          admission_binary=rejecting)
            self.assertFalse(launch.exists())
            # The sealed root layout resolves the binary without an argument.
            with mock.patch.object(manual_campaign, "_admit_package",
                                   return_value=None):
                fair_campaign.emit_launch(Path(directory) / "admitted", "cloud-fit",
                                          template)
            self.assertTrue(list((Path(directory) / "admitted").glob("*-go.json")))

    def test_configuration_admission_runs_once_per_replay_cell(self):
        """Every replay cell of a profile reaches the packaged admission."""
        with tempfile.TemporaryDirectory() as directory:
            captures = Path(directory) / "captured"
            captures.mkdir()
            stub = admission_stub(directory, capture=captures)
            admitted = fair_campaign.admit_replay_cells(
                ["diag1", "next-reduced"], stub, workdir=directory)
            configs = {path.name: json.loads(path.read_text())
                       for path in captures.glob("*.json")}
        cells = [job for profile in ("diag1", "next-reduced")
                 for job in fair_campaign.matrix(profile)
                 if job.get("case_kind") == "mainnet_replay"]
        self.assertEqual(sorted(admitted["replay_cells"]),
                         sorted(job["case_id"] for job in cells))
        self.assertEqual(len(configs), len({job["case_id"] for job in cells}))
        repeated = {job["case_id"]: job for job in cells
                    if job["repetitions"] == fair_campaign.CONCURRENT_REPLAY_REPETITIONS}
        self.assertTrue(repeated)
        for name, config in configs.items():
            if name in repeated:
                self.assertEqual(config["workload"]["node_databases"], [0])
                self.assertGreater(config["limits"]["max_operations"], 8_000_000)

    def test_emit_launch_native_config_pins_the_image_and_full_profile(self):
        window = next(row for row in fair_campaign.plan("cloud-fit")["windows"]
                      if row["native"])
        template = {"repo": "/repo", "config": {"image": "", "qualification_profile": None},
                    "package_dir": "/pkg", "revision": "a" * 40, "wheels": [],
                    "base_image": "projects/x/global/images/y", "base_image_id": "1",
                    "rdma_device": "irdma0", "qualified_package": {"sha256": "b" * 64},
                    "source_tree_sha256": "c" * 64, "output_root": "/out"}
        with tempfile.TemporaryDirectory() as directory:
            template["package_dir"] = _package_fixture(directory)
            with mock.patch.object(manual_campaign, "_admit_package",
                                   return_value=None):
                paths = fair_campaign.emit_launch(
                    Path(directory) / "launch", "cloud-fit", template,
                    admission_binary=admission_stub(directory))
            native = next(path for path in paths
                          if "native" in Path(path).name)
            go = json.loads(Path(native).read_text())
        self.assertEqual(go["arguments"]["config"]["image"], template["base_image"])
        self.assertEqual(go["arguments"]["config"]["qualification_profile"], "full")
        self.assertIsNone(go["arguments"]["config"]["image_qualification"])

    def test_emit_refuses_a_dirty_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "configs"
            root.mkdir()
            (root / "stale").write_text("x")
            with self.assertRaises(FileExistsError):
                fair_campaign.emit_desktop_configs(root)


    def test_resume_admits_only_cases_with_completed_evidence(self):
        document = fair_campaign.plan("cloud-fit")
        window = document["windows"][0]
        spec = window["spec"]
        jobs = fair_campaign.admit_spec(spec)
        target = jobs[0]["case_id"]
        binary = "a" * 128
        tree = "b" * 64
        reviewed = fair_campaign.fair_budget_document()["campaign"]
        spent = window["budget"]["spent_cents"] / 100
        budget = {"campaign": {**reviewed, "spent_usd": spent}}
        watch = reviewed["watch_stop_usd"]
        planned = tuple(window["skip_case_ids"])

        def receipt(root, case_id, job, *, status="completed", digest=binary):
            directory = Path(root) / "results" / "cases" / case_id
            directory.mkdir(parents=True)
            (directory / "receipt.json").write_text(json.dumps({
                "status": status, "job": job, "binary_blake2b512": digest}))
            (Path(root) / "state.json").write_text(json.dumps({
                "package": {"source_tree_sha256": tree}}))

        with tempfile.TemporaryDirectory() as tmp:
            receipt(tmp, target, jobs[0])
            fair_campaign.admit_window_budget(
                spec, planned + (target,), budget, watch, resume_from=tmp,
                binary_blake2b512=binary, source_tree_sha256=tree)
            with self.assertRaisesRegex(ValueError, "lacks completed evidence"):
                fair_campaign.admit_window_budget(
                    spec, planned + (target,), budget, watch, resume_from=Path(tmp) / "absent",
                    binary_blake2b512=binary, source_tree_sha256=tree)
        foreign = fair_campaign.admit_spec(
            document["windows"][2]["spec"])[0]["case_id"]
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, "another window"):
                fair_campaign.admit_window_budget(
                    spec, planned + (foreign,), budget, watch, resume_from=tmp,
                    binary_blake2b512=binary, source_tree_sha256=tree)
        with tempfile.TemporaryDirectory() as tmp:
            receipt(tmp, target, jobs[0], digest="c" * 128)
            with self.assertRaisesRegex(ValueError, "lacks completed evidence"):
                fair_campaign.admit_window_budget(
                    spec, planned + (target,), budget, watch, resume_from=tmp,
                    binary_blake2b512=binary, source_tree_sha256=tree)
        with tempfile.TemporaryDirectory() as tmp:
            changed = dict(jobs[0], keys=jobs[0]["keys"] + 1)
            receipt(tmp, target, changed)
            with self.assertRaisesRegex(ValueError, "lacks completed evidence"):
                fair_campaign.admit_window_budget(
                    spec, planned + (target,), budget, watch, resume_from=tmp,
                    binary_blake2b512=binary, source_tree_sha256=tree)

    def test_resume_reads_the_controller_archive(self):
        document = fair_campaign.plan("cloud-fit")
        window = document["windows"][0]
        spec = window["spec"]
        planned = set(window["skip_case_ids"])
        jobs = {job["case_id"]: job for job in fair_campaign.admit_spec(spec)}
        target = next(job["case_id"] for job in jobs.values()
                      if job["case_id"] in window["cases"])
        binary = "a" * 128
        tree = "b" * 64
        reviewed = fair_campaign.fair_budget_document()["campaign"]
        budget = {"campaign": {**reviewed,
                               "spent_usd": window["budget"]["spent_cents"] / 100}}
        with tempfile.TemporaryDirectory() as tmp:
            results = Path(tmp) / "results"
            results.mkdir()
            payload = json.dumps({"status": "completed", "job": jobs[target],
                                  "binary_blake2b512": binary}).encode()
            with tarfile.open(results / "controller.tar.gz", "w:gz") as stream:
                member = tarfile.TarInfo(f"cases/{target}/receipt.json")
                member.size = len(payload)
                stream.addfile(member, io.BytesIO(payload))
            (Path(tmp) / "state.json").write_text(json.dumps({
                "package": {"source_tree_sha256": tree}}))
            fair_campaign.admit_window_budget(
                spec, tuple(planned) + (target,), budget,
                reviewed["watch_stop_usd"], resume_from=tmp,
                binary_blake2b512=binary, source_tree_sha256=tree)

    def test_resume_of_a_window_with_added_skips(self):
        document = fair_campaign.plan("cloud-fit")
        window = next(row for row in document["windows"] if row.get("launchable"))
        spec = window["spec"]
        planned = set(window["skip_case_ids"])
        jobs = {job["case_id"]: job for job in fair_campaign.admit_spec(spec)}
        target = next(case_id for case_id in window["cases"] if case_id not in planned)
        binary = "a" * 128
        tree = "b" * 64
        reviewed = fair_campaign.fair_budget_document()["campaign"]
        budget = {"campaign": {**reviewed,
                               "spent_usd": window["budget"]["spent_cents"] / 100}}
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "results" / "cases" / target
            directory.mkdir(parents=True)
            (directory / "receipt.json").write_text(json.dumps({
                "status": "completed", "job": jobs[target],
                "binary_blake2b512": binary}))
            (Path(tmp) / "state.json").write_text(json.dumps({
                "package": {"source_tree_sha256": tree}}))
            fair_campaign.admit_window_budget(
                spec, tuple(planned) + (target,), budget,
                reviewed["watch_stop_usd"], resume_from=tmp,
                binary_blake2b512=binary, source_tree_sha256=tree)

    def test_every_cell_and_window_fits_the_deadline(self):
        document = fair_campaign.plan("cloud-fit")
        for window in document["windows"]:
            if not window.get("launchable"):
                continue
            cells = {cell["case_id"]: cell
                     for cell in fair_campaign.admit_spec(window["spec"])}
            cases = [cells[case_id] for case_id in window["cases"]]
            for cell in cases:
                seconds = fair_campaign.cell_seconds(cell)
                self.assertLessEqual(
                    seconds, 0.5 * window["spec"]["case_deadline_seconds"],
                    f"{cell['case_id']} models {seconds:.0f}s")
            total = sum(fair_campaign.cell_slot_seconds(cell) for cell in cases)
            self.assertLessEqual(
                total, 0.85 * window["reservation_hours"] * 3600,
                f"{window['fleet']} models {total / 3600:.2f}h")

    def test_next_matrix_carries_arms_caps_and_repetitions(self):
        jobs = fair_campaign.matrix("next")
        self.assertEqual({job["repeat"] for job in jobs}, {0, 1, 2})
        arms = [job for job in jobs if job.get("fair_role") == "publication_arm"]
        self.assertTrue(arms)
        for arm in arms:
            self.assertEqual(arm["remote_config_overrides"],
                             fair_campaign.PUBLICATION_ARM_OVERRIDES)
        controls = {job["case_id"]: job for job in jobs
                    if job.get("fair_role") == "source"}
        for arm in arms:
            control = controls[arm["fair_control_case"]]
            self.assertEqual(control["remote_config_overrides"],
                             fair_campaign.PUBLICATION_CONTROL_OVERRIDES)
            differing = {key for key in fair_campaign.PUBLICATION_ARM_OVERRIDES
                         if fair_campaign.PUBLICATION_ARM_OVERRIDES[key]
                         != fair_campaign.PUBLICATION_CONTROL_OVERRIDES[key]}
            self.assertEqual(differing,
                             {"parallel_publication", "publication_defer_finalize"})
        twin_sources = {job["fair_twin_source"] for job in jobs
                        if job.get("fair_role") == "native_twin"}
        self.assertFalse({arm["case_id"] for arm in arms} & twin_sources)
        packs = [job for job in jobs if job.get("fair_role") == "pack_arm"]
        self.assertTrue(any((job.get("mix") or {}).get("read") == 100
                            for job in packs))
        ladder = [job for job in jobs if job["fair_question"] == "q2"]
        self.assertTrue(ladder)
        for job in ladder:
            self.assertEqual(job["client_shards"], 8)
            self.assertEqual(job["execution"], {"queue_capacity": 1024})
        self.assertEqual(
            fair_campaign.cloud_spec("fair_next_mem_1")["fleet_memory_mib"],
            24 * 1024)

    def test_fair_publication_arm_binds_the_prepared_document(self):
        jobs = fair_campaign.matrix("next")
        arm = next(job for job in jobs
                   if job.get("fair_role") == "publication_arm")
        control = next(job for job in jobs
                       if job["case_id"] == arm["fair_control_case"])
        prepared = {"parallel_publication": False,
                    "publication_defer_finalize": False,
                    "leased_seal_mode": "work_conserving"}
        configs = {}
        for job in (arm, control):
            config = cloud_campaign.make_run_config(
                job, Path("/tmp/fair-publication-arm"),
                {"external_remote_config": dict(prepared)}, "revision")
            configs[job["case_id"]] = config["backend"]["options"]["external_remote_config"]
        self.assertIs(configs[arm["case_id"]]["parallel_publication"], True)
        self.assertIs(configs[arm["case_id"]]["publication_defer_finalize"], True)
        self.assertIs(configs[arm["case_id"]]["leased_seal_mode"], "work_conserving")
        self.assertIs(configs[control["case_id"]]["parallel_publication"], False)
        self.assertIs(configs[control["case_id"]]["publication_defer_finalize"], False)
        cloud_campaign.admit_publication_arm(arm, configs[arm["case_id"]])
        with self.assertRaises(ValueError):
            cloud_campaign.admit_publication_arm(arm, prepared)

    def test_diag1_measures_each_fix_once(self):
        jobs = fair_campaign.matrix("diag1")
        self.assertEqual(len(jobs), 37)
        self.assertEqual({job["repeat"] for job in jobs}, {0})
        self.assertEqual({job["fair_question"] for job in jobs},
                         {"q1", "q2", "q5", "q6"})
        kernel = [job for job in jobs
                  if job.get("case_kind") in fair_campaign.DIAG_KERNEL_CASE_KINDS]
        self.assertEqual(len(kernel), 6)
        floors = [job for job in kernel if job["case_kind"] == "nvmeof_floor"]
        self.assertEqual(len(floors), 4)
        self.assertEqual({job["queue_geometry"]["poll_queues"] for job in floors},
                         {0, 4})
        self.assertEqual({job["io_mode"] for job in floors},
                         {"interrupt", "polled"})
        poll_arms = [job for job in jobs if job.get("fair_role") == "poll_arm"]
        self.assertEqual(len(poll_arms), 6)
        for job in poll_arms:
            self.assertEqual(job["live_poll_queues"], 4)
            self.assertTrue(job["live_polled_writes"])
        publication = [job for job in jobs
                       if job.get("fair_role") == "publication_arm"]
        self.assertEqual(len(publication), 1)
        batch = publication[0]
        self.assertEqual(batch["fair_question"], "q5")
        self.assertEqual(batch["value_size"], 1024)
        self.assertEqual(batch["concurrency"], 16)
        self.assertEqual(batch["batch_size"], 32)
        self.assertEqual(batch["fair_arm"], fair_campaign.PUBLICATION_ARM)
        self.assertEqual(batch["remote_config_overrides"],
                         fair_campaign.PUBLICATION_ONLY_OVERRIDES)
        differing = {key for key in fair_campaign.PUBLICATION_ONLY_OVERRIDES
                     if fair_campaign.PUBLICATION_ONLY_OVERRIDES[key]
                     != fair_campaign.PUBLICATION_CONTROL_OVERRIDES[key]}
        self.assertEqual(differing, {"parallel_publication"})
        self.assertFalse([job for job in jobs
                          if job.get("fair_role") == "spin_arm"])
        # The hand-off spin cells are prepared behind the profile flag.
        enabled = dict(fair_campaign.PROFILES["diag1"])
        enabled["spin_arm"] = True
        spin = [job for job in fair_campaign.diag_poll_jobs(enabled)
                if job.get("fair_role") == "spin_arm"]
        self.assertEqual(len(spin), 3)
        for job in spin:
            self.assertEqual(job["remote_config_overrides"],
                             fair_campaign.SPIN_ARM_OVERRIDES)
            self.assertEqual(job.get("live_poll_queues", 0), 0)

    def test_poll_arm_copies_the_control_geometry(self):
        for profile in ("next", "diag1"):
            jobs = fair_campaign.matrix(profile)
            arms = [job for job in jobs if job.get("fair_role") == "poll_arm"]
            self.assertTrue(arms)
            for arm in arms:
                control = next(job for job in jobs
                               if job["case_id"] == arm["fair_control_case"])
                for name in ("read_lanes", "live_io_queues",
                             "live_inline_reads"):
                    self.assertEqual(arm.get(name), control.get(name))
                self.assertEqual(control.get("live_io_queues"), 4)
                self.assertTrue(control.get("live_inline_reads"))
            diag = [job for job in fair_campaign.matrix("diag1")
                    if job.get("fair_role") == "poll_arm"]
            for arm in diag:
                self.assertEqual(arm["live_poll_queues"],
                                 fair_campaign.DIAG_POLL_QUEUES)
                self.assertTrue(arm["live_polled_writes"])

    def test_kernel_cells_match_the_probe_schema(self):
        jobs = [job for job in fair_campaign.matrix("diag1")
                if job.get("case_kind") in fair_campaign.DIAG_KERNEL_CASE_KINDS]
        self.assertEqual(len(jobs), 6)
        for job in jobs:
            self.assertEqual(job["nvmeof_route"], "live")
            self.assertEqual(job["nvmeof_target"], "kernel")
            self.assertEqual(job["workload"]["bs"], 4096)
            if job["case_kind"] == "nvmeof_floor":
                self.assertIs(job["workload"]["direct"], True)
                self.assertEqual(job["workload"]["iodepth"], [1, 4, 16])
                self.assertIn("namespace_bytes", job["warm"])
            else:
                self.assertEqual(job["workload"]["iodepth"], 1)
                self.assertEqual(set(job["roles"]), {"coordinator", "owner"})

    def test_the_diag1_window_runs_all_25_cells(self):
        document = fair_campaign.plan("diag1")
        window = next(row for row in document["windows"]
                      if row["fleet"] == "fair_diag1_mem_1")
        self.assertEqual(window["case_count"], 25)
        self.assertEqual(window["skip_case_ids"], [])
        self.assertFalse(window.get("reviewed_remainder", False))
        self.assertEqual(window["spec"]["matrix_sha256"],
                         fair_campaign.cloud_spec(
                             "fair_diag1_mem_1")["matrix_sha256"])

    def test_the_concurrent_get_replay_declares_its_measured_gate(self):
        for profile in ("diag1", "next"):
            document = fair_campaign.PROFILES[profile]
            native_gate = document.get("replay_native_seconds",
                                       fair_campaign.NATIVE_REPLAY_MINIMUM_SECONDS)
            distributed_gate = document.get(
                "replay_distributed_seconds",
                fair_campaign.DISTRIBUTED_REPLAY_MINIMUM_SECONDS)
            jobs = fair_campaign.matrix(profile)
            replay = [job for job in jobs
                      if job.get("case_kind") == "mainnet_replay"]
            self.assertTrue(replay)
            sources = {job["case_id"]: job for job in replay}
            for job in replay:
                self.assertEqual(job["repetitions"],
                                 document["replay_repetitions"])
                if job["backend"] == "native":
                    self.assertEqual(job["minimum_measurement_seconds"],
                                     native_gate)
                    source = sources[job["fair_twin_source"]]
                    self.assertEqual(source["minimum_measurement_seconds"],
                                     distributed_gate)
                    row = cloud_campaign.replay_gate_columns(job)
                    self.assertIn(f"native={native_gate}",
                                  row["replay_gate_deviation"])
                    self.assertIn(f"distributed={distributed_gate}",
                                  row["replay_gate_deviation"])
                else:
                    self.assertEqual(job["minimum_measurement_seconds"],
                                     distributed_gate)
                    self.assertIn(
                        f"repetitions={document['replay_repetitions']}",
                        job["replay_gate_deviation"])
                    row = cloud_campaign.replay_gate_columns(job)
                    self.assertEqual(row["replay_minimum_seconds"],
                                     distributed_gate)
        # The raised count halves both gates against the measured duration of
        # the eight-caller depth-4 shape: 14.531 s distributed at 4,096
        # repetitions is 21.8 s at 6,144, and the native depth-1 case measured
        # 11.259 s, so 2 s stays below half of the fastest observed shape.
        self.assertEqual(fair_campaign.CONCURRENT_REPLAY_REPETITIONS,
                         3 * fair_campaign.REPLAY_REPETITIONS // 2)
        self.assertEqual(fair_campaign.CONCURRENT_REPLAY_DISTRIBUTED_SECONDS, 10)
        self.assertEqual(fair_campaign.CONCURRENT_REPLAY_NATIVE_SECONDS, 2)
        self.assertLessEqual(fair_campaign.CONCURRENT_REPLAY_DISTRIBUTED_SECONDS,
                             21.8 / 2)
        self.assertLessEqual(fair_campaign.CONCURRENT_REPLAY_NATIVE_SECONDS,
                             (11.259 / 2) / 1.5)

    def test_the_raised_replay_count_admits_against_both_builders(self):
        """The planned count fits the engine limits the fleet actually ships.

        The per-repetition cost is the packaged trace's own, verified against
        the packaged binary: 9,443,328 operations admit and 9,443,327 fail, and
        the same at the key and byte boundaries. The fixed 8,000,000 operation
        ceiling both builders used to ship is below the count, so a builder
        that reverts to it fails here.
        """
        fixture = fair_campaign.replay_fixture()
        cost = cloud_campaign.replay_trace_cost(str(fixture), (0,))
        self.assertEqual(cost, {"keys": 1_030, "operations": 1_537,
                                "bytes": 730_412})
        self.assertEqual(cloud_campaign.replay_trace_cost(str(fixture), (0, 1, 2)),
                         {"keys": 1_083, "operations": 1_590, "bytes": 876_225})
        case = Path("/tmp/replay-admission")
        raised = []
        for profile in ("diag1", "next", "next-reduced"):
            jobs = [job for job in fair_campaign.matrix(profile)
                    if job.get("case_kind") == "mainnet_replay"]
            self.assertTrue(jobs, profile)
            for job in jobs:
                configs = [cloud_campaign.make_run_config(job, case, {}, "revision")]
                if job["backend"] == "native":
                    configs.append(fair_campaign.replay_run_config(job, case))
                for config in configs:
                    repetitions = config["workload"]["repetitions"]
                    limits = config["limits"]
                    self.assertEqual(config["workload"]["node_databases"], [0])
                    for name in ("keys", "operations", "bytes"):
                        self.assertLessEqual(cost[name] * repetitions,
                                             limits["max_" + name], job["case_id"])
                    if repetitions == fair_campaign.CONCURRENT_REPLAY_REPETITIONS:
                        raised.append(limits["max_operations"])
        self.assertTrue(raised)
        self.assertLess(8_000_000, cost["operations"] * 6_144)
        for operations in raised:
            self.assertGreater(operations, 8_000_000)

    def test_the_reduced_next_window_prices_to_the_approved_set(self):
        document = fair_campaign.plan("next-reduced", spent_cents=16297)
        self.assertEqual(document["cells"], 108)
        self.assertEqual(len(document["windows"]), 4)
        self.assertTrue(document["budget"]["fits"])
        # The native window is a replay remainder too, so it carries the same
        # six cells instead of the whole 42-cell fleet.
        self.assertEqual(round(document["estimated_usd"], 2), 92.95)
        self.assertEqual(round(document["total_ceiling_usd"], 2), 120.87)
        counts = [window["case_count"] for window in document["windows"]]
        self.assertEqual(counts, [18, 6, 12, 6])
        kernel = document["windows"][2]
        self.assertEqual(kernel["fleet"], "fair_nextreduced_kernel")
        self.assertEqual(kernel["skip_case_ids"], [])
        self.assertEqual(kernel["spec"]["job_count"], 12)

    def test_the_reduced_window_remainder_runs_the_stopped_tail(self):
        """Both depth-4 arms repeat at the raised count; the other 30 cells skip."""
        document = fair_campaign.plan("next-reduced", spent_cents=16297)
        remainders = [window for window in document["windows"]
                      if window.get("reviewed_remainder")]
        self.assertEqual([row["fleet"] for row in remainders],
                         ["fair_nextreduced_mem_1", "fair_nextreduced_mem_native"])
        window = remainders[0]
        self.assertTrue(window["launchable"])
        self.assertEqual(window["fleet"], "fair_nextreduced_mem_1")
        self.assertEqual(window["hosts"], 2)
        self.assertEqual(window["case_count"], 6)
        self.assertEqual(len(window["skip_case_ids"]), 30)
        self.assertFalse(set(window["cases"]) & set(window["skip_case_ids"]))
        jobs = {job["case_id"]: job for job in
                fair_campaign.matrix("next-reduced")}
        # Depth 4 compares its serial arm with the eight-caller arm under
        # identical conditions, so both arms carry the raised count and gate
        # instead of pairing 4,096 repetitions against 6,144.
        self.assertEqual({jobs[case_id]["fair_label"] for case_id in window["cases"]},
                         {"replay-k4-c1-o1", "replay-k4-c8-o1"})
        for case_id in window["cases"]:
            job = jobs[case_id]
            self.assertEqual(job["fair_role"], "source")
            self.assertEqual(job["backend"], "tidehunter_nvme_rdma")
            self.assertEqual(job["repetitions"],
                             fair_campaign.CONCURRENT_REPLAY_REPETITIONS)
            self.assertEqual(job["minimum_measurement_seconds"],
                             fair_campaign.CONCURRENT_REPLAY_DISTRIBUTED_SECONDS)
            self.assertLessEqual(fair_campaign.cell_seconds(job), 600)
        for label in ("replay-k4-c1-o1", "replay-k4-c8-o1"):
            self.assertEqual({jobs[case_id]["repeat"]
                              for case_id in window["cases"]
                              if jobs[case_id]["fair_label"] == label},
                             {0, 1, 2}, label)
        self.assertEqual(window["modeled_cells_seconds"],
                         sum(fair_campaign.cell_slot_seconds(jobs[case_id])
                             for case_id in window["cases"]))
        # The window books the spend it starts from plus every window before it.
        index = document["windows"].index(window)
        floor = (round(document["budget"]["spent_before_usd"] * 100)
                 + sum(row["budget"]["estimated_cents"]
                       for row in document["windows"][:index]))
        self.assertEqual(window["budget"]["spent_cents"], floor)
        # The native remainder replays the same six cells on one host.
        native = remainders[1]
        self.assertTrue(native["native"])
        self.assertEqual(native["hosts"], 1)
        self.assertEqual({jobs[case_id]["fair_label"] for case_id in native["cases"]},
                         {"replay-k4-c1-o1", "replay-k4-c8-o1"})
        self.assertEqual(len(native["skip_case_ids"]), 36)
        self.assertFalse(set(native["cases"]) & set(native["skip_case_ids"]))
        for case_id in native["cases"]:
            self.assertEqual(jobs[case_id]["backend"], "native")
            self.assertEqual(jobs[case_id]["repetitions"],
                             fair_campaign.CONCURRENT_REPLAY_REPETITIONS)
            self.assertEqual(jobs[case_id]["minimum_measurement_seconds"],
                             fair_campaign.CONCURRENT_REPLAY_NATIVE_SECONDS)
        self.assertEqual(native["modeled_cells_seconds"],
                         sum(fair_campaign.cell_slot_seconds(jobs[case_id])
                             for case_id in native["cases"]))

    def test_the_reduced_window_keeps_the_fix_groups(self):
        labels = {job.get("fair_label") for job in fair_campaign.matrix("next-reduced")}
        self.assertIn("poll-read-uniform-s1024-c1-o1", labels)
        self.assertIn("poll-read-uniform-s1024-c1-o1-poll2", labels)
        self.assertIn("pub-put-new-s1024-c36-o5", labels)
        self.assertIn("pub-put-new-s1024-c36-o5-par", labels)
        self.assertIn("spin-put-new-s1024-c16-o1", labels)
        self.assertIn("spin-put-new-s1024-c16-o1-inbox20", labels)
        self.assertIn("put-batch32-c1-o1", labels)
        self.assertIn("put-batch32-c16-o1", labels)
        self.assertNotIn("put-batch256-c16-o1", labels)
        self.assertFalse(any((job.get("fair_label") or "").endswith("-pack")
                             for job in fair_campaign.matrix("next-reduced")))
        self.assertFalse(any(job.get("fair_question") == "q5"
                             and "256" in job["case_id"]
                             for job in fair_campaign.matrix("next-reduced")))
        kernel = [job for job in fair_campaign.matrix("next-reduced")
                  if job.get("case_kind") in ("nvmeof_floor",
                                              "nvmeof_stage_trace")]
        self.assertEqual(len(kernel), 12)
        self.assertTrue(all(job["case_id"].startswith("fair_nextreduced_kernel-")
                            for job in kernel))
        self.assertEqual({job["repeat"] for job in kernel}, {1, 2})

    def test_a_plan_starting_at_the_stop_admits_no_window(self):
        stop = fair_campaign.fair_budget_document()["campaign"]["watch_stop_usd"]
        document = fair_campaign.plan("next", spent_cents=int(stop * 100))
        self.assertEqual(document["launchable_windows"], 0)
        self.assertFalse(document["budget"]["fits"])
        self.assertEqual(document["budget"]["spent_before_usd"], stop)
        self.assertTrue(all("stop" in row["budget"].get("error", "")
                            or not row["launchable"]
                            for row in document["windows"]))

    def test_the_next_profile_runs_the_inbox_spin_arm(self):
        jobs = fair_campaign.matrix("next")
        arms = [job for job in jobs
                if job.get("fair_arm") == fair_campaign.INBOX_SPIN_ARM]
        self.assertEqual(len(arms), 3)
        controls = {job["case_id"] for job in jobs
                    if job.get("fair_role") == "source"}
        for arm in arms:
            self.assertEqual(arm["remote_config_overrides"],
                             {"inbox_spin_us": 20, "ack_spin_us": 0})
            self.assertIn(arm["fair_control_case"], controls)
            self.assertIn(arm.get("live_poll_queues"), (None, 0))
        profile = dict(fair_campaign.PROFILES["next"])
        profile["spin_ab"] = False
        fair_campaign.PROFILES["tmp-no-spin"] = profile
        try:
            plain = fair_campaign.matrix("tmp-no-spin")
        finally:
            del fair_campaign.PROFILES["tmp-no-spin"]
        self.assertFalse(any(job.get("fair_arm") == fair_campaign.INBOX_SPIN_ARM
                             for job in plain))

    def test_poll_qualification_reads_the_lane_grant_counter(self):
        self.assertEqual(cloud_campaign.poll_unsupported_grants(
            {"end": {"live_nvmeof": {"counters": {"lane_poll_unsupported_grants": 0}}}}), 0)
        self.assertEqual(cloud_campaign.poll_unsupported_grants(
            {"qualification": {"live_nvmeof": {"samples": {"lane_poll_unsupported_grants": 3}}}}), 3)
        self.assertIsNone(cloud_campaign.poll_unsupported_grants(
            {"end": {"live_nvmeof": {"counters": {}}}}))
        # The scalar qualification sample nests the counter beside queue_count.
        self.assertEqual(cloud_campaign.poll_unsupported_grants(
            {"native": {"qualification": {"live_nvmeof": {
                "samples": {"queue_count": 4,
                            "lane_poll_unsupported_grants": 1}}}}}), 1)
        self.assertEqual(cloud_campaign.poll_unsupported_grants(
            {"receipt": {"counters": {"lane_poll_unsupported_grants_total": 2}}}), 2)
        self.assertEqual(cloud_campaign.poll_unsupported_grants(
            {"prom": "# TYPE x gauge\nlane_poll_unsupported_grants_total 0\n"}), 0)
        self.assertEqual(cloud_campaign.poll_unsupported_grants(
            {"a": {"lane_poll_unsupported_grants": 0},
             "b": {"lane_poll_unsupported_grants": 3}}), 3)
        polled = {"backend": "tidehunter_nvme_rdma", "live_poll_queues": 4}
        zero = cloud_campaign.qualify_live_nvme_route(
            {"end": {"live_nvmeof": {"counters": {
                "lane_poll_unsupported_grants": 0}}}}, polled, {})
        self.assertFalse(any("lane_poll_unsupported_grants" in reason
                             or "could not use IOPOLL" in reason
                             for reason in zero["reasons"]))
        for evidence, needle in (({}, "lane_poll_unsupported_grants"),
                                 ({"end": {"live_nvmeof": {"counters": {
                                     "lane_poll_unsupported_grants": 1}}}},
                                  "could not use IOPOLL")):
            result = cloud_campaign.qualify_live_nvme_route(evidence, polled, {})
            self.assertFalse(result["qualified"])
            self.assertTrue(any(needle in reason for reason in result["reasons"]))
        non_polled = cloud_campaign.qualify_live_nvme_route(
            {}, {"backend": "tidehunter_nvme_rdma", "live_poll_queues": 0}, {})
        self.assertFalse(any("lane_poll_unsupported_grants" in reason
                             for reason in non_polled["reasons"]))

    def test_repeat_spread_states_each_cell_min_max(self):
        def case(repeat, rate, p99_ns):
            return {"job": {"fair_label": "read-uniform-s1024-c8-o1",
                            "backend": "native", "repeat": repeat},
                    "metrics": {"success_calls_per_second": rate,
                                "populations": [{"api_ns": {"p99": p99_ns}}]}}
        key = ("read-uniform-s1024-c8-o1", "native")
        entry = cloud_campaign.repeat_spread(
            [case(0, 100.0, 2000), case(1, 80.0, 3000)])[key]
        self.assertEqual(entry["repeat_count"], 2)
        self.assertEqual(entry["repeat_calls_per_second_min"], 80.0)
        self.assertEqual(entry["repeat_calls_per_second_max"], 100.0)
        self.assertEqual(entry["repeat_calls_per_second_spread_ratio"], 1.25)
        self.assertEqual(entry["repeat_api_p99_us_min"], 2.0)
        self.assertEqual(entry["repeat_api_p99_us_max"], 3.0)
        single = cloud_campaign.repeat_spread([case(0, 100.0, 2000)])[key]
        self.assertEqual(single["repeat_count"], 1)
        self.assertIsNone(single["repeat_calls_per_second_spread_ratio"])

if __name__ == "__main__":
    unittest.main()
