import json
import tempfile
import unittest
import next_fleet_campaign
from pathlib import Path
from unittest import mock

import cloud_package
import emit_next_fleet_six as emitter
import gcp_qualify_bootstrap
import manual_campaign
import next_fleet_campaign as campaign


def _engine(revision):
    paths = {path: f"{index:040x}" for index, path in
             enumerate(cloud_package.ENGINE_COMPILED_PATHS, start=1)}
    embedded = "a" * 40
    sharded = campaign.W2_SUI_TOOL_SHA256
    native = campaign.W2N_SUI_TOOL_SHA256
    base = {
        "embedded_revision": embedded[:7],
        "embedded_commit": embedded,
        "package_revision": revision,
        "tree_sha256": "c" * 64,
        "paths": paths,
    }
    tools = {
        "sui-tool": {**base, "sha256": sharded},
        "sui-tool-native": {**base, "sha256": native},
    }
    return {**base, "sha256": sharded, "tools": tools}


def _package_fixture(directory, revision):
    root = Path(directory) / "package-fixture"
    package = root / "package"
    package.mkdir(parents=True)
    qualification = root / "qualification"
    qualification.mkdir(parents=True)
    (qualification / "qualified.json").write_text("{}\n")
    engine = _engine(revision)
    files = ["build.json", "runtime/bin/kv-research",
             "runtime/bin/sui-tool", "runtime/bin/sui-tool-native",
             *gcp_qualify_bootstrap.FULL_PROFILE_RUNTIME_FILES]
    entries = {}
    for name in files:
        path = package / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if name == "runtime/bin/sui-tool":
            entries[name] = {"sha256": campaign.W2_SUI_TOOL_SHA256}
            path.write_text("sharded\n")
        elif name == "runtime/bin/sui-tool-native":
            entries[name] = {"sha256": campaign.W2N_SUI_TOOL_SHA256}
            path.write_text("native\n")
        else:
            entries[name] = {"sha256": "0" * 64}
            path.write_text("{}\n")
    (package / "manifest.json").write_text(json.dumps({
        "revision": revision, "files": entries, "sui_tool_engine": engine}) + "\n")
    (package / "source.json").write_text(json.dumps({
        "revision": revision, "dirty": False, "tree_sha256": "d" * 64}) + "\n")
    (root / "package-receipt.json").write_text(json.dumps({
        "source_revision": revision, "sha256": "1" * 64,
        "manifest_sha256": "2" * 64, "binary_sha256": "3" * 64,
        "source_sha256": "4" * 64, "sui_tool_engine": engine}) + "\n")
    return root, engine


def setUpModule():
    # The run's single-node batch reads are off here: these tests hold the
    # six-window set, whose two arms run the same rows.
    for patch in (mock.patch.object(next_fleet_campaign, "NATIVE_BATCH_READS", False),
                  mock.patch.dict(next_fleet_campaign.NATIVE_FLEET,
                                  {"fills": ((4096, True), (16384, False))}),
                  mock.patch.dict(next_fleet_campaign._CACHE, clear=True)):
        patch.start()
        unittest.addModuleCleanup(patch.stop)


class EmitNextFleetSixTest(unittest.TestCase):
    def _emit(self, directory, *, preflight=None, round_number=1, repeat=None):
        revision = "b" * 40
        package, engine = _package_fixture(directory, revision)
        repo = Path(directory) / "repo"
        repo.mkdir()
        launch = Path(directory) / "launch"
        output = Path(directory) / "out"
        if preflight is None:
            def preflight(path):
                go = json.loads(Path(path).read_text())
                return {"selection": go["arguments"]["spec"]["selection"], "ok": True}
        with mock.patch.object(cloud_package, "admit_sui_tool_engines",
                               return_value=engine), \
             mock.patch.object(manual_campaign, "_admit_package",
                               return_value=None), \
             mock.patch.object(manual_campaign, "offline_preflight",
                               side_effect=preflight):
            result = emitter.emit(repo, package, launch, output, 893.777,
                                  round_number=round_number, repeat=repeat)
        return launch, result

    def test_emits_pair_ordered_draft_gos_with_shared_spend_and_receipt_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            launch, result = self._emit(tmp)
            expected = [
                ("01-fair_nextfleet_w1a", "next-w1a", False, None),
                ("02-fair_nextfleet_w3a", "next-w3a", True, campaign.W1A),
                ("03-fair_sui_restore", "next-w2", False, None),
                ("04-fair_sui_restore_native", "next-w2n", True, campaign.W2),
                ("05-fair_nextfleet_w1b", "next-w1b", True, campaign.W1A),
                ("06-fair_nextfleet_w3b", "next-w3b", True, campaign.W1A),
            ]
            self.assertEqual(
                [Path(path).name for path in result["go"]],
                [stem + "-go.json" for stem, *_ in expected])
            self.assertEqual(result["engine_revision"], "a" * 40)
            self.assertEqual(result["harness_revision"], "b" * 40)
            preflight = json.loads((launch / "offline-preflight.json").read_text())
            for path, (stem, unit, pinned, pin_source) in zip(result["go"], expected):
                go = json.loads(Path(path).read_text())
                self.assertEqual(go["execution_status"], "DRAFT")
                self.assertEqual(go["engine_revision"], "a" * 40)
                self.assertEqual(go["harness_revision"], "b" * 40)
                self.assertEqual(go["watch_stop_usd"], emitter.STOP_USD)
                self.assertEqual(go["arguments"]["output"], str(Path(tmp) / "out" / stem))
                self.assertEqual(go["arguments"]["spec"].get("image_receipt_from"),
                                 pin_source)
                self.assertEqual(go["budget_document"],
                                 str(launch / (stem + "-budget.json")))
                budget = json.loads(Path(go["budget_document"]).read_text())["campaign"]
                self.assertEqual(budget["spent_usd"], 893.777)
                self.assertEqual((budget["cap_usd"], budget["watch_stop_usd"]),
                                 (2500.0, emitter.STOP_USD))
                config = go["arguments"]["config"]
                if pinned:
                    self.assertEqual(config["image"], emitter.BASE_IMAGE)
                    self.assertEqual(config["qualification_profile"], "full")
                    self.assertIsNone(config["image_qualification"])
                    self.assertEqual(preflight[stem + "-go.json"]["status"], "deferred")
                    self.assertIn(pin_source, preflight[stem + "-go.json"]["reason"])
                else:
                    self.assertEqual(config["image"], "")
                    self.assertEqual(preflight[stem + "-go.json"]["ok"], True)
                self.assertNotIn("image_qualification", go["arguments"]["spec"])

            pairs = json.loads((launch / "launch-pairs.json").read_text())
            self.assertEqual([pair["key"] for pair in pairs["pairs"]],
                             ["w1w3-4k16k", "sui-restore", "w1w3-1k"])
            self.assertEqual([pair["units"] for pair in pairs["pairs"]],
                             [["next-w1a-r1", "next-w3a-r1"],
                              ["next-w2-r1", "next-w2n-r1"],
                              ["next-w1b-r1", "next-w3b-r1"]])
            self.assertEqual(pairs["image_receipt"], {
                "minted_by": campaign.W1A,
                "pinned_by": [campaign.W1B, campaign.W3A, campaign.W3B]})
            self.assertEqual(pairs["restore_image_receipt"], {
                "minted_by": campaign.W2, "pinned_by": [campaign.W2N]})
            self.assertEqual(pairs["pairs"][0]["receipt_pinning"], {
                "mints": [campaign.W1A],
                "pins": {campaign.W3A: campaign.W1A}})
            self.assertEqual(pairs["pairs"][1]["receipt_pinning"], {
                "mints": [campaign.W2],
                "pins": {campaign.W2N: campaign.W2}})
            self.assertEqual(pairs["pairs"][2]["receipt_pinning"], {
                "mints": [],
                "pins": {campaign.W1B: campaign.W1A,
                         campaign.W3B: campaign.W1A}})
            self.assertEqual(pairs["spent_usd"], 893.777)
            self.assertIn("op-window.sh spend", pairs["spend_rule"])
            for pair in pairs["pairs"]:
                self.assertIn("spent_plus_ceiling_usd", pair)
                self.assertIn("receipt_pinning", pair)
            plan = json.loads((launch / "plan.json").read_text())
            self.assertEqual(plan["launch_order"], [
                campaign.W1A, campaign.W3A, campaign.W2,
                campaign.W2N, campaign.W1B, campaign.W3B])
            self.assertEqual([row["budget"]["spent_usd"] for row in plan["windows"]],
                             [893.777] * 6)
            self.assertEqual(plan["budget"]["fits"], True)

    def test_an_even_round_launches_the_single_node_first(self):
        with tempfile.TemporaryDirectory() as tmp:
            launch, _ = self._emit(tmp, round_number=2)
            pairs = json.loads((launch / "launch-pairs.json").read_text())["pairs"]
            self.assertEqual([pair["launch_order"] for pair in pairs],
                             [[campaign.W3A, campaign.W1A], [campaign.W2N, campaign.W2],
                              [campaign.W3B, campaign.W1B]])
            self.assertEqual(pairs[0]["units"], ["next-w3a-r2", "next-w1a-r2"])
            self.assertEqual(pairs[0]["receipt_pinning"]["from_round"], 1)

    def test_a_repeat_round_emits_only_the_listed_windows_and_rows(self):
        repeat = {"cells": [
            {"selection": selection, "value_size": 4096, "phases": ["write-c1", "write-c8"]}
            for selection in (campaign.W1A, campaign.W3A)]}
        with tempfile.TemporaryDirectory() as tmp:
            launch, result = self._emit(tmp, round_number=2, repeat=repeat)
            specs = [json.loads(Path(path).read_text())["arguments"]["spec"]
                     for path in result["go"]]
            self.assertEqual([spec["selection"] for spec in specs],
                             [campaign.W1A, campaign.W3A])
            # The distributed window keeps its probe case beside the repeated cell.
            self.assertEqual([spec["job_count"] for spec in specs], [2, 1])
            [pair] = json.loads((launch / "launch-pairs.json").read_text())["pairs"]
            # The single node launches first and pins the receipt round 1 minted.
            self.assertEqual(pair["launch_order"], [campaign.W3A, campaign.W1A])
            self.assertEqual(pair["receipt_pinning"]["from_round"], 1)

    def test_a_repeat_of_one_arm_runs_alone(self):
        repeat = {"cells": [{"selection": campaign.W3A, "value_size": 4096,
                             "phases": ["read-c1"]}]}
        with tempfile.TemporaryDirectory() as tmp:
            _, result = self._emit(tmp, round_number=3, repeat=repeat)
            self.assertEqual(
                [json.loads(Path(path).read_text())["arguments"]["spec"]["selection"]
                 for path in result["go"]], [campaign.W3A])

    def test_rejected_when_readmitted_engine_identity_differs_from_the_package(self):
        with tempfile.TemporaryDirectory() as tmp:
            revision = "b" * 40
            package, engine = _package_fixture(tmp, revision)
            repo = Path(tmp) / "repo"
            repo.mkdir()
            with mock.patch.object(cloud_package, "admit_sui_tool_engines",
                                   return_value={**engine, "tree_sha256": "e" * 64}):
                with self.assertRaisesRegex(ValueError, "re-admitted Sui tool engine"):
                    emitter.emit(repo, package, Path(tmp) / "launch",
                                 Path(tmp) / "out", 893.777)

    def test_failed_minting_preflight_removes_the_partial_launch_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            def fail(path):
                if json.loads(Path(path).read_text())["arguments"]["spec"]["selection"] == campaign.W1A:
                    raise ValueError("admission failed")
                return {"ok": True}
            with self.assertRaisesRegex(ValueError, "admission failed"):
                self._emit(tmp, preflight=fail)
            self.assertFalse((Path(tmp) / "launch").exists())


if __name__ == "__main__":
    unittest.main()
