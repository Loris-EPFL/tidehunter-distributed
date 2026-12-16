import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest

import sui_restore_case as sui


class SuiRestoreParsingTest(unittest.TestCase):
    def test_phase_events_and_counters(self):
        state = {}
        lines = [
            ("PHASE_READER ref_download_done files=1277 compressed_bytes=48178352693", 1.0),
            ("PHASE_READER checksum_done parts=1277", 2.0),
            ("OBJECT_PARTITION_DONE objects=100 compressed_bytes=500 partitions=1", 3.0),
            ("OBJECT_PARTITION_DONE objects=250 compressed_bytes=1200 partitions=2", 4.0),
            ("PHASE_READER objects_inserted objects=250 compressed_bytes=1200 partitions=2", 5.0),
            ("PHASE_READER object_ingest_done", 6.0),
            ("PHASE_READER accumulation_done parts=1277", 7.0),
            ("CHECKPOINT_FETCH seq=10 compressed_bytes=77", 8.0),
            ("CHECKPOINT_FETCH seq=11 compressed_bytes=88", 9.0),
            ("PHASE_BACKFILL start epoch=1 start_cp=10 end_cp=11 checkpoints=2", 10.0),
            ("PHASE_BACKFILL done epoch=1 checkpoints=2 txs=4", 11.0),
            ("PHASE_MAIN strict_verify_start", 12.0),
            ("PHASE_MAIN strict_verify_done", 13.0),
            ("PHASE_MAIN control_rebuild_start", 14.0),
            ("PHASE_MAIN control_rebuild_done", 15.0),
            ("PHASE_MAIN shutdown_wait_start", 16.0),
            ("PHASE_MAIN shutdown_wait_done", 17.0),
            ("DB live object state verification completed successfully!", 18.0),
            ("Successfully restored state from snapshot at end of epoch 1", 19.0),
        ]
        events = []
        for line, elapsed in lines:
            event = sui._parse_restore_line(line, elapsed)
            self.assertIsNotNone(event)
            events.append(event)
            sui._apply_event(event, state)
        self.assertEqual(state["ref_download_files"], 1277)
        self.assertEqual(state["ref_download_bytes"], 48178352693)
        self.assertEqual(state["checksum_parts"], 1277)
        self.assertEqual(state["objects"], 250)
        self.assertEqual(state["compressed_bytes"], 1200)
        self.assertEqual(state["partitions"], 2)
        self.assertTrue(state["object_ingest_done"])
        self.assertTrue(state["accumulation_done"])
        self.assertEqual(state["checkpoint_fetches"], 2)
        self.assertEqual(state["checkpoint_compressed_bytes"], 165)
        self.assertTrue(state["backfill_complete"])
        self.assertTrue(state["strict_verify_done"])
        self.assertTrue(state["strict_verify_banner"])
        self.assertTrue(state["restore_banner"])
        self.assertTrue(state["control_rebuild_done"])
        self.assertTrue(state["shutdown_wait_done"])

    def test_sha256sums_validation_and_traversal_refusal(self):
        entries = sui._parse_sha256sums("a" * 64 + "  checkpoint/1\n" + "b" * 64 + "  snapshot/2\n")
        self.assertEqual(entries, [("checkpoint/1", "a" * 64), ("snapshot/2", "b" * 64)])
        with self.assertRaises(ValueError):
            sui._parse_sha256sums("a" * 64 + "  ../escape\n")
        with self.assertRaises(ValueError):
            sui._parse_sha256sums("not-a-digest  file\n")
        with self.assertRaises(ValueError):
            sui._parse_sha256sums("a" * 64 + "  same\n" + "b" * 64 + "  same\n")


class SuiRestoreSchemaAndInputTest(unittest.TestCase):
    def _schema_dir(self, root):
        for index, name in enumerate(("live/store/perpetual", "live/checkpoints",
                                      "live/store/epoch_1287", "live/store/epoch_1288")):
            directory = root / name
            directory.mkdir(parents=True)
            (directory / "manifest.json").write_text(json.dumps(
                {"namespace": name, "path": name, "backend": "sharded-wal"}))
            (directory / "shape.json").write_text(json.dumps({"key_spaces": [], "n": index}))
            (directory / "shape.yaml").write_text(f"name: {name}\n")

    def test_schema_loads_four_live_namespaces(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self._schema_dir(root)
            schema, shapes = sui._load_schema({
                "schema_dir": str(root),
                "databases": ["live/store/epoch_1288", "live/checkpoints",
                              "live/store/perpetual", "live/store/epoch_1287"]})
            self.assertEqual(list(schema), ["live/checkpoints", "live/store/epoch_1287",
                                            "live/store/epoch_1288", "live/store/perpetual"])
            self.assertEqual(len(shapes), 4)
            with self.assertRaises(ValueError):
                sui._load_schema({"schema_dir": str(root),
                                  "databases": ["live/checkpoints"]})

    def test_local_input_copy_verifies_manifest_and_files(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "source"
            (source / "snapshot" / "epoch_1").mkdir(parents=True)
            (source / "checkpoints").mkdir()
            (source / "genesis.blob").write_bytes(b"genesis")
            (source / "snapshot" / "epoch_1" / "MANIFEST").write_bytes(b"manifest")
            (source / "checkpoints" / "epochs.json").write_bytes(b"[1, 2]\n")
            (source / "checkpoints" / "1.binpb.zst").write_bytes(b"one")
            (source / "checkpoints" / "2.binpb.zst").write_bytes(b"two")
            files = ("genesis.blob", "snapshot/epoch_1/MANIFEST", "checkpoints/epochs.json",
                     "checkpoints/1.binpb.zst", "checkpoints/2.binpb.zst")
            rows = []
            for rel in files:
                data = (source / rel).read_bytes()
                rows.append(hashlib.sha256(data).hexdigest() + "  " + rel)
            manifest = source / "SHA256SUMS"
            manifest.write_text("\n".join(rows) + "\n")
            job = {"input_uri": str(source), "input_sha256sums": "SHA256SUMS",
                   "epoch": 1,
                   "input_manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
            workspace = root / "work"
            workspace.mkdir()
            phase_state = {}
            input_root, count, copied = sui._copy_input(
                job, workspace, {}, phase_state, None, threading.Event())
            self.assertEqual(count, 5)
            self.assertEqual(copied, sum((source / rel).stat().st_size for rel in files))
            self.assertEqual((input_root / "genesis.blob").read_bytes(), b"genesis")
            self.assertTrue((input_root / "SHA256SUMS").is_file())
            self.assertEqual(phase_state["input_files"], 5)
            self.assertEqual(phase_state["checkpoint_validation"]["unique_required"], 2)
            self.assertEqual(phase_state["checkpoint_validation"]["missing_count"], 0)

    def test_input_check_rejects_missing_end_of_epoch_checkpoint_before_copy(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "source"
            (source / "checkpoints").mkdir(parents=True)
            (source / "checkpoints" / "epochs.json").write_bytes(b"[1, 2]\n")
            (source / "checkpoints" / "2.binpb.zst").write_bytes(b"two")
            rows = []
            for rel in ("checkpoints/epochs.json", "checkpoints/2.binpb.zst"):
                data = (source / rel).read_bytes()
                rows.append(hashlib.sha256(data).hexdigest() + "  " + rel)
            manifest = source / "SHA256SUMS"
            manifest.write_text("\n".join(rows) + "\n")
            job = {"input_uri": str(source), "input_sha256sums": "SHA256SUMS",
                   "epoch": 1,
                   "input_manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
            workspace = root / "work"
            workspace.mkdir()
            phase_state = {}
            with self.assertRaisesRegex(ValueError, "lacks 1 required checkpoints"):
                sui._copy_input(job, workspace, {}, phase_state, None, threading.Event())
            self.assertFalse((workspace / "input" / "checkpoints" / "2.binpb.zst").exists())
            self.assertNotIn("input_files", phase_state)


class SuiRestoreGuestLifecycleTest(unittest.TestCase):
    def _fake_owner(self, path):
        path.write_text(
            "#!/usr/bin/env python3\n"
            "import os, sys, time\n"
            "launch = sys.argv[sys.argv.index('--experimental-storage-node') + 1]\n"
            "root = os.path.dirname(launch)\n"
            "ready = os.path.join(root, 'ready')\n"
            "stop = os.path.join(root, 'stop')\n"
            "open(ready, 'w').write('ok')\n"
            "while not os.path.exists(stop):\n"
            "    time.sleep(0.02)\n")
        path.chmod(0o755)

    def test_local_owner_start_sample_stop(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            binary = root / "fake-owner"
            self._fake_owner(binary)
            data_root = root / "data"
            data_root.mkdir()
            case_id = "SUIR-test-local"
            workspace = sui._case_workspace({"fleet": {"data_root": str(data_root)}}, case_id)
            workspace.mkdir(parents=True)
            deploy = workspace / "deploy"
            node_dir = deploy / "ns" / "node-0"
            node_dir.mkdir(parents=True)
            launch = node_dir / "launch.yaml"
            launch.write_text("host:\n  root: " + str(node_dir / "storage") + "\n")
            storage = node_dir / "storage"
            storage.mkdir()
            config = {"fleet": {"data_root": str(data_root),
                                "nodes": [{"address": "127.0.0.11"}],
                                "server_cpus": 1, "server_memory_mib": 512},
                      "spec": {"selection": sui.SELECTION},
                      "binary": str(binary), "repository_root": str(root / "source")}
            request = {"action": "sui_restore_start_owners", "case_id": case_id,
                       "host_index": 0, "index": 0, "timeout_seconds": 60,
                       "nodes": [{"namespace": "live/checkpoints", "role": "storage-0",
                                  "launch": str(launch), "ready": str(node_dir / "ready"),
                                  "stop": str(node_dir / "stop"), "root": str(storage),
                                  "log": str(node_dir / "owner.log")}]}
            started = sui.guest_operation(config, request, {})
            self.assertEqual(len(started["owners"]), 1)
            self.assertTrue((node_dir / "ready").is_file())
            sample = sui.guest_operation(config, {**request, "action": "sui_restore_sample"}, {})
            self.assertEqual(len(sample["owners"]), 1)
            self.assertIsNotNone(sample["owners"][0]["process"])
            stopped = sui.guest_operation(config, {**request, "action": "sui_restore_stop_owners"}, {})
            self.assertEqual(len(stopped["stopped"]), 1)


if __name__ == "__main__":
    unittest.main()
