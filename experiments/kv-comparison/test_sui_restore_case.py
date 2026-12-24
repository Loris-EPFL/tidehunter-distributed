import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

import analyze
import cloud_campaign
import next_fleet_campaign
import sui_restore_case as sui



def _write_native_stores(restore_root):
    """The store directories a native formal-snapshot restore creates."""
    for name in sui.RESTORE_OPENS:
        store = Path(restore_root) / name
        store.mkdir(parents=True, exist_ok=True)
        (store / "config.yaml").write_text("{}\n")
        (store / "shape_v2.yaml").write_text("key_spaces: []\n")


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

    def test_adapter_metrics_parse_totals_and_namespaces(self):
        text = (
            "# HELP tidehunter_adapter cumulative adapter counters\n"
            'tidehunter_adapter{namespace="live/checkpoints",stat="iterator_total_ns"} 123\n'
            'tidehunter_adapter{namespace="live/checkpoints",stat="iterator_fetch_ns"} 45\n'
            'tidehunter_adapter{namespace="live/store/perpetual",stat="iterator_total_ns"} 7\n'
            'tidehunter_adapter{namespace="live/store/perpetual",stat="cache_hits"} 4\n'
            'tidehunter_adapter{namespace="live/store/perpetual",stat="local_sample_available"} 1\n'
            'tidehunter_adapter{namespace="live/checkpoints",stat="allocator_arena_bytes"} 5000\n'
            'tidehunter_adapter{namespace="live/store/perpetual",stat="allocator_arena_bytes"} 5000\n'
            'tidehunter_adapter{namespace="live/store/perpetual",stat="allocator_free_bytes"} 2000\n'
            "some_other_metric 9\n"
        )
        parsed = sui._parse_adapter_metrics(text)
        self.assertEqual(parsed["totals"]["iterator_total_ns"], 130)
        self.assertEqual(parsed["totals"]["allocator_arena_bytes"], 5000)
        self.assertEqual(parsed["totals"]["allocator_free_bytes"], 2000)
        self.assertEqual(parsed["totals"]["iterator_fetch_ns"], 45)
        self.assertEqual(parsed["totals"]["cache_hits"], 4)
        self.assertEqual(parsed["namespaces"]["live/checkpoints"]["iterator_total_ns"], 123)
        self.assertEqual(parsed["namespaces"]["live/store/perpetual"]["iterator_total_ns"], 7)
        self.assertIsNone(sui._parse_adapter_metrics("no adapter metrics\n"))
        self.assertIsNone(sui._scrape_adapter_metrics(0, timeout=0.1))
    def test_memory_gauges_parse_without_adapter_metrics(self):
        text = (
            'index_flat_bytes{db="perpetual",ks="objects"} 100\n'
            'index_blob_bytes{db="perpetual",ks="objects"} 200\n'
            'data_map_entries{db="perpetual",ks="objects"} 4\n'
            'data_map_key_bytes{db="perpetual",ks="objects"} 160\n'
            'data_map_bytes{db="perpetual",ks="objects"} 416\n'
            'entry_state_bytes{ks="objects",state="loaded"} 120\n'
            'entry_state_bytes{ks="transactions",state="loaded"} 30\n'
            'entry_state_bytes{ks="objects",state="dirty_unloaded"} 40\n'
            'entry_state{ks="objects",state="loaded"} 2\n'
            'entry_state{ks="transactions",state="loaded"} 1\n'
            'process_allocator_bytes{kind="arena"} 5000\n'
            'process_allocator_bytes{kind="in_use"} 3000\n'
            "some_other_metric 9\n"
        )
        parsed = sui._parse_engine_memory(text)
        self.assertEqual(parsed["gauges"]["index_flat_bytes"], 100)
        self.assertEqual(parsed["gauges"]["index_blob_bytes"], 200)
        self.assertEqual(parsed["gauges"]["data_map_bytes"], 416)
        self.assertEqual(parsed["gauges"]["entry_state_bytes_loaded"], 150)
        self.assertEqual(parsed["gauges"]["entry_state_bytes_dirty_unloaded"], 40)
        self.assertEqual(parsed["gauges"]["entry_state_loaded"], 3)
        self.assertEqual(parsed["process_allocator"]["allocator_arena_bytes"], 5000)
        self.assertEqual(parsed["process_allocator"]["allocator_in_use_bytes"], 3000)
        adapter = {
            "totals": {"data_map_bytes": 416, "index_flat_bytes": 100,
                       "entry_state_bytes_loaded": 150,
                       "allocator_arena_bytes": 5000},
            "namespaces": {
                "live/store/perpetual": {"allocator_arena_bytes": 5000},
                "live/checkpoints": {"allocator_arena_bytes": 5000},
            },
            "engine_memory": parsed,
        }
        summary = sui._memory_summary(adapter)
        self.assertEqual(summary["index"]["data_map_bytes"], 416)
        self.assertEqual(summary["index"]["index_flat_bytes"], 100)
        self.assertEqual(summary["index"]["entry_state_bytes_loaded"], 150)
        self.assertEqual(summary["process_allocator"]["allocator_arena_bytes"], 5000)
        self.assertEqual(summary["engine_memory"]["entry_state_bytes_loaded"], 150)

    def test_phase_verify_progress_and_throughput_guard(self):
        verify = {}
        start = sui._parse_restore_line("PHASE_MAIN strict_verify_start", 0.0)
        begin = sui._parse_restore_line("PHASE_VERIFY start shards=32 threads=16", 0.0)
        progress = sui._parse_restore_line(
            "PHASE_VERIFY shard=0 objects=1000 elapsed_s=1.0", 0.0)
        done = sui._parse_restore_line("PHASE_VERIFY done objects=1000 elapsed_s=2.0", 0.0)
        self.assertEqual(start["name"], "PHASE_MAIN:strict_verify_start")
        self.assertEqual(begin["name"], "PHASE_VERIFY:start")
        self.assertEqual(progress["name"], "PHASE_VERIFY:progress")
        self.assertEqual(done["name"], "PHASE_VERIFY:done")
        for event, now in ((start, 0.0), (begin, 0.0), (progress, 10.0)):
            sui._verify_progress_event(event, verify, now)
        slow = sui._strict_verify_snapshot(verify, 1_000_000, 600.0)
        self.assertTrue(slow["triggered"])
        self.assertIn("projected strict verification", slow["reason"])
        self.assertEqual(slow["objects"], 1000)
        fast = {}
        for event, now in ((start, 0.0), (begin, 0.0), (progress, 1.0)):
            sui._verify_progress_event(event, fast, now)
        self.assertFalse(sui._strict_verify_snapshot(fast, 1000, 600.0)["triggered"])
        sui._verify_progress_event(done, fast, 601.0)
        self.assertFalse(sui._strict_verify_snapshot(fast, 1000, 700.0)["triggered"])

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
    def test_only_a_memory_controller_kill_counts_as_the_memory_limit(self):
        log = ("[1.0] Memory cgroup out of memory: Killed process 42 (sui-tool) total-vm:1kB\n"
               "[2.0] Killed process 7 (other)\n")
        self.assertTrue(sui._oom_killed(42, log))
        self.assertFalse(sui._oom_killed(4, log))
        self.assertFalse(sui._oom_killed(7, log))

    def test_restore_command_parallel_flags_and_native_mode(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            package_root = root / "package"
            source = package_root / "source"
            source.mkdir(parents=True)
            binary = package_root / "runtime/bin/sui-tool"
            binary.parent.mkdir(parents=True)
            binary.write_bytes(b"sui-tool")
            binary.chmod(0o755)
            native_binary = package_root / "runtime/bin/sui-tool-native"
            native_binary.write_bytes(b"sui-tool-native")
            native_binary.chmod(0o755)
            input_root = root / "input"
            restore_root = root / "restore"
            deploy_root = root / "deploy"
            for path in (input_root, restore_root, deploy_root):
                path.mkdir()
            digest = sui._digest(binary)
            native_digest = sui._digest(native_binary)
            base_job = {
                "selection": sui.SELECTION, "backend": "tidehunter_nvme_rdma",
                "epoch": 1287, "network": "mainnet", "verify": "strict",
                "num_verify_threads": 16, "num_parallel_ingest": 8,
                "sui_tool_sha256": digest, "metrics_port": 19189,
            }
            config = {"repository_root": str(source)}
            with mock.patch.dict(os.environ, {"TH_SYNC_WRITES": "true"}):
                tool, argv, env = sui._restore_command(
                    config, base_job, deploy_root, input_root, restore_root)
            self.assertNotIn("TH_SYNC_WRITES", env)
            self.assertEqual(tool, binary)
            self.assertEqual(argv[0], str(binary))
            _, limited, _ = sui._restore_command(
                config, {**base_job, "sui_tool_memory_max_mib": 2048},
                deploy_root, input_root, restore_root)
            self.assertEqual(limited[:2], ["systemd-run", "--scope"])
            self.assertIn("--property=MemoryMax=2048M", limited)
            self.assertIn("--property=MemorySwapMax=0", limited)
            self.assertEqual(limited[limited.index("prlimit") + 1:],
                             ["--nofile=524288:524288", *argv])
            self.assertIn("--num-verify-threads", argv)
            self.assertEqual(argv[argv.index("--num-verify-threads") + 1], "16")
            self.assertIn("--num-parallel-ingest", argv)
            self.assertEqual(argv[argv.index("--num-parallel-ingest") + 1], "8")
            self.assertEqual(env["SUI_SHARDED_WAL_CONFIG"],
                             str(deploy_root / "config.json"))
            native_job = {**base_job, "selection": sui.NATIVE_SELECTION,
                          "backend": "native", "case_kind": "sui_restore",
                          "sui_tool_sha256": native_digest}
            sui._job_validate({**native_job, "case_id": "x", "input_uri": "file:///x",
                               "databases": ["a", "b", "c", "d"], "epoch": 1287,
                               "network": "mainnet"})
            tool_native, argv_native, env_native = sui._restore_command(
                config, native_job, None, input_root, restore_root)
            self.assertEqual(tool_native, native_binary)
            self.assertIn("--num-verify-threads", argv_native)
            self.assertIn("--num-parallel-ingest", argv_native)
            self.assertNotIn("SUI_SHARDED_WAL_CONFIG", env_native)
            self.assertEqual(env_native["SUI_SHARDED_WAL_ROOT"], str(restore_root))
            native_binary.unlink()
            with self.assertRaisesRegex(FileNotFoundError, "sui-tool-native"):
                sui._restore_command(config, native_job, None, input_root, restore_root)
            with self.assertRaisesRegex(ValueError, "native backend"):
                sui._job_validate({"case_kind": "sui_restore", "selection": sui.NATIVE_SELECTION,
                                   "backend": "tidehunter_nvme_rdma", "case_id": "x",
                                   "input_uri": "file:///x", "databases": ["a", "b", "c", "d"],
                                   "epoch": 1287, "network": "mainnet",
                                   "num_verify_threads": 16, "num_parallel_ingest": 8,
                                   "sui_tool_sha256": "a" * 64})
            with self.assertRaisesRegex(ValueError, "positive num_parallel_ingest"):
                sui._job_validate({"case_kind": "sui_restore", "selection": sui.NATIVE_SELECTION,
                                   "backend": "native", "case_id": "x", "input_uri": "file:///x",
                                   "databases": ["a", "b", "c", "d"], "epoch": 1287,
                                   "network": "mainnet", "num_verify_threads": 16,
                                   "sui_tool_sha256": "a" * 64})
            missing_digest = dict(native_job)
            missing_digest.pop("sui_tool_sha256")
            missing_digest.update(case_id="x", input_uri="file:///x",
                                  databases=["a", "b", "c", "d"], epoch=1287, network="mainnet")
            with self.assertRaisesRegex(ValueError, "sui_tool_sha256"):
                sui._job_validate(missing_digest)

    def test_prepare_deploy_forwards_memory_gauge_interval(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            workspace = root / "workspace"
            workspace.mkdir()
            config = {"fleet": {"nodes": [{"address": "127.0.0.1"}]}, "platform": None}
            seen = []

            class FakeDeployment:
                @staticmethod
                def canonical_transport(value):
                    return value

                @staticmethod
                def prepare(directory, schema, restore_root, **kwargs):
                    seen.append(kwargs)
                    directory.mkdir(parents=True, exist_ok=True)
                    (directory / "config.json").write_text('{"databases": {}}\n')
                    return {"databases": {}}, []

            for interval, expected in ((0, 0), (None, None)):
                job = {"owners_per_database": 1}
                if interval is not None:
                    job["memory_gauge_interval_secs"] = interval
                with mock.patch.object(sui, "_deployment_module",
                                       return_value=FakeDeployment):
                    deploy_root, document, nodes = sui._prepare_deploy(
                        config, job, workspace, root / "restore",
                        {"db": {}}, {"db": "key_spaces: []\n"})
                self.assertEqual(deploy_root, workspace / "deploy")
                self.assertEqual(document, {"databases": {}})
                self.assertEqual(nodes, [])
                self.assertEqual(
                    seen[-1]["memory_gauge_interval_secs"], expected,
                    "the job memory gauge interval reaches deployment.prepare")

    def test_job_validation_refuses_invalid_memory_gauge_interval(self):
        base = {
            "case_kind": "sui_restore", "selection": sui.SELECTION,
            "backend": "tidehunter_nvme_rdma", "case_id": "x",
            "input_uri": "file:///x", "databases": ["a", "b", "c", "d"],
            "epoch": 1287, "network": "mainnet", "num_verify_threads": 16,
            "num_parallel_ingest": 8, "sui_tool_sha256": "a" * 64,
        }
        for value in (-1, True, "0"):
            with self.subTest(value=value), \
                    self.assertRaisesRegex(ValueError, "memory_gauge_interval_secs"):
                sui._job_validate({**base, "memory_gauge_interval_secs": value})

    def test_throughput_guard_stops_process_cleanly(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            workspace = root / "workspace"
            workspace.mkdir()
            for name in ("deploy", "input", "restore"):
                (root / name).mkdir()
            phase_state, receipt = {}, {}
            stop_event = threading.Event()
            watchdog_event = threading.Event()
            watchdog_reason = []
            monitor = types.SimpleNamespace(sui_pid=None, sample_interval=5, samples=[])
            command = [
                sys.executable, "-c",
                "import time\n"
                "print('PHASE_MAIN strict_verify_start', flush=True)\n"
                "print('PHASE_VERIFY start shards=32 threads=16', flush=True)\n"
                "time.sleep(60)\n",
            ]
            job = {"expected_objects": 1000}
            with mock.patch.object(sui, "_restore_command",
                                   return_value=("python", command, {})), \
                 mock.patch.object(sui, "STRICT_VERIFY_GUARD_SECONDS", 0.2):
                rc, _, events, _ = sui._run_restore_process(
                    types.SimpleNamespace(config={}), job, workspace,
                    root / "deploy", root / "input", root / "restore",
                    phase_state, stop_event, watchdog_event, watchdog_reason,
                    receipt, time.monotonic() + 30, monitor, events=[])
            self.assertNotEqual(rc, 0)
            self.assertTrue(receipt["restore"]["strict_verify"]["guard"]["triggered"])
            self.assertTrue(phase_state["strict_verify_guard_triggered"])
            self.assertTrue(any(event["name"] == "PHASE_VERIFY:start" for event in events))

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

    def test_stop_watcher_sets_stop_event_on_campaign_stop_marker(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            controller = types.SimpleNamespace(root=root)
            stop_event = threading.Event()
            watcher = sui._start_stop_watcher(controller, stop_event)
            try:
                (root / "campaign-stop").write_text("operator stop\n")
                self.assertTrue(stop_event.wait(2))
            finally:
                stop_event.set()
                watcher.join(2)
            self.assertFalse(watcher.is_alive())

    def test_case_progress_persists_time_series_and_phase_events(self):
        calls = []
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            controller = types.SimpleNamespace(
                root=root,
                persist=lambda name, value: calls.append((name, value)))
            samples = [{"elapsed_s": 1.0, "phase": "restore"}]
            events = [{"name": "PHASE_READER:accumulation_done", "elapsed_s": 0.5}]
            sui._export_case_progress(controller, "SUIR-test", samples, events)
            self.assertEqual([name for name, _ in calls], [
                "cases/SUIR-test/time-series.json",
                "cases/SUIR-test/phase-events.json"])
            self.assertEqual(calls[0][1], samples)
            self.assertEqual(calls[1][1], events)
            for name, value in (("time-series.json", samples),
                                ("phase-events.json", events)):
                self.assertEqual(
                    json.loads((root / "cases" / "SUIR-test" / name).read_text()),
                    value)

    def test_monitor_exports_time_series_and_phase_events_every_sample(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            restore = root / "restore"
            input_root = root / "input"
            workspace = root / "workspace"
            for path in (restore, input_root, workspace):
                path.mkdir()
            controller = types.SimpleNamespace(
                config={"fleet": {"nodes": []}}, root=root)
            events = []
            exported = []

            def export(samples, phase_events):
                exported.append((len(samples), len(phase_events)))

            monitor = sui._RestoreMonitor(
                controller, {"case_id": "SUIR-test"}, workspace, restore,
                input_root, {}, threading.Event(), threading.Event(), [], 5,
                8 * 1024 ** 3, events=events, export_progress=export)
            monitor.started = time.monotonic()
            monitor.sample()
            events.append({"name": "PHASE_READER:accumulation_done", "elapsed_s": 1.0})
            monitor.sample()
            self.assertEqual(exported, [(1, 0), (2, 1)])

    def test_monitor_sends_host_index_and_counts_telemetry_errors(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            restore = root / "restore"
            input_root = root / "input"
            workspace = root / "workspace"
            for path in (restore, input_root, workspace):
                path.mkdir()
            requests = []

            def request(index, payload, **_kwargs):
                requests.append((index, payload))
                if index == 1:
                    raise RuntimeError("guest RPC failed: KeyError: 'host_index'")
                return {"host_index": index, "owners": [], "owner_disk_total_bytes": 0}

            controller = types.SimpleNamespace(
                config={"fleet": {"nodes": [{}, {}]}}, root=root, request=request)
            monitor = sui._RestoreMonitor(
                controller, {"case_id": "SUIR-test"}, workspace, restore,
                input_root, {}, threading.Event(), threading.Event(), [], 5,
                8 * 1024 ** 3)
            monitor.started = time.monotonic()
            monitor.sample()
            self.assertEqual(
                [(index, payload["action"], payload["host_index"]) for index, payload in requests],
                [(0, "sui_restore_sample", 0), (1, "sui_restore_sample", 1)])
            self.assertEqual(monitor.owner_telemetry_errors, {"0": 0, "1": 1})
            self.assertIn("KeyError: 'host_index'", monitor.samples[-1]["owners"]["1"]["error"])

    def test_restore_process_stops_on_stop_event_and_shares_events(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            workspace = root / "workspace"
            workspace.mkdir()
            for name in ("deploy", "input", "restore"):
                (root / name).mkdir()
            controller = types.SimpleNamespace(config={})
            phase_state, receipt = {}, {}
            stop_event = threading.Event()
            watchdog_event = threading.Event()
            watchdog_reason = []
            monitor = types.SimpleNamespace(
                sui_pid=None, sample_interval=5, samples=[])
            command = [
                sys.executable, "-c",
                "import time; print('PHASE_READER accumulation_done parts=1', flush=True); time.sleep(60)"]
            events = []
            timer = threading.Timer(0.2, stop_event.set)
            timer.start()
            with mock.patch.object(sui, "_restore_command",
                                   return_value=("python", command, {})):
                rc, _, returned_events, counters = sui._run_restore_process(
                    controller, {}, workspace, root / "deploy", root / "input",
                    root / "restore", phase_state, stop_event, watchdog_event,
                    watchdog_reason, receipt, time.monotonic() + 30, monitor,
                    events=events)
            timer.cancel()
            self.assertNotEqual(rc, 0)
            self.assertIs(returned_events, events)
            self.assertTrue(any(event.get("name") == "PHASE_READER:accumulation_done"
                                for event in events))
            self.assertEqual(receipt["restore"]["events"], events)

    def test_native_run_case_skips_deploy_and_owner_control(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data_root = root / "data"
            data_root.mkdir()
            config = {
                "repository_root": str(root / "package/source"),
                "fleet": {"nodes": [], "data_root": str(data_root)},
                "spec": {"selection": sui.NATIVE_SELECTION},
            }
            controller = types.SimpleNamespace(
                root=root, config=config, guard=lambda: None,
                remaining=lambda: 3600, persist=lambda name, value: None,
                request=mock.Mock(side_effect=AssertionError("native path contacted an owner")))
            job = {
                "case_kind": "sui_restore", "selection": sui.NATIVE_SELECTION,
                "backend": "native", "case_id": "SUIRN-native-test", "epoch": 1287,
                "network": "mainnet", "input_uri": "file:///input",
                "databases": ["live/store/perpetual", "live/checkpoints",
                              "live/store/epoch_1287", "live/store/epoch_1288"],
                "num_verify_threads": 16, "num_parallel_ingest": 8,
                "sui_tool_sha256": "a" * 64,
            }
            restore_calls = []
            kernel_calls = []

            def fake_copy(job, workspace, clients, phase_state, deadline, stop_event):
                input_root = workspace / "input"
                input_root.mkdir(parents=True, exist_ok=True)
                return input_root, 1, 10

            def fake_restore(*args, **kwargs):
                restore_calls.append((args, kwargs))
                _write_native_stores(args[5])
                receipt = args[10]
                receipt["restore"] = {"strict_verify": {"guard": {"triggered": False}},
                                      "timed_out": False, "watchdog_triggered": False}
                monitor = args[12]
                return 0, monitor, [], {
                    "strict_verify_banner": True, "restore_banner": True,
                    "strict_verify_done": True, "object_ingest_done": True,
                    "accumulation_done": True, "backfill_complete": True}

            def fake_kernel(controller, case_id, hosts):
                kernel_calls.append(list(hosts))
                return {-1: {"counts": {"Bad page": 0, "BUG:": 0, "Oops": 0,
                                        "general protection": 0}}}

            class FakeMonitor:
                sample_interval = 60
                samples = []
                owner_telemetry_errors = {"0": 0, "1": 2}

                def start(self):
                    pass

                def stop(self):
                    pass

            api = types.SimpleNamespace(SafetyError=Exception, InfrastructureError=Exception)
            with mock.patch.object(sui, "_copy_input", side_effect=fake_copy), \
                 mock.patch.object(sui, "_run_restore_process", side_effect=fake_restore), \
                 mock.patch.object(sui, "_kernel_summary", side_effect=fake_kernel), \
                 mock.patch.object(sui, "_RestoreMonitor", return_value=FakeMonitor()):
                receipt = sui.run_case(controller, job, api)
            self.assertEqual(receipt["status"], "completed")
            self.assertTrue(receipt["native_restore"])
            self.assertNotIn("deploy", receipt)
            self.assertNotIn("owners", receipt)
            self.assertEqual(
                receipt["samples"]["owner_telemetry_errors"], {"0": 0, "1": 2})
            self.assertIsNone(restore_calls[0][0][3])
            self.assertEqual(kernel_calls, [[-1], [-1]])
            controller.request.assert_not_called()

    def test_native_run_case_writes_phase_timing_and_reports_complete(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data_root = root / "data"
            data_root.mkdir()
            job = next_fleet_campaign.fleet_cells(sui.NATIVE_SELECTION)[0]
            config = {
                "repository_root": str(root / "package/source"),
                "fleet": {"nodes": [], "data_root": str(data_root)},
                "spec": {"selection": job["selection"]},
            }
            controller = types.SimpleNamespace(
                root=root, config=config, guard=lambda: None,
                remaining=lambda: 3600, persist=lambda name, value: None,
                request=mock.Mock(side_effect=AssertionError("native path contacted an owner")))
            def fake_copy(job, workspace, clients, phase_state, deadline, stop_event):
                input_root = workspace / "input"
                input_root.mkdir(parents=True, exist_ok=True)
                return input_root, 1, 10
            def fake_restore(*args, **kwargs):
                _write_native_stores(args[5])
                receipt = args[10]
                receipt["restore"] = {"strict_verify": {"guard": {"triggered": False}},
                                      "timed_out": False, "watchdog_triggered": False}
                return 0, args[12], [], {
                    "strict_verify_banner": True, "restore_banner": True,
                    "strict_verify_done": True, "object_ingest_done": True,
                    "accumulation_done": True, "backfill_complete": True}
            def fake_kernel(controller, case_id, hosts):
                return {-1: {"counts": {"Bad page": 0, "BUG:": 0, "Oops": 0,
                                        "general protection": 0}}}
            class FakeMonitor:
                sample_interval = 60
                samples = []
                owner_telemetry_errors = {"0": 0}
                def start(self):
                    pass
                def stop(self):
                    pass
            api = types.SimpleNamespace(SafetyError=Exception, InfrastructureError=Exception)
            with mock.patch.object(sui, "_copy_input", side_effect=fake_copy), \
                 mock.patch.object(sui, "_run_restore_process", side_effect=fake_restore), \
                 mock.patch.object(sui, "_kernel_summary", side_effect=fake_kernel), \
                 mock.patch.object(sui, "_RestoreMonitor", return_value=FakeMonitor()):
                receipt = sui.run_case(controller, job, api)
            self.assertEqual(receipt["status"], "completed")
            directory = root / "cases" / job["case_id"]
            self.assertEqual(receipt["phase_timing"]["path"], "phase_timing.json")
            admitted = analyze.admit_focused_artifacts(directory, job, receipt, completed=True)
            self.assertIn("phase_timing", admitted)
            (root / "matrix.json").write_text(json.dumps({
                "spec": {"selection": job["selection"], "mode": config["spec"].get("mode")},
                "jobs": [job]}))
            report = cloud_campaign.report(root)
            self.assertTrue(report["complete"])
            self.assertEqual(report["cases"][0]["status"], "completed")
            self.assertEqual(report["cases"][0]["metrics_unavailable"],
                             "standalone evidence; no KV samples")

    def test_both_restore_selections_report_completed_standalone(self):
        for selection in (sui.SELECTION, sui.NATIVE_SELECTION):
            with self.subTest(selection=selection), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                job = next_fleet_campaign.fleet_cells(selection)[0]
                directory = root / "cases" / job["case_id"]
                directory.mkdir(parents=True)
                phase = directory / "phase_timing.json"
                phase.write_text(json.dumps({
                    "schema_version": 1, "case_id": job["case_id"], "spans": [{
                        "operation": "standalone_case", "host_index": 0,
                        "monotonic_start_ns": 1, "monotonic_end_ns": 2,
                        "status": "completed"}]}))
                receipt = {"job": job, "status": "completed",
                           "phase_timing": {
                               "path": phase.name,
                               "sha256": hashlib.sha256(phase.read_bytes()).hexdigest()}}
                (directory / "receipt.json").write_text(json.dumps(receipt))
                (root / "matrix.json").write_text(json.dumps({
                    "spec": {"selection": selection}, "jobs": [job]}))
                report = cloud_campaign.report(root)
                self.assertTrue(report["complete"])
                self.assertEqual(report["cases"][0]["metrics_unavailable"],
                                 "standalone evidence; no KV samples")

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


class SuiEffectiveSettingsCollectionTest(unittest.TestCase):
    def test_collects_engine_files_for_distributed_and_native_databases(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            restore_root = root / "restore_root"
            directory = root / "case"
            directory.mkdir()
            distributed_dir = restore_root / "live/store/perpetual"
            distributed_dir.mkdir(parents=True)
            (distributed_dir / "effective-settings.json").write_text(json.dumps({
                "schema_version": 1,
                "remote_database_config": {"storage": {}, "index": {}},
                "hybrid_index_config": {},
                "key_shape_yaml": "key_spaces: []\n",
                "owners": [],
            }))
            native_dir = restore_root / "live/checkpoints"
            native_dir.mkdir(parents=True)
            (native_dir / "config.yaml").write_text("{}\n")
            (native_dir / "shape_v2.yaml").write_text("key_spaces: []\n")
            job = {
                "databases": ["live/store/perpetual", "live/checkpoints"],
                "epoch": 1287, "network": "mainnet", "verify": "strict",
                "sui_tool_sha256": "a" * 64,
            }
            receipt = {"effective_environment": {"TH_SETTING": "1"}}
            result = sui._collect_effective_settings(job, restore_root, directory, receipt)
            self.assertEqual(
                sorted(result["databases"]),
                ["live__checkpoints.json", "live__store__perpetual.json"])
            self.assertEqual(result["missing"], [])
            self.assertEqual(result["errors"], [])
            distributed = json.loads(
                (directory / "effective-settings/live__store__perpetual.json").read_text())
            native = json.loads(
                (directory / "effective-settings/live__checkpoints.json").read_text())
            self.assertEqual(distributed["database"], "live/store/perpetual")
            self.assertEqual(distributed["environment"], {"TH_SETTING": "1"})
            self.assertEqual(native["kind"], "native")
            self.assertEqual(native["database"], "live/checkpoints")


class HeapDiagnosticsTest(unittest.TestCase):
    def test_a_dump_is_uploaded_when_announced_and_the_rest_at_close(self):
        uploaded = []
        api = types.SimpleNamespace(
            upload_object=lambda clients, config, key, path: uploaded.append(key))
        controller = types.SimpleNamespace(config={"prefix": "bench-x"}, clients={})
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(sui, "_fetch_metrics", return_value=None):
            directory = Path(tmp) / "heap"
            heap = sui._HeapDiagnostics(controller, "case", directory, 1, {}, api)
            for suffix in ("maps", "stats", "heap"):
                (directory / ("dump-00-objects60000000." + suffix)).write_text(suffix)
            heap.line(f"HEAP_DUMP {directory / 'dump-00-objects60000000.heap'}")
            deadline = time.monotonic() + 30
            while len(uploaded) < 3 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(uploaded), 3)
            (directory / "stats.tsv").write_text("row\n")
            heap.close()
        self.assertEqual(sorted(uploaded), [
            "bench-x/results/heap/case/" + name for name in (
                "dump-00-objects60000000.heap", "dump-00-objects60000000.maps",
                "dump-00-objects60000000.stats", "stats.tsv")])


class StoreUseEvidenceTest(unittest.TestCase):
    JOB = {"databases": ["live/store/perpetual", "live/checkpoints", "live/store/epoch_1"],
           "epoch": 1, "network": "testnet", "verify": "strict", "sui_tool_sha256": "a" * 64}

    def collect(self, temp, stores, unused_rows):
        root = Path(temp)
        _write_native_stores(root / "restore_root")
        for name in sui.RESTORE_OPENS:
            if name not in stores:
                shutil.rmtree(root / "restore_root" / name)
        receipt = {"teardown": {"owners": [{"host_index": 0, "unused": unused_rows}]}}
        return sui._collect_effective_settings(
            self.JOB, root / "restore_root", root, receipt, owner_hosts=1)

    def owner_row(self, temp, events=(), write=False):
        node = Path(temp) / "node"
        store = node / "storage"
        store.mkdir(parents=True)
        (store / "identity").write_text("unused")
        entry = {"namespace": "live/store/epoch_1", "role": "storage-0",
                 "launch": str(node / "launch.yaml"), "root": str(store),
                 "ready_state": sui._root_state(store)}
        (node / "launch.owner-events.json").write_text(
            json.dumps({"dropped": 0, "events": [{"kind": kind} for kind in events]}))
        if write:
            (store / "wal_0").write_bytes(b"x")
        return sui._unused_owner_use(entry)

    def test_used_stores_with_settings_and_an_untouched_unused_store_pass(self):
        with tempfile.TemporaryDirectory() as temp:
            result = self.collect(temp, sui.RESTORE_OPENS, [self.owner_row(temp)])
        self.assertEqual(result["errors"], [])
        self.assertEqual(result["opened"], ["live/store/perpetual", "live/checkpoints"])
        self.assertEqual(result["unused"], ["live/store/epoch_1"])

    def test_a_used_store_without_evidence_fails(self):
        with tempfile.TemporaryDirectory() as temp:
            result = self.collect(temp, ("live/store/perpetual",), [self.owner_row(temp)])
        self.assertEqual(result["missing"], ["live/checkpoints"])
        self.assertTrue(result["errors"])

    def test_an_unused_store_with_a_request_or_a_write_fails(self):
        for events, write in ((["control_received"], False), ([], True)):
            with self.subTest(events=events, write=write), \
                    tempfile.TemporaryDirectory() as temp:
                result = self.collect(temp, sui.RESTORE_OPENS,
                                      [self.owner_row(temp, events, write)])
                self.assertEqual(len(result["errors"]), 1)
                self.assertIn("declared unused", result["errors"][0])

    def test_an_unused_store_without_an_owner_report_fails(self):
        with tempfile.TemporaryDirectory() as temp:
            result = self.collect(temp, sui.RESTORE_OPENS, [])
        self.assertIn("0 of 1 owners", result["errors"][0])


if __name__ == "__main__":
    unittest.main()
