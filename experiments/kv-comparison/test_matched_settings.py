import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import yaml

import matched_settings as settings


_PACKAGE = tempfile.TemporaryDirectory()
_BINARY = Path(_PACKAGE.name) / "paper-benchmark"
_BINARY.write_bytes(b"rustc version 1.90.0 (1159e78c4 2025-09-14)")
_BINARY.with_name(_BINARY.name + ".build.json").write_text(json.dumps({
    "sha256": hashlib.sha256(_BINARY.read_bytes()).hexdigest(),
    "cargo_profile": "bench-release", "lto": "fat"}))


SHAPE = {
    "key_spaces": [{
        "id": 0,
        "name": "root",
        "key_indexing": {"Fixed": 32},
        "mutexes": 4,
        "key_type": {"Uniform": 1},
        "config": {
            "disable_unload": False,
            "max_dirty_keys": None,
            "l0_max_entries": None,
            "bloom_filter": None,
            "value_cache_size": 0,
            "index_format": {"Uniform": 1},
            "unloaded_iterator": True,
        },
    }],
}
SHAPE_YAML = yaml.safe_dump(SHAPE, sort_keys=True)


def native_config(profile, database=None):
    values = settings.profile_values(profile, database)
    return {name: copy.deepcopy(values[name]) for name in settings.NATIVE_CONFIG_FIELDS}


def distributed_document(profile, database=None, *, index=None, owners=None,
                         remote_edits=None, environment=None, workload=None):
    values = settings.profile_values(profile, database)
    index = copy.deepcopy(index or {
        name: copy.deepcopy(values[name]) for name in settings.HYBRID_INDEX_FIELDS})
    storage = {
        "partitions": [0, 1],
        "fragment_bytes": values["owner_fragment_bytes"],
        "wal_file_bytes": values["owner_wal_file_bytes"],
        "batch_limits": {"max_operations": 256, "max_encoded_bytes": 3 * 1024**2},
        "group_limits": {"max_batches": 32, "max_encoded_bytes": 4 * 1024**2},
        "max_batches_per_partition": 1024,
        "max_reference_metadata_bytes": 64 * 1024**2,
    }
    remote = {
        "storage": storage,
        "live_nvme": {},
        "index": copy.deepcopy(index),
        "read_cache_bytes": 0,
    }
    if remote_edits:
        for key, value in remote_edits.items():
            remote[key] = value
    if owners is None:
        owners = [{
            "partition": partition,
            "shape_yaml": SHAPE_YAML,
            "fragment_bytes": storage["fragment_bytes"],
            "wal_file_bytes": storage["wal_file_bytes"],
            "batch_limits": storage["batch_limits"],
            "group_limits": storage["group_limits"],
            "max_batches": storage["max_batches_per_partition"],
            "max_reference_metadata_bytes": storage["max_reference_metadata_bytes"],
            "inventory_partitions": list(storage["partitions"]),
        } for partition in storage["partitions"]]
    return {
        "schema_version": 1,
        "database": database,
        "remote_database_config": remote,
        "hybrid_index_config": index,
        "key_shape_yaml": SHAPE_YAML,
        "owners": owners,
        "environment": environment if environment is not None else {"TH_SETTING": "1"},
        "workload": workload if workload is not None else {
            "write_threads": 12, "write_size": 4096},
        "binary_sha256": "b" * 64,
        "host_fingerprint": settings.host_fingerprint(binary=_BINARY),
    }


def native_evidence(profile, database=None, **edits):
    config = native_config(profile, database)
    config.update(edits.pop("config", {}))
    return {
        "arm": "native",
        "database": database,
        "config": config,
        "shape": copy.deepcopy(SHAPE),
        "binary_sha256": "a" * 64,
        "workload": edits.pop("workload", {"write_threads": 12, "write_size": 4096}),
        "environment": edits.pop("environment", {"TH_SETTING": "1"}),
        "host_fingerprint": settings.host_fingerprint(binary=_BINARY),
    }


def distributed_evidence(profile, database=None, **edits):
    document = distributed_document(profile, database, **edits)
    return settings.load_distributed_evidence(document)


class MatchedSettingsTest(unittest.TestCase):
    def test_profiles_cover_shared_fields(self):
        self.assertEqual(
            {row.native for row in settings.SHARED_RULES if row.native},
            {name for name in settings.NATIVE_CONFIG_FIELDS
             if name not in settings.NATIVE_ONLY_CONFIG_FIELDS},
        )
        self.assertEqual(
            settings.SHARED_DISTRIBUTED_INDEX_KEYS,
            set(settings.HYBRID_INDEX_FIELDS),
        )
        for profile in settings.PROFILE_VALUES:
            self.assertTrue(settings.settings_table(profile))

    def test_matching_evidence_passes_for_paper_and_sui_profiles(self):
        for profile in ("paper_w1_w3", "sui_w2_w2n"):
            evidence = [
                (settings.compare_arm_evidence(
                    native_evidence(profile, "live/checkpoints"),
                    distributed_evidence(profile, "live/checkpoints"), profile)),
                (settings.compare_arm_evidence(
                    native_evidence(profile, "live/store/perpetual"),
                    distributed_evidence(
                        profile, "live/store/perpetual",
                        index={**distributed_document(profile, "live/store/perpetual")[
                            "hybrid_index_config"]}),
                    profile)),
            ]
            self.assertTrue(all(result["matched"] for result in evidence), profile)
            self.assertTrue(all(result["shape_match"] for result in evidence), profile)

    def test_owner_wal_keeps_the_fragment_file_ratio(self):
        for profile in ("paper_w1_w3", "sui_w2_w2n"):
            values = settings.profile_values(profile)
            fragment = values["frag_size"]
            ratio = values["wal_file_size"] // fragment
            self.assertEqual(values["owner_fragment_bytes"], fragment - 4096)
            self.assertEqual(values["owner_wal_file_bytes"],
                             ratio * (fragment - 4096))
        native = native_evidence("paper_w1_w3")
        document = distributed_document("paper_w1_w3")
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertTrue(result["matched"], result)
        document["remote_database_config"]["storage"]["wal_file_bytes"] = (
            (10 << 30) - 4096)
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertIn("owner_wal_file_bytes",
                      [row["setting"] for row in result["differences"]])

    def test_cpu_dma_latency_must_stay_off_in_both_arms(self):
        native = native_evidence("paper_w1_w3")
        document = distributed_document("paper_w1_w3")
        document["remote_database_config"]["cpu_dma_latency"] = True
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(any("cpu_dma_latency" in row for row in result["errors"]))

    def test_desktop_rehearsal_profile_matches_research_owner_geometry(self):
        workload = {"write_threads": 4, "key_len": 32, "max_maps": 8,
                    "max_dirty_keys": 1024, "snapshot_written_bytes": 1 << 30}
        native = native_evidence("desktop_rehearsal", workload=workload)
        document = distributed_document(
            "desktop_rehearsal", workload=workload)
        self.assertEqual(document["remote_database_config"]["storage"]
                         ["fragment_bytes"], 4 * 1024 * 1024)
        self.assertEqual(document["remote_database_config"]["storage"]
                         ["wal_file_bytes"],
                         settings.REHEARSAL_WAL_RATIO * 4 * 1024 * 1024)
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document),
            "desktop_rehearsal")
        self.assertTrue(result["matched"], result)

    def test_max_pending_bytes_differing_from_the_job_is_refused(self):
        native = native_evidence("sui_w2_w2n", "live/checkpoints")
        document = distributed_document(
            "sui_w2_w2n", "live/checkpoints",
            remote_edits={"max_pending_bytes": 256 * 1024**2})
        for requested, matched in ((256 * 1024**2, True), (4000 * 1024**2, False)):
            document["requested_max_pending_bytes"] = requested
            result = settings.compare_arm_evidence(
                native, settings.load_distributed_evidence(document), "sui_w2_w2n")
            self.assertEqual(result["matched"], matched, result["errors"])

    def test_sui_perpetual_maps_double(self):
        self.assertEqual(
            settings.profile_values("sui_w2_w2n", "live/store/perpetual")["max_maps"],
            16,
        )
        self.assertEqual(
            settings.profile_values("sui_w2_w2n", "live/checkpoints")["max_maps"],
            8,
        )

    def test_commit_pool_size_mismatch_is_refused(self):
        native = native_evidence("sui_w2_w2n", "live/checkpoints")
        document = distributed_document("sui_w2_w2n", "live/checkpoints")
        document["hybrid_index_config"]["commit_pool_size"] = 0
        document["remote_database_config"]["index"]["commit_pool_size"] = 0
        with self.assertRaises(settings.MatchedSettingsError) as raised:
            settings.assert_matched(
                native, settings.load_distributed_evidence(document), "sui_w2_w2n")
        self.assertIn("commit_pool_size", str(raised.exception))

    def test_missing_and_unknown_fields_are_refused(self):
        native = native_evidence("paper_w1_w3")
        missing = distributed_document("paper_w1_w3")
        del missing["hybrid_index_config"]["commit_pool_size"]
        del missing["remote_database_config"]["index"]["commit_pool_size"]
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(missing), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(any("commit_pool_size" in row for row in result["errors"]))
        native["config"]["future_setting"] = 1
        result = settings.compare_arm_evidence(
            native, distributed_evidence("paper_w1_w3"), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(any("future_setting" in row for row in result["errors"]))

    def test_owner_served_settings_must_match_open(self):
        native = native_evidence("paper_w1_w3")
        document = distributed_document("paper_w1_w3")
        document["owners"][0]["fragment_bytes"] = 4096
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(any("owner 0" in row for row in result["errors"]))

    def test_workload_and_environment_differences_are_refused(self):
        native = native_evidence("paper_w1_w3", environment={"TH_SETTING": "1"})
        document = distributed_document(
            "paper_w1_w3", environment={"TH_SETTING": "2"},
            workload={"write_threads": 13, "write_size": 4096})
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(result["environment_differences"])
        self.assertTrue(result["workload_differences"])

    def test_arm_without_a_matching_build_receipt_is_refused(self):
        native = native_evidence("paper_w1_w3")
        distributed = distributed_evidence("paper_w1_w3")
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "sui-tool"
            binary.write_bytes(b"_rjem_malloc")
            binary.with_name("sui-tool.build.json").write_text(json.dumps(
                {"sha256": "0" * 64, "cargo_profile": "release"}))
            distributed["host_fingerprint"] = settings.host_fingerprint(binary=binary)
        result = settings.compare_arm_evidence(native, distributed, "paper_w1_w3")
        self.assertIn("distributed binary has no build receipt that matches it",
                      result["errors"])
        self.assertIn({"host_fingerprint.build_profile.allocator"},
                      [{row["setting"]} for row in result["host_differences"]])

    def test_host_fingerprint_and_read_cache_are_checked(self):
        native = native_evidence("paper_w1_w3")
        document = distributed_document("paper_w1_w3")
        document["host_fingerprint"]["kernel"] = "different"
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(any(row["setting"] == "host_fingerprint.kernel"
                            for row in result["host_differences"]))
        document = distributed_document("paper_w1_w3")
        document["remote_database_config"]["read_cache_bytes"] = 1 << 20
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(any("read_cache_bytes" in row for row in result["errors"]))

    def test_memory_totals_may_differ_by_the_pages_one_boot_reserves(self):
        total = 128_182_878_208
        for extra, matched in ((12_288, True), (total // 100, False)):
            with self.subTest(extra=extra):
                native = {"mem_total_bytes": total}
                rows = settings._host_differences(native, {"mem_total_bytes": total + extra})
                self.assertEqual(not rows, matched)

    def test_rust_log_and_memory_limit_are_compared(self):
        native = native_evidence("paper_w1_w3", environment={"RUST_LOG": "info"})
        document = distributed_document(
            "paper_w1_w3", environment={"RUST_LOG": "warn"})
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertIn("RUST_LOG",
                      [row["variable"] for row in result["environment_differences"]])
        native = native_evidence("paper_w1_w3")
        document = distributed_document("paper_w1_w3")
        native["host_fingerprint"]["memory_limit_mib"] = 101 * 1024
        document["host_fingerprint"]["memory_limit_mib"] = 108 * 1024
        result = settings.compare_arm_evidence(
            native, settings.load_distributed_evidence(document), "paper_w1_w3")
        self.assertFalse(result["matched"])
        self.assertTrue(any(row["setting"] == "host_fingerprint.memory_limit_mib"
                            for row in result["host_differences"]))

    def test_phase_files_round_trip(self):
        native_dir = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: __import__("shutil").rmtree(native_dir))
        (native_dir / "config.yaml").write_text(
            yaml.safe_dump(native_config("paper_w1_w3")))
        (native_dir / "shape_v2.yaml").write_text(SHAPE_YAML)
        native_doc = settings.native_phase_document(
            native_dir, environment={"TH_SETTING": "1"},
            workload={"write_threads": 12, "write_size": 4096},
            binary_sha256="a" * 64, binary=_BINARY)
        engine = Path(tempfile.mkdtemp()) / "engine.json"
        self.addCleanup(lambda: __import__("shutil").rmtree(engine.parent))
        engine.write_text(json.dumps(distributed_document("paper_w1_w3")))
        distributed_doc = settings.distributed_phase_document(
            engine, environment={"TH_SETTING": "1"},
            workload={"write_threads": 12, "write_size": 4096},
            binary_sha256="b" * 64, binary=_BINARY)
        native_path = settings.write_phase_evidence(
            native_dir / "effective-settings.json", native_doc)
        distributed_path = settings.write_phase_evidence(
            engine.parent / "effective-settings.json", distributed_doc)
        result = settings.compare_arm_evidence(
            settings.phase_evidence(native_path),
            settings.phase_evidence(distributed_path),
            "paper_w1_w3")
        self.assertTrue(result["matched"], result)

    def test_workload_helpers_take_actual_values(self):
        argv = [
            "/bin/paper-benchmark", "--backend", "dist", "--write-threads", "12",
            "--writes", "8", "--write-size", "4096", "--mixed-threads", "16",
            "--mixed-duration-secs", "60", "--zipf-exponent", "0.0",
            "--measure-open", "true", "--distributed-config", "/tmp/config.json",
        ]
        workload = settings.paper_workload(argv)
        self.assertEqual(workload["write_threads"], 12)
        self.assertEqual(workload["writes"], 8)
        self.assertEqual(workload["measure_open"], True)
        self.assertNotIn("backend", workload)
        self.assertEqual(
            settings.sui_workload({"epoch": 1287, "verify": "strict"}),
            {"epoch": 1287, "verify": "strict",
             "memory_gauge_interval_secs": 0},
        )


if __name__ == "__main__":
    unittest.main()
