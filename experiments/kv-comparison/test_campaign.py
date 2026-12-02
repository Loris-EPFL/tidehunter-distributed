import copy
import csv
import json
from pathlib import Path
import tempfile
import unittest

import analyze
import campaign
import local


class AdmissionTests(unittest.TestCase):
    def spec(self):
        return {"schema_version": 1, "seed": 17, "repeats": 2, "layout": "distributed", "backends": ["tikv", "cassandra"],
                "profiles": [{"name": "fresh", "keys": 64, "aging_operations": 0}, {"name": "aged", "keys": 64, "aging_operations": 128}],
                "rates": [100, 1000], "base_config": "base.json", "max_runs": 16}

    def test_random_order_repeatable_and_complete(self):
        spec = self.spec()
        jobs = campaign.matrix(spec)
        self.assertEqual(jobs, campaign.matrix(copy.deepcopy(spec)))
        identities = {(x["repeat"], x["backend"], x["profile"]["name"], x["rate"]) for x in jobs}
        self.assertEqual(len(identities), 16)
        spec["seed"] = 18
        self.assertNotEqual(jobs, campaign.matrix(spec))

    def test_matrix_bound_precedes_expansion(self):
        spec = self.spec()
        spec["max_runs"] = 15
        with self.assertRaises(ValueError):
            campaign.matrix(spec)
        spec = self.spec()
        spec["rates"] = [100, 100]
        with self.assertRaises(ValueError):
            campaign.matrix(spec)

    def test_matrix_selection_is_a_strict_config_subset(self):
        spec = self.spec()
        full = campaign.matrix(spec)
        selected_spec = spec | {"backends": ["tikv"], "max_runs": 8}
        selected = campaign.matrix(selected_spec)
        expected = [job for job in full if job["backend"] == "tikv"]
        self.assertEqual(len(selected), len(expected))
        self.assertEqual(
            {(job["repeat"], job["backend"], job["profile"]["name"], job["rate"]) for job in selected},
            {(job["repeat"], job["backend"], job["profile"]["name"], job["rate"]) for job in expected})
        for backends in ([], ["tikv", "tikv"], ["not-configured"]):
            with self.subTest(backends=backends), self.assertRaises(ValueError):
                campaign.matrix(spec | {"backends": backends})

    def test_finite_aging_and_unknown_fields_required(self):
        spec = self.spec()
        spec["profiles"][1]["aging_operations"] = -1
        with self.assertRaises(ValueError):
            campaign.matrix(spec)
        spec = self.spec()
        spec["aws"] = True
        with self.assertRaises(ValueError):
            campaign.matrix(spec)

    def test_local_campaign_rejects_retired_in_process_tidehunter_cases(self):
        for backend in ("tidehunter", "tidehunter_tcp", "tidehunter_verbs",
                        "tidehunter_efa", "tidehunter_software_tcp", "tidehunter_nvme_tcp"):
            with self.subTest(backend=backend), self.assertRaisesRegex(ValueError, "supported backend"):
                campaign.matrix(self.spec() | {"backends": [backend]})


    def test_native_local_geometry_and_acknowledgement_are_explicit(self):
        base = {"dataset": {}, "phases": {"preload": True, "warmup_operations": 10,
                "aging_operations": 0, "measurement_operations": 100}, "execution": {}, "limits": {}}
        job = {"backend": "native", "profile": {"keys": 64, "aging_operations": 0}, "rate": 100}
        measured = campaign.build_config(base, job, None, Path("/tmp/unused"), 17, False)
        qualified = campaign.build_config(base, job, None, Path("/tmp/unused"), 17, True)
        self.assertEqual(measured["backend"]["options"]["native_wal_geometry"], "native_default")
        self.assertEqual(qualified["backend"]["options"]["native_wal_geometry"], "small")
        self.assertEqual(measured["backend"]["options"]["durability"], "page_cache")
        self.assertEqual(qualified["backend"]["options"]["durability"], "page_cache")

    def test_valkey_local_qualification_and_five_primary_cluster_options(self):
        spec = self.spec() | {"backends": ["valkey_tcp"], "max_runs": 8}
        self.assertEqual(len(campaign.matrix(spec)), 8)
        for count in (1, 5):
            with self.subTest(primary_nodes=count):
                options = campaign.backend_options("valkey_tcp", {"nodes": count}, Path("/tmp/unused"))
                self.assertEqual(options, {
                    "nodes": [f"127.0.0.{21+i}:{6379+i}" for i in range(count)],
                    "cluster": count == 5, "required_replication_factor": 1,
                    "required_primary_nodes": count, "request_timeout_ms": 5000})

    def test_owned_state_cannot_be_relocated(self):
        with tempfile.TemporaryDirectory() as directory:
            local.dump(Path(directory) / "owner.json", {"directory": "/wrong", "owner": "a" * 32})
            with self.assertRaises(ValueError):
                local.load(directory)

    def test_snapshot_retains_new_observer_sources_not_runtime_or_unrelated_files(self):
        import subprocess
        import zipfile
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def git(*args):
                subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)
            git("init", "-q")
            (root / "tracked.rs").write_text("fn reference() {}\n")
            git("add", "tracked.rs")
            git("-c", "user.name=Loris-EPFL", "-c", "user.email=91122257+Loris-EPFL@users.noreply.github.com", "commit", "-qm", "fixture")
            here = root / "experiments/kv-comparison"
            observer = here / "observability"
            (observer / ".state").mkdir(parents=True)
            (observer / "exporter.py").write_text("SOURCE = True\n")
            (observer / "prometheus.yaml").write_text("scrape_configs: []\n")
            (observer / ".state/secret.json").write_text('{"password":"not-source"}\n')
            (root / "unrelated-user-file.json").write_text('{"private":true}\n')
            output = root / "output"
            output.mkdir()
            with patch.object(local, "ROOT", root), patch.object(local, "HERE", here):
                campaign.source_snapshot(output)
            with zipfile.ZipFile(output / "source.zip") as archive:
                names = set(archive.namelist())
            self.assertIn("tracked.rs", names)
            self.assertIn("experiments/kv-comparison/observability/exporter.py", names)
            self.assertIn("experiments/kv-comparison/observability/prometheus.yaml", names)
            self.assertNotIn("experiments/kv-comparison/observability/.state/secret.json", names)
            self.assertNotIn("unrelated-user-file.json", names)

    def test_unrequested_external_observer_is_recorded_present(self):
        from unittest.mock import patch
        item = {"Config": {"Labels": {"com.docker.compose.project": "kv-comparison-observability",
                                      "com.docker.compose.service": "prometheus"}, "Image": "pinned:image"},
                "Image": "sha256:observed", "HostConfig": {"Memory": 1024, "NanoCpus": 0},
                "State": {"Health": {"Status": "healthy"}}}
        with patch.object(local, "command", side_effect=["owned-id\n", json.dumps([item])]):
            observed = campaign.observer_snapshot(False)
        self.assertFalse(observed["requested"])
        self.assertEqual(observed["state"], "exact_project_present")

    def test_unavailable_observer_inventory_is_unknown_not_off(self):
        from unittest.mock import patch
        with patch.object(local, "command", side_effect=FileNotFoundError("Docker absent")):
            self.assertEqual(campaign.observer_snapshot(False)["state"], "unknown")


class AccountingTests(unittest.TestCase):
    def row(self, latency, outcome="ok"):
        return {"operation": "read", "outcome": outcome, "logical_keys": 1,
                "api_ns": latency, "response_ns": latency, "scheduling_ns": 0}

    def test_pool_raw_samples_not_percentiles(self):
        rows = [self.row(1)] * 1000 + [self.row(1000)]
        report = analyze.aggregate(rows)
        self.assertEqual(report["populations"][0]["api_ns"]["p99"], 1)
        self.assertEqual(report["offered_calls"], 1001)

    def test_rejected_timeout_unknown_never_disappear(self):
        rows = [self.row(10), self.row(None, "rejected"), self.row(100, "timeout"), self.row(100, "unknown_mutation")]
        report = analyze.aggregate(rows)
        self.assertEqual(report["offered_calls"], 4)
        self.assertEqual(report["success_fraction"], .25)
        populations = {x["outcome"]: x for x in report["populations"]}
        self.assertEqual(populations["rejected"]["api_ns"]["sample_count"], 0)
        self.assertIsNone(populations["rejected"]["api_ns"]["p99"])
        self.assertEqual(populations["timeout"]["count"], 1)

    def test_zero_samples_not_green(self):
        with self.assertRaises(ValueError):
            analyze.aggregate([])

    def test_negative_timing_rejected(self):
        fields = ["phase", "operation", "outcome", "scheduled_ns", "dispatched_ns", "dispatch_observed", "completed_ns", "api_ns", "response_ns", "scheduling_ns", "logical_keys", "bytes", "error_kind"]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "samples.csv"
            with path.open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                writer.writerow(dict(zip(fields, ["measurement", "read", "ok", 0, 0, "true", 1, -1, 1, 0, 1, 10, ""])))
            with self.assertRaises(ValueError):
                list(analyze.read_samples(path))

    def test_different_contracts_rejected_before_raw_pool(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as folder:
            paths = [Path(folder) / name for name in ("a", "b")]
            for path in paths:
                path.mkdir()
            with patch.object(analyze, "boundary", side_effect=[{"rf": 1}, {"rf": 3}]):
                with self.assertRaisesRegex(ValueError, "different workload"):
                    analyze.analyze(paths)


class ControllerIntegrityTests(unittest.TestCase):

    def test_fdb_loader_environment_is_exact_and_rechecks_admitted_bytes(self):
        import os
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as directory:
            library = Path(directory) / "libfdb_c.so"
            library.write_bytes(b"native-library-admission-fixture")
            identity = {"path": str(library), "sha256": campaign.digest(library),
                        "blake2b512": campaign.digest(library, "blake2b")}
            with patch.dict(os.environ, {"LD_LIBRARY_PATH": "/ambient", "LD_PRELOAD": "/inject.so", "LD_AUDIT": "/audit.so"}):
                environment = campaign.admitted_fdb_environment(identity)
            self.assertEqual(environment["LD_LIBRARY_PATH"], directory)
            self.assertNotIn("LD_PRELOAD", environment)
            self.assertNotIn("LD_AUDIT", environment)
            library.write_bytes(b"changed after admission")
            with self.assertRaisesRegex(RuntimeError, "bytes changed"):
                campaign.admitted_fdb_environment(identity)

    def test_cleanup_failures_cannot_leave_completed_receipt(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = root / "server"
            state.mkdir()
            owner = "a" * 32
            local.dump(state / "owner.json", {"directory": str(state), "owner": owner,
                       "project": "kv-" + owner[:16], "compose_file": str(state / "compose.json"),
                       "backend": "tikv", "layout": "qualification"})
            receipt = {"status": "completed"}
            with patch.object(local, "export", side_effect=RuntimeError("export failed")), \
                    patch.object(local, "stop", side_effect=RuntimeError("stop failed")):
                with self.assertRaisesRegex(RuntimeError, "receipt marked failed"):
                    campaign.finalize_run(root, state, True, False, receipt)
            retained = json.loads((root / "receipt.json").read_text())
            self.assertEqual(retained["status"], "failed")
            self.assertEqual({item["phase"] for item in retained["cleanup_errors"]},
                             {"deployment_export", "exact_owned_stop"})

    def test_native_cleanup_removes_only_generated_database(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "database").mkdir()
            (root / "database/value.wal").write_bytes(b"owned fixture")
            (root / "tcp-evidence").mkdir()
            (root / "tcp-evidence/owner.log").write_text("retained evidence\n")
            (root / "unrelated.txt").write_text("keep\n")
            receipt = {"status": "completed"}
            campaign.finalize_run(root, root / "server", False, False, receipt)
            self.assertFalse((root / "database").exists())
            self.assertEqual((root / "tcp-evidence/owner.log").read_text(), "retained evidence\n")
            self.assertEqual((root / "unrelated.txt").read_text(), "keep\n")
            self.assertFalse(json.loads((root / "receipt.json").read_text())["database_files_retained"])

    def test_loaded_native_library_must_match_path_and_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            library = root / "libfdb_c.so"
            library.write_bytes(b"native-library-fixture")
            identity = {"path": str(library), "sha256": campaign.digest(library),
                        "blake2b512": campaign.digest(library, "blake2b")}
            loaded = {"path": "/wrong/libfdb_c.so", "blake2b512": identity["blake2b512"], "api_max_version": 730}
            manifest = {"status": "completed", "run": {"config": {"seed": 17}, "binary": {"blake2b512": "binary-identity"}},
                        "backend_info": {"configuration": {"loaded_native_library": loaded}}}
            local.dump(root / "manifest.json", manifest)
            receipt = {"binary_blake2b512": "binary-identity"}
            with self.assertRaisesRegex(RuntimeError, "path/hash differs"):
                campaign.verify_run_identity(root, receipt, {"seed": 17}, identity)
            loaded["path"] = identity["path"]
            local.dump(root / "manifest.json", manifest)
            campaign.verify_run_identity(root, receipt, {"seed": 17}, identity)
            self.assertEqual(receipt["loaded_native_library"], loaded)


class SupervisorTests(unittest.TestCase):
    def test_real_child_exit_preserved(self):
        import os
        import sys
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (root / "run.log").open("w") as log:
                code = campaign.supervise([sys.executable, "-c", "raise SystemExit(7)"], log,
                                          root / "resources.jsonl", sorted(os.sched_getaffinity(0))[:1], 256, 5, 1)
            self.assertEqual(code, 7)

    def test_native_blocked_child_independently_terminated(self):
        import os
        import sys
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with (root / "run.log").open("w") as log:
                with self.assertRaisesRegex(RuntimeError, "wall deadline"):
                    campaign.supervise([sys.executable, "-c", "import time; time.sleep(60)"], log,
                                       root / "resources.jsonl", sorted(os.sched_getaffinity(0))[:1], 256, .05, .05)


if __name__ == "__main__":
    unittest.main()


class TimedMeasurementTests(unittest.TestCase):
    """A duration-bound case is admitted on its bound, never on its operation ceiling."""

    def config(self, seconds=10):
        return {"backend": {"kind": "native", "options": {}}, "dataset": {"keys": 1},
                "workload": {}, "namespace": "timed", "execution": {"mode": "closed_loop"},
                "phases": {"preload": False, "warmup_operations": 0, "aging_operations": 0,
                           "measurement_operations": 45_000_000, "measurement_seconds": seconds}}

    def manifest(self, end="duration", ended_by_duration=True):
        return {"status": "completed", "raw_samples_complete": True,
                "run": {"phase_semantics": {"measurement_end": end,
                                            "measurement_ended_by_duration": ended_by_duration}}}

    def result(self, root, spans):
        result = Path(root) / "result"
        result.mkdir(parents=True)
        header = ("phase,operation,outcome,error_kind,scheduled_ns,dispatched_ns,dispatch_observed,"
                  "completed_ns,api_ns,response_ns,scheduling_ns,logical_keys,bytes\n")
        rows = []
        for scheduled, completed in spans:
            dispatched = scheduled + 1_000_000
            rows.append("measurement,get,success,,%d,%d,true,%d,%d,%d,%d,1,8192\n"
                        % (scheduled, dispatched, completed, completed - dispatched,
                           completed - scheduled, dispatched - scheduled))
        (result / "samples.csv").write_text(header + "".join(rows))
        return result

    def test_timed_rows_are_admitted_with_bound_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = self.result(temporary, [(0, 300_000_000),
                                             (10_100_000_000, 10_200_000_000)])
            counts, bound = campaign.admit_timing_rows(result, self.config(), self.manifest())
        self.assertEqual(counts, {"preload": 0, "warmup": 0, "aging": 0, "measurement": 2})
        self.assertEqual(bound["measurement_seconds"], 10)
        self.assertEqual(bound["measurement_operation_ceiling"], 45_000_000)
        self.assertEqual(bound["measurement_end"], "duration")
        self.assertEqual(bound["elapsed_ns"], 10_200_000_000)
        self.assertEqual(bound["measurement_rows"], 2)

    def test_timed_rows_ended_on_the_ceiling_are_refused(self):
        for manifest in (self.manifest(end="count"), self.manifest(ended_by_duration=False)):
            with tempfile.TemporaryDirectory() as temporary:
                result = self.result(temporary, [(0, 10_200_000_000)])
                with self.assertRaisesRegex(ValueError, "wall-clock bound"):
                    campaign.admit_timing_rows(result, self.config(), manifest)

    def test_timed_rows_with_short_exposure_are_refused(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = self.result(temporary, [(0, 9_800_000_000)])
            with self.assertRaisesRegex(ValueError, "shorter than its wall-clock bound"):
                campaign.admit_timing_rows(result, self.config(), self.manifest())

    def test_timed_rows_at_the_operation_ceiling_are_refused(self):
        config = self.config()
        config["phases"]["measurement_operations"] = 2
        with tempfile.TemporaryDirectory() as temporary:
            result = self.result(temporary, [(0, 300_000_000),
                                             (10_100_000_000, 10_200_000_000)])
            with self.assertRaisesRegex(ValueError, "exhausted its operation ceiling"):
                campaign.admit_timing_rows(result, config, self.manifest())

    def test_count_bound_rows_keep_their_exact_planned_check(self):
        config = self.config()
        del config["phases"]["measurement_seconds"]
        config["phases"]["measurement_operations"] = 2
        with tempfile.TemporaryDirectory() as temporary:
            result = self.result(temporary, [(0, 300_000_000),
                                             (10_100_000_000, 10_200_000_000)])
            counts, bound = campaign.admit_timing_rows(result, config, self.manifest())
        self.assertEqual(counts["measurement"], 2)
        self.assertIsNone(bound)
        with tempfile.TemporaryDirectory() as temporary:
            result = self.result(temporary, [(0, 300_000_000)])
            with self.assertRaisesRegex(ValueError, "differ from admitted phase bounds"):
                campaign.admit_timing_rows(result, config, self.manifest())

    def test_timed_analyze_reports_the_bound_not_the_ceiling(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as temporary:
            run = Path(temporary) / "run"
            result = self.result(run, [(0, 300_000_000), (10_100_000_000, 10_200_000_000)])
            config = self.config()
            config["phases"]["measurement_operations"] = 45_000_000
            (run / "config.json").write_text(json.dumps(config))
            (result / "manifest.json").write_text(json.dumps(self.manifest()))
            identity = {"backend": {"name": "native"}}
            with patch.object(analyze, "boundary", return_value=identity), \
                    patch.object(analyze, "independent_run_identity", return_value=("timed", 1.0, "b")):
                report = analyze.analyze([run])
            row = report["per_run_accounting"][0]
        self.assertEqual(row["offered_calls"], 2)
        self.assertEqual(row["offered_window_seconds"], 10)
        self.assertEqual(row["measurement_end"], "duration")
        self.assertEqual(row["measurement_operation_ceiling"], 45_000_000)
        self.assertEqual(report["statistics"]["offered_calls"], 2)

    def test_timed_analyze_refuses_a_run_that_ended_on_its_ceiling(self):
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as temporary:
            run = Path(temporary) / "run"
            result = self.result(run, [(0, 10_200_000_000)])
            (run / "config.json").write_text(json.dumps(self.config()))
            (result / "manifest.json").write_text(json.dumps(self.manifest(end="count")))
            with patch.object(analyze, "boundary", return_value={"backend": {"name": "native"}}), \
                    patch.object(analyze, "independent_run_identity", return_value=("timed", 1.0, "b")):
                with self.assertRaisesRegex(ValueError, "wall-clock bound"):
                    analyze.analyze([run])
