"""Offline gates for the W4 paper replica: the job builder, the client argv,
the report parser and the dry-run time model. No fleet, no cloud, no binary."""
import json
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cloud_campaign
import paper_campaign


class JobBuilderTest(unittest.TestCase):
    def test_make_jobs_counts_match_the_reviewed_counts(self):
        for selection, count in ((paper_campaign.NATIVE, 3), (paper_campaign.DIST, 3),
                                 (paper_campaign.REHEARSAL, 7)):
            jobs = paper_campaign.make_jobs(selection)
            self.assertEqual(len(jobs), count)
            # Paper jobs are not kv-research cells (no `mix`), so they stay out
            # of FOCUSED_COUNTS; the spec job_count derives from the matrix.
            self.assertNotIn(selection, cloud_campaign.FOCUSED_COUNTS)
            ids = [job["case_id"] for job in jobs]
            self.assertEqual(len(ids), len(set(ids)), "duplicate case id")

    def test_make_jobs_is_deterministic(self):
        for selection in paper_campaign.SELECTIONS:
            first = paper_campaign.make_jobs(selection)
            second = paper_campaign.make_jobs(selection)
            self.assertEqual(json.dumps(first, sort_keys=True),
                             json.dumps(second, sort_keys=True))

    def test_jobs_pass_the_focused_review(self):
        for selection in paper_campaign.SELECTIONS:
            for job in paper_campaign.make_jobs(selection):
                cloud_campaign.validate_focused_job(job)

    def test_focused_matrix_dispatch_matches_the_builder(self):
        for selection in paper_campaign.SELECTIONS:
            dispatched = cloud_campaign.make_focused_matrix(selection)
            self.assertEqual([job["case_id"] for job in dispatched],
                             [job["case_id"] for job in paper_campaign.make_jobs(selection)])

    def test_selection_owner_hosts(self):
        self.assertEqual(cloud_campaign.selection_owner_hosts(paper_campaign.NATIVE), 0)
        self.assertEqual(cloud_campaign.selection_owner_hosts(paper_campaign.DIST), 5)
        self.assertEqual(cloud_campaign.selection_owner_hosts(paper_campaign.REHEARSAL), 5)

    def test_dist_job_carries_its_fleet_fields(self):
        job = paper_campaign.make_jobs(paper_campaign.DIST)[0]
        self.assertEqual(job["backend"], "tidehunter_nvme_rdma")
        self.assertEqual(job["owner_count"], 5)
        self.assertEqual(job["nvmeof_route"], "live")
        self.assertEqual(job["durability_tier"], "native")
        self.assertEqual(job["owner_wal_geometry"], "paper")
        self.assertEqual(job["coordinator_cache_bytes"], paper_campaign.PAPER_COORDINATOR_CACHE_BYTES)
        self.assertEqual(len(job["paper"]["cache_off_workloads"]), 2)
        self.assertEqual(job["remote_config_overrides"],
                         cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES)
        # 32-entry queues: the coordinator's RDMA memory-region budget must
        # hold one controller per owner export across a whole case.
        self.assertEqual(job["live_io_queue_size"], 32)

    def test_native_job_has_no_owner_fields(self):
        job = paper_campaign.make_jobs(paper_campaign.NATIVE)[0]
        self.assertEqual(job["backend"], "native")
        self.assertNotIn("owner_count", job)
        self.assertNotIn("nvmeof_route", job)
        self.assertNotIn("remote_config_overrides", job)

    def test_rehearsal_modes_are_the_error_prone_first_set(self):
        modes = [job["paper"]["mode"] for job in paper_campaign.make_jobs(paper_campaign.REHEARSAL)]
        self.assertEqual(modes, ["lifecycle", "digest", "memcap", "fillrate", "fillrate",
                                 "case", "case"])


class ScalePointTest(unittest.TestCase):
    def test_scale_factor_and_map_cache(self):
        # s = 117 GiB / 256 GiB; round(100 x 0.457) = 46 one-GiB maps.
        self.assertEqual(paper_campaign.scale_factor(), 117 / 256)
        self.assertEqual(paper_campaign.paper_max_maps(), 46)

    def test_every_dataset_exceeds_the_host_ram(self):
        # Larger than memory on the uncapped native host at every value size.
        for value_size in paper_campaign.PAPER_VALUE_SIZES:
            entries = paper_campaign.paper_entries(value_size)
            self.assertEqual(entries, paper_campaign.PAPER_DATA_BYTES // (32 + value_size))
            self.assertGreater(entries * (32 + value_size) * 1.1,
                               paper_campaign.PAPER_HOST_RAM_BYTES)


class WorkloadTest(unittest.TestCase):
    def test_parallel_workload_names_are_unique_and_name_their_callers(self):
        for size, count in ((1024, 15), (65536, 8)):
            workloads = paper_campaign.parallel_workloads(size)
            self.assertEqual(len(workloads), count)
            names = [workload["name"] for workload in workloads]
            self.assertEqual(len(names), len(set(names)))
            for workload in workloads:
                self.assertIn(f'-c{workload["callers"]}', workload["name"])

    def test_thirteen_workloads_in_order(self):
        workloads = paper_campaign.paper_workloads()
        self.assertEqual(len(workloads), 13)
        names = [w["name"] for w in workloads]
        self.assertEqual(names[:6], ["read-get-t0", "read-get-t2", "read-exists-t0",
                                     "read-exists-t2", "read-lt-t0", "read-lt-t2"])
        self.assertEqual(names[6:12], ["mix50-get-t0", "mix50-get-t2", "mix50-exists-t0",
                                       "mix50-exists-t2", "mix50-lt-t0", "mix50-lt-t2"])
        self.assertEqual(names[12], "write")

    def test_write_workload_is_theta_independent(self):
        # read_percentage 0 makes every mixed operation a write; with the client
        # defaults delete_ratio = overwrite_ratio = 0 every write is a fresh
        # insert, which never consults the Zipf draw.
        write = paper_campaign.paper_workloads()[12]
        self.assertEqual(write["read_percentage"], 0)
        self.assertEqual(write["zipf"], 0.0)

    def test_read_percentages_and_modes(self):
        workloads = paper_campaign.paper_workloads()
        for w in workloads[:6]:
            self.assertEqual(w["read_percentage"], 100)
        for w in workloads[6:12]:
            self.assertEqual(w["read_percentage"], 50)
        self.assertEqual(workloads[0]["read_mode"], "get")
        self.assertEqual(workloads[4]["read_mode"], "lt")

    def test_write_workloads_record_the_offset_reuse_deviation(self):
        workloads = paper_campaign.paper_workloads()
        # Read-only workloads (percentage 100) do not write; the mix50 (50) and
        # write (0) workloads restart at the same offset and carry the note.
        for w in workloads[:6]:
            self.assertNotIn("write_offset_reuse", w)
        for w in workloads[6:]:
            self.assertIn("write_offset_reuse", w)
            self.assertIn("overwrites", w["write_offset_reuse"])


class ClientArgvTest(unittest.TestCase):
    def test_parallel_workload_argv_states_callers_and_overwrite(self):
        job = paper_campaign.parallel_job(
            "fair_parallel_dist", "dist", backend="tidehunter_nvme_rdma",
            value_size=1024, client_backend="dist", group="PARD",
            label="paper-dist-1024")
        paper = job["paper"]
        self.assertEqual(paper["write_threads"], 12)
        self.assertEqual(paper["snapshot_written_bytes"], 128 * 1024**3)
        self.assertTrue(paper["measure_open"])
        workload = next(item for item in paper["workloads"]
                        if item["name"] == "mix50-c16")
        argv = paper_campaign._client_argv(
            "/bin/paper-benchmark", paper, workload, db_path="/d",
            config_document="/d/paper-config.json",
            mixed=paper_campaign._mixed_arguments(paper, workload))
        text = " ".join(argv)
        self.assertIn("--write-threads 12", text)
        self.assertIn("--mixed-threads 16", text)
        self.assertIn("--overwrite-ratio 1.0", text)
        self.assertIn("--snapshot-written-bytes 137438953472", text)
        self.assertIn("--reuse /d", text)
        reopen = paper_campaign._client_argv(
            "/bin/paper-benchmark", paper, "reopen", db_path="/d",
            mixed={"duration": 0, "read_mode": "get", "read_percentage": 100,
                   "zipf": 0.0}, measure_open=True)
        self.assertIn("--measure-open true", " ".join(reopen))
        self.assertIn("--mixed-duration-secs 0", " ".join(reopen))
    PAPER = {"client_backend": "dist", "threads": 36, "writes_per_thread": 10,
             "value_size": 64, "key_len": 32, "max_maps": 12}

    def test_batch_workload_argv_states_the_batch_sizes(self):
        paper = {**self.PAPER, "measurement_seconds": 60}
        for workload in paper_campaign.parallel_device_batch_workloads():
            with self.subTest(workload=workload["name"]):
                argv = paper_campaign._client_argv(
                    "/bin/paper-benchmark", paper, workload, db_path="/d",
                    config_document="/d/paper-config.json",
                    mixed=paper_campaign._mixed_arguments(paper, workload))
                if "write_batch_size" in workload:
                    index = argv.index("--write-batch-size")
                    self.assertEqual(argv[index + 1], str(workload["write_batch_size"]))
                else:
                    self.assertNotIn("--write-batch-size", argv)
                if "read_batch_size" in workload:
                    index = argv.index("--read-batch-size")
                    self.assertEqual(argv[index + 1], str(workload["read_batch_size"]))
                else:
                    self.assertNotIn("--read-batch-size", argv)
        for workload in paper_campaign.parallel_device_window_workloads():
            with self.subTest(workload=workload["name"]):
                self.assertEqual(workload["leased_write_window"], 1)
                argv = paper_campaign._client_argv(
                    "/bin/paper-benchmark", paper, workload, db_path="/d",
                    config_document="/d/paper-config.json",
                    mixed=paper_campaign._mixed_arguments(paper, workload))
                self.assertEqual(
                    argv[argv.index("--write-batch-size") + 1],
                    str(workload["write_batch_size"]))

    def test_fill_argv(self):
        argv = paper_campaign._client_argv("/bin/paper-benchmark", self.PAPER, "fill",
                                           db_path="/db", config_document="/cfg.json")
        self.assertIn("--db-path", argv)
        self.assertEqual(argv[argv.index("--db-path") + 1], "/db")
        self.assertIn("--distributed-config", argv)
        self.assertEqual(argv[argv.index("--distributed-config") + 1], "/cfg.json")
        self.assertEqual(argv[argv.index("--mixed-duration-secs") + 1], "0")
        self.assertEqual(argv[argv.index("--write-threads") + 1], "36")
        self.assertEqual(argv[argv.index("--max-maps") + 1], "12")
        self.assertEqual(argv[argv.index("--snapshot-written-bytes") + 1],
                         str(paper_campaign.PAPER_SNAPSHOT_WRITTEN_BYTES))
        self.assertEqual(argv[argv.index("--pause-between-phases-secs") + 1], "0")

    def test_both_clients_bound_dirty_keys(self):
        # Without the paper's 1024 the native 64 B fill ran out of memory; the
        # distributed coordinator builds its index from the same parameters.
        for backend in ("thdb", "dist"):
            argv = paper_campaign._client_argv("/bin/paper-benchmark",
                                               dict(self.PAPER, client_backend=backend),
                                               "fill", db_path="/db")
            self.assertEqual(argv[argv.index("--max-dirty-keys") + 1], "1024")

    def test_workload_argv_reuses_and_sets_the_read(self):
        mixed = {"duration": 180, "read_mode": "lt:4", "read_percentage": 50, "zipf": 2.0}
        argv = paper_campaign._client_argv("/bin/paper-benchmark", self.PAPER, mixed,
                                           db_path="/db", config_document="/cfg.json",
                                           mixed=mixed)
        self.assertIn("--reuse", argv)
        self.assertEqual(argv[argv.index("--reuse") + 1], "/db")
        self.assertEqual(argv[argv.index("--read-mode") + 1], "lt:4")
        self.assertEqual(argv[argv.index("--read-percentage") + 1], "50")
        self.assertEqual(argv[argv.index("--zipf-exponent") + 1], "2.0")
        self.assertEqual(argv[argv.index("--mixed-duration-secs") + 1], "180")
        self.assertEqual(argv[argv.index("--mixed-threads") + 1], "36")
        self.assertEqual(argv[argv.index("--snapshot-written-bytes") + 1],
                         str(paper_campaign.PAPER_SNAPSHOT_WRITTEN_BYTES))

    def test_native_argv_has_no_distributed_config(self):
        paper = dict(self.PAPER, client_backend="thdb")
        argv = paper_campaign._client_argv("/bin/paper-benchmark", paper, "fill", db_path="/db")
        self.assertNotIn("--distributed-config", argv)
        self.assertEqual(argv[argv.index("--backend") + 1], "thdb")
        self.assertEqual(argv[argv.index("--snapshot-written-bytes") + 1],
                         str(paper_campaign.PAPER_SNAPSHOT_WRITTEN_BYTES))

    def test_digest_argv(self):
        argv = paper_campaign._client_argv("/bin/paper-benchmark", self.PAPER, "fill",
                                           db_path="/db", config_document="/cfg.json",
                                           digest_dir="/digest")
        self.assertEqual(argv[argv.index("--digest-dir") + 1], "/digest")


class ReportParseTest(unittest.TestCase):
    def test_mean_latency_line(self):
        parsed = paper_campaign._parse_report(
            "Mean latency(mcs): 123.456\nLatency(mcs): p50: 100..=110, p90: 120..=130, "
            "p99: 140..=150, p99.9: 160..=170, p99.99: 180..=190, p99.999: 200..=210\n")
        self.assertAlmostEqual(parsed["mean_latency_micros"], 123.456)
        self.assertEqual(parsed["latency_micros"]["p99"], 150.0)

    def test_measure_open_recovery_seconds(self):
        text = "RECOVERY: total_ms=1800\n[1000] BENCHMARK_START\n"
        self.assertEqual(paper_campaign._RECOVERY_MS.search(text).group(1), "1800")

    def test_verdict_outcomes(self):
        verdict = paper_campaign._verdict
        self.assertEqual(verdict(0.9, 0.96), "client_bound")
        self.assertEqual(verdict(0.9, 0.95), "client_bound")
        self.assertEqual(verdict(0.2, 0.5), "client_overhead_dominates")
        self.assertEqual(verdict(0.2, None), "client_overhead_dominates")
        self.assertEqual(verdict(0.6, 0.5), "engine_share_ok")
        self.assertEqual(verdict(None, None), "engine_share_ok")

    def test_cpu_utilisation_is_cores_over_vcpus(self):
        self.assertAlmostEqual(
            paper_campaign._cpu_utilisation(240.0, 16, 60.0), 0.25)
        self.assertEqual(paper_campaign._cpu_utilisation(960.0, 16, 60.0), 1.0)
        for value in ((None, 16, 60.0), (10.0, 0, 60.0), (10.0, 16, 0.0)):
            self.assertIsNone(paper_campaign._cpu_utilisation(*value))

    def test_diskstats_delta_and_hit_ratio(self):
        before = {"diskstats_nvme": ["259 0 nvme0n1 1 0 10 0 0 0 0 0 0 0 0 0 0 0 0"]}
        after = {"diskstats_nvme": ["259 0 nvme0n1 1 0 30 0 0 0 0 0 0 0 0 0 0 0 0"]}
        self.assertEqual((paper_campaign._nvme_sectors_read(after)
                          - paper_campaign._nvme_sectors_read(before)) * 512, 20 * 512)
        self.assertEqual(paper_campaign._read_delta({0: 100, 1: None}, {0: 300, 1: 500}),
                         {"0": 200, "1": None})
    def test_parse_throughput_and_latency(self):
        # A measured-workload invocation reports the mixed phase and its latency.
        text = ("[124] Mixed test done in 180s: 50.5K ops/s, 1.0Mb/sec\n"
                "[125] Latency(mcs): p50: 10.0, p90: 20.0, p99: 30.0, p99.9: 40.0, "
                "p99.99: 50.0, p99.999: 60.0\n")
        parsed = paper_campaign._parse_report(text)
        self.assertEqual(parsed["ops_per_second"], 50_500.0)
        self.assertEqual(parsed["latency_micros"]["p50"], 10.0)
        self.assertEqual(parsed["latency_micros"]["p99.999"], 60.0)

    def test_parse_without_latency_row(self):
        parsed = paper_campaign._parse_report("[1] Write test done in 5s: 2.00M writes/s, 0b/sec\n")
        self.assertEqual(parsed["ops_per_second"], 2_000_000.0)
        self.assertNotIn("latency_micros", parsed)

    def test_parse_the_client_histogram_bucket_ranges(self):
        # The exact line the paper client printed on GCP (W4 rehearsal).
        text = ("[1796864468698] Latency(mcs): p50: 131..=131, p90: 213..=213, "
                "p99: 328..=328, p99.9: 497..=497, p99.99: 1815..=1815, "
                "p99.999: 4207..=4223, 3 out of bound\n"
                "[1796864468698] Write test done in 20.261819527s: 248.00K writes/s, 15Mb/sec\n")
        parsed = paper_campaign._parse_report(text)
        self.assertEqual(parsed["ops_per_second"], 248_000.0)
        self.assertEqual(parsed["latency_micros"]["p50"], 131.0)
        self.assertEqual(parsed["latency_micros"]["p99.999"], 4223.0)
        self.assertEqual(parsed["latency_micros_bucket"]["p99.999"], [4207.0, 4223.0])

    def test_scrape_metrics_reads_labelled_histogram_counts(self):
        # The client's histograms carry a db label, so a sample line reads
        # bench_writes_count{db="tidehunter"} 1200; only the _count sample of
        # the requested db counts, and _sum/_bucket lines are ignored.
        body = (
            "# HELP bench_writes bench_writes\n"
            'bench_writes_count{db="tidehunter"} 1200\n'
            'bench_writes_sum{db="tidehunter"} 99999\n'
            'bench_writes_bucket{db="tidehunter",le="1"} 5\n'
            'bench_reads_count{db="tidehunter"} 340\n'
            'bench_writes_count{db="tidehunter-distributed"} 77\n'
        ).encode("utf-8")
        response = mock.MagicMock()
        response.read.return_value = body
        response.__enter__.return_value = response
        with mock.patch.object(paper_campaign.urllib.request, "urlopen",
                               return_value=response):
            point = paper_campaign._scrape_metrics("tidehunter")
        self.assertEqual(point, {"writes": 1200, "reads": 340})

    def test_scrape_metrics_reads_engine_memory_and_allocator_gauges(self):
        body = (
            'index_flat_bytes{ks="root"} 52\n'
            'index_blob_bytes{ks="root"} 480\n'
            'data_map_entries{ks="root"} 10\n'
            'data_map_bytes{ks="root"} 1040\n'
            'entry_state_bytes{ks="root",state="loaded"} 500\n'
            'entry_state_bytes{ks="other",state="loaded"} 25\n'
            'entry_state_bytes{ks="root",state="empty"} 0\n'
            'entry_state{ks="root",state="loaded"} 2\n'
            'entry_state{ks="other",state="loaded"} 1\n'
            'process_allocator_bytes{kind="arena"} 4096\n'
            'process_allocator_bytes{kind="in_use"} 2048\n'
        ).encode("utf-8")
        response = mock.MagicMock()
        response.read.return_value = body
        response.__enter__.return_value = response
        with mock.patch.object(paper_campaign.urllib.request, "urlopen",
                               return_value=response):
            point = paper_campaign._scrape_metrics("tidehunter")
        self.assertEqual(point["engine_memory"]["index_flat_bytes"], 52)
        self.assertEqual(point["engine_memory"]["data_map_bytes"], 1040)
        self.assertEqual(point["engine_memory"]["entry_state_bytes_loaded"], 525)
        self.assertEqual(point["engine_memory"]["entry_state_bytes_empty"], 0)
        self.assertEqual(point["engine_memory"]["entry_state_loaded"], 3)
        self.assertEqual(
            point["process_allocator"],
            {"allocator_arena_bytes": 4096, "allocator_in_use_bytes": 2048})
        summary = paper_campaign._memory_series_summary(
            [point, {"engine_memory": {"index_flat_bytes": 80}}],
            "engine_memory")
        self.assertEqual(summary["peak"]["index_flat_bytes"], 80)
        self.assertEqual(summary["last"], {"index_flat_bytes": 80})
        self.assertEqual(summary["samples"], 2)

    def test_paper_phase_rows_carry_engine_memory_and_process_allocator(self):
        engine_memory = {"last": {"index_flat_bytes": 52}, "peak": {},
                         "samples": 1}
        process_allocator = {"last": {"allocator_arena_bytes": 4096},
                             "peak": {}, "samples": 1}
        result = {
            "fill": {},
            "phases": [{
                "ops_per_second": 100.0, "read_fraction": 1.0,
                "raw_phase": {"ops": 1000},
                "device_read_ops": 950, "device_read_bytes": 950 * 4096,
                "workload": {"name": "read-c16", "kind": "read", "callers": 16},
                "engine_memory": engine_memory,
                "process_allocator": process_allocator,
            }],
            "skipped_workloads": [{
                "name": "write-c16", "kind": "write", "callers": 16,
                "reason": "reopen exceeds",
            }],
        }
        rows = paper_campaign._paper_phase_rows(
            result,
            {"machine_type": "z4m-highmem-16", "owner_hosts": 0},
            {"case_id": "case", "backend": "native", "value_size": 4096})
        self.assertEqual(rows[0]["engine_memory"], engine_memory)
        self.assertEqual(rows[0]["process_allocator"], process_allocator)
        self.assertIsNone(rows[1]["engine_memory"])
        self.assertIsNone(rows[1]["process_allocator"])

    def test_parse_raw_phase_line_is_the_exact_rate(self):
        text = "[1733123456789] RAW phase=mixed ops=9060000 elapsed_ns=180000000000\n"
        raw = paper_campaign._parse_raw(text)
        self.assertEqual(raw["phase"], "mixed")
        self.assertEqual(raw["ops"], 9060000)
        self.assertEqual(raw["elapsed_ns"], 180000000000)
        self.assertAlmostEqual(raw["ops_per_second"], 9060000 / 180.0)
        self.assertIsNone(paper_campaign._parse_raw("no raw line here"))

    def test_parse_raw_reads_batch_latency_and_window_fields(self):
        text = ("[1] RAW phase=mixed ops=1000 elapsed_ns=2000000000 keys=16000 "
                "write_batch_size=16 read_batch_size=4 calls_per_second=500.000 "
                "keys_per_second=8000.000 mean_latency_micros=123.456 "
                "p50_micros=100 p90_micros=110 p99_micros=120 p999_micros=130 "
                "p9999_micros=140 p99999_micros=150 read_strategy=distributed_get_many "
                "leased_write_window=1 leased_window_bound=1 "
                "leased_window_frames_mean=12.5 leased_window_frames_max=16 "
                "leased_window_samples=4\n")
        raw = paper_campaign._parse_raw(text)
        self.assertEqual(raw["ops"], 1000)
        self.assertEqual(raw["keys"], 16000)
        self.assertEqual(raw["write_batch_size"], 16)
        self.assertEqual(raw["read_batch_size"], 4)
        self.assertEqual(raw["calls_per_second"], 500.0)
        self.assertEqual(raw["keys_per_second"], 8000.0)
        self.assertEqual(raw["mean_latency_micros"], 123.456)
        self.assertEqual(raw["p999_micros"], 130)
        self.assertEqual(raw["p99999_micros"], 150)
        self.assertEqual(raw["read_strategy"], "distributed_get_many")
        self.assertEqual(raw["leased_write_window"], 1)
        self.assertEqual(raw["leased_window_bound"], 1)
        self.assertEqual(raw["leased_window_frames_mean"], 12.5)
        self.assertEqual(raw["leased_window_frames_max"], 16)
        self.assertEqual(raw["leased_window_samples"], 4)
        self.assertAlmostEqual(raw["ops_per_second"], 500.0)
        read_only = paper_campaign._parse_raw(
            "[2] RAW phase=mixed ops=10 elapsed_ns=1000000 keys=10 "
            "write_batch_size=1 read_batch_size=1 read_strategy=distributed_get_many "
            "leased_write_window=none leased_window_bound=none "
            "leased_window_frames_mean=0.000 leased_window_frames_max=0 "
            "leased_window_samples=0\n")
        self.assertIsNone(read_only["leased_write_window"])
        self.assertIsNone(read_only["leased_window_bound"])
        self.assertEqual(read_only["leased_window_frames_max"], 0)


class PaperArmGuardTest(unittest.TestCase):
    """The distributed paper client must execute the P publication arm."""

    def _api(self):
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        return api

    def test_guard_accepts_the_p_document(self):
        options = {"external_remote_config": dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES)}
        paper_campaign._admit_paper_arm(options, self._api())

    def test_guard_refuses_a_wrong_or_missing_arm(self):
        for bad in ({"external_remote_config": {"parallel_publication": False,
                                                "leased_seal_mode": "adaptive",
                                                "publication_defer_finalize": False}},
                    {"external_remote_config": {"parallel_publication": True}},
                    {}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                paper_campaign._admit_paper_arm(bad, self._api())

    def test_prepared_document_refuses_a_d_arm_document_without_stopping_owners(self):
        # A D-arm document must refuse the case. The owners prepare_tide started
        # are stopped by the case runner's finally, not here, so a cleanup
        # failure cannot mask the refusal.
        controller = mock.MagicMock()
        controller.prepare_tide.return_value = {
            "external_remote_config": {"parallel_publication": False,
                                       "leased_seal_mode": "adaptive",
                                       "publication_defer_finalize": False},
            "path": "/prepared-db"}
        with self.assertRaises(ValueError):
            paper_campaign._prepared_document(controller, {}, Path("/case"), self._api())
        controller.stop_tide.assert_not_called()

    def test_prepared_document_returns_the_document_for_the_p_arm(self):
        controller = mock.MagicMock()
        controller.prepare_tide.return_value = {
            "external_remote_config": dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES),
            "path": "/prepared-db"}
        document, options = paper_campaign._prepared_document(
            controller, {}, Path("/case"), self._api())
        controller.stop_tide.assert_not_called()
        self.assertEqual(options["path"], "/prepared-db")

    def test_prepared_document_applies_the_job_p_arm_overrides(self):
        # The prepared remote.json carries prepare-process defaults. The job's
        # P overrides are applied to the client-facing document before the guard.
        controller = mock.MagicMock()
        controller.prepare_tide.return_value = {
            "external_remote_config": {"parallel_publication": False,
                                       "leased_seal_mode": "adaptive",
                                       "publication_defer_finalize": False},
            "path": "/prepared-db"}
        job = {"remote_config_overrides": dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES)}
        _, options = paper_campaign._prepared_document(
            controller, job, Path("/case"), self._api())
        remote = options["external_remote_config"]
        self.assertIs(remote["parallel_publication"], True)
        self.assertEqual(remote["leased_seal_mode"], "work_conserving")
        self.assertIs(remote["publication_defer_finalize"], True)

    def test_run_case_refused_case_propagates_the_case_error_not_the_cleanup_error(self):
        # A refused paper case started the owners. Its cleanup can fail (an owner
        # that never served a target has no complete live-target shutdown proof).
        # The case error must still propagate; the cleanup failure is contained so
        # it cannot abort the window as an infrastructure error.
        class _Refused(ValueError):
            pass

        class _CleanupError(Exception):
            pass

        controller = mock.MagicMock()
        controller.root = Path("/root")
        controller.config = {"binary_blake2b512": "x" * 128}
        controller.active_tide = None
        controller.active_backend = None
        controller.shared_tide = None

        def stop_tide():
            # The quiescent stop (no active tide) is a no-op; the cleanup stop
            # after the refused case fails the way admit_live_shutdown does.
            if controller.active_tide is not None:
                raise _CleanupError("Tidehunter exact unit cleanup incomplete: "
                                    "live target shutdown unconfirmed")

        controller.stop_tide.side_effect = stop_tide
        api = mock.MagicMock()
        api.cloud_campaign = mock.MagicMock()
        api.SafetyError = _Refused
        api.InfrastructureError = _CleanupError

        def refuse(ctrl, job, api_):
            ctrl.active_tide = (job, Path("/root/cases/c1"), [0, 1, 2, 3, 4])
            raise _Refused("prepared remote document is not the P publication arm")

        job = {"case_id": "CBPD-refused-r0-abc",
               "backend": "tidehunter_nvme_rdma", "selection": paper_campaign.DIST}
        with mock.patch.object(paper_campaign, "run_paper_case", refuse):
            with self.assertRaises(_Refused):
                paper_campaign.run_case(controller, job, api)
        # The cleanup was attempted: the quiescent stop plus the finally stop.
        self.assertGreaterEqual(controller.stop_tide.call_count, 2)


    def test_run_case_captures_owner_and_coordinator_journals_before_stop(self):
        import hashlib

        class _Refused(ValueError):
            pass

        class _CleanupError(Exception):
            pass

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            controller = mock.MagicMock()
            controller.root = root
            controller.config = {"binary_blake2b512": "x" * 128}
            controller.active_tide = None
            controller.active_backend = None
            controller.shared_tide = None
            events = []

            def owner_evidence(directory):
                (directory / "server-proofs").mkdir(exist_ok=True)
                (directory / "server-proofs" / "failure-0.json").write_text(
                    '{"journal":{"text":"owner stderr"}}')
                events.append("owner-evidence")
                return [{"index": 0, "path": "server-proofs/failure-0.json",
                         "available": True}]

            def coordinator_evidence(directory, case, since):
                (directory / "server-proofs").mkdir(exist_ok=True)
                (directory / "server-proofs" / "failure-coordinator.json").write_text(
                    '{"host_journal":{"text":"coordinator stderr"}}')
                events.append("coordinator-evidence")
                return {"path": "server-proofs/failure-coordinator.json",
                        "available": True}

            controller.failure_owner_evidence.side_effect = owner_evidence
            controller.failure_coordinator_evidence.side_effect = coordinator_evidence

            def stop_tide():
                if controller.active_tide is not None:
                    events.append("owner-stop")
                    raise _CleanupError("Tidehunter exact unit cleanup incomplete")

            controller.stop_tide.side_effect = stop_tide
            api = mock.MagicMock()
            api.cloud_campaign = mock.MagicMock()
            api.cloud_campaign.validate_case_job = mock.Mock()
            api.SafetyError = _Refused
            api.InfrastructureError = _CleanupError
            api.dump.side_effect = lambda path, value: Path(path).write_text(json.dumps(value))
            api.digest.side_effect = lambda path: hashlib.sha256(Path(path).read_bytes()).hexdigest()
            api.guarded.side_effect = lambda path, root_: Path(path)

            def refuse(ctrl, job, api_):
                ctrl.active_tide = (job, root / "cases" / job["case_id"], [0])
                raise _Refused("client died")

            job = {"case_id": "CBPD-refused-r0-abc",
                   "backend": "tidehunter_nvme_rdma", "selection": paper_campaign.DIST}
            with mock.patch.object(paper_campaign, "run_paper_case", refuse):
                with self.assertRaises(_Refused):
                    paper_campaign.run_case(controller, job, api)
            self.assertLess(events.index("owner-evidence"), events.index("owner-stop"))
            self.assertLess(events.index("coordinator-evidence"), events.index("owner-stop"))
            directory = root / "cases" / job["case_id"]
            receipt = json.loads((directory / "receipt.json").read_text())
            self.assertEqual(receipt["failure_owner_evidence"][0]["index"], 0)
            self.assertEqual(receipt["failure_coordinator_evidence"]["path"],
                             "server-proofs/failure-coordinator.json")
            self.assertIn("owner stderr",
                          (directory / "server-proofs/failure-0.json").read_text())
            self.assertIn("coordinator stderr",
                          (directory / "server-proofs/failure-coordinator.json").read_text())

    def test_runner_captures_journals_before_stopping_tide(self):
        controller = mock.MagicMock()
        controller.config = {"binary_blake2b512": "x" * 128}
        controller.remaining.return_value = 1000
        events = []
        controller.failure_owner_evidence.side_effect = lambda directory: (
            events.append("owner-evidence"), [])[1]
        controller.failure_coordinator_evidence.side_effect = lambda directory, case, since: (
            events.append("coordinator-evidence"), {})[1]
        controller.stop_tide.side_effect = lambda: events.append("stop")
        job = {"case_id": "CBPD-runner-r0-abc", "selection": paper_campaign.DIST,
               "backend": "tidehunter_nvme_rdma"}
        paper = {"cycles": 1}
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp) / "cases" / job["case_id"]
            directory.mkdir(parents=True)
            with mock.patch.object(paper_campaign, "_prepared_document",
                                   return_value=(None, {"path": str(directory / "db")})), \
                 mock.patch.object(paper_campaign, "_client_argv", return_value=[]), \
                 mock.patch.object(paper_campaign, "_fill_estimate", return_value=1.0), \
                 mock.patch.object(paper_campaign, "run_phase",
                                   side_effect=ValueError("fill died")):
                with self.assertRaises(ValueError):
                    paper_campaign.run_lifecycle(
                        controller, job, paper, Path("/bin/true"), directory,
                        mock.MagicMock())
        self.assertLess(events.index("owner-evidence"), events.index("stop"))
        self.assertLess(events.index("coordinator-evidence"), events.index("stop"))


class DryRunModelTest(unittest.TestCase):
    def test_every_case_has_a_positive_estimate(self):
        for selection in paper_campaign.SELECTIONS:
            for job in paper_campaign.make_jobs(selection):
                self.assertGreater(paper_campaign.dry_run_case_minutes(job), 0)

    def test_lifecycle_and_fillrate_use_their_branches(self):
        rehearsal = paper_campaign.make_jobs(paper_campaign.REHEARSAL)
        lifecycle = rehearsal[0]["paper"]
        # lifecycle: cycles x (entries/rate + 60), not the workload formula.
        expected = lifecycle["cycles"] * (lifecycle["entries"] / paper_campaign.DRY_RUN_DIST_FILL_RATE + 60) / 60
        self.assertAlmostEqual(paper_campaign.dry_run_case_minutes(rehearsal[0]), round(expected, 1), delta=0.2)
        sizes = [job["paper"]["value_size"] for job in rehearsal if job["paper"]["mode"] == "fillrate"]
        self.assertEqual(sizes, [64, 1024])


class ReopenStampTest(unittest.TestCase):
    def test_native_workload_reopen_uses_the_native_stamp(self):
        output = ("[1000] BENCHMARK_START\n"
                  "[6500] Native effective configuration: single-host\n")
        self.assertEqual(paper_campaign._reopen_seconds(output), 5.5)
        output = ("[2000] BENCHMARK_START\n"
                  "[9500] Distributed effective configuration: x\n")
        self.assertEqual(paper_campaign._reopen_seconds(output), 7.5)
        self.assertIsNone(paper_campaign._reopen_seconds("[1000] BENCHMARK_START\n"))


class HarnessCaseTest(unittest.TestCase):
    """One parallel case: fill, reopen probe, then the caller-shaped workloads."""

    def test_probe_and_workloads_are_wired(self):
        paper = {"client_backend": "dist", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 1024, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": True,
                 "fill_rate": 100000,
                 "workloads": [{"name": "read-c4", "read_mode": "get",
                                "read_percentage": 100, "zipf": 0.0,
                                "kind": "read", "callers": 4}]}
        job = {"case_id": "PARD-case-r0-test", "selection": "fair_parallel_dist",
               "backend": "tidehunter_nvme_rdma", "owner_count": 5,
               "value_size": 1024}
        controller = mock.MagicMock()
        controller.prepare_tide.side_effect = lambda jb, directory: {
            "external_remote_config": dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES),
            "path": str(Path(directory) / "database")}
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        api.dump.side_effect = lambda path, value: Path(path).write_text(
            json.dumps(value, default=str))
        calls = []

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text('{"writes": 1}\n')
            calls.append({"argv": argv, "kwargs": kwargs})
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 1.0}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark", Path(tmp), api)
        self.assertEqual(len(calls), 3)
        self.assertIn("--db-path", calls[0]["argv"])
        self.assertIn("--write-threads 12", " ".join(calls[0]["argv"]))
        self.assertIn("--measure-open true", " ".join(calls[1]["argv"]))
        self.assertIn("--mixed-threads 4", " ".join(calls[2]["argv"]))
        self.assertEqual(calls[2]["kwargs"]["diskstats_hosts"], [0, 1, 2, 3, 4])
        self.assertAlmostEqual(calls[2]["kwargs"]["read_fraction"], 1.0)
        self.assertEqual(result["reopen_seconds"], 1.0)
        phase = result["phases"][0]
        self.assertEqual(phase["callers"], 4)
        self.assertAlmostEqual(phase["engine_share"], 100.0 * 50.0 / 1e6 / 4)
        self.assertTrue(result["reopen_within_bound"])

    def test_window_control_uses_its_own_distributed_document(self):
        paper = {"client_backend": "dist", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 4096, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": False,
                 "fill_rate": 100000,
                 "workloads": paper_campaign.parallel_device_window_workloads()[:1]}
        job = {"case_id": "DVCD-window-r0-test", "selection": "fair_device_dist",
               "backend": "tidehunter_nvme_rdma", "owner_count": 5,
               "value_size": 4096}
        controller = mock.MagicMock()
        controller.prepare_tide.side_effect = lambda jb, directory: {
            "external_remote_config": {
                **cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES,
                "live_nvme": {"leased_write_window": None}},
            "path": str(Path(directory) / "database")}
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        api.dump.side_effect = lambda path, value: Path(path).write_text(
            json.dumps(value, default=str))
        documents, argvs = [], []

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text('{"writes": 1}\n')
            document = Path(argv[argv.index("--distributed-config") + 1])
            documents.append((document.name, json.loads(document.read_text())))
            argvs.append(argv)
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 1.0}

        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark", directory, api)
            base = json.loads((directory / "paper-config.json").read_text())
        self.assertIsNone(
            base["external_remote_config"]["live_nvme"]["leased_write_window"])
        self.assertEqual(documents[-1][0], "paper-config-window-write-window-k1-c16.json")
        self.assertEqual(
            documents[-1][1]["external_remote_config"]["live_nvme"]["leased_write_window"],
            1)
        self.assertIn("--write-batch-size", " ".join(argvs[-1]))

    def test_off_arm_read_ahead_is_applied_before_target_export_and_fill(self):
        paper = {"client_backend": "dist", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 4096, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": False,
                 "fill_rate": 100000,
                 "workloads": [{"name": "read-c1", "read_mode": "get",
                                "read_percentage": 100, "zipf": 0.0,
                                "kind": "read", "callers": 1}]}
        job = {"case_id": "DRAD-case-r0-off", "selection": "fair_device_ra_dist",
               "backend": "tidehunter_nvme_rdma", "owner_count": 5,
               "value_size": 4096, "read_ahead_arm": "off", "read_ahead_kb": 0}
        controller = mock.MagicMock()
        events = []
        receipt = {"0": {"requested_kb": 0, "before_kb": 128, "after_kb": 0}}

        def apply_read_ahead(jb, directory):
            events.append(("read_ahead", jb["read_ahead_kb"]))
            return receipt

        def prepare(jb, directory):
            events.append(("prepare", None))
            return {"external_remote_config": dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES),
                    "path": str(Path(directory) / "database")}

        controller.apply_case_read_ahead.side_effect = apply_read_ahead
        controller.prepare_tide.side_effect = prepare
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        api.dump.side_effect = lambda path, value: Path(path).write_text(
            json.dumps(value, default=str))

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            if log.parent.name == "fill":
                events.append(("fill", None))
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text('{"writes": 1}\n')
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 1.0}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark", Path(tmp), api)
        self.assertEqual([event[0] for event in events[:3]],
                         ["read_ahead", "prepare", "fill"])
        self.assertEqual(events[0][1], 0)
        self.assertEqual(result["read_ahead"], receipt)

    def test_default_arm_does_not_apply_read_ahead(self):
        paper = {"client_backend": "thdb", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 4096, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": False,
                 "fill_rate": 100000,
                 "workloads": [{"name": "read-c1", "read_mode": "get",
                                "read_percentage": 100, "zipf": 0.0,
                                "kind": "read", "callers": 1}]}
        job = {"case_id": "DRAN-case-r0-default",
               "selection": "fair_device_ra_native", "backend": "native",
               "value_size": 4096, "read_ahead_arm": "default"}
        controller = mock.MagicMock()
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        api.dump.side_effect = lambda path, value: Path(path).write_text(
            json.dumps(value, default=str))

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text("")
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 1.0}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark", Path(tmp), api)
        controller.apply_case_read_ahead.assert_not_called()
        self.assertNotIn("read_ahead", result)

    def test_window_rows_run_right_after_fill_before_probe_and_ignore_reopen_stop(self):
        workloads = (paper_campaign.parallel_readahead_window_workloads()
                     + paper_campaign.parallel_readahead_workloads())
        paper = {"client_backend": "dist", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 4096, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": True,
                 "fill_rate": 100000, "parallel": True, "workloads": workloads}
        job = {"case_id": "DRAD-window-r0-test",
               "selection": "fair_device_ra_dist",
               "backend": "tidehunter_nvme_rdma", "owner_count": 5,
               "value_size": 4096, "read_ahead_arm": "default"}
        controller = mock.MagicMock()
        controller.prepare_tide.side_effect = lambda jb, directory: {
            "external_remote_config": {
                **cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES,
                "live_nvme": {"leased_write_window": None}},
            "path": str(Path(directory) / "database")}
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        api.dump.side_effect = lambda path, value: Path(path).write_text(
            json.dumps(value, default=str))
        calls = []

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text('{"writes": 1}\n')
            calls.append(log.parent.name if log.parent.name != "client.log"
                         else log.parent.parent.name)
            reopen = 300.0 if log.parent.name == "reopen" else 1.0
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": reopen}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark",
                    Path(tmp), api)
        window_names = [w["name"] for w in
                        paper_campaign.parallel_readahead_window_workloads()]
        # Fill, four window controls, reopen probe, then read rows; mix50 is
        # skipped by the probe's 300 s reopen, never a window control.
        self.assertEqual(calls, ["fill"] + window_names
                         + ["reopen", "read-c1", "read-c4", "read-c16"])
        self.assertEqual([phase["workload"]["name"]
                          for phase in result["phases"]],
                         window_names + ["read-c1", "read-c4", "read-c16"])
        self.assertEqual([item["name"]
                          for item in result["skipped_workloads"]],
                         ["mix50-c16"])
        self.assertTrue(all(phase["reopen_seconds"] == 1.0
                            for phase in result["phases"][:4]))


class ReopenStopTest(unittest.TestCase):
    """A reopen above 200 s stops the remaining write cells of the group."""

    def test_write_cells_are_skipped_and_reads_are_kept(self):
        paper = {"client_backend": "thdb", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 1024, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": False,
                 "fill_rate": 100000, "parallel": True,
                 "workloads": [
                     {"name": "read-c1", "read_mode": "get", "read_percentage": 100,
                      "zipf": 0.0, "kind": "read", "callers": 1},
                     {"name": "mix50-c1", "read_mode": "get", "read_percentage": 50,
                      "zipf": 0.0, "kind": "mix50", "callers": 1},
                     {"name": "write-c1", "read_mode": "get", "read_percentage": 0,
                      "zipf": 0.0, "kind": "write", "callers": 1}]}
        job = {"case_id": "PARN-case-r0-stop", "selection": "fair_parallel_native",
               "backend": "native", "value_size": 1024}
        controller = mock.MagicMock()
        api = mock.MagicMock()
        api.digest.return_value = "sha"
        calls = []

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text("")
            calls.append(argv)
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 300.0}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark", Path(tmp), api)
        self.assertEqual(len(calls), 2)  # fill + read; both write cells skipped
        skipped = result["skipped_workloads"]
        self.assertEqual([item["name"] for item in skipped],
                         ["mix50-c1", "write-c1"])
        self.assertIn("exceeds", skipped[0]["reason"])
        spec = {"owner_hosts": 0, "machine_type": "z4m-highmem-16"}
        rows = paper_campaign._paper_phase_rows(result, spec, job)
        self.assertEqual([row["status"] for row in rows],
                         ["completed", "skipped", "skipped"])

    def test_a_w4p_case_keeps_running_after_a_long_reopen(self):
        paper = {"client_backend": "thdb", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 1024, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": False,
                 "fill_rate": 100000,
                 "workloads": [
                     {"name": "read-get-t0", "read_mode": "get",
                      "read_percentage": 100, "zipf": 0.0},
                     {"name": "mix50-get-t0", "read_mode": "get",
                      "read_percentage": 50, "zipf": 0.0},
                     {"name": "write", "read_mode": "get",
                      "read_percentage": 0, "zipf": 0.0}]}
        job = {"case_id": "CBPN-case-r0-w4p", "selection": "campaign_b_w4_paper_native",
               "backend": "native", "value_size": 1024}
        controller = mock.MagicMock()
        api = mock.MagicMock()
        api.digest.return_value = "sha"
        calls = []

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text("")
            calls.append(argv)
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 500.0}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_harness_case(
                    controller, job, paper, "/bin/paper-benchmark", Path(tmp), api)
        self.assertEqual(len(calls), 4)
        self.assertNotIn("skipped_workloads", result)
        self.assertNotIn("reopen_stop", result)


class PaperReportTest(unittest.TestCase):
    """The final report of a paper window reads paper_result.json, not kv samples."""

    @staticmethod
    def _phase(name, rate=500.0):
        return {"ops_per_second": rate, "mean_latency_micros": 100.0,
                "latency_micros": {"p50": 90.0, "p99": 120.0, "p99.9": 130.0},
                "engine_share": 0.0125, "client_cpu_utilisation": 0.5,
                "reopen_seconds": 12.5, "owner_hit_ratio": 0.5, "callers": 4,
                "workload": {"name": name, "kind": "read"}}

    def test_report_states_the_plan_columns(self):
        jobs = paper_campaign.make_jobs(paper_campaign.DIST)[:1]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "matrix.json").write_text(json.dumps(
                {"schema_version": 1, "jobs": jobs,
                 "spec": {"selection": paper_campaign.DIST,
                          "owner_hosts": 5,
                          "machine_type": "z4m-highmem-16"}}))
            case = root / "cases" / jobs[0]["case_id"]
            case.mkdir(parents=True)
            (case / "receipt.json").write_text(json.dumps({"status": "completed"}))
            (case / "paper_result.json").write_text(json.dumps({
                "fill": {"ops_per_second": 118855.0},
                "phases": [self._phase("read-c16")]}))
            report = cloud_campaign.report(root)
            self.assertEqual((report["complete"], report["planned_cases"],
                              report["completed_cases"]), (True, 1, 1))
            self.assertEqual(list(report["columns"]),
                             list(paper_campaign.PARALLEL_REPORT_COLUMNS))
            row = report["rows"][0]
            self.assertEqual(row["workload"], "read-c16")
            self.assertEqual(row["hosts"], 6)
            self.assertAlmostEqual(row["per_host_ops_per_second"], 500.0 / 6)
            self.assertAlmostEqual(row["engine_share"], 0.0125)
            self.assertEqual(row["verdict"], "client_overhead_dominates")
            self.assertEqual(row["fill_ops_per_second"], 118855.0)
            self.assertEqual(row["owner_hit_ratio"], 0.5)
            self.assertEqual(row["p999_micros"], 130.0)
            (case / "receipt.json").write_text(
                json.dumps({"status": "failed", "error": "x"}))
            self.assertIs(cloud_campaign.report(root)["complete"], False)

    def test_replay_rows_use_the_samples_mean(self):
        jobs = paper_campaign.make_jobs(paper_campaign.REHEARSAL)[:1]
        jobs[0] = {**jobs[0], "case_kind": "mainnet_replay",
                   "checkpoint_pipeline_depth": 4, "concurrency": 8}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "matrix.json").write_text(json.dumps(
                {"schema_version": 1, "jobs": jobs,
                 "spec": {"selection": "fair_parallel_native", "owner_hosts": 0,
                          "machine_type": "z4m-highmem-16"}}))
            case = root / "cases" / jobs[0]["case_id"]
            result = case / "result"
            result.mkdir(parents=True)
            (case / "receipt.json").write_text(json.dumps({"status": "completed"}))
            (result / "summary.json").write_text(json.dumps({
                "status": "completed",
                "phase_counts": {"profile": {"measurement_elapsed_seconds": 2.0},
                                 "counts": {"store_gets": 507, "write_calls": 3}}}))
            (result / "samples.csv").write_text(
                "operation,outcome,api_ns\nget,success,1000\ncommit,success,3000\n")
            report = paper_campaign.report(root)
            row = report["rows"][0]
            self.assertEqual(row["source"], "replay")
            self.assertAlmostEqual(row["ops_per_second"], 255.0)
            self.assertAlmostEqual(row["mean_latency_micros"], 2.0)
            self.assertAlmostEqual(row["engine_share"], 255.0 * 2.0 / 1e6 / 8)


class FabricsReleaseTest(unittest.TestCase):
    """A distributed client must delete every NVMe-oF controller it connected."""

    def test_released_controllers_report_no_leak(self):
        scans = iter([{"nvme1", "nvme7"}, {"nvme1"}])
        with mock.patch.object(paper_campaign, "_fabrics_controllers", lambda: next(scans)), \
                mock.patch.object(paper_campaign.time, "sleep"):
            _, leaked = paper_campaign._await_fabrics_release({"nvme1"})
        self.assertEqual(leaked, [])

    def test_a_controller_left_after_the_bound_is_reported(self):
        with mock.patch.object(paper_campaign, "_fabrics_controllers",
                               lambda: {"nvme1", "nvme7"}), \
                mock.patch.object(paper_campaign.time, "sleep"):
            _, leaked = paper_campaign._await_fabrics_release({"nvme1"})
        self.assertEqual(leaked, ["nvme7"])


class ReopenProbeTest(unittest.TestCase):
    """The fillrate reopen probe and its reopen-seconds parsing."""

    def test_reopen_seconds_parses_the_stamped_log_lines(self):
        text = "[1000] BENCHMARK_START\n[2500] Distributed effective configuration: x\n"
        self.assertEqual(paper_campaign._reopen_seconds(text), 1.5)

    def test_reopen_seconds_is_none_when_a_marker_is_missing(self):
        self.assertIsNone(paper_campaign._reopen_seconds("BENCHMARK_START\nno config\n"))
        self.assertIsNone(paper_campaign._reopen_seconds(""))

    def test_fillrate_prepares_once_and_probes_the_reopen(self):
        # One size per case: the guest keys prepared owner state by case, so
        # a second prepare inside one case collides.
        paper = {"mode": "fillrate", "client_backend": "dist", "threads": 36,
                 "writes_per_thread": 10, "key_len": 32, "max_maps": 6, "value_size": 64,
                 "entries": 1000, "fillrate_seconds": 5}
        controller = mock.MagicMock()
        def fake_prepare(jb, directory):
            # Mirror prepare_tide: the coordinator database is directory/"database".
            return {"external_remote_config": dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES),
                    "path": str(Path(directory) / "database")}

        controller.prepare_tide.side_effect = fake_prepare
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        job = {"case_id": "CBPR-fillrate-r0-test", "selection": paper_campaign.REHEARSAL,
               "backend": "tidehunter_nvme_rdma", "owner_count": 5}

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kw):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("[1000] BENCHMARK_START\n"
                           "[2500] Distributed effective configuration: x\n")
            return {"clean_exit": True}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                result = paper_campaign.run_fillrate(controller, job, paper,
                                                     "/bin/paper-benchmark", Path(tmp), api)
        self.assertEqual(controller.prepare_tide.call_count, 1)
        self.assertEqual(len(result["fills"]), 1)
        self.assertEqual(result["fills"][0]["value_size"], 64)
        self.assertEqual(result["fills"][0]["reopen_seconds_after_rate"], 1.5)


class KernelOomAndOwnerQueueTests(unittest.TestCase):
    def test_kernel_oom_filter_ignores_headroom_and_matches_oom_killer(self):
        lines = [
            "nvmet_rdma: headroom available for queue allocation",
            "vm.min_free_kbytes headroom check passed",
            "Out of memory: Killed process 4242 (paper-benchmark)",
            "oom-killer: invoked oom-killer",
            "oom_reaper: reaped process 4242",
            "Memory cgroup out of memory: Killed process 99 (worker)",
            "zoom: unrelated driver message",
        ]
        matched = paper_campaign._kernel_oom_lines(lines)
        self.assertEqual(matched, lines[2:6])

    def test_nvme_alloc_tail_keeps_queue_failure_and_headroom_is_not_oom(self):
        lines = [
            "nvmet_rdma: failed to create_qp ret= -12",
            "nvmet_rdma_alloc_queue: creating RDMA queue failed (-12)",
            "page allocation failure: order:7, mode:0xcc0(GFP_KERNEL)",
            "nvmet_rdma: queue headroom check passed",
            "unrelated driver headroom message",
        ]
        tail = paper_campaign._nvme_alloc_tail(lines)
        self.assertIn(lines[0], tail)
        self.assertIn(lines[1], tail)
        self.assertIn(lines[2], tail)
        self.assertIn(lines[3], tail)
        self.assertNotIn(lines[4], tail)
        self.assertEqual(paper_campaign._kernel_oom_lines(lines), [])

    def test_owner_kernel_queues_summarises_per_owner_evidence(self):
        owners = [
            {"min_free_kbytes": 1048576, "nr_hugepages": 50285,
             "nvmet_subsystems": 3, "nvmet_port_subsystems": 3,
             "rdma_resource_counts": {
                 "irdma0": {"mr": 12, "qp": 15, "cq": 15, "pd": 1}}},
            {"min_free_kbytes": 1048576, "nr_hugepages": 50285,
             "nvmet_subsystems": 2, "nvmet_port_subsystems": 2,
             "rdma_resource_counts": None},
            {"error": "owner sample unavailable"},
        ]
        rows = paper_campaign._owner_kernel_queues(owners)
        self.assertEqual(rows[0]["owner_index"], 0)
        self.assertEqual(rows[0]["min_free_kbytes"], 1048576)
        self.assertEqual(rows[0]["nr_hugepages"], 50285)
        self.assertEqual(rows[0]["controllers"], 3)
        self.assertEqual(rows[0]["qps"], 15)
        self.assertEqual(rows[0]["qps_by_device"], {"irdma0": 15})
        self.assertEqual(rows[1]["controllers"], 2)
        self.assertIsNone(rows[1]["qps"])
        self.assertEqual(rows[2]["owner_index"], 2)
        self.assertEqual(rows[2]["error"], "owner sample unavailable")


class RunPhaseBracketTest(unittest.TestCase):
    """Measured-phase device counters exclude open/replay and close."""

    class FakePopen:
        def __init__(self, backend, log):
            self.backend = backend
            self.log = log
            self.pid = 424242
            self.started = time.monotonic()
            self.exit_after = 0.12
            self.returncode = None
            self.events = [
                (0.01, ("Distributed effective configuration: {}"
                        if backend == "dist"
                        else "Native effective configuration: single-host") + "\n"),
                (0.03, "Starting mixed read/write test for 3 seconds "
                       "(100% reads, 0% writes)\n"),
                (0.06, "RAW phase=mixed ops=100 elapsed_ns=3000000000 keys=400 "
                       "write_batch_size=1 read_batch_size=1 "
                       "calls_per_second=33.333 keys_per_second=133.333 "
                       "mean_latency_micros=1.0 p50_micros=1 p90_micros=1 "
                       "p99_micros=1 p999_micros=1 p9999_micros=1 "
                       "p99999_micros=1 read_strategy=distributed_get_many\n"),
            ]
            if backend == "dist":
                self.events.append((0.08, "DISTRIBUTED_CLOSE_OK\n"))
            self.events.append((0.09, "BENCHMARK_END\n"))

        def poll(self):
            now = time.monotonic() - self.started
            while self.events and now >= self.events[0][0]:
                _, line = self.events.pop(0)
                self.log.write(line.encode())
                self.log.flush()
            if now >= self.exit_after:
                self.returncode = 0
                return 0
            return None

        def wait(self, timeout=None):
            return self.returncode or 0

    @staticmethod
    def _telemetry_snapshot():
        data_line = "259 0 nvme0n1 0 0 1000 0 0 0 1000 0 0 0"
        return {"diskstats_nvme": [data_line],
                "diskstats_data": [data_line],
                "read_ahead_kb": 0, "meminfo": {"Cached": 100}}

    def _run_scenario(self, *, holder, request, scrape, threads, kernel,
                      exit_after=0.12, popen_cls=None,
                      deadline_seconds=5):
        fake_cls = popen_cls or self.FakePopen

        def make_popen(argv, **kwargs):
            fake = fake_cls("dist", kwargs["stdout"])
            fake.exit_after = exit_after
            holder["fake"] = fake
            return fake

        controller = mock.MagicMock()
        controller.config = {}
        controller.request.side_effect = request
        api = mock.MagicMock()
        api.environment.return_value = {}
        api.SafetyError = ValueError
        api.DeadlineError = TimeoutError
        paper = {"client_backend": "dist", "device_read_evidence": False,
                 "value_size": 4096}
        job = {"case_id": "case", "selection": "fair_nextfleet_w1a",
               "backend": "tidehunter_nvme_rdma"}
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(paper_campaign.subprocess, "Popen",
                                  side_effect=make_popen), \
                mock.patch.object(paper_campaign, "_scrape_metrics",
                                  return_value=None), \
                mock.patch.object(paper_campaign, "_scrape_read_counters",
                                  side_effect=scrape), \
                mock.patch.object(paper_campaign, "_thread_cpu",
                                  side_effect=threads), \
                mock.patch.object(paper_campaign, "_coordinator_kernel_snapshot",
                                  side_effect=kernel), \
                mock.patch.object(paper_campaign, "_fabrics_controllers",
                                  return_value=set()), \
                mock.patch.object(paper_campaign, "_await_fabrics_release",
                                  return_value=(0.0, [])), \
                mock.patch.object(paper_campaign.os, "kill",
                                  side_effect=AssertionError(
                                      "run_phase must not signal the client")), \
                mock.patch.object(paper_campaign, "MARKER_POLL_SECONDS", 0.001), \
                mock.patch.object(paper_campaign, "SAMPLE_INTERVAL_SECONDS", 60):
            return paper_campaign.run_phase(
                controller, job, paper, ["/bin/true"],
                Path(tmp) / "client.log", api,
                deadline=time.monotonic() + deadline_seconds,
                db_label="tidehunter", diskstats_hosts=[0], read_fraction=1.0)

    def test_proc_snapshots_capture_before_blocking_http_scrape(self):
        holder, events = {}, []
        read_calls, thread_calls, kernel_calls = [], [], []
        read_before = {"grant_hits": 10.0, "grant_misses": 3.0}
        read_after = {"grant_hits": 15.0, "grant_misses": 8.0}
        kernel_before = {"softirqs": {"softirq_net_rx": 10},
                         "rdma_interrupts": 5,
                         "cpu_ticks": {"user": 100, "system": 20, "softirq": 5}}
        kernel_after = {"softirqs": {"softirq_net_rx": 25},
                        "rdma_interrupts": 15,
                        "cpu_ticks": {"user": 150, "system": 30, "softirq": 9}}

        def live():
            fake = holder["fake"]
            return time.monotonic() - fake.started < fake.exit_after

        def scrape():
            number = len(read_calls) + 1
            read_calls.append(number)
            events.append(("scrape-start", number))
            if number == 2:
                time.sleep(0.40)
                events.append(("scrape-end", number))
                return read_after if live() else None
            events.append(("scrape-end", number))
            return read_before

        def threads(pid):
            if not live():
                return None
            number = len(thread_calls) + 1
            thread_calls.append(number)
            events.append(("threads", number))
            if number == 1:
                return [{"tid": 1, "name": "wal-live-read-0",
                         "utime": 0, "stime": 0},
                        {"tid": 2, "name": "paper-benchmark",
                         "utime": 0, "stime": 0}]
            return [{"tid": 1, "name": "wal-live-read-0",
                     "utime": 30, "stime": 0},
                    {"tid": 2, "name": "paper-benchmark",
                     "utime": 70, "stime": 0}]

        def kernel():
            number = len(kernel_calls) + 1
            kernel_calls.append(number)
            events.append(("kernel", number))
            return kernel_before if number == 1 else kernel_after

        def request(index, payload, **kwargs):
            events.append(("host-start", 1))
            events.append(("host-end", 1))
            return self._telemetry_snapshot()

        with mock.patch.object(
                paper_campaign, "DEVICE_SNAPSHOT_AFTER_MAX_DELAY_SECONDS", 0.05):
            result = self._run_scenario(
                holder=holder, request=request, scrape=scrape, threads=threads,
                kernel=kernel, exit_after=0.30)
        self.assertAlmostEqual(result["lane_cpu_seconds"], 0.3)
        self.assertAlmostEqual(result["thread_cpu_seconds"], 1.0)
        self.assertAlmostEqual(result["lane_cpu_share"], 0.3)
        self.assertEqual(result["softirq_net_rx"], 15)
        self.assertEqual(result["rdma_interrupts"], 10)
        self.assertGreaterEqual(result["device_snapshot_after_delay_seconds"], 0.3)
        self.assertIs(result["device_snapshot_bracket_valid"], False)
        self.assertLess(events.index(("threads", 2)),
                        events.index(("scrape-start", 2)))
        self.assertLess(events.index(("kernel", 2)),
                        events.index(("scrape-start", 2)))

    def test_after_host_snapshot_is_queued_at_raw_marker(self):
        holder, events = {}, []
        host_calls = []
        release_before = threading.Event()

        class TrackingThread(threading.Thread):
            snapshot_starts = 0

            def start(self):
                super().start()
                if self.name == "paper-host-snapshot":
                    type(self).snapshot_starts += 1
                    if type(self).snapshot_starts == 2:
                        release_before.set()

        def request(index, payload, **kwargs):
            number = len(host_calls) + 1
            host_calls.append(payload)
            events.append(("host-start", number))
            if number == 2:
                self.assertTrue(release_before.wait(timeout=0.50))
                time.sleep(0.10)
            events.append(("host-end", number))
            return self._telemetry_snapshot()

        with mock.patch.object(paper_campaign, "DEVICE_SNAPSHOT_AFTER_MAX_DELAY_SECONDS", 0.05), \
                mock.patch.object(paper_campaign.threading, "Thread", TrackingThread):
            result = self._run_scenario(
                holder=holder, request=request,
                scrape=lambda: {"grant_hits": 1.0},
                threads=lambda pid: None,
                kernel=lambda: None, exit_after=0.10)
        before_times = result["device_before_snapshot_seconds"]
        after_times = result["device_after_snapshot_seconds"]
        self.assertLess(after_times["requested"], before_times["finished"])
        self.assertLessEqual(before_times["finished"], after_times["started"])
        self.assertGreaterEqual(result["device_snapshot_after_delay_seconds"], 0.09)
        self.assertIs(result["device_snapshot_bracket_valid"], False)
        self.assertLess(events.index(("host-end", 2)),
                        events.index(("host-start", 3)))

    def test_pending_host_snapshot_is_joined_when_wait_fails(self):
        holder = {}
        host_done = threading.Event()

        class Boom(Exception):
            pass

        class WaitRaisesPopen(self.FakePopen):
            def wait(self, timeout=None):
                raise Boom("wait failed")

        events, host_calls = [], []

        def request(index, payload, **kwargs):
            number = len(host_calls) + 1
            host_calls.append(payload)
            events.append(("host-start", number))
            if number == 2:
                time.sleep(0.30)
                host_done.set()
            events.append(("host-end", number))
            return self._telemetry_snapshot()

        with self.assertRaises(Boom):
            self._run_scenario(
                holder=holder, request=request,
                scrape=lambda: None, threads=lambda pid: None,
                kernel=lambda: None, exit_after=0.05,
                popen_cls=WaitRaisesPopen)
        self.assertTrue(host_done.is_set())

    def test_client_local_snapshots_precede_slow_host_telemetry(self):
        events, host_calls, read_calls, thread_calls = [], [], [], []
        read_before = {
            "grant_hits": 10.0, "grant_misses": 3.0,
            "grant_evictions": 1.0,
            "write_inline_fallback_queue_nonempty": 2.0,
            "submit_samples": 100.0, "submit_seconds": 1.0,
            "read_enters": 5.0,
        }
        read_after = {key: value + 5.0 for key, value in read_before.items()}
        kernel_before = {
            "softirqs": {"softirq_net_rx": 100, "softirq_block": 10,
                         "softirq_tasklet": 5},
            "rdma_interrupts": 50,
            "cpu_ticks": {"user": 1000, "system": 200, "softirq": 30},
        }
        kernel_after = {
            "softirqs": {"softirq_net_rx": 170, "softirq_block": 14,
                         "softirq_tasklet": 9},
            "rdma_interrupts": 80,
            "cpu_ticks": {"user": 1300, "system": 240, "softirq": 50},
        }
        fake_holder = {}

        def live():
            fake = fake_holder["fake"]
            return time.monotonic() - fake.started < fake.exit_after

        def scrape():
            if not fake_holder or not live():
                return None
            read_calls.append(time.monotonic())
            events.append(("read", len(read_calls)))
            return read_before if len(read_calls) == 1 else read_after

        def threads(pid):
            if not fake_holder or not live():
                return None
            thread_calls.append(time.monotonic())
            events.append(("threads", len(thread_calls)))
            if len(thread_calls) == 1:
                return [{"tid": 1, "name": "wal-live-read-0",
                         "utime": 0, "stime": 0},
                        {"tid": 2, "name": "paper-benchmark",
                         "utime": 0, "stime": 0}]
            return [{"tid": 1, "name": "wal-live-read-0",
                     "utime": 30, "stime": 0},
                    {"tid": 2, "name": "paper-benchmark",
                     "utime": 70, "stime": 0}]

        def request(index, payload, **kwargs):
            number = len(host_calls) + 1
            host_calls.append(payload)
            events.append(("host-start", number))
            time.sleep(0.45)
            events.append(("host-end", number))
            data_line = "259 0 nvme0n1 0 0 1000 0 0 0 1000 0 0 0"
            return {"diskstats_nvme": [data_line],
                    "diskstats_data": [data_line],
                    "read_ahead_kb": 0, "meminfo": {"Cached": 100}}

        controller = mock.MagicMock()
        controller.config = {}
        controller.request.side_effect = request
        api = mock.MagicMock()
        api.environment.return_value = {}
        api.SafetyError = ValueError
        api.DeadlineError = TimeoutError
        paper = {"client_backend": "dist", "device_read_evidence": False,
                 "value_size": 4096}
        job = {"case_id": "case", "selection": "fair_nextfleet_w1a",
               "backend": "tidehunter_nvme_rdma"}

        def make_popen(argv, **kwargs):
            fake = self.FakePopen("dist", kwargs["stdout"])
            fake.exit_after = 0.30
            fake_holder["fake"] = fake
            return fake

        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(paper_campaign.subprocess, "Popen",
                                  side_effect=make_popen), \
                mock.patch.object(paper_campaign, "_scrape_metrics",
                                  return_value=None), \
                mock.patch.object(paper_campaign, "_scrape_read_counters",
                                  side_effect=scrape), \
                mock.patch.object(paper_campaign, "_thread_cpu",
                                  side_effect=threads), \
                mock.patch.object(paper_campaign, "_coordinator_kernel_snapshot",
                                  side_effect=[kernel_before, kernel_after]), \
                mock.patch.object(paper_campaign, "_fabrics_controllers",
                                  return_value=set()), \
                mock.patch.object(paper_campaign, "_await_fabrics_release",
                                  return_value=(0.0, [])), \
                mock.patch.object(paper_campaign.os, "kill",
                                  side_effect=AssertionError(
                                      "run_phase must not signal the client")), \
                mock.patch.object(paper_campaign, "MARKER_POLL_SECONDS", 0.001), \
                mock.patch.object(paper_campaign, "SAMPLE_INTERVAL_SECONDS", 60):
            result = paper_campaign.run_phase(
                controller, job, paper, ["/bin/true"],
                Path(tmp) / "client.log", api,
                deadline=time.monotonic() + 5, db_label="tidehunter",
                diskstats_hosts=[0], read_fraction=1.0)
        self.assertIsNotNone(result["read_counters"])
        self.assertEqual(result["grant_hits"], 5)
        self.assertEqual(result["softirq_net_rx"], 70)
        self.assertEqual(result["softirq_block"], 4)
        self.assertEqual(result["softirq_tasklet"], 4)
        self.assertEqual(result["rdma_interrupts"], 30)
        self.assertEqual(result["system_cpu_user_ns"], 3_000_000_000)
        self.assertAlmostEqual(result["lane_cpu_seconds"], 0.3)
        self.assertAlmostEqual(result["thread_cpu_seconds"], 1.0)
        self.assertAlmostEqual(result["lane_cpu_share"], 0.3)
        self.assertIsNone(result["coordinator_kernel"]["reason"])
        # The process-start host snapshot is 1; the phase bracket's are 2 and 3.
        self.assertLess(events.index(("read", 1)),
                        events.index(("host-start", 2)))
        self.assertLess(events.index(("threads", 1)),
                        events.index(("host-start", 2)))
        self.assertLess(events.index(("read", 2)),
                        events.index(("host-start", 3)))
        self.assertLess(events.index(("threads", 2)),
                        events.index(("host-start", 3)))
        self.assertLess(events.index(("host-end", 2)),
                        events.index(("host-start", 3)))

    def test_brackets_device_counters_and_keeps_whole_process_fields(self):
        for backend, hosts in (("thdb", [-1]), ("dist", [0])):
            with self.subTest(backend=backend):
                data_line = "259 0 nvme0n1 0 0 {:d} 0 0 0 {:d} 0 0 0"
                snapshots = iter([
                    # process start
                    {"diskstats_nvme": [data_line.format(1000, 1000)],
                     "diskstats_data": [data_line.format(1000, 1000)],
                     "read_ahead_kb": 0, "meminfo": {"Cached": 100}},
                    # open complete / measured-loop start
                    {"diskstats_nvme": [data_line.format(1500, 1100)],
                     "diskstats_data": [data_line.format(1500, 1100)],
                     "read_ahead_kb": 0, "meminfo": {"Cached": 100}},
                    # RAW phase end / before close: a transient NVMe device
                    # appears beside the owner data device.
                    {"diskstats_nvme": [
                        data_line.format(2500, 1200),
                        "259 5 nvme2n1 86 0 4288 0 0 0 0 0 0 0"],
                     "diskstats_data": [data_line.format(2500, 1200)],
                     "read_ahead_kb": 0, "meminfo": {"Cached": 100}},
                    # process exit after close
                    {"diskstats_nvme": [data_line.format(2800, 1400)],
                     "diskstats_data": [data_line.format(2800, 1400)],
                     "read_ahead_kb": 0, "meminfo": {"Cached": 100}},
                ])
                controller = mock.MagicMock()
                controller.config = {}
                controller.request.side_effect = lambda *a, **k: next(snapshots)
                api = mock.MagicMock()
                api.environment.return_value = {}
                api.SafetyError = ValueError
                api.DeadlineError = TimeoutError
                paper = {"client_backend": backend, "device_read_evidence": True,
                         "value_size": 4096}
                read_before = {
                    "grant_hits": 10.0, "grant_misses": 3.0,
                    "grant_evictions": 1.0,
                    "write_inline_fallback_queue_nonempty": 2.0,
                    "submit_samples": 100.0, "submit_seconds": 1.0,
                    "read_enters": 5.0,
                }
                read_after = {key: value + 5.0
                              for key, value in read_before.items()}
                # No pause in this synthetic log: the before snapshot still
                # triggers on the open-complete marker and records its times.
                job = {"case_id": "case", "selection": "fair_device_ra_"
                       + ("dist" if backend == "dist" else "native"),
                       "backend": "tidehunter_nvme_rdma" if backend == "dist"
                       else "native"}
                fake = self.FakePopen

                def make_popen(argv, **kwargs):
                    return fake(backend, kwargs["stdout"])

                with tempfile.TemporaryDirectory() as tmp, \
                        mock.patch.object(paper_campaign.subprocess, "Popen",
                                          side_effect=make_popen), \
                        mock.patch.object(paper_campaign, "_scrape_metrics",
                                          return_value=None), \
                        mock.patch.object(paper_campaign, "_scrape_read_counters",
                                          side_effect=[read_before, read_after]), \
                        mock.patch.object(paper_campaign, "_fabrics_controllers",
                                          return_value=set()), \
                        mock.patch.object(paper_campaign, "_await_fabrics_release",
                                          return_value=(0.0, [])), \
                        mock.patch.object(paper_campaign.os, "kill",
                                          side_effect=AssertionError(
                                              "run_phase must not signal the client")), \
                        mock.patch.object(paper_campaign, "MARKER_POLL_SECONDS", 0.001), \
                        mock.patch.object(paper_campaign, "SAMPLE_INTERVAL_SECONDS", 0.01):
                    result = paper_campaign.run_phase(
                        controller, job, paper, ["/bin/true"],
                        Path(tmp) / "client.log", api,
                        deadline=time.monotonic() + 5, db_label="tidehunter",
                        diskstats_hosts=hosts, read_fraction=1.0)
                self.assertEqual(result["device_read_bytes"], 512000)
                self.assertEqual(result["device_write_bytes"], 51200)
                self.assertEqual(result["device_recovery_read_bytes"], 256000)
                self.assertEqual(result["device_recovery_read_ops"], 0)
                self.assertEqual(result["device_process_read_bytes"], 921600)
                self.assertEqual(result["device_process_write_bytes"], 204800)
                host_key = str(hosts[0])
                self.assertEqual(result["device_counters"]["before"][host_key][0]
                                 ["read_sectors"], 1500)
                self.assertEqual(result["device_counters"]["after"][host_key][0]
                                 ["read_sectors"], 2500)
                self.assertEqual(result["device_process_counters"]["before"]
                                 [host_key][0]["read_sectors"], 1000)
                self.assertEqual(result["device_process_counters"]["after"]
                                 [host_key][0]["read_sectors"], 2800)
                self.assertEqual(result["process_disk_read_bytes"],
                                 {host_key: 921600})
                self.assertEqual(result["value_bytes_expected"], 400 * 4096)
                self.assertAlmostEqual(result["owner_hit_ratio"],
                                       1.0 - 512000 / (400 * 4096))
                self.assertEqual(result["grant_hits"], 5)
                self.assertEqual(result["grant_misses"], 5)
                self.assertEqual(result["write_inline_fallbacks"], 5)
                self.assertEqual(result["submit_ns"], 5_000_000_000)
                self.assertEqual(result["read_enters"], 5)
                self.assertIn("before", result["read_counters"])
                self.assertIn("after", result["read_counters"])
                self.assertEqual(result["read_ahead_kb"], 0)
                appeared = result["device_counter_changes"]["phase"]["appeared"]
                self.assertEqual(
                    [(entry["owner_index"], entry["major"], entry["minor"],
                      entry.get("device"), entry.get("data_device"))
                     for entry in appeared],
                    [(hosts[0], 259, 5, "nvme2n1", False)])
                before_times = result["device_before_snapshot_seconds"]
                after_times = result["device_after_snapshot_seconds"]
                self.assertLessEqual(before_times["started"],
                                     before_times["finished"])
                self.assertLessEqual(after_times["started"],
                                     after_times["finished"])
                self.assertLessEqual(before_times["started"],
                                     after_times["started"])

    def test_device_evidence_jobs_pause_after_open_before_the_loop(self):
        workloads = paper_campaign.parallel_readahead_workloads()
        job = paper_campaign.parallel_job(
            "fair_device_ra_dist", "dist", backend="tidehunter_nvme_rdma",
            value_size=3924, client_backend="dist", group="DRAD",
            label="paper-device-ra-dist-3924", workloads=workloads,
            fill_rate=100_000, device_read_evidence=True)
        self.assertEqual(job["paper"]["pause_between_phases_seconds"], 3)
        workload = workloads[0]
        argv = paper_campaign._client_argv(
            "/bin/paper-benchmark", job["paper"], workload, db_path="/d",
            config_document="/d/paper-config.json",
            mixed=paper_campaign._mixed_arguments(job["paper"], workload))
        self.assertEqual(argv[argv.index("--pause-between-phases-secs") + 1], "3")
        plain = paper_campaign.parallel_job(
            "fair_device_ra_native", "native", backend="native",
            value_size=3924, client_backend="thdb", group="DRAN",
            label="paper-device-ra-native-3924", workloads=workloads,
            fill_rate=265_251)
        self.assertNotIn("pause_between_phases_seconds", plain["paper"])

    def test_owner_hit_ratio_uses_keys_times_read_fraction_not_ops(self):
        snapshots = iter([
            {"diskstats_nvme": ["259 0 nvme0n1 0 0 100 0 0 0 0 0 0 0"]},
            {"diskstats_nvme": ["259 0 nvme0n1 0 0 100 0 0 0 0 0 0 0"]},
            {"diskstats_nvme": ["259 0 nvme0n1 0 0 600 0 0 0 0 0 0 0"]},
            {"diskstats_nvme": ["259 0 nvme0n1 0 0 600 0 0 0 0 0 0 0"]},
        ])
        controller = mock.MagicMock()
        controller.config = {}
        controller.request.side_effect = lambda *a, **k: next(snapshots)
        api = mock.MagicMock()
        api.environment.return_value = {}
        api.SafetyError = ValueError
        api.DeadlineError = TimeoutError
        paper = {"client_backend": "thdb", "device_read_evidence": True,
                 "value_size": 4096}
        job = {"case_id": "case", "selection": "fair_device_ra_native"}

        def make_popen(argv, **kwargs):
            return RunPhaseBracketTest.FakePopen("thdb", kwargs["stdout"])

        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(paper_campaign.subprocess, "Popen",
                                  side_effect=make_popen), \
                mock.patch.object(paper_campaign, "_scrape_metrics",
                                  return_value=None), \
                mock.patch.object(paper_campaign, "_fabrics_controllers",
                                  return_value=set()), \
                mock.patch.object(paper_campaign, "_await_fabrics_release",
                                  return_value=(0.0, [])), \
                mock.patch.object(paper_campaign.os, "kill",
                                  side_effect=AssertionError(
                                      "run_phase must not signal the client")), \
                mock.patch.object(paper_campaign, "MARKER_POLL_SECONDS", 0.001), \
                mock.patch.object(paper_campaign, "SAMPLE_INTERVAL_SECONDS", 0.01):
            result = paper_campaign.run_phase(
                controller, job, paper, ["/bin/true"],
                Path(tmp) / "client.log", api,
                deadline=time.monotonic() + 5, db_label="tidehunter",
                diskstats_hosts=[-1], read_fraction=0.5)
        # raw ops=100 calls, keys=400; read keys = 400 x 0.5 = 200.
        self.assertEqual(result["device_read_bytes"], (600 - 100) * 512)
        self.assertEqual(result["value_bytes_expected"], 400 * 0.5 * 4096)
        self.assertAlmostEqual(result["owner_hit_ratio"],
                               1.0 - (600 - 100) * 512 / (400 * 0.5 * 4096))
        if actual := result["owner_hit_ratio"]:
            self.assertNotAlmostEqual(actual, max(0.0, 1.0 - (600 - 100) * 512
                                                 / (100 * 0.5 * 4096)))


class DeviceReportTest(unittest.TestCase):
    """Device-tier read qualification and write bytes come from device counters."""

    def rows(self, phase, backend="tidehunter_nvme_rdma"):
        return paper_campaign._paper_phase_rows(
            {"fill": {}, "phases": [phase]},
            {"machine_type": "z4m-highmem-16",
             "owner_hosts": 5 if backend != "native" else 0},
            {"case_id": "case", "backend": backend, "value_size": 4096})

    def test_read_row_reports_device_reads_and_qualifies(self):
        phase = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 1000},
            "device_read_ops": 950, "device_read_bytes": 950 * 4096,
            "device_write_ops": 2, "device_write_bytes": 8192,
            "owner_cache_residency_bytes": 4096,
            "workload": {"name": "read-c16", "kind": "read", "callers": 16}}
        row = self.rows(phase)[0]
        self.assertAlmostEqual(row["device_read_ops_per_call"], 0.95)
        self.assertEqual(row["device_read_qualification"], "qualified")
        self.assertIsNone(row["device_read_qualification_reason"])
        self.assertEqual(row["device_write_bytes"], 8192)
        self.assertEqual(row["device_write_ops"], 2)
        self.assertIsNone(row["device_write_bytes_per_call"])
        self.assertEqual(row["page_cache_residency_bytes"], 4096)
        self.assertIn("device_read_ops_per_call", paper_campaign.PARALLEL_REPORT_COLUMNS)
        self.assertIn("page_cache_residency_bytes", paper_campaign.PARALLEL_REPORT_COLUMNS)

    def test_low_device_read_ratio_is_unqualified_with_a_reason(self):
        phase = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 1000},
            "device_read_ops": 800, "device_read_bytes": 800 * 4096,
            "device_write_bytes": 0,
            "workload": {"name": "read-c4", "kind": "read", "callers": 4}}
        row = self.rows(phase)[0]
        self.assertAlmostEqual(row["device_read_ops_per_call"], 0.8)
        self.assertEqual(row["device_read_qualification"], "unqualified")
        self.assertEqual(row["device_read_qualification_reason"],
                         "cold_read_ratio_below_threshold")

    def test_mix_row_reports_reads_and_write_bytes(self):
        phase = {
            "ops_per_second": 50.0, "read_fraction": 0.5,
            "raw_phase": {"ops": 1000},
            "device_read_ops": 480, "device_read_bytes": 480 * 4096,
            "device_write_ops": 250, "device_write_bytes": 4096 * 300,
            "workload": {"name": "mix50-c8", "kind": "mix50", "callers": 8,
                         "read_percentage": 50}}
        row = self.rows(phase)[0]
        self.assertAlmostEqual(row["device_read_ops_per_call"], 0.96)
        self.assertEqual(row["device_read_qualification"], "qualified")
        self.assertEqual(row["device_write_bytes"], 4096 * 300)
        self.assertAlmostEqual(row["device_write_bytes_per_call"],
                               (4096 * 300) / 500)

    def test_missing_counters_are_unqualified_and_write_rows_not_applicable(self):
        missing = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 100},
            "device_read_ops": None, "device_write_bytes": None,
            "workload": {"name": "read-c1", "kind": "read", "callers": 1}}
        row = self.rows(missing)[0]
        self.assertIsNone(row["device_read_ops_per_call"])
        self.assertEqual(row["device_read_qualification"], "unqualified")
        self.assertEqual(row["device_read_qualification_reason"],
                         "device_read_counters_unavailable")
        write = {
            "ops_per_second": 10.0, "read_fraction": 0.0,
            "raw_phase": {"ops": 100},
            "device_write_ops": 90, "device_write_bytes": 4096 * 90,
            "workload": {"name": "write", "kind": "write", "callers": 8,
                         "read_percentage": 0}}
        row = self.rows(write)[0]
        self.assertEqual(row["device_read_qualification"], "not_applicable")
        self.assertEqual(row["device_read_qualification_reason"],
                         "no_read_operations")
        self.assertEqual(row["device_write_bytes"], 4096 * 90)
        self.assertAlmostEqual(row["device_write_bytes_per_call"],
                               (4096 * 90) / 100)

    def test_device_counter_totals_match_hosts_and_devices(self):
        before = {"0": [{"owner_index": 0, "major": 259, "minor": 0,
                         "read_ops": 10, "read_sectors": 100,
                         "write_ops": 5, "write_sectors": 50}],
                  "1": [{"owner_index": 1, "major": 259, "minor": 1,
                         "read_ops": 20, "read_sectors": 200,
                         "write_ops": 7, "write_sectors": 70}]}
        after = {"0": [{"owner_index": 0, "major": 259, "minor": 0,
                        "read_ops": 15, "read_sectors": 150,
                        "write_ops": 8, "write_sectors": 80}],
                 "1": [{"owner_index": 1, "major": 259, "minor": 1,
                        "read_ops": 24, "read_sectors": 240,
                        "write_ops": 9, "write_sectors": 90}]}
        totals = paper_campaign._device_counter_totals(before, after)
        self.assertEqual(totals, {"read_ops": 9, "read_sectors": 90,
                                  "write_ops": 5, "write_sectors": 50})
        changed = {"0": after["0"],
                   "1": [{**after["1"][0], "minor": 2}]}
        self.assertIsNone(paper_campaign._device_counter_totals(before, changed))
        totals, changes = paper_campaign._device_counter_delta(before, changed)
        self.assertIsNone(totals)
        self.assertEqual(changes["vanished"][0]["minor"], 1)
        self.assertEqual(changes["appeared"][0]["minor"], 2)
        self.assertIn("no common owner data device", changes["reason"])
        snapshots = {0: {"diskstats_nvme": [
            "259 0 nvme0n1 11 0 22 300 33 0 44 500 600 700"]}}
        rows = paper_campaign._host_device_counters(snapshots, [0])
        self.assertEqual(rows["0"][0]["read_ops"], 11)
        self.assertEqual(rows["0"][0]["write_sectors"], 44)

    def test_device_rows_mark_owner_data_device(self):
        snapshot = {
            "diskstats_nvme": [
                "259 3 nvme0n1 11 0 22 0 33 0 44 0",
                "259 5 nvme2n1 86 0 4288 0 0 0 0 0"],
            "diskstats_data": ["259 3 nvme0n1 11 0 22 0 33 0 44 0"]}
        rows = paper_campaign._nvme_device_rows(snapshot)
        self.assertEqual(
            [(row["device"], row["data_device"]) for row in rows],
            [("nvme0n1", True), ("nvme2n1", False)])

    def test_appeared_device_is_recorded_and_excluded_from_totals(self):
        before = {"0": [{"owner_index": 0, "major": 259, "minor": 3,
                         "read_ops": 10, "read_sectors": 100,
                         "write_ops": 1, "write_sectors": 10}]}
        after = {"0": [
            {"owner_index": 0, "major": 259, "minor": 3,
             "read_ops": 1010, "read_sectors": 10100,
             "write_ops": 3, "write_sectors": 30},
            {"owner_index": 0, "major": 259, "minor": 5,
             "read_ops": 86, "read_sectors": 4288,
             "write_ops": 0, "write_sectors": 0}]}
        totals, changes = paper_campaign._device_counter_delta(before, after)
        self.assertEqual(totals, {"read_ops": 1000, "read_sectors": 10000,
                                  "write_ops": 2, "write_sectors": 20})
        self.assertEqual(paper_campaign._device_counter_totals(before, after),
                         totals)
        self.assertEqual(changes, {
            "appeared": [{"owner_index": 0, "major": 259, "minor": 5}],
            "vanished": [], "reason": None})
        # Marked snapshots exclude a common non-data device from totals too.
        marked = {"0": [
            {"owner_index": 0, "major": 259, "minor": 3, "data_device": True,
             "read_ops": 0, "read_sectors": 0, "write_ops": 0, "write_sectors": 0},
            {"owner_index": 0, "major": 259, "minor": 5, "data_device": False,
             "read_ops": 0, "read_sectors": 0, "write_ops": 0, "write_sectors": 0}]}
        marked_after = {"0": [
            {"owner_index": 0, "major": 259, "minor": 3, "data_device": True,
             "read_ops": 5, "read_sectors": 50, "write_ops": 0, "write_sectors": 0},
            {"owner_index": 0, "major": 259, "minor": 5, "data_device": False,
             "read_ops": 7, "read_sectors": 70, "write_ops": 0, "write_sectors": 0}]}
        totals, changes = paper_campaign._device_counter_delta(
            marked, marked_after)
        self.assertEqual(totals["read_ops"], 5)
        self.assertEqual(totals["read_sectors"], 50)
        self.assertEqual(changes["appeared"], [])
        self.assertEqual(changes["vanished"], [])

    def test_report_rederives_null_counters_from_stored_snapshots(self):
        phase = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 1000, "keys": 400},
            "device_read_ops": None, "device_read_bytes": None,
            "device_counters": {
                "before": {"0": [{"owner_index": 0, "major": 259, "minor": 3,
                                  "read_ops": 10, "read_sectors": 100,
                                  "write_ops": 0, "write_sectors": 0}]},
                "after": {"0": [
                    {"owner_index": 0, "major": 259, "minor": 3,
                     "read_ops": 1010, "read_sectors": 10100,
                     "write_ops": 0, "write_sectors": 0},
                    {"owner_index": 0, "major": 259, "minor": 5,
                     "read_ops": 86, "read_sectors": 4288,
                     "write_ops": 0, "write_sectors": 0}]}},
            "workload": {"name": "read-batch-k4-c16", "kind": "read",
                         "callers": 16}}
        spec = {"machine_type": "z4m-highmem-16", "owner_hosts": 5}
        job = {"case_id": "case", "case_kind": "paper_case",
               "backend": "tidehunter_nvme_rdma", "value_size": 1024,
               "frame_packing": "pack"}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "matrix.json").write_text(json.dumps(
                {"spec": spec, "jobs": [job]}))
            case = root / "cases" / "case"
            case.mkdir(parents=True)
            (case / "receipt.json").write_text(json.dumps(
                {"status": "completed"}))
            (case / "paper_result.json").write_text(json.dumps(
                {"fill": {"ops_per_second": 123.0}, "phases": [phase]}))
            document = paper_campaign.report(root)
        self.assertTrue(document["complete"])
        row = document["rows"][0]
        self.assertEqual(row["device_read_bytes"], 10000 * 512)
        self.assertAlmostEqual(row["device_read_ops_per_key"], 1000 / 400)
        self.assertAlmostEqual(row["device_read_bytes_per_key"],
                               10000 * 512 / 400)
        self.assertEqual(row["device_read_qualification"], "qualified")
        self.assertEqual(
            row["device_counter_changes"]["phase"]["appeared"],
            [{"owner_index": 0, "major": 259, "minor": 5}])

    def test_row_carries_the_case_frame_packing(self):
        phase = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 1000},
            "device_read_ops": 950, "device_read_bytes": 950 * 4096,
            "workload": {"name": "read-c16", "kind": "read", "callers": 16}}
        for packing, expected in ((None, "off"), ("pack", "pack"),
                                  ("off", "off")):
            job = {"case_id": "case", "backend": "native", "value_size": 4096}
            if packing is not None:
                job["frame_packing"] = packing
            row = paper_campaign._paper_phase_rows(
                {"fill": {}, "phases": [phase]},
                {"machine_type": "z4m-highmem-16", "owner_hosts": 0},
                job)[0]
            self.assertEqual(row["frame_packing"], expected)
        self.assertIn("frame_packing", paper_campaign.PARALLEL_REPORT_COLUMNS)

    def test_row_carries_data_device_read_ahead_evidence(self):
        before = {0: {"read_ahead_kb": 0}, 1: {"read_ahead_kb": 0}}
        after = {0: {"read_ahead_kb": 0}, 1: {"read_ahead_kb": 0}}
        values = paper_campaign._host_read_ahead(before, after, [0, 1])
        self.assertEqual(values, {"0": 0, "1": 0})
        self.assertEqual(paper_campaign._uniform_read_ahead(values), 0)
        self.assertIsNone(paper_campaign._uniform_read_ahead(
            paper_campaign._host_read_ahead(before, {0: {"read_ahead_kb": 0},
                                                    1: {"read_ahead_kb": 128}}, [0, 1])))
        self.assertIsNone(paper_campaign._uniform_read_ahead(
            paper_campaign._host_read_ahead({0: {"read_ahead_kb": 0}},
                                            {0: {"read_ahead_kb": 0}}, [0, 1])))
        phase = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 1000}, "read_ahead_kb": 0,
            "read_ahead_kb_by_host": {"0": 0, "1": 0},
            "device_read_ops": 950, "device_read_bytes": 950 * 4096,
            "workload": {"name": "read-c16", "kind": "read", "callers": 16}}
        row = self.rows(phase)[0]
        self.assertEqual(row["read_ahead_kb"], 0)
        self.assertEqual(row["read_ahead_kb_by_host"], {"0": 0, "1": 0})
        self.assertIn("read_ahead_kb", paper_campaign.PARALLEL_REPORT_COLUMNS)

    def test_row_carries_batch_sizes_keys_rate_and_window_occupancy(self):
        phase = {
            "ops_per_second": 500.0, "calls_per_second": 500.0,
            "keys_per_second": 8000.0, "read_fraction": 0.5,
            "raw_phase": {"ops": 1000}, "write_batch_size": 16,
            "read_batch_size": 4, "read_strategy": "distributed_get_many",
            "mean_latency_micros": 123.4,
            "latency_micros": {"p50": 100, "p99": 120, "p99.9": 130},
            "leased_write_window": 1, "leased_window_bound": 1,
            "leased_window_frames_mean": 12.5, "leased_window_frames_max": 16,
            "leased_window_samples": 4,
            "device_read_ops": 480, "device_read_bytes": 480 * 4096,
            "workload": {"name": "write-window-k16-c16", "kind": "write",
                         "callers": 16}}
        row = self.rows(phase)[0]
        self.assertEqual(row["write_batch_size"], 16)
        self.assertEqual(row["read_batch_size"], 4)
        self.assertEqual(row["calls_per_second"], 500.0)
        self.assertEqual(row["keys_per_second"], 8000.0)
        self.assertEqual(row["read_strategy"], "distributed_get_many")
        self.assertEqual(row["leased_write_window"], 1)
        self.assertEqual(row["leased_window_frames_mean"], 12.5)
        self.assertEqual(row["leased_window_frames_max"], 16)
        self.assertEqual(row["leased_window_samples"], 4)
        for column in ("write_batch_size", "read_batch_size", "keys_per_second",
                       "leased_window_frames_mean", "leased_window_frames_max"):
            self.assertIn(column, paper_campaign.PARALLEL_REPORT_COLUMNS)

    def test_batch_rows_report_device_ops_and_bytes_per_key_as_well_as_per_call(self):
        read = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 100, "keys": 400},
            "device_read_ops": 400, "device_read_bytes": 400 * 4096,
            "workload": {"name": "read-batch-k4-c16", "kind": "read",
                         "callers": 16}}
        row = self.rows(read)[0]
        self.assertAlmostEqual(row["device_read_ops_per_call"], 4.0)
        self.assertAlmostEqual(row["device_read_ops_per_key"], 1.0)
        self.assertAlmostEqual(row["device_read_bytes_per_call"], 4 * 4096)
        self.assertAlmostEqual(row["device_read_bytes_per_key"], 4096)
        for column in ("device_read_ops_per_key", "device_read_bytes_per_key",
                       "device_write_bytes_per_key"):
            self.assertIn(column, paper_campaign.PARALLEL_REPORT_COLUMNS)

    def test_write_batch_rows_report_device_bytes_per_key(self):
        write = {
            "ops_per_second": 100.0, "read_fraction": 0.0,
            "raw_phase": {"ops": 100, "keys": 1600},
            "device_write_ops": 1600, "device_write_bytes": 1600 * 4096,
            "workload": {"name": "write-batch-k16-c16", "kind": "write",
                         "callers": 16}}
        row = self.rows(write)[0]
        self.assertAlmostEqual(row["device_write_bytes_per_call"], 16 * 4096)
        self.assertAlmostEqual(row["device_write_bytes_per_key"], 4096)
        self.assertIsNone(row["device_read_ops_per_key"])
        self.assertIsNone(row["device_read_bytes_per_key"])

    def test_mixed_row_per_key_uses_the_read_key_share(self):
        phase = {
            "ops_per_second": 100.0, "read_fraction": 0.5,
            "raw_phase": {"ops": 1000, "keys": 1000},
            "device_read_ops": 480, "device_read_bytes": 480 * 4096,
            "device_write_ops": 500, "device_write_bytes": 500 * 4096,
            "workload": {"name": "mix50-c16", "kind": "mix50", "callers": 16,
                         "read_percentage": 50}}
        row = self.rows(phase)[0]
        self.assertAlmostEqual(row["device_read_ops_per_call"], 0.96)
        self.assertAlmostEqual(row["device_read_ops_per_key"], 0.96)
        self.assertAlmostEqual(row["device_read_bytes_per_key"],
                               480 * 4096 / 500)
        self.assertAlmostEqual(row["device_write_bytes_per_key"], 4096)


class PerPhaseReadCounterTest(unittest.TestCase):
    def test_parse_raw_reads_write_stall_counters(self):
        raw = paper_campaign._parse_raw(
            "[1] RAW phase=mixed ops=10 elapsed_ns=1000000 keys=10 "
            "leased_packed_page_deferrals=3 "
            "leased_packed_page_deferral_ns=1200 "
            "leased_packed_page_overlap_waits=2 "
            "leased_packed_page_overlap_wait_ns=800 "
            "read_inline_fallback_drain=4 read_inline_fallback_busy=2 "
            "read_inline_fallback_ring=1 read_inline_fallback_grant=5 "
            "read_inline_fallback_credit=3 read_inline_fallback_paused=1 "
            "read_inline_fallback_coalesced=7 read_inline_fallbacks=23 "
            "leased_write_ns=5000 leased_write_samples=4\n")
        self.assertEqual(raw["leased_packed_page_deferrals"], 3)
        self.assertEqual(raw["leased_packed_page_deferral_ns"], 1200)
        self.assertEqual(raw["leased_packed_page_overlap_waits"], 2)
        self.assertEqual(raw["leased_packed_page_overlap_wait_ns"], 800)
        self.assertEqual(raw["read_inline_fallback_drain"], 4)
        self.assertEqual(raw["read_inline_fallback_coalesced"], 7)
        self.assertEqual(raw["read_inline_fallbacks"], 23)
        self.assertEqual(raw["leased_write_ns"], 5000)
        self.assertEqual(raw["leased_write_samples"], 4)

    def test_parse_raw_reads_inline_reap_counters(self):
        raw = paper_campaign._parse_raw(
            "[1] RAW phase=mixed ops=10 elapsed_ns=1000000 keys=10 "
            "live_inline_reap_contentions=11 live_inline_reap_handoffs=3\n")
        self.assertEqual(raw["live_inline_reap_contentions"], 11)
        self.assertEqual(raw["live_inline_reap_handoffs"], 3)

    def test_coordinator_kernel_snapshot_parses_and_brackets_deltas(self):
        softirqs = (
            "          CPU0       CPU1\n"
            "TIMER:        1          2\n"
            "BLOCK:       10         20\n"
            "NET_RX:      30         40\n"
            "TASKLET:      5          7\n")
        self.assertEqual(
            paper_campaign._parse_softirqs(softirqs),
            {"softirq_block": 30, "softirq_net_rx": 70,
             "softirq_tasklet": 12})
        interrupts = (
            "           CPU0       CPU1\n"
            " 128:  1  2  IR-PCI-MSIX-0000:3b:00.0  0-edge  irdma0-AEQ\n"
            " 129:  3  4  IR-PCI-MSIX-0000:3b:00.0  1-edge  irdma0-CEQ0\n"
            " 130:  5  6  IR-PCI-MSIX-0000:3b:00.0  2-edge  irdma0-AEQCEQ1\n"
            " 131:  9  9  IR-PCI-MSIX-0000:3b:00.0  3-edge  ice-ceq0\n"
            " 132:  7  8  IR-PCI-MSIX-0000:3b:00.0  4-edge  irdma-0000:3b:00.0-CEQ-0\n"
            " 133:  2  1  IR-PCI-MSIX-0000:3b:00.0  5-edge  irdma-0000:3b:00.0-AEQCEQ-0\n"
            " 134:  4  3  IR-PCI-MSIX-0000:3b:00.0  6-edge  CEQ\n")
        self.assertEqual(paper_campaign._parse_rdma_interrupts(interrupts), 43)
        stat = (
            "cpu  100 5 20 1000 0 3 7 0 0 0\n"
            "cpu0 50 2 10 500 0 1 3 0 0 0\n")
        self.assertEqual(
            paper_campaign._parse_proc_stat_cpu(stat),
            {"user": 100, "nice": 5, "system": 20, "idle": 1000,
             "iowait": 0, "irq": 3, "softirq": 7})
        before = {
            "softirqs": {"softirq_net_rx": 70, "softirq_block": 30,
                         "softirq_tasklet": 12},
            "rdma_interrupts": 10,
            "cpu_ticks": {"user": 100, "system": 20, "softirq": 7}}
        after = {
            "softirqs": {"softirq_net_rx": 140, "softirq_block": 34,
                         "softirq_tasklet": 16},
            "rdma_interrupts": 40,
            "cpu_ticks": {"user": 150, "system": 30, "softirq": 17}}
        deltas, info = paper_campaign._coordinator_kernel_deltas(
            before, after, 100)
        self.assertIsNone(info["reason"])
        self.assertEqual(deltas["softirq_net_rx"], 70)
        self.assertEqual(deltas["softirq_block"], 4)
        self.assertEqual(deltas["softirq_tasklet"], 4)
        self.assertEqual(deltas["rdma_interrupts"], 30)
        self.assertEqual(deltas["system_cpu_user_ns"], 500_000_000)
        self.assertEqual(deltas["system_cpu_sys_ns"], 100_000_000)
        self.assertEqual(deltas["system_cpu_softirq_ns"], 100_000_000)
        missing, info = paper_campaign._coordinator_kernel_deltas(
            None, after, 100)
        self.assertTrue(all(value is None for value in missing.values()))
        self.assertEqual(info["reason"],
                         "coordinator kernel snapshots unavailable")

    def test_device_snapshot_bracket_flags_delay_and_fallback(self):
        delay, valid = paper_campaign._device_snapshot_bracket(
            {"requested": 1.0, "started": 1.01, "finished": 2.0,
             "marker_observed": True}, max_delay=0.05)
        self.assertAlmostEqual(delay, 0.01)
        self.assertTrue(valid)
        delay, valid = paper_campaign._device_snapshot_bracket(
            {"requested": 1.0, "started": 1.20, "finished": 2.0,
             "marker_observed": True}, max_delay=0.05)
        self.assertAlmostEqual(delay, 0.20)
        self.assertFalse(valid)
        self.assertEqual(
            paper_campaign._device_snapshot_bracket({"marker_observed": False}),
            (None, False))

    def test_scrape_read_counters_and_deltas_use_live_metric_names(self):
        body = "\n".join([
            "tidehunter_nvmeof_live_grant_hits_total 10",
            "tidehunter_nvmeof_live_grant_misses_total 4",
            "tidehunter_nvmeof_live_grant_evictions_total 2",
            "tidehunter_nvmeof_live_inline_fallback_queue_nonempty_total 1",
            "tidehunter_nvmeof_live_inline_fallback_actor_draining_total 2",
            "tidehunter_nvmeof_live_inline_fallback_lock_busy_total 3",
            "tidehunter_nvmeof_live_inline_fallback_not_frontier_total 4",
            "tidehunter_nvmeof_live_lane_inflight_samples_total 100",
            "tidehunter_nvmeof_live_submit_samples_total 500",
            "tidehunter_nvmeof_live_submit_seconds_total 1.0",
            "tidehunter_nvmeof_live_read_enters_total 20",
            "tidehunter_nvmeof_live_read_io_samples_total 30",
            "tidehunter_nvmeof_live_read_io_seconds_total 2.5",
            "tidehunter_nvmeof_live_lane_inflight_requests_max 9",
        ])
        response = mock.MagicMock()
        response.read.return_value = body.encode()
        response.__enter__.return_value = response
        with mock.patch.object(paper_campaign.urllib.request, "urlopen",
                               return_value=response):
            before = paper_campaign._scrape_read_counters()
        self.assertEqual(before["grant_hits"], 10.0)
        self.assertEqual(before["write_inline_fallback_not_frontier"], 4.0)
        self.assertEqual(before["submit_seconds"], 1.0)
        self.assertNotIn("lane_inflight_requests_max", before)
        after = dict(before)
        for key in list(after):
            after[key] += 5
        deltas, info = paper_campaign._read_counter_deltas(before, after)
        self.assertIsNone(info["reason"])
        self.assertEqual(deltas["grant_hits"], 5)
        self.assertEqual(deltas["write_inline_fallbacks"], 20)
        self.assertEqual(deltas["write_inline_fallback_queue_nonempty"], 5)
        self.assertEqual(deltas["submit_ns"], 5_000_000_000)
        self.assertEqual(deltas["read_io_ns"], 5_000_000_000)
        self.assertEqual(deltas["submit_samples"], 5)

    def test_thread_cpu_delta_reports_lane_share(self):
        before = [
            {"tid": 1, "name": "wal-live-read-0", "utime": 10, "stime": 5},
            {"tid": 2, "name": "paper-benchmark", "utime": 20, "stime": 10},
        ]
        after = [
            {"tid": 1, "name": "wal-live-read-0", "utime": 40, "stime": 5},
            {"tid": 2, "name": "paper-benchmark", "utime": 70, "stime": 10},
        ]
        lane, share, total = paper_campaign._thread_cpu_delta(
            before, after, 100)
        self.assertAlmostEqual(lane, 0.3)
        self.assertAlmostEqual(total, 0.8)
        self.assertAlmostEqual(share, 0.3 / 0.8)

    def test_phase_row_carries_read_and_write_stall_fields(self):
        phase = {
            "ops_per_second": 100.0, "read_fraction": 1.0,
            "raw_phase": {"ops": 10, "keys": 10},
            "workload": {"name": "read-c16-post", "kind": "read",
                         "callers": 16},
            "grant_hits": 9, "grant_misses": 2, "grant_evictions": 1,
            "write_inline_fallbacks": 4,
            "write_inline_fallback_queue_nonempty": 4,
            "write_inline_fallback_actor_draining": 0,
            "write_inline_fallback_lock_busy": 0,
            "write_inline_fallback_not_frontier": 0,
            "lane_cpu_share": 0.25, "lane_cpu_seconds": 0.5,
            "submit_samples": 7, "submit_ns": 1234, "read_enters": 3,
            "leased_packed_page_deferrals": 6,
            "leased_packed_page_deferral_ns": 700,
            "leased_packed_page_overlap_waits": 5,
            "leased_packed_page_overlap_wait_ns": 600,
            "leased_write_ns": 9000, "leased_write_samples": 8,
            "read_inline_fallbacks": 6,
            "read_inline_fallback_drain": 2,
            "read_inline_fallback_busy": 1,
            "read_inline_fallback_ring": 1,
            "read_inline_fallback_grant": 2,
            "read_inline_fallback_credit": 0,
            "read_inline_fallback_paused": 0,
            "read_inline_fallback_coalesced": 0,
            "live_inline_reap_contentions": 13,
            "live_inline_reap_handoffs": 4,
            "softirq_net_rx": 70, "softirq_block": 4, "softirq_tasklet": 4,
            "rdma_interrupts": 30,
            "system_cpu_user_ns": 500_000_000,
            "system_cpu_sys_ns": 100_000_000,
            "system_cpu_softirq_ns": 100_000_000,
            "device_snapshot_bracket_valid": False,
            "device_snapshot_after_delay_seconds": 0.2,
        }
        row = paper_campaign._paper_phase_rows(
            {"fill": {}, "phases": [phase]},
            {"machine_type": "z4m-highmem-16", "owner_hosts": 5},
            {"case_id": "case", "backend": "tidehunter_nvme_rdma",
             "value_size": 4096})[0]
        self.assertEqual(row["grant_hits"], 9)
        self.assertEqual(row["write_inline_fallback_queue_nonempty"], 4)
        self.assertEqual(row["write_inline_fallbacks"], 4)
        self.assertEqual(row["lane_cpu_share"], 0.25)
        self.assertEqual(row["submit_samples"], 7)
        self.assertEqual(row["leased_packed_page_deferral_ns"], 700)
        self.assertEqual(row["leased_write_ns"], 9000)
        self.assertEqual(row["leased_write_samples"], 8)
        self.assertEqual(row["read_inline_fallback_grant"], 2)
        self.assertEqual(row["read_inline_fallbacks"], 6)
        self.assertEqual(row["live_inline_reap_contentions"], 13)
        self.assertEqual(row["live_inline_reap_handoffs"], 4)
        self.assertEqual(row["softirq_net_rx"], 70)
        self.assertEqual(row["rdma_interrupts"], 30)
        self.assertEqual(row["system_cpu_softirq_ns"], 100_000_000)
        self.assertIs(row["device_snapshot_bracket_valid"], False)
        self.assertEqual(row["device_snapshot_after_delay_seconds"], 0.2)
        for column in ("grant_hits", "grant_misses", "grant_evictions",
                       "write_inline_fallbacks", "lane_cpu_share",
                       "submit_samples", "leased_packed_page_deferrals",
                       "read_inline_fallbacks", "read_inline_fallback_grant",
                       "leased_write_ns", "leased_write_samples",
                       "live_inline_reap_contentions",
                       "live_inline_reap_handoffs", "softirq_net_rx",
                       "softirq_block", "softirq_tasklet", "rdma_interrupts",
                       "system_cpu_user_ns", "system_cpu_sys_ns",
                       "system_cpu_softirq_ns",
                       "device_snapshot_bracket_valid",
                       "device_snapshot_after_delay_seconds"):
            self.assertIn(column, paper_campaign.PARALLEL_REPORT_COLUMNS)

    def test_device_workloads_add_post_read_and_fresh_batched_option(self):
        names = [w["name"] for w in paper_campaign.parallel_device_workloads()]
        self.assertIn("read-c16-post", names)
        self.assertLess(names.index("write-batch-k16-c1"),
                        names.index("read-c16-post"))
        self.assertLess(names.index("read-c16-post"),
                        names.index("read-batch-k4-c16"))
        fresh = paper_campaign.parallel_device_workloads(
            post_write_read=False, fresh_batched_reads=True)
        self.assertEqual([w["name"] for w in fresh[:4]], [
            "read-batch-k4-c16", "read-batch-k16-c16",
            "read-batch-k64-c16", "read-batch-k16-c1"])
        self.assertNotIn("read-c16-post", [w["name"] for w in fresh])
        self.assertEqual(
            [w["name"] for w in
             paper_campaign.parallel_device_fresh_batched_read_workloads()],
            ["read-batch-k4-c16", "read-batch-k16-c16",
             "read-batch-k64-c16", "read-batch-k16-c1"])

    def test_desktop_counter_ab_requires_more_than_eight_wal_files(self):
        import desktop_counter_ab
        with self.assertRaisesRegex(ValueError, "more than 8 WAL files"):
            desktop_counter_ab.wal_plan(1024, 4096, 8 * 1024 * 1024)
        plan = desktop_counter_ab.wal_plan(
            desktop_counter_ab.DEFAULT_ENTRIES, 4096,
            desktop_counter_ab.DEFAULT_WAL_FILE_BYTES)
        self.assertGreater(plan["expected_wal_files"], 8)
        for arm in ("after_writes", "fresh_fill"):
            job = desktop_counter_ab.make_job(
                arm, desktop_counter_ab.DEFAULT_ENTRIES, 4096,
                desktop_counter_ab.DEFAULT_WAL_FILE_BYTES)
            names = [w["name"] for w in job["paper"]["workloads"]]
            self.assertIn("read-c16-post", names)
            if arm == "fresh_fill":
                self.assertTrue(names[0].startswith("read-batch-"))
        with self.assertRaisesRegex(ValueError, "unknown A/B arm"):
            desktop_counter_ab.counter_ab_workloads("neither")

    def test_failed_harness_case_exposes_completed_phases(self):
        paper = {"client_backend": "thdb", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 4096, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": False,
                 "fill_rate": 100000,
                 "workloads": [
                     {"name": "read-c1", "read_mode": "get", "read_percentage": 100,
                      "zipf": 0.0, "kind": "read", "callers": 1},
                     {"name": "read-c4", "read_mode": "get", "read_percentage": 100,
                      "zipf": 0.0, "kind": "read", "callers": 4}]}
        job = {"case_id": "FAIL-partial-r0-test",
               "selection": "fair_parallel_native", "backend": "native",
               "value_size": 4096}
        controller = mock.MagicMock()
        api = mock.MagicMock()
        api.digest.return_value = "sha"

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text("")
            name = log.parent.name if log.parent.name != "client.log" else "fill"
            if name == "read-c4":
                raise RuntimeError("read authority is poisoned or closed")
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 1.0}

        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                with self.assertRaisesRegex(RuntimeError, "poisoned") as raised:
                    paper_campaign.run_harness_case(
                        controller, job, paper, "/bin/paper-benchmark",
                        Path(tmp), api)
        partial = raised.exception.paper_result
        self.assertEqual([phase["workload"]["name"]
                          for phase in partial["phases"]], ["read-c1"])

    def test_failed_harness_case_survives_stop_tide_error(self):
        paper = {"client_backend": "dist", "threads": 12, "write_threads": 12,
                 "writes_per_thread": 10, "value_size": 4096, "key_len": 32,
                 "max_maps": 3, "entries": 1000, "cooldown_seconds": 0,
                 "measurement_seconds": 60, "gap_seconds": 0, "measure_open": False,
                 "fill_rate": 100000,
                 "workloads": [
                     {"name": "read-c1", "read_mode": "get", "read_percentage": 100,
                      "zipf": 0.0, "kind": "read", "callers": 1},
                     {"name": "read-c4", "read_mode": "get", "read_percentage": 100,
                      "zipf": 0.0, "kind": "read", "callers": 4}]}
        job = {"case_id": "FAIL-cleanup-r0-test",
               "selection": "fair_parallel_dist",
               "backend": "tidehunter_nvme_rdma", "owner_count": 1,
               "value_size": 4096}
        controller = mock.MagicMock()
        controller.prepare_tide.side_effect = lambda jb, directory: {
            "external_remote_config": dict(
                cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES),
            "path": str(Path(directory) / "database")}
        controller.stop_tide.side_effect = RuntimeError("stop tide failed")
        api = mock.MagicMock()
        api.cloud_campaign = cloud_campaign
        api.SafetyError = ValueError
        api.digest.return_value = "sha"
        api.dump.side_effect = lambda path, value: Path(path).write_text(
            json.dumps(value, default=str))

        def fake_run_phase(ctrl, jb, sized, argv, log_path, api_, **kwargs):
            log = Path(log_path)
            log.parent.mkdir(parents=True, exist_ok=True)
            log.write_text("")
            (log.parent / "phase-rate.jsonl").write_text("")
            name = log.parent.name if log.parent.name != "client.log" else "fill"
            if name == "read-c4":
                raise RuntimeError("read authority is poisoned or closed")
            return {"clean_exit": True, "ops_per_second": 100.0,
                    "mean_latency_micros": 50.0, "reopen_seconds": 1.0}

        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with mock.patch.object(paper_campaign, "run_phase", fake_run_phase):
                with self.assertRaisesRegex(RuntimeError, "poisoned") as raised:
                    paper_campaign.run_harness_case(
                        controller, job, paper, "/bin/paper-benchmark",
                        directory, api)
            self.assertTrue((directory / "paper_result.partial.json").is_file())
            saved = json.loads(
                (directory / "paper_result.partial.json").read_text())
        self.assertTrue(controller.stop_tide.called)
        partial = getattr(raised.exception, "paper_result", None)
        self.assertIsNotNone(partial)
        self.assertEqual([phase["workload"]["name"]
                          for phase in saved["phases"]], ["read-c1"])
        self.assertEqual([phase["workload"]["name"]
                          for phase in partial["phases"]], ["read-c1"])

    def test_failed_counter_ab_arm_writes_partial_rows_and_keeps_failure_dir(self):
        import desktop_counter_ab
        partial = {
            "schema_version": 1,
            "phases": [{
                "ops_per_second": 100.0, "read_fraction": 1.0,
                "raw_phase": {"ops": 10, "keys": 10},
                "workload": {"name": "read-c16", "kind": "read",
                             "callers": 16, "read_percentage": 100},
                "grant_hits": 11, "grant_misses": 2, "grant_evictions": 1,
                "write_inline_fallbacks": 4,
                "lane_cpu_share": 0.5, "lane_cpu_seconds": 0.5,
                "submit_samples": 3, "submit_ns": 1234, "read_enters": 4,
                "leased_packed_page_deferrals": 6,
                "leased_packed_page_deferral_ns": 700,
                "leased_packed_page_overlap_waits": 5,
                "leased_packed_page_overlap_wait_ns": 600,
                "leased_write_ns": 9000, "leased_write_samples": 8,
                "read_inline_fallbacks": 6,
                "read_inline_fallback_drain": 2,
                "read_inline_fallback_busy": 1,
                "read_inline_fallback_ring": 1,
                "read_inline_fallback_grant": 2,
                "read_inline_fallback_credit": 0,
                "read_inline_fallback_paused": 0,
                "read_inline_fallback_coalesced": 0,
            }],
        }
        kernel = {
            "dmesg_lines": 0, "journal_lines": 0,
            "dmesg_bad": {p: 0 for p in desktop_counter_ab.FORBIDDEN},
            "journal_bad": {p: 0 for p in desktop_counter_ab.FORBIDDEN},
            "journal_selftest_general_protection": 0,
        }
        calls = []

        class Controller:
            def __init__(self, work_root, owner_binary):
                self.work_root = Path(work_root)
                self.data_path = self.work_root
                self.last_wal_files = None

            def stop_tide(self):
                self.last_wal_files = 9

        def fake_run_harness_case(controller, job, paper, binary, directory, api):
            calls.append(job["desktop_ab"]["arm"])
            controller.last_wal_files = 9
            Path(directory).mkdir(parents=True, exist_ok=True)
            (Path(directory) / "paper_result.partial.json").write_text(
                json.dumps(partial))
            raise RuntimeError("read authority is poisoned or closed")

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            evidence, work = base / "evidence", base / "work"
            with (
                mock.patch.object(desktop_counter_ab, "LocalHarnessController",
                                  Controller),
                mock.patch.object(desktop_counter_ab, "PAPER_BINARY", base / "p"),
                mock.patch.object(desktop_counter_ab, "OWNER_BINARY", base / "o"),
                mock.patch.object(desktop_counter_ab, "_sha256",
                                  return_value="sha"),
                mock.patch.object(desktop_counter_ab, "_read_ahead_for",
                                  return_value=(128, {})),
                mock.patch.object(desktop_counter_ab, "kernel_summary",
                                  return_value=(kernel, "", "")),
                mock.patch.object(paper_campaign, "run_harness_case",
                                  fake_run_harness_case),
                mock.patch.object(sys, "argv", [
                    "desktop_counter_ab.py", "--evidence", str(evidence),
                    "--work", str(work)]),
            ):
                code = desktop_counter_ab.main()
            self.assertEqual(code, 1)
            self.assertEqual(calls, ["after_writes"])
            document = json.loads((evidence / "counter-ab.json").read_text())
            self.assertFalse(document["complete"])
            self.assertEqual(len(document["cases"]), 1)
            case = document["cases"][0]
            self.assertEqual(case["status"], "failed")
            self.assertEqual(case["error"], "read authority is poisoned or closed")
            self.assertEqual(case["rows"][0]["grant_hits"], 11)
            self.assertEqual(case["rows"][0]["grant_misses"], 2)
            self.assertEqual(case["rows"][0]["grant_evictions"], 1)
            self.assertEqual(case["rows"][0]["lane_cpu_share"], 0.5)
            failure = evidence / ("failure-" + case["case_id"])
            self.assertTrue(failure.is_dir())
            self.assertTrue((failure / "paper_result.partial.json").is_file())
            self.assertTrue((failure / "rows.partial.json").is_file())
            saved = json.loads((failure / "rows.partial.json").read_text())
            self.assertEqual(saved["rows"][0]["grant_hits"], 11)


if __name__ == "__main__":
    unittest.main()