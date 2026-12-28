"""Stop rules, settings read-back and admission of the store comparison."""
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import aerospike_store
import cloud_campaign
import cloud_controller
import fair_campaign
import local
import next_fleet_campaign
import gcp_runtime  # on the path once the campaign modules are imported
import gcp_image
import store_matrix
import store_trial
import two_clients
import store_trial_case
import store_trial_max
import store_trial_rewrite
import shipped_images
import store_trial_host
from observability import campaign_monitor

FLOORS = {**store_trial.limits(), "client_cpus": 16}


def setUpModule():
    # A failed case waits for its watcher; these cases have none.
    held = mock.patch.object(store_trial_case, "hold_open", return_value=0)
    held.start()
    unittest.addModuleCleanup(held.stop)


def cell(name="read-c64", concurrency=64, rate=100_000, share=0.99, cpu_cores=4.0, **extra):
    """One `cells.json` entry of a ten-second cell."""
    exposure = 10 * 10**9
    calls = rate * 10
    operation = "put" if name.startswith("write") else "read"
    mix = {"read": 0, "put": 0, "delete": 0, "missing_read": 0, "get_many": 0, "put_batch": 0}
    mix[operation] = 100
    return {"name": name, "concurrency": concurrency, "mix": mix, "exposure_ns": exposure,
            "succeeded": calls,
            "distributions": {f"{operation}.api.success":
                              {"count": calls, "mean_ns": share * exposure * concurrency / calls}},
            "client_cpu": {"clock_ticks_per_second": 100,
                           "process": {"cpu_ticks": int(cpu_cores * 10 * 100)}}, **extra}


class StopRules(unittest.TestCase):
    def test_a_sound_cell_passes(self):
        self.assertEqual(store_trial.cell_problems(cell(), FLOORS), [])

    def test_each_rule_stops(self):
        for bad, text in ((cell(errors_or_wrong_values=1), "errors_or_wrong_values"),
                          (cell(cpu_cores=14.4), "client uses"),
                          (cell(error="connection reset"), "connection reset")):
            problems = store_trial.cell_problems(bad, FLOORS)
            self.assertTrue(any(text in line for line in problems), (text, problems))

    def test_a_slow_cell_is_marked_and_does_not_stop(self):
        self.assertEqual(store_trial.cell_problems(cell(rate=1000), FLOORS), [])
        self.assertAlmostEqual(store_trial.below_floor(cell(rate=1000), FLOORS), 1000, places=0)
        self.assertIsNone(store_trial.below_floor(cell(), FLOORS))

    def test_a_client_limited_cell_is_marked_and_does_not_stop(self):
        slow_client = cell(share=0.62, cpu_cores=14.0)
        self.assertEqual(store_trial.cell_problems(slow_client, FLOORS), [])
        self.assertAlmostEqual(store_trial.client_limited(slow_client, FLOORS), 0.62, places=3)
        self.assertIsNone(store_trial.client_limited(cell(), FLOORS))

    def test_blob_files_must_exist_exactly_where_values_are_separated(self):
        problem = store_trial.blob_problem
        self.assertIsNone(problem("kvrocks-blob", [1, 2, 3], 4096))
        self.assertIsNone(problem("kvrocks", [0, 0, 0], 4096))
        self.assertIn("no blob file", problem("kvrocks-blob", [1, 0, 3], 4096))
        self.assertIn("blob files off", problem("kvrocks", [0, 5, 0], 4096))
        # A value below TiKV's smallest blob stays in the index: no file.
        self.assertIsNone(problem("tikv", [0, 0, 0], 256))
        self.assertIn("no blob file", problem("tikv", [0, 0, 0], 1024))

    def test_the_fill_stops_on_a_slow_rate_or_a_silent_data_network(self):
        job = {"case_id": "T", "keys": 1000, "value_size": 4096}

        def samples(moved):
            rows = iter([0, moved])
            return lambda: {"addresses": {"eth1": ["10.0.0.2"]}, "fabric": {},
                            "counters": {"eth1": {"rx": next(rows), "tx": 0}}}

        for moved, seconds, text in ((10**7, 1.0, None), (10**7, 100.0, "below"),
                                     (10, 1.0, "moved"), (10**7, 2.0, "empty blob")):
            with tempfile.TemporaryDirectory() as directory:
                result = Path(directory)
                (result / "live.prom").write_text(
                    'kv_comparison_keys_completed_total{phase="preload",operation="put"} 1000\n'
                    'kv_comparison_keys_completed_total{phase="measurement",operation="put"} 9\n')
                clock = iter([0.0, seconds])
                floors = {**FLOORS, "fill_keys_per_second": 100, "data_address": "10.0.0.2"}
                watch = store_trial_case.Watch(job, "kvrocks", floors, result, samples(moved),
                                               fill_checks=lambda: ["empty blob files"] if seconds == 2.0 else [],
                                               clock=lambda: next(clock))
                if text is None:
                    watch()
                    self.assertEqual(watch.fill["keys_done"], 1000)
                else:
                    with self.assertRaisesRegex(RuntimeError, text):
                        watch()


class Settings(unittest.TestCase):
    def test_read_back_rejects_one_wrong_value(self):
        planned = store_trial.STORES["kvrocks-blob"]["settings"]
        self.assertEqual(store_trial.differences("kvrocks", planned, dict(planned)), [])
        wrong = {**planned, "rocksdb.min_blob_size": "65536"}
        self.assertIn("min_blob_size", store_trial.differences("kvrocks", planned, wrong)[0])

    def test_tikv_settings_are_compared_in_the_config_document(self):
        planned = store_trial.STORES["tikv"]["settings"]
        document = {"storage": {"block-cache": {"capacity": "16GiB"}},
                    "rocksdb": {"titan": {"enabled": True},
                                "defaultcf": {"titan": {"min-blob-size": "32KiB"}}},
                    "raft-engine": {"enable": True}}
        differences = store_trial.differences("tikv", planned, document)
        self.assertEqual(len(differences), 1)
        self.assertIn("min-blob-size", differences[0])

    def test_server_files_carry_the_planned_values_and_injected_wrong_ones(self):
        request = {"store": "kvrocks", "role": "server", "address": "10.0.0.3",
                   "settings": store_trial.STORES["kvrocks"]["settings"], "wrong_settings": {}}
        text = store_trial_host.config_files(request)["kvrocks.conf"]
        self.assertIn("bind 10.0.0.3\n", text)
        self.assertIn("workers 64\n", text)
        request["wrong_settings"] = {"workers": "2"}
        self.assertIn("workers 2\n", store_trial_host.config_files(request)["kvrocks.conf"])

    def test_the_cluster_waits_until_every_server_sees_every_link_up(self):
        state = "cluster_state:ok\r\ncluster_slots_assigned:16384\r\ncluster_known_nodes:2\r\n"
        up = ("a 10.0.0.3:6379@16379 myself,master - 0 0 1 connected 0-8191\n"
              "b 10.0.0.4:6379@16379 master - 0 0 2 connected 8192-16383\n")
        down = up.replace("2 connected", "2 disconnected")
        # The first round finds a link down on the second server.
        views = [up, down, up, up]
        request = {"store": "garnet", "role": "server", "run": "x",
                   "directory": "/mnt/store-trial/x", "addresses": ["10.0.0.3", "10.0.0.4"]}
        with (mock.patch.object(store_trial_host.industry_service, "initialize"),
              mock.patch.object(store_trial_host.industry_service, "request",
                                lambda _, *command: state if command[1] == "INFO" else views.pop(0)),
              mock.patch.object(store_trial_host.time, "sleep")):
            store_trial_host.cluster(request)
        self.assertEqual(views, [])

    def test_only_a_store_trial_directory_is_removed(self):
        for directory in ("/mnt/data", "relative/store-trial/x", "/mnt/store-trial/../x"):
            with self.assertRaises(ValueError):
                store_trial_host.checked({"directory": directory, "role": "server",
                                          "store": "tikv"})


class Matrix(unittest.TestCase):
    def test_every_store_and_size_builds_an_admissible_case(self):
        for size in store_matrix.DATA_BYTES:
            jobs = store_matrix.jobs("fair_store_trial", size)
            built = {job["store"] for job in jobs}
            self.assertEqual("kvrocks-blob" in built, size >= 4096)
            for job in jobs:
                store_trial_case._job_validate(job)
                names = [cell["name"] for cell in job["cells"]]
                self.assertEqual(len(names), len(set(names)))
                fill = job["keys"] // job["fill_floor_keys_per_second"]
                self.assertLess(fill, store_trial_case.fill_deadline_seconds(job))

    def test_the_4_kib_case_has_every_cell_three_times_and_one_long_overwrite(self):
        cells = store_matrix.cells_of(4096, "tidehunter")
        self.assertEqual(len(cells), 24 * 3 + 2)
        # Every read of the settled data comes before the first write.
        writes = [bool(cell["mix"]["put"] or cell["mix"]["put_batch"]) for cell in cells]
        self.assertEqual(writes.index(True), 12 * 3)
        self.assertEqual(cells[-2]["name"], "read-c64-recent")
        # The grouped batches are a case of 4 KiB only, on the data filled for them.
        self.assertEqual({cell["group"] for cell in cells if "group" in cell}, {store_trial.GROUP_KEYS})
        self.assertEqual(store_matrix.cells_of(1024, "tidehunter"),
                         [cell for cell in cells[:-1] if "group" not in cell])
        self.assertEqual(cells[-1]["seconds"], 1800)
        self.assertEqual({cell.get("batch_size") for cell in cells}, {None, 4, 16, 32, 64})
        # A store whose batch is not atomic runs the same cells, and says so.
        self.assertEqual(store_matrix.cells_of(4096, "kvrocks"), cells)
        atomic = {name for name, plan in store_trial.STORES.items() if plan["atomic_batches"]}
        self.assertEqual(atomic, {"tidehunter", "tidehunter-tcp", "tidehunter-single"})

    def test_valkey_loads_the_keys_of_every_store_at_every_size(self):
        self.assertEqual(store_matrix.jemalloc_class(4096 + 8), 5120)
        for size, data_bytes in store_matrix.DATA_BYTES.items():
            self.assertEqual(store_matrix.valkey_keys(size), store_trial.keys_for(size, data_bytes))


class Reread(unittest.TestCase):
    def test_a_session_starts_without_an_earlier_sessions_relocation_start(self):
        cells = [{**store_trial._cell("write", 64, 60), "name": "write-c64-w4"}]
        job = {"selection": "unit", "case_id": f"C{os.getpid()}", "backend": "native", "keys": 1,
               "cells": [], "fill_floor_keys_per_second": 1, "case_limit_seconds": 1000,
               "server_memory_mib": 1024}
        start = Path(store_trial_case.relocation_start_file(job))
        start.touch()
        self.addCleanup(start.unlink, missing_ok=True)
        seen = []

        def client(controller, job, config, directory, *_):
            seen.append(start.exists())
            (directory / "result").mkdir()
            (directory / "result/cells.json").write_text(json.dumps(cells))

        controller = SimpleNamespace(local_mode=None, config={"source_revision": "r"})
        with tempfile.TemporaryDirectory() as root, \
                mock.patch.object(store_trial_case, "run_client", client), \
                mock.patch.object(store_trial_case, "client_config", lambda *_: {}), \
                mock.patch.object(store_trial_case, "Judge", lambda *_: lambda: None):
            found = store_trial_case.reread(
                controller, job, {"queues": "w4", "archive_io_queues": None, "cells": cells},
                {}, {}, Path(root) / "reread-aw4", {}, lambda result: None)
        self.assertEqual((seen, found), ([False], cells))


class EnginePlan(unittest.TestCase):
    def test_both_arms_take_the_paper_shape_and_a_run_that_differs_is_named(self):
        for store in ("tidehunter", "tidehunter-tcp", "tidehunter-single"):
            self.assertEqual(store_trial.STORES[store]["engine"]["mutexes"], 131072, store)
        planned = store_trial.ENGINE
        running = {name: planned[key] for key, name in store_trial.ENGINE_READ_BACK.items()}
        self.assertEqual(store_trial.engine_differences(planned, running), [])
        small = {**running, "keyshape_mutexes": 16}
        self.assertIn("keyshape_mutexes", store_trial.engine_differences(planned, small)[0])


class MatrixFleets(unittest.TestCase):
    def test_every_fleet_of_the_matrix_is_registered_and_stops_unless_approved(self):
        budget = json.loads((Path(__file__).parent / "../gcp-rdma/budget.json").read_text())
        packed = store_matrix.fleets()
        self.assertEqual(len(next_fleet_campaign.MATRIX), len(packed))
        for selection, fleet in zip(next_fleet_campaign.MATRIX, packed):
            spec = next_fleet_campaign.cloud_spec(selection)
            next_fleet_campaign.admit_spec(spec)
            jobs = next_fleet_campaign.cells_for(selection)
            self.assertEqual([job["store"] for job in jobs], fleet["cases"])
            # The launcher refuses a fleet whose guests made no live NVMe proof.
            if gcp_runtime.live_mode(spec):
                self.assertTrue([name for name in spec["backends"]
                                 if name.startswith("tidehunter_nvme_")], selection)
            self.assertEqual(jobs[0]["image_stores"], fleet["cases"])
            campaign = next_fleet_campaign.fair_campaign.fair_budget_document(
                budget, selection=selection)["campaign"]
            # A GO sets the stop to the comparison's cap, for this fleet only,
            # and writes who approved it.
            note = budget["fair"]["selection_notes"][selection]
            self.assertTrue(note.startswith(("Approved by ", "NOT approved.")), selection)
            approved = note.startswith("Approved by ")
            self.assertEqual((campaign["cap_usd"], campaign["watch_stop_usd"]),
                             (3000.0, 3000.0 if approved else 0.0), selection)


class Observer(unittest.TestCase):
    def test_the_frozen_observer_accepts_every_trial_and_matrix_job(self):
        import qualify_observer_matrix
        for selection in (next_fleet_campaign.TRIAL, *next_fleet_campaign.MATRIX):
            qualify_observer_matrix.qualify_jobs(next_fleet_campaign.cells_for(selection))


class Memory(unittest.TestCase):
    def stand_in(self, directory, huge_pages):
        (directory / "meminfo").write_text(
            "MemTotal: 125178600 kB\nMemFree: 46826752 kB\nCached: 75088444 kB\n"
            f"HugePages_Total: {huge_pages}\nHugepagesize: 2048 kB\n")
        return {"memory_root": str(directory), "share_mib": 33 * 1024, "min_free_mib": 1024,
                "store": "tidehunter"}

    def test_a_short_reservation_stops_the_case(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            request = self.stand_in(directory, 0)
            with self.assertRaisesRegex(RuntimeError, "short huge page reservation"):
                store_trial_host.reserve(request)
            wanted = int((directory / "nr_hugepages").read_text())
            # All but the share, the OS's 1.5 GiB and the free floor.
            self.assertEqual(wanted, (125178600 - (33 * 1024 + 1536 + 1024) * 1024) // 2048)
            got = store_trial_host.reserve(self.stand_in(directory, wanted))
            self.assertEqual(got["pages"], wanted)

    def test_page_cache_beyond_the_share_is_found(self):
        with tempfile.TemporaryDirectory() as temporary:
            # The owner of the first trial: 75 GiB of cached data, nothing reserved.
            row = store_trial_host.memory(self.stand_in(Path(temporary), 0))
        problems = store_trial_case.memory_problems([(0, 33 * 1024, row)])
        self.assertEqual(len(problems), 1)
        self.assertIn("host 1", problems[0])
        self.assertEqual(store_trial_case.memory_problems([(0, 80 * 1024, row)]), [])

    def test_an_arm_without_one_of_its_cells_is_not_chosen_and_stops_nothing(self):
        rates = {"A1": {"read": 100.0, "write": 100.0}, "A1b": {"read": 100.0},
                 "A2": {"read": 500.0}, "A3": {"read": 130.0, "write": 130.0}}
        self.assertEqual(store_trial_case.link_choice(rates), "A3")

    def test_the_fewest_read_queues_within_three_percent_of_the_best_are_picked(self):
        rates = {4: {"c64": 90.0, "b16": 90.0}, 8: {"c64": 98.0, "b16": 98.0},
                 16: {"c64": 100.0, "b16": 100.0}, 32: {"b16": 900.0}}
        # 8 is within 3% of 16; an arm with a cell missing is not compared.
        self.assertEqual(store_trial_case.queue_choice(rates)["chosen"], 8)
        rates[8] = {"c64": 96.0, "b16": 96.0}
        self.assertEqual(store_trial_case.queue_choice(rates)["chosen"], 16)
        with self.assertRaises(RuntimeError):
            store_trial_case.queue_choice({})

    def test_the_window_is_the_smallest_with_most_of_the_gain_and_no_longer_tail(self):
        def arm(window, rate, p999):
            return [{"name": f"write-c16-60s-win{window}-r{repeat}", "succeeded": rate * repeat // 2,
                     "exposure_ns": 10**9,
                     "distributions": {"put.api.success": {"p999_upper_bound_ns": p999}}}
                    for repeat in (1, 2, 3)]

        def chosen(**arms):
            return store_trial_case.window_choice(
                {window: arm(window, *arms[f"w{window}"]) for window in (2, 4, 8, 15)})["chosen"]

        self.assertEqual(chosen(w2=(1000, 10), w4=(1140, 10), w8=(1150, 10), w15=(1150, 10)), 4)
        self.assertEqual(chosen(w2=(1000, 10), w4=(1100, 10), w8=(1200, 12), w15=(1200, 10)), 8)
        self.assertEqual(chosen(w2=(1000, 10), w4=(1100, 10), w8=(1200, 13), w15=(1200, 20)), 4)
        self.assertEqual(chosen(w2=(1000, 10), w4=(1050, 10), w8=(1080, 10), w15=(1090, 10)), 15)
        self.assertEqual(chosen(w2=(1000, 10), w4=(900, 10), w8=(950, 10), w15=(990, 10)), 2)

    def test_the_pinned_client_takes_whole_cores_of_the_first_node(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "node/node0").mkdir(parents=True)
            (root / "node/node0/cpulist").write_text("0-3,8-11\n")
            for cpu in (0, 1, 2, 3, 8, 9, 10, 11):
                directory = root / f"cpu/cpu{cpu}/topology"
                directory.mkdir(parents=True)
                (directory / "thread_siblings_list").write_text(f"{cpu % 8},{cpu % 8 + 8}\n")
            self.assertEqual(store_trial_case.client_cpus(4, root)[0], "0,1,8,9")
            # A first node too small is passed over for one that holds them all.
            (root / "node/node0/cpulist").write_text("0,8\n")
            (root / "node/node1").mkdir()
            (root / "node/node1/cpulist").write_text("1-3,9-11\n")
            self.assertEqual(store_trial_case.client_cpus(4, root)[0], "1,2,9,10")
            self.assertEqual(store_trial_case.client_cpus(8, root)[0], "0,1,2,3,8,9,10,11")
            with self.assertRaises(RuntimeError):
                store_trial_case.client_cpus(10, root)

    def test_the_network_of_a_cell_is_what_moved_between_its_two_samples(self):
        def host(address, rx, tx, resent):
            return {"addresses": {"rdma0": [address]}, "tcp": {"RetransSegs": resent, "TCPTimeouts": 0},
                    "counters": {"rdma0": {"rx": rx, "tx": tx}}}

        samples = [(0, 10.0, [host("a", 0, 0, 1), host("b", 0, 0, 2)]),
                   (1, 12.0, [host("a", 10**9, 0, 1), host("b", 0, 10**9, 5)])]
        found = store_trial_case.cell_net(samples, ["first", "second"], ["a", "b"])
        self.assertEqual(found, {"first": {"client_in_gbit": 4.0, "server_out_gbit": [4.0],
                                           "RetransSegs": 3, "TCPTimeouts": 0}})

    def test_the_write_window_is_read_from_the_manifest_of_a_real_session(self):
        found = json.loads((Path(__file__).parent / "testdata/window_w2a.json").read_text())
        check = store_trial_case.window_problem
        self.assertIsNone(check(2, found["config"], found["manifest"]))
        self.assertIn("opened with 2", check(4, found["config"], found["manifest"]))

    def test_a_session_whose_store_began_over_its_plan_is_found_with_its_retry(self):
        marks = {"in the first row of reread-a8-retry": ["host 1: over"],
                 "in the first row of reread-a80": ["host 2: over"],
                 "at the end": ["host 3: over"]}
        self.assertEqual(store_trial_case.over_plan_at_start(marks, "reread-a8"), ["host 1: over"])
        self.assertEqual(store_trial_case.over_plan_at_start(marks, "reread-a16"), [])

    def test_an_owner_of_the_first_fleet_was_at_the_edge_of_its_share(self):
        # vm-1 of fair-m01-1049, with 4 GiB left beside the share and the floor.
        row = {"used_mib": 36806, "parts_mib": {"Cached": 34069, "AnonPages": 365}, "store": None}
        limit = 33 * 1024 * (1 + store_trial.MEMORY_TOLERANCE)
        self.assertEqual(store_trial_case.store_memory_mib(row), 34434)
        self.assertLess(limit - 34434, 1100)
        # What the reservation leaves now keeps the store inside its share even
        # with no kernel memory but half a GiB and the free floor at its lowest.
        self.assertLess(33 * 1024 + store_trial_host.HOST_OS_MIB - 512, limit)

    def test_the_store_is_judged_and_what_else_the_host_holds_only_warns(self):
        # A container of 40 GiB, 30 of them its files; the host's cache holds
        # one GiB more of them, and 20 GiB sit in the kernel.
        row = {"used_mib": 61 * 1024, "parts_mib": {"Cached": 31 * 1024, "AnonPages": 0},
               "store": {"current_mib": 40 * 1024, "file_mib": 30 * 1024}}
        self.assertEqual(store_trial_case.store_memory_mib(row), 41 * 1024)
        self.assertEqual(store_trial_case.memory_problems([(0, 40 * 1024, row)]), [])
        self.assertEqual(len(store_trial_case.memory_warnings([(0, 40 * 1024, row)])), 1)
        self.assertEqual(len(store_trial_case.memory_problems([(0, 32 * 1024, row)])), 1)

    def test_the_stores_have_the_same_memory_in_total(self):
        for size in (256, 4096):
            tidehunter = store_trial.memory_plan("tidehunter", size)
            total = 3 * tidehunter["server_memory_mib"] + tidehunter["coordinator_memory_mib"]
            servers = 3 * store_trial.memory_plan("kvrocks", size)["server_memory_mib"]
            self.assertLess(abs(total - servers), servers * 0.01)
            # One machine holds less than the fleet's total.
            single = store_trial.memory_plan("tidehunter-single", size)
            self.assertLessEqual(single["coordinator_memory_mib"], total)
            self.assertLessEqual(single["coordinator_memory_mib"], store_trial.SINGLE_MEMORY_MIB)
        self.assertEqual(store_trial.memory_plan("valkey", 256)["server_memory_mib"],
                         store_trial.memory_plan("valkey", 4096)["server_memory_mib"])


class Report(unittest.TestCase):
    def test_a_window_of_store_cases_is_complete_when_every_receipt_says_so(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            jobs = next_fleet_campaign.cells_for(next_fleet_campaign.TRIAL)
            (root / "matrix.json").write_text(json.dumps({"jobs": jobs, "spec": {
                "selection": next_fleet_campaign.TRIAL}}))
            for job in jobs:
                directory = root / "cases" / job["case_id"]
                directory.mkdir(parents=True)
                # The runner namespaces the job it records.
                (directory / "receipt.json").write_text(json.dumps(
                    {"job": {**job, "key_namespace_hex": "ab" * 16}, "status": "completed"}))
            found = cloud_campaign.report(root)
            self.assertEqual((found["complete"], found["completed_cases"], found["planned_cases"]),
                             (True, 4, 4))
            (root / "cases" / jobs[1]["case_id"] / "receipt.json").write_text(
                json.dumps({"status": "failed", "error": "x"}))
            found = cloud_campaign.report(root)
            self.assertEqual((found["complete"], found["failed_cases"]),
                             (False, [jobs[1]["case_id"]]))


class Activity(unittest.TestCase):
    def test_one_busy_worker_on_an_idle_server_is_reported(self):
        # The first trial: one connection, so one of Kvrocks' workers ran.
        row = {"connections": 1, "threads": {"worker": [1, 64], "rocksdb:low": [0, 8]},
               "cpu_busy": 0.04}
        problems = store_trial.activity_problems("kvrocks", [row])
        self.assertEqual(len(problems), 2)
        self.assertIn("1 of 64 worker threads", problems[1])
        at_work = {**row, "connections": 64, "threads": {"worker": [48, 64]}}
        self.assertEqual(store_trial.activity_problems("kvrocks", [at_work]), [])
        # A server that is busy elsewhere is not held back by its workers.
        busy = {**at_work, "threads": {"worker": [2, 16]}, "cpu_busy": 0.9}
        self.assertEqual(store_trial.activity_problems("kvrocks", [busy]), [])


class Reopen(unittest.TestCase):
    def test_only_a_refused_connect_before_the_first_cell_is_tried_again(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            (directory / "client.log").write_text("Tidehunter error: a wrong value")
            self.assertFalse(store_trial_case.refused_connect(directory))
            (directory / "client.log").write_text(
                f"stage=live_group: {store_trial_case.REFUSED_CONNECT}: reset by peer")
            self.assertTrue(store_trial_case.refused_connect(directory))
            (directory / "client.log").write_text('message: "remote read deadline expired"')
            retried = store_trial_case.REOPEN_RETRIED
            self.assertEqual(store_trial_case.ended_before_a_cell(directory, retried),
                             "remote read deadline expired")
            self.assertFalse(store_trial_case.refused_connect(directory))
            (directory / "result").mkdir()
            (directory / "result/live.prom").write_text('a{phase="measurement"} 1\n')
            self.assertIsNone(store_trial_case.ended_before_a_cell(directory, retried))


class Queues(unittest.TestCase):
    def test_write_and_archive_controllers_are_judged_by_their_own_geometry(self):
        job = {"backend": "tidehunter_nvme_rdma", "live_io_queues": 4, "live_io_queue_size": 128}
        with tempfile.TemporaryDirectory() as temporary:
            sysfs = Path(temporary)

            def controller(name, nqn, queues, sqsize):
                (sysfs / name).mkdir()
                for file, text in (("transport", "rdma"), ("subsysnqn", nqn),
                                   ("queue_count", queues), ("sqsize", sqsize)):
                    (sysfs / name / file).write_text(f"{text}\n")

            controller("nvme1", "nqn.x:db-sub-0", 5, 127)
            controller("nvme2", "nqn.x:dbsub-arch-1-s0000", 9, 63)
            found = store_trial_case.queue_geometry_problems(job, 8, sysfs)
            self.assertEqual(found, ({"write": 1, "archive": 1}, []))
            counts, wrong = store_trial_case.queue_geometry_problems(job, 4, sysfs)
            self.assertEqual(len(wrong), 1)
            self.assertIn("nvme2 (archive)", wrong[0])


class Admission(unittest.TestCase):
    def test_a_failing_reread_is_recorded_and_only_wrong_data_fails_the_case(self):
        def fails():
            raise RuntimeError("the 8 I/O queues were never observed")

        def counts(outcome):
            return ('kv_comparison_error_total{backend="tidehunter",operation="read",'
                    f'outcome="{outcome}",phase="verify_existing_dataset"}} 1\n')

        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            # The client never ran.
            cells, error = store_trial_case.contained_reread(fails, directory)
            self.assertEqual(cells, [])
            self.assertIn("never observed", error)
            (directory / "result").mkdir()
            with self.assertRaises(RuntimeError):
                store_trial_case.contained_reread(fails, directory)  # no counts
            metrics = directory / "result/live.prom"
            metrics.write_text(counts("error"))
            self.assertEqual(store_trial_case.contained_reread(fails, directory)[0], [])
            for outcome in ("wrong_value", "unexpected_present"):
                metrics.write_text(counts(outcome))
                with self.assertRaises(RuntimeError):
                    store_trial_case.contained_reread(fails, directory)
            self.assertEqual(store_trial_case.contained_reread(lambda: [1], directory), ([1], None))

    def test_only_tikv_has_its_own_fill_floor_and_case_limit(self):
        jobs = next_fleet_campaign.cells_for(next_fleet_campaign.TRIAL)
        self.assertEqual({job["store"]: (job["fill_floor_keys_per_second"], job["case_limit_seconds"])
                          for job in jobs},
                         {"tidehunter": (100_000, 2700), "kvrocks": (100_000, 2700),
                          "kvrocks-blob": (100_000, 2700), "tikv": (45_000, 3000)})
        for job in jobs:
            fill = job["keys"] // job["fill_floor_keys_per_second"]
            self.assertLess(fill, store_trial_case.fill_deadline_seconds(job))

    def test_the_trial_fleet_runs_four_stores_without_test_limits(self):
        selection = next_fleet_campaign.TRIAL
        spec = next_fleet_campaign.cloud_spec(selection)
        jobs = next_fleet_campaign.admit_spec(spec)
        self.assertEqual([job["store"] for job in jobs], list(store_trial.TRIAL_STORES))
        self.assertEqual({job["owner_count"] for job in jobs}, {3})
        self.assertFalse(any("test_limits" in job for job in jobs))
        self.assertEqual(spec["owner_hosts"], 3)
        self.assertEqual(spec["hard_deadline_seconds"], 3 * 3600)
        tidehunter = jobs[0]
        # Reads right after the overwrites, then the read pair after a reopen with
        # the engine's sixteen archive queues and with four.
        self.assertEqual([cell["name"] for cell in tidehunter["cells"][-2:]],
                         ["write-c64", "read-c64-after-writes"])
        self.assertEqual([(again["archive_io_queues"], [cell["name"] for cell in again["cells"]])
                          for again in tidehunter["rereads"]],
                         [(None, ["read-c64-a16", "read-c16-b16-a16"]),
                          (4, ["read-c64-a4", "read-c16-b16-a4"])])
        self.assertEqual(cloud_campaign.active_owner_count(tidehunter), 3)
        json.dumps(jobs)

    def test_a_cloud_controller_refuses_test_limits(self):
        class Refused(Exception):
            pass

        class Api:
            SafetyError = Refused

        class Controller:
            config = {"spec": {"selection": "fair_store_trial"}}
            local_mode = None

        job = {**next_fleet_campaign.cells_for("fair_store_trial")[1],
               "test_limits": {"server_memory_mib": 2048}}
        with self.assertRaisesRegex(Refused, "test limits"):
            store_trial_case.run_case(Controller(), job, Api)



class ShippedImages(unittest.TestCase):
    def test_a_fleet_misses_an_image_until_the_package_carries_it(self):
        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary)
            self.assertEqual(shipped_images.missing_images(("kvrocks", "tikv"), package), [])
            self.assertEqual(len(shipped_images.missing_images(("garnet",), package)), 1)
            archive = package / shipped_images.GARNET.archive
            archive.parent.mkdir(parents=True)
            archive.write_bytes(b"")
            self.assertEqual(shipped_images.missing_images(("garnet",), package), [])


# The comparison images the golden VM image was built with. It changes only with
# a new VM image, whatever version a store moves to.
GOLDEN_VM_IMAGES = (
    "pingcap/pd:v8.5.4@sha256:672f499607a9f378f01ed0f78b2aa073d689b67ca1a820d58176660191db769b",
    "pingcap/tikv:v8.5.4@sha256:12f547570dd2bfe56f20fd349c6b80335520a2ff7b0fd82c98071a507a9d202c",
    "library/cassandra:5.0.9@sha256:3ea9333712c5692f3fe91d6c4dcc262df9e36338c4fdd1bc00a5e53f1137a1a0",
    "foundationdb/foundationdb:7.3.77@sha256:559b178a137bbe09272ad6e3752531aa04e2ddacab8ccfa4ffa86467db033bea",
    "valkey/valkey:9.0.7@sha256:7e1deda01b64ece3167d370ab5be3452d29734feec22cbcbc69b3a64f6859d6d",
    "ghcr.io/microsoft/garnet:2.2.5@sha256:ef84a729cc054b048d8ed17113475890dc6389a8ea8725c34771efe785841137",
    "apache/kvrocks:2.17.0@sha256:a1e99b3653fb900d5a17b80a9487f74079edc6d5e9b70e3103c01cbfc0d5146a",
)


class FirstStepsOfACase(unittest.TestCase):
    def test_a_case_addresses_only_the_hosts_its_fleet_has(self):
        class Stop(Exception):
            pass

        for selection, storage_hosts in (("fair_store_matrix_single", 1),
                                         ("fair_store_matrix_aerospike", 3)):
            job = next_fleet_campaign.fleet_cells(selection)[0]
            called = []

            class Controller:
                local_mode = None
                config = {"spec": {"selection": selection}, "prefix": "bench-hosts",
                          "binary_blake2b512": "", "source_revision": "0" * 40,
                          "fleet": {"coordinator": {"rdma_address": "10.0.0.1"},
                                    "nodes": [{"rdma_address": f"10.0.0.{host + 2}"}
                                              for host in range(
                                                  0 if job["backend"] == "native" else storage_hosts)]}}

                def guard(self):
                    pass

                def request(self, index, payload, **_):
                    called.append((index, payload["operation"]))
                    if payload["operation"] in ("start", "memory"):
                        raise Stop(payload["operation"])
                    return {}

            with self.subTest(selection=selection), tempfile.TemporaryDirectory() as temporary:
                controller = Controller()
                controller.root = Path(temporary)
                controller.config["fleet"]["data_root"] = temporary
                # The single-node case starts no server: it ends at its client.
                with (mock.patch.object(cloud_controller, "environment", side_effect=Stop("client")),
                      self.assertRaisesRegex(RuntimeError, "Stop")):
                    store_trial_case.run_case(controller, dict(job), cloud_controller)
                hosts = len(controller.config["fleet"]["nodes"])
                self.assertEqual({index for index, operation in called if operation == "images"},
                                 set(range(-1, hosts)))
                self.assertLessEqual({index for index, _ in called}, set(range(-1, hosts)))


class CellsBeingRewritten(unittest.TestCase):
    def test_a_read_that_meets_the_writer_is_judged_the_next_time(self):
        with tempfile.TemporaryDirectory() as temporary:
            result = Path(temporary)
            judge = store_trial_case.Judge(result, FLOORS)
            done = [cell(), cell("read-c1", 1)]
            (result / "cells.json").write_text(json.dumps(done)[:-40])
            judge()
            self.assertEqual(store_trial_case.cells_so_far(result), [])
            (result / "cells.json").write_text(json.dumps([*done, cell(errors_or_wrong_values=1)]))
            with self.assertRaisesRegex(RuntimeError, "errors_or_wrong_values"):
                judge()


class TimedOutReads(unittest.TestCase):
    def cell(self, name, **failure):
        return {"name": name, "mix": {"put": 0, "put_batch": 0}, **failure}

    def run_sessions(self, timing_out, names=("a", "b", "c", "d", "e"), wrong=0):
        """`names` read by a client that stops at each cell in `timing_out`."""
        again = {"cells": [{"name": name} for name in names]}
        failed, asked = {}, []

        def session(plan, path):
            asked.append([cell["name"] for cell in plan["cells"]])
            done = []
            for name in asked[-1]:
                if name in timing_out:
                    done.append(self.cell(name, error="a store call failed",
                                          timeouts_or_unknown_mutations=16,
                                          errors_or_wrong_values=wrong))
                    (path / "result").mkdir(parents=True)
                    (path / "result/cells.json").write_text(json.dumps(done))
                    (path / "result/live.prom").write_text("")
                    raise RuntimeError("kv-research ended with code 1")
                done.append(self.cell(name))
            return done

        with tempfile.TemporaryDirectory() as temporary:
            found = store_trial_case.read_past_timeouts(
                session, again, Path(temporary) / "reread-a8", failed, {})
        return found, failed, asked

    def test_the_case_goes_on_with_the_cell_after_the_one_that_timed_out(self):
        found, failed, asked = self.run_sessions({"b", "e"})
        self.assertEqual([cell["name"] for cell in found], ["a", "b", "c", "d", "e"])
        self.assertEqual(sorted(failed), ["b", "e"])
        self.assertEqual(asked, [["a", "b", "c", "d", "e"], ["c", "d", "e"]])

    def test_a_fourth_timed_out_cell_or_a_wrong_value_ends_the_case(self):
        with self.assertRaises(RuntimeError):
            self.run_sessions({"a", "b", "c", "d"})
        with self.assertRaises(RuntimeError):
            self.run_sessions({"b"}, wrong=1)


def fake_host(argv, **_):
    """What `store_trial_host.py OPERATION REQUEST` prints on a healthy host."""
    script, operation, request = Path(argv[-3]), argv[-2], json.loads(Path(argv[-1]).read_text())
    if script.name != "store_trial_host.py" or operation not in store_trial_host.ACTIONS:
        raise AssertionError(f"no such host operation: {argv}")
    disk = store_trial.separates_values(request["store"], FAKE_VALUE_SIZE[0]) is not False
    answers = {
        "settings": {"differences": [], "observed": {}, "image": ""},
        "blobs": {"blob_bytes": 10**9 if disk else 0, "data_bytes": 10**9},
        "compaction": {"idle": True, "raw": {}},
        "activity": {"connections": None, "threads": {}, "cpu_busy": 1.0},
        "memory": {"off": True},
        "net": {},
        "disk": {"used_bytes": 0, "total_bytes": 3 * 10**12, "free_bytes": 3 * 10**12},
    }
    return json.dumps(answers.get(operation, {}))


FAKE_VALUE_SIZE = [0]


def fake_client(controller, job, config, directory, deadline_seconds, watch, environment):
    """A `kv-research` run in which every call succeeds."""
    result = directory / "result"
    result.mkdir(parents=True, exist_ok=True)
    (result / "live.prom").write_text(
        f'kv_comparison_keys_completed_total{{phase="preload"}} {job["keys"]}\n')
    watch()
    cells = []
    for cell in config["phases"]["cells"]:
        used = [name for name, share in cell["mix"].items() if share]
        cells.append({**cell, "succeeded": 10**6, "exposure_ns": 10**9, "errors_or_wrong_values": 0,
                      "distributions": {f"{name}.api.success": {"count": 10**6, "mean_ns": 10**5}
                                        for name in used},
                      "client_cpu": {"process": {"cpu_ticks": 10}, "clock_ticks_per_second": 100}})
    (result / "cells.json").write_text(json.dumps(cells))
    # What the client reports it ran: the engine settings of the plan.
    engine = store_trial.STORES[job["store"]].get("engine", {})
    running = {store_trial.ENGINE_READ_BACK[name]: value for name, value in engine.items()}
    running["keyshape_index_format"] = job.get("engine_override", {}).get("index_format", "header")
    (result / "manifest.json").write_text(json.dumps({"backend_info": {"configuration": running}}))
    watch()


class Healthy:
    """The in-process stand-in for the guests: every request goes through the
    controller's own `guest_operation`."""

    def __init__(self, config):
        self.config = config

    def identity(self, index):
        return {}

    def guard(self):
        pass

    def request(self, index, request, **_):
        return cloud_controller.guest_operation(
            self.config, {**request, "operation_timeout": 60}, {}, local_mode=self)


class FleetController:
    request = cloud_controller.Controller.request
    tide_cleanup_forbidden = False

    def __init__(self, root, selection, job):
        servers = 0 if job["backend"] == "native" else store_trial.STORAGE_HOSTS
        hosts = servers + job.get("clients", 1) - 1
        self.root = root
        self.config = {
            "spec": {"selection": selection}, "prefix": "bench-path", "source_revision": "0" * 40,
            "binary_blake2b512": "", "binary": "kv-research", "repository_root": str(root),
            "fdb_library_dir": str(root),
            "fleet": {"data_root": str(root), "coordinator": {"rdma_address": "10.0.0.1"},
                      # The single-machine fleet has a second, unused machine.
                      "nodes": [{"rdma_address": f"10.0.0.{host + 2}"} for host in range(max(1, hosts))]}}
        self.local_mode = Healthy(self.config)

    def remaining(self, export=False):
        return 10**6

    def guard(self):
        pass

    def export_cell(self, *_):
        pass


class ControllerPath(unittest.TestCase):
    def test_every_case_of_every_launched_fleet_reaches_its_end(self):
        # The stand-in client of the max-throughput loads; it imports this module.
        from test_store_trial_max import StandInProcess
        fleets = [next_fleet_campaign.FLEET_BY_KEY["m07"],
                  *(fleet for fleet in next_fleet_campaign.CUSTOM_FLEETS
                    # The distributed TideHunter needs its owners.
                    if not any(store_trial.STORES[store]["kind"] == "tidehunter"
                               for store in fleet["stores"]))]
        for fleet in fleets:
            jobs = next_fleet_campaign.fleet_cells(fleet["selection"])
            with tempfile.TemporaryDirectory() as temporary:
                for job in jobs:
                    with (self.subTest(fleet=fleet["key"], case=job["case_id"]),
                          mock.patch.object(cloud_controller, "command", fake_host),
                          mock.patch.object(cloud_controller, "guarded", lambda path, *_, **__: Path(path)),
                          mock.patch.object(cloud_controller, "case_owner_job", lambda *_: {}),
                          mock.patch.object(store_trial_case, "run_client", fake_client),
                          mock.patch.object(store_trial_case, "run_two_clients", fake_client),
                          mock.patch.object(store_trial_max, "Process", StandInProcess),
                          mock.patch.object(store_trial_case, "traffic", lambda *_: ({}, None)),
                          mock.patch.object(store_trial_case.aerospike_store, "apply", lambda *_: None),
                          mock.patch.object(store_trial_case.industry_service, "request",
                                            fake_config_command({})),
                          mock.patch.object(store_trial_case.time, "sleep", lambda _: None)):
                        FAKE_VALUE_SIZE[0] = job["value_size"]
                        controller = FleetController(Path(temporary), fleet["selection"], job)
                        receipt = store_trial_case.run_case(controller, dict(job), cloud_controller)
                        self.assertEqual(receipt["status"], "completed")
                        if job.get("default_rewrite"):
                            found = receipt["default_rewrite"]
                            self.assertEqual((found.get("error"), found["servers_down"]), (None, []))
                            self.assertEqual(len(found["rewrites"]), 6)
                            self.assertEqual([cell["name"] for cell in found["cells"]],
                                             [store_trial_rewrite.CELL])


def fake_config_command(values):
    """`CONFIG SET`, `CONFIG GET` and a finished log rewrite of one server."""
    def request(endpoint, command, operation=None, name=None, value=None):
        if command == "INFO":
            return ("aof_rewrite_in_progress:0\naof_last_bgrewrite_status:ok\n"
                    "aof_current_size:1\n")
        if command in ("PING", "BGREWRITEAOF"):
            return "OK"
        if operation == "SET":
            values[endpoint, name] = str(value)
            return "OK"
        return [name, values.get((endpoint, name), "0")]
    return request


class RewriteRoom(unittest.TestCase):
    def test_a_write_cell_that_could_fill_a_disk_rewrites_the_logs_first(self):
        job = {"case_id": "c", "keys": 87_890_625, "value_size": 4096, "default_rewrite": True}
        total = 3000 * 1024**3

        class Hosts:
            servers = [1, 2, 3]

            def __init__(self, used):
                self.used = used

            def call(self, _index, _operation):
                return {"used_bytes": self.used[0], "total_bytes": total,
                        "free_bytes": total - self.used[0]}

        def rewrite(endpoint, _tick):
            used[0] = after[0]
            return {"endpoint": endpoint}

        for before, after, cell, expected, rewritten in (
                # Room for the cell at the link's rate: nothing is done.
                (total // 2, None, 30, True, False),
                (int(total * 0.8), [total // 10], 60, True, True),
                # A rewrite that frees nothing: the cell is not run.
                (int(total * 0.88), [int(total * 0.88)], 60, False, True)):
            used, record = [before], {}
            with mock.patch.object(store_trial_rewrite, "rewrite", rewrite):
                found = store_trial_rewrite.make_room(Hosts(used), job, ["a", "b"], cell,
                                                      lambda: None, record)
            self.assertEqual((found, "room_rewrites" in record), (expected, rewritten))

    def test_an_unreachable_process_skips_the_step_and_nothing_else(self):
        job = {"case_id": "c", "backend": "valkey_rdma", "default_rewrite": True}
        asked, receipt = [], {}

        def request(endpoint, *args):
            asked.append(endpoint)
            raise OSError("connection refused")

        api = mock.Mock(SafetyError=cloud_controller.SafetyError)
        with mock.patch.object(store_trial_rewrite.industry_service, "request", request):
            store_trial_rewrite.admit(job, None, {"nodes": ["10.0.0.2:6480"]}, api, receipt)
        # The admin port is the server's TCP port beside its RDMA port.
        self.assertEqual(asked, ["10.0.0.2:6479"])
        self.assertIn("connection refused", receipt["default_rewrite"]["skipped"])
        self.assertIsNone(job["default_rewrite"])

        # Its write cells stay guarded: no rewrite is tried, and a cell that
        # could fill a disk is not run.
        class Hosts:
            servers = [1]

            def call(self, *_):
                return {"used_bytes": used, "total_bytes": 3000 * 1024**3}

        job.update(keys=87_890_625, value_size=4096)
        with mock.patch.object(store_trial_rewrite, "rewrite", side_effect=AssertionError):
            for used, expected in ((0, True), (2900 * 1024**3, False)):
                self.assertEqual(store_trial_rewrite.make_room(
                    Hosts(), job, ["a"], 30, lambda: None, {}), expected)

    def test_a_full_disk_stops_the_cell(self):
        class Hosts:
            servers = [1]

            def call(self, *_):
                return {"used_bytes": 91, "total_bytes": 100}

        with self.assertRaisesRegex(RuntimeError, "91% full"):
            store_trial_rewrite.DiskGuard(Hosts())()


class LaunchableFleets(unittest.TestCase):
    def test_every_case_is_the_reviewed_case_of_its_id(self):
        # A window is refused at emission when another fleet uses one of its
        # case ids for a different job.
        for fleet in (next_fleet_campaign.FLEET_BY_KEY["m07"], *next_fleet_campaign.CUSTOM_FLEETS):
            for job in next_fleet_campaign.fleet_cells(fleet["selection"]):
                with self.subTest(fleet=fleet["key"], case=job["case_id"]):
                    fair_campaign.admit_reviewed_case(job)
                    # TideHunter refuses a batch wider than it admits, the fill's too.
                    if "batch_limits" in job:
                        self.assertGreaterEqual(job["batch_limits"]["max_operations"],
                                                job.get("preload_batch", 1))


class CloudHost:
    """The Docker cache of one machine of a fleet: the golden VM image, and what
    a package's archives add under their tags. There is no registry."""

    def __init__(self):
        self.images = {image: "sha256:golden"
                       for image in (*GOLDEN_VM_IMAGES, *campaign_monitor.images().values())}
        self.loads = {aerospike_store.ARCHIVE: (aerospike_store.TAG, aerospike_store.IMAGE_IDS[0]),
                      shipped_images.GARNET.archive: (shipped_images.GARNET.tag,
                                                      shipped_images.GARNET.ids[0])}

    def __call__(self, argv, **_):
        verb = argv[1]
        if verb == "load":
            tag, identity = next(found for archive, found in self.loads.items()
                                 if str(argv[-1]).endswith(Path(archive).name))
            self.images[tag] = identity
            return ""
        source = argv[2] if verb == "tag" else argv[-1]
        if source not in self.images:
            raise subprocess.CalledProcessError(1, argv, stderr="No such image: " + source)
        if verb == "tag":
            self.images[argv[3]] = self.images[source]
            return ""
        return self.images[source] if "--format" in argv else "[{}]"


class FleetImages(unittest.TestCase):
    def test_every_image_a_machine_asks_for_is_on_it(self):
        fleets = [fleet for fleet in next_fleet_campaign.FLEETS if "stores" in fleet]
        with tempfile.TemporaryDirectory() as temporary:
            archives = {image: Path(temporary) / Path(image).name
                        for image in (aerospike_store.ARCHIVE, shipped_images.GARNET.archive)}
            for archive in archives.values():
                archive.write_bytes(b"")
            for fleet in fleets:
                with self.subTest(fleet=fleet["key"]):
                    host = CloudHost()

                    def docker(*args, **_):
                        return host(["docker", *map(str, args)])

                    with (mock.patch.object(aerospike_store, "docker", docker),
                          mock.patch.object(aerospike_store.ensure_image, "__defaults__",
                                            (archives[aerospike_store.ARCHIVE],)),
                          mock.patch.object(shipped_images, "docker", docker),
                          mock.patch.object(shipped_images, "package_archive",
                                            lambda image: archives[image.archive]),
                          mock.patch.object(store_trial_host, "run", host),
                          mock.patch.object(store_trial_host, "checked", lambda _: Path(temporary))):
                        # The builder's list of images for the VM image is this one.
                        self.assertLessEqual(gcp_image.required_containers(), set(host.images))
                        # The guest admits a host before any store loads its image.
                        local.image_inventory(host)
                        store_trial_host.images({"image_stores": list(fleet["stores"])})
                        for store in fleet["stores"]:
                            if store_trial.STORES[store]["kind"] in ("tidehunter", "single"):
                                continue
                            roles = ("server", "pd") if store == "tikv" else ("server",)
                            for role in roles:
                                argv = store_trial_host.container({
                                    "store": store, "role": role, "host": 1, "run": "bench-images",
                                    "address": "10.0.0.2", "pd_address": "10.0.0.1", "cpus": 16,
                                    "memory_mib": 1024, "settings": {}, "wrong_settings": {}})
                                self.assertTrue(set(argv) & set(host.images),
                                                f"{store} {role} runs an image the host lacks: {argv}")


class GainController(FleetController):
    def prepare_tide(self, job, directory):
        """The remote options every TideHunter session is derived from."""
        return {"external_remote_config": {"live_nvme": {}}, "engine": {}}


class GainCaseTest(unittest.TestCase):
    def gain_case(self, files_gone_after, refused=None):
        """The case against a fake client; the fill's files are listed
        `files_gone_after` times before they are gone. The first connect of the
        session `refused` is refused."""
        job, = next_fleet_campaign.fleet_cells("fair_store_matrix_tidehunter-gain")
        listings, sessions, configs = [], [], {}

        def host(argv, **kwargs):
            if argv[-2] == "wal_files":
                listings.append(1)
                # One listing asks the three owners: the fill's files are listed
                # before the move and after its first session, and are gone after
                # the second.
                return json.dumps({"files": ["wal_0"] if len(listings) <= files_gone_after else ["wal_1"]})
            return fake_host(argv, **kwargs)

        def client(controller, job, config, directory, *rest):
            sessions.append((directory.name, config["backend"]["options"]))
            name = directory.name.removeprefix("reread-a")
            configs[name] = two_clients.one_client(config)
            if name == refused:
                directory.mkdir(exist_ok=True)
                (directory / "client.log").write_text(store_trial_case.REFUSED_CONNECT)
                raise RuntimeError("kv-research ended with code 1")
            fake_client(controller, job, config, directory, *rest)
            # What the client of a window arm says it opened with.
            (directory / "client.log").write_text("")
            manifest = json.loads((directory / "result/manifest.json").read_text())
            opened = config["backend"]["options"]["external_remote_config"].get("target_inflight")
            manifest["backend_info"]["configuration"]["client"] = {"target_inflight": opened}
            (directory / "result/manifest.json").write_text(json.dumps(manifest))

        with (tempfile.TemporaryDirectory() as temporary,
              mock.patch.object(cloud_controller, "command", host),
              mock.patch.object(cloud_controller, "guarded", lambda path, *_, **__: Path(path)),
              mock.patch.object(cloud_controller, "case_owner_job", lambda *_: {}),
              mock.patch.object(store_trial_case, "run_client", client),
              mock.patch.object(store_trial_case, "traffic", lambda *_: ({}, None)),
              mock.patch.object(store_trial_case.time, "sleep", lambda _: None)):
            FAKE_VALUE_SIZE[0] = job["value_size"]
            controller = GainController(Path(temporary), job["selection"], job)
            try:
                store_trial_case.run_case(controller, dict(job), cloud_controller)
            except RuntimeError:
                pass  # the fake client's results may fail the case's last checks
            receipt = json.loads(
                (Path(temporary) / "cases" / job["case_id"] / "receipt.json").read_text())
        names = [name.removeprefix("reread-a") for name, _ in sessions]
        return job, receipt, names, sessions, configs

    def test_files_left_after_cleanup_leave_the_grouped_reads_unmeasured(self):
        _, receipt, names, _, _ = self.gain_case(files_gone_after=10**6)
        self.assertEqual(receipt["move"]["sessions"], 6)
        self.assertNotIn("after", names)
        self.assertIn("3 of the fill's oldest files", receipt["reread_errors"]["after"])
        self.assertEqual(sum(name.startswith("win") for name in names), 12)
        self.assertEqual(names[-1], "readback")

    def test_the_move_stops_once_no_file_of_the_fill_is_left_and_the_arms_run_without_relocation(self):
        job, receipt, names, sessions, configs = self.gain_case(files_gone_after=6)
        arms = [name for name in names if name.startswith("win")]
        self.assertEqual([name for name in names if name.startswith(("before", "move", "after"))],
                         ["before", "move1", "move2", "after"])
        self.assertEqual(receipt["move"]["sessions"], 2)
        self.assertEqual(sum(map(len, receipt["move"]["files_left"])), 0)
        # The cleanup takes one file per owner, and both grouped sessions read
        # and read back only the keys of those files.
        head = receipt["fill_head_keys"]
        self.assertLess(head * job["value_size"] * 2, 10737377280 * 3)
        for name, options in zip(names, (options for _, options in sessions)):
            if name.startswith("move"):
                self.assertEqual(options["relocation_max_reclaim_pct"], 1)
        for name in ("before", "after"):
            found = configs[name]
            self.assertEqual(found["phases"]["key_range"], [0, head])
            self.assertEqual({tuple(cell["key_range"]) for cell in found["phases"]["cells"]},
                             {(0, head)})
        self.assertEqual(len(arms), 12)
        self.assertLess(names.index("after"), names.index(arms[0]))
        for name, options in zip(names, (options for _, options in sessions)):
            self.assertEqual("relocation" in options, name.startswith("move"), name)
        self.assertEqual(names[-1], "readback")


class ManyCallers(unittest.TestCase):
    def test_a_tidehunter_case_gives_each_of_64_callers_a_client_shard(self):
        cells = [store_trial._cell("read", 64)]
        job = store_trial_case.make_job("fair_store_trial", "c", "tidehunter", 4096, 1000, cells)
        execution = store_trial_case.client_config(
            {**job, "key_namespace_hex": "0" * 32}, {}, "0" * 40, 600, cells)["execution"]
        # One shard per caller: the calls go straight to the engine, as every
        # other store's do.
        self.assertEqual(execution["client_shards"], 64)

    def test_the_pending_check_gives_every_caller_a_client_shard(self):
        job = {"case_id": "c", "key_namespace_hex": "0" * 32, "keys": 1000, "value_size": 4096,
               "backend": "tidehunter", "store": "tidehunter"}
        for pending in store_trial_max.PENDING_CHECK:
            again = store_trial_max.check_session(pending)
            execution = store_trial_case.client_config(
                {**job, "client_shards": again["client_shards"]}, {}, "0" * 40, 600,
                again["cells"])["execution"]
            largest = max(cell["concurrency"] for cell in again["cells"])
            # The client refuses more shards than its concurrency, and a cell
            # with more callers than its queue holds.
            self.assertEqual(execution["client_shards"], largest)
            self.assertLessEqual(execution["client_shards"], execution["concurrency"])
            self.assertLessEqual(largest, execution["queue_capacity"])

    def test_long_waits_are_summed_by_thread_kind_and_stack(self):
        lines = [
            "           time    cpu  task name                       wait time  sch delay   run time",
            "    9347.93 [0000]  kv-research-wor[12/7]  12.000  0.004  0.010  futex_do_wait <- [unknown] <- do_futex",
            "    9347.94 [0001]  kv-research-wor[13/7]  11.000  10.500  0.010  futex_do_wait <- do_futex",
            "    9347.95 [0002]  value-wal-tcp-1[14/7]  9.999  0.000  0.010  io_cqring_wait",
            "    9347.96 [0003]  nvmet_tcp_wq[99]  500.000  500.000  0.010  worker_thread",
            # As perf prints a caller thread: the column cuts the bracket off.
            "    9347.97 [0004]  kv-research-cli[3076481/3074139      12.000  0.006  0.033    futex_do_wait",
        ]
        found = store_trial_host.long_waits(lines)
        self.assertEqual(found["client_switches"], 4)
        self.assertEqual(found["switches_by_thread"],
                         {"kv-research-wor": 2, "value-wal-tcp": 1, "kv-research-cli": 1})
        self.assertEqual(
            [(row["thread"], row["kind"], row["count"], row["total_ms"], row["stack"])
             for row in found["waits"]],
            [("kv-research-wor", "slept", 2, 23, "futex_do_wait <- do_futex"),
             ("kv-research-cli", "slept", 1, 12, "futex_do_wait"),
             ("kv-research-wor", "waited for a CPU", 1, 10, "futex_do_wait <- do_futex")])


if __name__ == "__main__":
    unittest.main()
