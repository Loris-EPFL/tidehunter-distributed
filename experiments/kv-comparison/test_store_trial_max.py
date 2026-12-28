"""The rule of the max-throughput loads, the numbers it is fed, and a case that
runs them through the controller with stand-in clients."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import cloud_controller
import store_matrix
import store_trial
import store_trial_case
import store_trial_max as max_test
import store_trial_max_sample
import test_store_trial as case_test

GET1 = max_test.LOADS[0]
GET16 = max_test.LOADS[1]


def drive(load, rates, *, failing=(), skewed=()):
    """Run the gate over the plan of `load` as a session does: `rates[callers]`
    is every run's rate; `failing` and `skewed` are cell names."""
    records, run = [], []
    _, table = max_test.plan([load], 30)
    for name, (_, callers, kind, number) in table.items():
        if max_test.wanted(load, records) != name:
            continue
        run.append(name)
        status = "error" if name in failing else "overlap" if name in skewed else "valid"
        records.append({"name": name, "callers": callers, "kind": kind, "number": number,
                        "status": status, "rate": float(rates[callers]), "keys_per_call": 1,
                        "client": {"host": {"cpu_busy": 0.5}}, "full": []})
    return run, records


def steps(run, kind):
    return [int(name.split("-c")[1].split("-")[0]) for name in run if f"-{kind}" in name]


class RuleTest(unittest.TestCase):
    def test_two_flat_doublings_end_the_search_and_the_best_step_is_repeated(self):
        run, records = drive(GET1, {32: 100, 64: 200, 128: 208, 256: 207, 512: 900})
        self.assertEqual(steps(run, "s"), [32, 64, 128, 256])
        self.assertEqual(steps(run, "r"), [128, 128, 128])
        self.assertIsNone(max_test.wanted(GET1, records))
        found = max_test.summarize(GET1, records)
        self.assertEqual((found["callers"], found["calls_per_second"]), (128, 208.0))
        self.assertFalse(found["still_rising_at_last_step"])
        self.assertFalse(found["client_still_full"])

    def test_one_flat_doubling_does_not_end_the_search(self):
        run, records = drive(GET1, {32: 100, 64: 101, 128: 200, 256: 300, 512: 400})
        self.assertEqual(steps(run, "s"), [32, 64, 128, 256, 512])
        found = max_test.summarize(GET1, records)
        self.assertEqual(found["callers"], 512)
        self.assertTrue(found["still_rising_at_last_step"])

    def test_a_failed_step_ends_the_search_and_an_earlier_step_is_repeated(self):
        run, _ = drive(GET16, {8: 10, 16: 20, 32: 40, 64: 0, 128: 0},
                       failing={"max-get16-c64-s1"})
        self.assertEqual(steps(run, "s"), [8, 16, 32, 64])
        self.assertEqual(steps(run, "r"), [32, 32, 32])

    def test_a_failed_first_step_gives_no_maximum(self):
        run, records = drive(GET1, {32: 1}, failing={"max-get1-c32-s1"})
        self.assertEqual(run, ["max-get1-c32-s1"])
        self.assertIn("no_maximum", max_test.summarize(GET1, records))

    def test_a_step_without_a_common_window_runs_once_more(self):
        rates = {32: 100, 64: 200, 128: 200, 256: 200, 512: 200}
        run, _ = drive(GET1, rates, skewed={"max-get1-c64-s1", "max-get1-c64-r2"})
        self.assertEqual([name for name in run if "-c64-s" in name],
                         ["max-get1-c64-s1", "max-get1-c64-s2"])
        # Step 64 is the best; its invalid repeat does not count.
        self.assertEqual([name for name in run if "-r" in name],
                         [f"max-get1-c64-r{number}" for number in (1, 2, 3, 4)])

    def test_two_failed_repeats_give_no_maximum(self):
        _, records = drive(GET1, {32: 100, 64: 101, 128: 102},
                           failing={"max-get1-c128-r1", "max-get1-c128-r2"})
        self.assertIsNone(max_test.wanted(GET1, records))
        self.assertIn("no_maximum", max_test.summarize(GET1, records))


class SplitTest(unittest.TestCase):
    CONFIG = {"dataset": {"keys": 1000},
              "execution": {"concurrency": 64},
              "phases": {"cells": [{"name": "a", "concurrency": 32},
                                   {"name": "b", "concurrency": 512}]}}

    def test_eight_processes_share_callers_and_keys_without_overlap(self):
        parts = [max_test.split(self.CONFIG, index, 8) for index in range(8)]
        for cell in range(2):
            self.assertEqual(sum(part["phases"]["cells"][cell]["concurrency"] for part in parts),
                             self.CONFIG["phases"]["cells"][cell]["concurrency"])
        ranges = [part["phases"]["key_range"] for part in parts]
        self.assertEqual([first for first, _ in ranges[1:]], [end for _, end in ranges[:-1]])
        self.assertEqual((ranges[0][0], ranges[-1][1]), (0, 1000))
        self.assertEqual({part["execution"]["concurrency"] for part in parts}, {64})
        self.assertEqual([part["execution"]["generator_stream"] for part in parts], list(range(8)))

    def test_one_process_gets_a_thread_per_caller_of_its_widest_cell(self):
        part = max_test.split(self.CONFIG, 0, 1)
        execution = part["execution"]
        self.assertEqual((execution["concurrency"], execution["client_shards"]), (512, 512))
        self.assertGreaterEqual(execution["queue_capacity"], 512)
        self.assertNotIn("key_range", part["phases"])

    def test_the_planned_steps_divide_among_the_processes(self):
        cells, _ = max_test.plan(max_test.LOADS, 30)
        self.assertEqual(len({cell["name"] for cell in cells}), len(cells))
        for cell in cells:
            self.assertEqual(cell["concurrency"] % 8, 0, cell["name"])


class NumbersTest(unittest.TestCase):
    def test_the_overlap_is_the_shared_part_of_all_windows(self):
        parts = [{"started_unix_s": 100.0, "exposure_ns": 30 * 10**9},
                 {"started_unix_s": 103.0, "exposure_ns": 30 * 10**9}]
        self.assertAlmostEqual(max_test.overlap(parts), 27 / 33)

    def test_full_names_the_machine_and_what_is_full_on_it(self):
        record = {"client": {"host": {"cpu_busy": 0.95, "cpus": 48, "cores_full": 48,
                                      "net_rx_bytes_s": 11.5e9}},
                  "servers": [{"cpu_busy": 0.2, "cpus": 16, "cores_full": 2, "disk_busy": 0.99,
                               "net_tx_bytes_s": 3.7e9}]}
        # The client's interface is rated 100 Gbit/s, a server's 32.
        self.assertEqual(max_test.full_resources(record, 32),
                         ["client CPU", "client network rx", "server 1: 2 of 16 cores",
                          "server 1 SSD busy", "server 1 network tx"])
        self.assertNotIn("server 1 network tx", max_test.full_resources(record, None))

    def test_the_sampler_counts_each_valkey_server_and_its_main_thread(self):
        def stat(user, system):
            # The command's name may hold spaces and brackets.
            return "7 (valkey (x) y) S " + " ".join(["0"] * 10) + f" {user} {system} 0 0"

        with tempfile.TemporaryDirectory() as temporary:
            for pid, comm, ticks in (("11", "valkey-server", (300, 100)), ("12", "bash", (9, 9))):
                process = Path(temporary) / pid
                (process / "task" / pid).mkdir(parents=True)
                (process / "comm").write_text(comm + "\n")
                (process / "stat").write_text(stat(*ticks))
                (process / "task" / pid / "stat").write_text(stat(200, 0))
            self.assertEqual(store_trial_max_sample.server_processes(Path(temporary)),
                             {"11": (400, 200)})

    def test_the_sampler_gives_rates_between_two_snapshots(self):
        before = {"time": 10.0, "cpu": {"cpu": (1000, 900), "cpu0": (500, 500),
                                        "cpu1": (500, 400)},
                  "devices": {"nvme0n1": (0, 0, 0)}, "net": (0, 0), "fabric": None}
        after = {"time": 12.0, "cpu": {"cpu": (1400, 1100), "cpu0": (700, 700),
                                       "cpu1": (700, 400)},
                 "devices": {"nvme0n1": (4096, 8, 1900), "new": (1, 1, 1)},
                 "net": (2000, 4000), "fabric": None}
        found = store_trial_max_sample.difference(before, after)
        self.assertEqual((found["cpu_busy"], found["cpus"], found["cores_full"]), (0.5, 2, 1))
        self.assertEqual(found["disk_read_bytes_s"], 4096 * 512 / 2)
        self.assertEqual(found["disk_written_bytes_s"], 8 * 512 / 2)
        self.assertEqual(found["disk_busy"], 0.95)
        self.assertEqual((found["net_rx_bytes_s"], found["net_tx_bytes_s"]), (1000, 2000))


class JobsTest(unittest.TestCase):
    def test_every_store_has_a_case_on_one_machine_with_its_pinned_cells_first(self):
        for suffix, (store, _) in max_test.CASES.items():
            # The Sui trace job of `store_trial_sui` follows one fleet's job, and
            # the big client's 16 and 64 KiB cells (no loads) and Aerospike's
            # hot-key job follow another's.
            job = store_matrix.custom_jobs("x", f"max-{suffix}")[0]
            if suffix == "valkey-p4":
                # `max-valkey`'s loads alone, with four processes per server.
                self.assertEqual((job["settings_override"]["processes"], job["rereads"],
                                  job.get("restart_test"), "default_rewrite" in job),
                                 ("4", [], None, False))
                self.assertEqual(job["max_throughput"]["loads"],
                                 ["get1", "get16", "group16", "put1"])
                continue
            self.assertEqual(job["store"], store)
            self.assertTrue(job["max_throughput"])
            self.assertEqual("restart_test" in job, store not in ("kvrocks-blob", "tidehunter-tcp"))
            self.assertNotIn("clients", job)
            pinned, = job["rereads"]
            self.assertEqual(pinned["client_cpus"], store_matrix.NET_CLIENT_CPUS)
            self.assertEqual(pinned["cells"], store_matrix.pinned_cells(store))
            self.assertEqual(store_matrix.CUSTOM_FLEET_FIELDS[f"max-{suffix}"]["machine"],
                             store_matrix.NET_CLIENT_MACHINE)

    def test_every_fleet_of_the_campaign_fits_its_reservation(self):
        # The planner refuses to launch a fleet whose modeled time is above it.
        planner = case_test.next_fleet_campaign
        for fleet in planner.CUSTOM_FLEETS:
            with self.subTest(fleet["key"]):
                planner._window(fleet)

    def test_the_replaced_fleets_keep_their_cells_after_the_pinned_ones(self):
        for suffix, (replaced, _) in max_test.REPLACED.items():
            # The 16 KiB calls of `LARGE_SINGLE_FLEETS` follow as a second case.
            job = store_matrix.custom_jobs("x", f"max-{suffix}")[0]
            planned, = store_matrix.custom_jobs("x", replaced)
            self.assertNotIn("clients", job)
            self.assertEqual(job["settings_override"], planned["settings_override"])
            self.assertEqual(job["rereads"][0]["queues"], "pinned")
            self.assertEqual(job["rereads"][1:],
                             [{**session, "cells": [{**cell, "name": f"max-{cell['name']}"}
                                                    for cell in session["cells"]]}
                              for session in planned["rereads"]])
            names = [cell["name"] for session in job["rereads"] for cell in session["cells"]]
            self.assertEqual(len(names), len(set(names)))
            self.assertNotIn("max_throughput", planned)


# Calls per second of a stand-in store: it rises with the callers up to here.
STAND_IN_CALLERS = 128


class StandInProcess:
    """A `kv-research` run behind the gate in which every call succeeds; its
    store's rate is flat from `STAND_IN_CALLERS` total callers."""

    started = []

    def __init__(self, machine, config, log, environment, events, index, launch):
        self.machine, self.config, self.events, self.index = self, config, events, index
        self.cells, self.done, self.at, self.child = config["phases"]["cells"], [], 0, self
        self.code = None
        type(self).started.append(self)
        self._gate()

    def _gate(self):
        if self.at == len(self.cells):
            self.code = 0
        else:
            self.events.put((self.index, self.cells[self.at]["name"]))

    def poll(self):
        return self.code

    def read(self, _name):
        return ""

    def answer(self, verb, line):
        cell = self.cells[self.at]
        name, *rate = line.split()
        assert cell["name"] == name, (line, cell["name"])
        assert bool(rate) == ("offered_ops_per_second" in cell and verb == "go"), line
        if verb == "go":
            self.done.append(self._entry(cell, *map(float, rate)))
        self.at += 1
        self._gate()

    def _entry(self, cell, rate=None):
        processes = max_test.PROCESSES
        total = cell["concurrency"] * processes
        per_second = rate or 1000 * min(total, STAND_IN_CALLERS) // processes
        succeeded = round(per_second * cell["seconds"])
        operations = [name for name, share in cell["mix"].items() if share]
        each = succeeded // len(operations)
        histogram = {"sub_bucket_bits": 7, "count": each, "sum_ns": each * 1000,
                     "min_ns": 1000, "max_ns": 1000, "bins": [[1000, each]]}
        kinds = ("api", "response", "scheduling") if rate else ("api",)
        return {**cell, "batch_size": cell.get("batch_size", 16), "offered": succeeded,
                "completed": succeeded, "succeeded": succeeded,
                "exposure_ns": cell["seconds"] * 10**9, "started_unix_s": time.time(),
                "rejected": 0, "timeouts_or_unknown_mutations": 0, "errors_or_wrong_values": 0,
                "end": "time", "drain_seconds": 0.0,
                "refused_retries": {"retries": 2, "waited_ns": 3000},
                **({"offered_ops_per_second": rate} if rate else {}),
                "histograms": {f"{operation}.{kind}.success": histogram
                               for operation in operations for kind in kinds},
                "distributions": {f"{operation}.api.success": {"count": each, "mean_ns": 1000}
                                  for operation in operations},
                "client_cpu": {"process": {"cpu_ticks": 100}, "clock_ticks_per_second": 100}}

    def entry(self, name):
        return next((cell for cell in self.done if cell["name"] == name), None)

    def stop(self):
        pass


class FailingProcess(StandInProcess):
    """A client that ends before its first gate, as a missing binary does."""

    def _gate(self):
        self.code = 127


class CaseTest(unittest.TestCase):
    def run_aerospike(self, process, fleet_key="max-aerospike", case="C4096-max-aerospike"):
        """The case `case` of the fleet `fleet_key` through the controller with
        `process` as its clients; returns the case's receipt as written."""
        job = next(job for fleet in case_test.next_fleet_campaign.CUSTOM_FLEETS
                   if fleet["key"].endswith(fleet_key)
                   for job in case_test.next_fleet_campaign.fleet_cells(fleet["selection"])
                   if job["case_id"] == case)
        job = {key: value for key, value in job.items() if key != "restart_test"}
        StandInProcess.started = []
        with (tempfile.TemporaryDirectory() as temporary,
              mock.patch.object(cloud_controller, "command", case_test.fake_host),
              mock.patch.object(cloud_controller, "guarded",
                                lambda path, *_, **__: Path(path)),
              mock.patch.object(cloud_controller, "case_owner_job", lambda *_: {}),
              mock.patch.object(store_trial_case, "run_client", case_test.fake_client),
              mock.patch.object(store_trial_case, "run_two_clients", case_test.fake_client),
              mock.patch.object(store_trial_case, "traffic", lambda *_: ({}, None)),
              mock.patch.object(store_trial_case.aerospike_store, "apply", lambda *_: None),
              mock.patch.object(store_trial_case.time, "sleep", lambda _: None),
              mock.patch.object(max_test, "Process", process)):
            case_test.FAKE_VALUE_SIZE[0] = job["value_size"]
            controller = case_test.FleetController(Path(temporary), job["selection"], job)
            written = Path(temporary) / "cases" / job["case_id"] / "receipt.json"
            try:
                store_trial_case.run_case(controller, dict(job), cloud_controller)
            except RuntimeError:
                pass  # the receipt says what failed
            return job, json.loads(written.read_text())

    def test_a_case_whose_loads_never_ran_keeps_its_cells_and_fails(self):
        _, receipt = self.run_aerospike(FailingProcess)
        self.assertTrue(receipt["cells"])
        self.assertEqual(receipt["status"], "failed")
        self.assertIn("no maximum of get1", receipt["error"])
        self.assertIn("no read of every key after the writes", receipt["error"])

    def test_the_hot_key_job_runs_the_zipfian_mix_three_times_and_counts_refusals(self):
        _, receipt = self.run_aerospike(StandInProcess, "max-kvrocks-blob",
                                        "C4096-aerospike-zipf")
        self.assertEqual(receipt["status"], "completed")
        found = receipt["max_throughput"]
        self.assertEqual([cell["name"] for cell in found["cells"]],
                         [f"max-zipf-mixed-r{number}" for number in (1, 2, 3)])
        # Summed over the eight processes of each run.
        self.assertEqual(found["fixed"]["zipf-mixed"]["refused_retries"],
                         [{"retries": 16, "waited_ns": 24000}] * 3)

    def test_a_case_keeps_its_cells_and_measures_reads_before_writes(self):
        job, receipt = self.run_aerospike(StandInProcess)
        self.assertEqual(receipt["status"], "completed")
        found = receipt["max_throughput"]
        self.assertEqual(found["errors"], [])
        # Two flat doublings after the knee end the ladder.
        self.assertEqual({name: load.get("callers") for name, load in found["loads"].items()},
                         {"get1": 128, "get16": 128, "group16": 128, "put1": 128})
        self.assertEqual([step["callers"] for step in found["loads"]["get1"]["search"]],
                         [32, 64, 128, 256, 512])
        # Every read before the first write, each offered load after its maximum.
        writes = [bool(cell["load"] in ("put1", "zipf-mixed") or cell["load"].startswith("lat-put1"))
                  for cell in found["cells"]]
        self.assertEqual(writes, sorted(writes))
        order = [cell["load"] for cell in found["cells"]]
        self.assertLess(order.index("get1"), order.index("lat-get1-p50"))
        self.assertLess(order.index("put1"), order.index("lat-put1-p50"))
        offered = {name: load.get("offered_calls_per_second")
                   for name, load in found["fixed"].items()}
        # The common read rate is above this store's maximum of 128,000.
        self.assertEqual(offered, {"zipf-get1": None, "zipf-mixed": None,
                                   "lat-get1-p50": 64_000, "lat-get1-p80": 102_400,
                                   "lat-get1-common": None, "lat-put1-p50": 64_000,
                                   "lat-put1-p80": 102_400, "lat-put1-common": 80_000})
        self.assertIn("above", found["fixed"]["lat-get1-common"]["no_result"])
        self.assertTrue(found["fixed"]["lat-get1-p80"]["sustained"])
        self.assertEqual(found["fixed"]["lat-put1-common"]["calls_per_second"], [80_000, 80_000])
        self.assertEqual(sorted(found["fixed"]["zipf-mixed"]["latency"]), ["put", "read"])
        self.assertTrue(receipt["cells"])
        self.assertEqual(found["read_back_after_writes"], job["keys"])

    def assert_same_case(self, added, partner):
        """A case added to a maximum fleet runs as its partner rows: same data,
        memory and settings, the pinned big client, no loads."""
        for field in ("value_size", "keys", "server_memory_mib", "coordinator_memory_mib",
                      "settings_override"):
            self.assertEqual(added[field], partner[field], field)
        self.assertEqual(added["client_cpus"], store_matrix.NET_CLIENT_CPUS)
        self.assertFalse({"max_throughput", "restart_test"} & set(added))

    def names(self, job):
        return [cell["name"] for again in job["rereads"] for cell in again["cells"]]

    def test_the_added_16_kib_cells_match_the_stores_large_rows(self):
        for store in ("aerospike", "garnet"):
            with self.subTest(store):
                _, added = store_matrix.custom_jobs("s", f"max-{store}")
                large = next(job for job in store_matrix.custom_jobs("s", f"{store}-large")
                             if job["value_size"] == 16384)
                self.assert_same_case(added, large)
                # Every large-row cell but the batched read, which `-large-net` has.
                self.assertEqual(self.names(added),
                                 [name for name in self.names(large)
                                  if not name.startswith("read-c16-b16")])

    def test_the_kvrocks_write_check_runs_on_the_machine_of_the_4_kib_rows(self):
        _, check = store_matrix.custom_jobs("s", "kvrocks-1k")
        self.assertEqual(check["value_size"], 4096)
        self.assertNotIn("machine", store_matrix.CUSTOM_FLEET_FIELDS.get("kvrocks-1k", {}))
        self.assertEqual(check["settings_override"], {**store_matrix.KVROCKS_COMPANIONS,
                                                      **store_matrix.KVROCKS_SUBCOMPACTIONS})
        self.assertEqual(self.names(check),
                         [f"write-c{callers}-r{repeat}" for repeat in (1, 2, 3)
                          for callers in (16, 64)] + ["write-c64-1800s"])

    def test_the_subcompaction_case_writes_as_kvrocks_large_net_with_one_setting_more(self):
        _, added = store_matrix.custom_jobs("s", "max-kvrocks")
        partner = store_matrix.custom_jobs("s", "kvrocks-large-net")[0]
        self.assert_same_case(added, {**partner, "settings_override": {
            **partner["settings_override"], "rocksdb.max_subcompactions": "8"}})
        self.assertEqual(self.names(added),
                         [name for name in self.names(partner) if name.startswith("write-")])

    def test_value_files_on_run_the_cells_of_kvrocks_large_net(self):
        _, *added, values_off, _hot_key = store_matrix.custom_jobs("s", "max-kvrocks-blob")
        partners = store_matrix.custom_jobs("s", "kvrocks-large-net")
        self.assertEqual([job["value_size"] for job in added], [16384, 65536])
        for job, partner in zip(added, partners):
            self.assertEqual(job["store"], "kvrocks-blob")
            self.assertEqual(self.names(job), self.names(partner))
            self.assert_same_case(job, {**partner, "keys": job["keys"], "settings_override": {
                **partner["settings_override"], **store_matrix.KVROCKS_SUBCOMPACTIONS}})
        # And the 64 KiB writes of the rows with value files off, one setting more.
        partner = partners[1]
        self.assertEqual(values_off["store"], "kvrocks")
        self.assert_same_case(values_off, {**partner, "settings_override": {
            **partner["settings_override"], **store_matrix.KVROCKS_SUBCOMPACTIONS}})
        self.assertEqual(self.names(values_off),
                         [name for name in self.names(partner) if name.startswith("write-c16")])

    def test_blob_file_sizes_rerun_keeps_the_cells_of_the_published_value_file_rows(self):
        small, *large, maximum = store_matrix.custom_jobs("s", "kvrocks-blob-f")
        self.assertEqual([cell["name"] for cell in small["rereads"][0]["cells"]],
                         [cell["name"] for cell in store_matrix.cells_of(4096, "kvrocks-blob")])
        self.assertEqual(small["client_cpus"], store_matrix.NET_CLIENT_CPUS)
        # The write maximum is last, on a fill of its own and the whole client.
        self.assertNotIn("max_throughput", small)
        self.assertNotIn("client_cpus", maximum)
        self.assertEqual(maximum["max_parts"], ["writes"])
        self.assertEqual(maximum["settings_override"], small["settings_override"])
        for job, partner in zip(large, store_matrix.custom_jobs("s", "max-kvrocks-blob")[1:3]):
            self.assertEqual(self.names(job), self.names(partner))
        found = {job["value_size"]: (job["settings_override"]["rocksdb.target_file_size_base"],
                                     job["settings_override"]["rocksdb.max_bytes_for_level_base"],
                                     job["settings_override"]["rocksdb.max_subcompactions"])
                 for job in (small, *large)}
        self.assertEqual(found, {4096: ("4", "33554432", "8"), 16384: ("1", "8388608", "8"),
                                 65536: ("1", "8388608", "8")})


if __name__ == "__main__":
    unittest.main()
