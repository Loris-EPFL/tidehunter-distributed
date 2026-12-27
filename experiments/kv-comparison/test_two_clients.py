import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import store_trial_case
import two_clients


def histogram(values):
    """Buckets as `report::Histogram<7>` fills them."""
    bins = {}
    for value in values:
        exponent = max(1, value).bit_length() - 1
        shift = exponent - 7
        index = value if exponent <= 7 else (shift << 7) + (value >> shift)
        bins[index] = bins.get(index, 0) + 1
    return {"sub_bucket_bits": 7, "count": len(values), "sum_ns": sum(values),
            "min_ns": min(values), "max_ns": max(values), "bins": sorted(bins.items())}


def part(values, exposure_ns, concurrency=8, ticks=100):
    return {"name": "read-c16-r1", "seconds": 60, "batch_size": 1, "mix": {}, "concurrency": concurrency,
            "offered": len(values), "completed": len(values), "succeeded": len(values), "rejected": 0,
            "timeouts_or_unknown_mutations": 0, "errors_or_wrong_values": 0, "end": "time",
            "exposure_ns": exposure_ns, "drain_seconds": 0.0, "started_unix_s": 1.0,
            "refused_retries": {"retries": 0, "waited_ns": 0},
            "histograms": {"read.api.success": histogram(values)},
            "client_cpu": {"clock_ticks_per_second": 100, "process": {"cpu_ticks": ticks}}}


class TwoClientsTest(unittest.TestCase):
    def test_quantiles_of_the_merged_cell_are_those_of_all_samples(self):
        fast = [20_000 + 7 * i for i in range(9_900)]
        slow = [5_000_000 + 1_000 * i for i in range(100 + 300)]
        merged = two_clients.merge_cell([part(fast, 10**9), part(slow, 10**9)])
        samples = sorted(fast + slow)
        found = merged["distributions"]["read.api.success"]
        for numerator, denominator, name in ((50, 100, "p50"), (99, 100, "p99"), (999, 1000, "p999")):
            exact = samples[-(-len(samples) * numerator // denominator) - 1]
            upper = found[f"{name}_upper_bound_ns"]
            self.assertTrue(exact <= upper <= exact + exact // 128, (name, exact, upper))
        self.assertEqual(found["count"], len(samples))
        self.assertEqual(found["mean_ns"], sum(samples) // len(samples))
        self.assertEqual((found["min_ns"], found["max_ns"]), (samples[0], samples[-1]))

    def test_rates_add_and_the_busier_client_gives_the_cpu(self):
        merged = two_clients.merge_cell(
            [part([10] * 1000, 10**9, ticks=300), part([10] * 1000, 2 * 10**9, ticks=1900)])
        self.assertAlmostEqual(merged["succeeded"] * 1e9 / merged["exposure_ns"], 1500, places=2)
        self.assertEqual(merged["concurrency"], 16)
        self.assertEqual(merged["client_cpu"]["process"]["cpu_ticks"], 1900)

    def test_a_failed_client_leaves_no_rate(self):
        failed = {**part([10], 10**9), "error": "a store call failed", "errors_or_wrong_values": 1}
        merged = two_clients.merge_cell([part([10], 10**9), failed])
        self.assertNotIn("exposure_ns", merged)
        self.assertNotIn("succeeded", merged)
        self.assertEqual(merged["errors_or_wrong_values"], 1)

    def test_callers_and_keys_are_split_without_overlap(self):
        def cell(name, callers):
            return {"name": name, "concurrency": callers}

        config = {"dataset": {"keys": 101}, "execution": {"concurrency": 64},
                  "phases": {"cells": [cell("x-not-measured", 1), cell("read-c1", 1),
                                       cell("read-c64", 64), cell("read-c5", 5)]}}
        parts = [two_clients.split_config(config, index) for index in range(2)]
        callers = [{c["name"]: c["concurrency"] for c in p["phases"]["cells"]} for p in parts]
        self.assertEqual(callers[0], {"x-not-measured": 1, "read-c1": 1, "read-c64": 32, "read-c5": 3})
        self.assertEqual(callers[1], {"x-not-measured": 1, "read-c64": 32, "read-c5": 2})
        self.assertEqual([p["phases"]["key_range"] for p in parts], [[0, 51], [51, 101]])
        self.assertNotEqual(parts[0]["execution"]["generator_stream"],
                            parts[1]["execution"]["generator_stream"])

    def test_the_key_split_keeps_a_fill_batch_whole(self):
        config = {"dataset": {"keys": 1000}, "execution": {"concurrency": 64},
                  "phases": {"preload": True, "preload_batch": 64, "cells": [
                      {"name": "x-not-measured", "concurrency": 1}]}}
        parts = [two_clients.split_config(config, index) for index in range(2)]
        self.assertEqual([p["phases"]["key_range"] for p in parts], [[0, 512], [512, 1000]])

    def test_a_short_session_reads_back_the_keys_its_cells_ask_for(self):
        config = {"dataset": {"keys": 100}, "execution": {"concurrency": 64},
                  "phases": {"preload": False, "cells": [
                      {"name": "read-c16-rp", "concurrency": 16, "read_back_keys": 9}]}}
        parts = [two_clients.split_config(config, index) for index in range(2)]
        self.assertEqual([p["phases"]["key_range"] for p in parts], [[0, 5], [5, 9]])
        self.assertNotIn("read_back_keys", parts[0]["phases"]["cells"][0])

    def test_a_run_on_one_client_starts_it_with_the_read_back_applied(self):
        config = {"dataset": {"keys": 100}, "phases": {"cells": [
            {"name": "read-c16-rp", "concurrency": 16, "read_back_keys": 9}]}}
        job = {"store": "aerospike", "case_id": "C4096-aerospike", "coordinator_memory_mib": 1}
        with tempfile.TemporaryDirectory() as temporary:
            controller = SimpleNamespace(config={"binary": "true"}, local_mode=True,
                                         root=Path(temporary), remaining=lambda: 60)
            store_trial_case.run_client(controller, job, config, Path(temporary), 60,
                                        lambda: None, None)
            written = json.loads((Path(temporary) / "config.json").read_text())
        self.assertEqual(written["phases"]["key_range"], [0, 9])
        self.assertNotIn("read_back_keys", written["phases"]["cells"][0])

    def test_one_client_reads_back_the_keys_its_cells_ask_for(self):
        config = {"dataset": {"keys": 100}, "phases": {"cells": [
            {"name": "read-c16-rp", "concurrency": 16, "read_back_keys": 9}]}}
        part = two_clients.one_client(config)
        self.assertEqual(part["phases"]["key_range"], [0, 9])
        self.assertNotIn("read_back_keys", part["phases"]["cells"][0])
        self.assertIn("read_back_keys", config["phases"]["cells"][0])


if __name__ == "__main__":
    unittest.main()
