import contextlib
import json
import lzma
import struct
import tempfile
import unittest
from pathlib import Path

import store_matrix
import store_trial_sui
import sui_trace_prepare


def table(directory, name, header, *rows):
    lines = [header] + [",".join(str(value) for value in row) for row in rows]
    (Path(directory) / f"{name}.csv").write_text("\n".join(lines) + "\n")


class TraceTests(unittest.TestCase):
    def sample(self, directory):
        table(directory, "windows", "window,first_checkpoint", (0, 100))
        table(directory, "transactions",
              "window,checkpoint,index,transaction_bytes,effects_bytes,events_bytes",
              (0, 100, 0, 10, 20, 0), (0, 100, 1, 1, 1, 1), (0, 101, 0, 5, 5, 5))
        table(directory, "output_objects",
              "window,checkpoint,transaction_index,object_id,version,bcs_bytes",
              (0, 100, 0, "a", 1, 300), (0, 100, 1, "b", 1, 400), (0, 101, 0, "a", 2, 300))
        table(directory, "input_objects",
              "window,checkpoint,transaction_index,object_id,version,version_created_checkpoint",
              (0, 100, 1, "a", 1, 100),      # written by the same checkpoint
              (0, 101, 0, "a", 1, 100), (0, 101, 0, "b", 1, 100), (0, 101, 0, "c", 9, ""))

    def test_frames_are_checkpoints_and_reads_are_of_earlier_ones(self):
        with tempfile.TemporaryDirectory() as directory:
            self.sample(directory)
            sizes, frames, lengths, reads, stats = sui_trace_prepare.build(directory)
        # Each transaction's objects, then its own record.
        self.assertEqual(list(sizes), [300, 30, 400, 3, 300, 15])
        self.assertEqual(list(frames), [4, 2])
        self.assertEqual((list(lengths), list(reads)), ([2], [0, 2]))
        self.assertEqual(stats["left_out"], {"inputs_written_before_the_window": 1,
                                             "inputs_written_in_the_same_checkpoint": 1})
        self.assertEqual(stats["object_size"]["median"], 300)
        data = sui_trace_prepare.encode(sizes, frames, lengths, reads)
        self.assertEqual(data[:8], b"SUITRC1\n")
        self.assertEqual(struct.unpack_from("<4I", data, 8), (6, 2, 1, 2))
        self.assertEqual(len(data), 24 + 4 * (6 + 2 + 1 + 2))

    def test_a_part_of_the_sample_without_an_earlier_read_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            self.sample(directory)
            with self.assertRaisesRegex(ValueError, "no read"):
                sui_trace_prepare.build(directory, checkpoints=1)


class FakeClient:
    """Answers reads as a database that returns every value."""

    def __init__(self):
        self.commands = []

    def command(self, op, seconds, **fields):
        self.commands.append((op, fields))
        latency = {"p50_ns": 1, "p99_ns": 2, "p999_ns": 3}
        side = {"observation": {"live_nvmeof": None}}
        if fields.get("set") == "shuffled":
            done = len(self.commands)
            before, side = ({"observation": {"live_nvmeof": {
                "completed_read_ops": 5 * reads, "completed_read_bytes": 4096 * reads}}}
                for reads in (done - 1, done))
        else:
            before = side
        return {"op": op, "wrong": 0, "missing": 0, "errors": 0, "values": 10, "multigets": 2,
                "value_bytes": 100, "elapsed_ns": 30_000_000_000, "whole_set": True,
                "latency": latency, "latency_two_or_more": latency, "before": before, "after": side}


class RowTests(unittest.TestCase):
    def rows(self, client, **kwargs):
        dropped, kept = [], []
        read_bytes = iter(range(0, 10**9, 4096))

        @contextlib.contextmanager
        def cold():
            yield {"cache_dropped_throughout": True}
            dropped.append(client.commands[-1][1]["set"])

        store_trial_sui.read_rows(client, "distributed", "s0", cold,
                                  lambda: [next(read_bytes)], kept.append, callers=(1,), **kwargs)
        return dropped, kept

    def test_each_cold_row_reads_with_the_cache_dropped_and_warm_rows_after_priming(self):
        client = FakeClient()
        dropped, kept = self.rows(client)
        self.assertEqual(dropped, ["recorded", "shuffled"])
        self.assertEqual([(row["temperature"], row["set"]) for row in kept],
                         [("cold", "recorded"), ("cold", "shuffled"),
                          ("warm", "recorded"), ("warm", "shuffled")])
        # A pass before the cold rows and one before the warm ones are no rows.
        self.assertEqual([fields["once"] for _, fields in client.commands],
                         [True, False, False, True, False, False])
        table = store_trial_sui.summaries(kept)
        row = table["distributed-s0-cold-recorded-c1"]
        self.assertEqual((row["values"], row["values_per_multiget"]), (10, 5.0))
        self.assertEqual(row["device_bytes_per_value_byte"], 4096 / 100)
        self.assertTrue(row["cache_dropped_throughout"])
        self.assertNotIn("commands_per_multiget", row)
        row = table["distributed-s0-cold-shuffled-c1"]
        self.assertEqual((row["commands_per_multiget"], row["values_per_command"],
                          row["merged_members"]), (2.5, 2.0, 5))

    def test_warm_rows_are_left_out_when_time_runs_short(self):
        client = FakeClient()
        _, kept = self.rows(client, warm=lambda: False)
        self.assertEqual([row["temperature"] for row in kept], ["cold", "cold"])

    def test_a_wrong_value_ends_the_job_after_the_row_is_kept(self):
        client = FakeClient()
        client.command = lambda op, seconds, **fields: {
            "wrong": 0 if fields["once"] else 1, "missing": 0, "errors": 0,
            "first_problem": "record 3", "multigets": 1, "values": 1, "elapsed_ns": 1,
            "whole_set": True}
        kept = []
        with self.assertRaisesRegex(RuntimeError, "record 3"):
            store_trial_sui.read_rows(client, "single", "s1",
                                      lambda: contextlib.nullcontext({}), lambda: [0],
                                      kept.append, callers=(1,))
        self.assertEqual(len(kept), 1)


class MovedTests(unittest.TestCase):
    def test_the_whole_load_moved_only_once_every_file_that_held_it_is_gone(self):
        def side(retired, written):
            return {"counters": {"wal_retired_files": retired, "relocation_written_bytes": written}}

        load, files = {"value_bytes": 1000}, [["a/wal_0"], ["b/wal_0"]]
        # As many files retired as owners, but junk's, not the load's.
        left = store_trial_sui.files_left(files, [["a/wal_2"], ["b/wal_0", "b/wal_2"]])
        moved = store_trial_sui.share_moved(load, files, left, side(0, 0), side(2, 400))
        self.assertEqual(moved["share"], 0.4)
        left = store_trial_sui.files_left(files, [["a/wal_2"], ["b/wal_2"]])
        moved = store_trial_sui.share_moved(load, files, left, side(0, 0), side(2, 400))
        self.assertEqual(moved["share"], 1.0)


class PlanTests(unittest.TestCase):
    def test_the_job_follows_the_rows_of_the_max_fleet(self):
        jobs = store_matrix.custom_jobs("selection", "max-tidehunter")
        # Main's ceiling for the job.
        # The hold before the first fill is Main's look into the machines, not the job.
        seconds = jobs[0]["case_limit_seconds"] - jobs[0]["hold_before_fill_seconds"]
        self.assertLessEqual(seconds * 4 * store_matrix.VM_USD_PER_HOUR, 13 * 3600)
        # The trace runs first: the maximum case's last parts may leave the fleet unfit.
        self.assertEqual([bool(job.get("sui_trace")) for job in jobs], [True, False])
        trace, rows = jobs
        # The owners and the client are those of the fleet's rows.
        for key in ("keys", "owner_wal_geometry", "live_io_queues", "live_io_queue_size",
                    "server_memory_mib", "coordinator_cache_bytes"):
            self.assertEqual(trace[key], rows[key], key)
        config = store_trial_sui.trace_config(trace, {"kind": "tidehunter", "options": {}}, "t.bin")
        self.assertEqual(config["max_batch_records"], 512)


if __name__ == "__main__":
    unittest.main()
