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

    def __init__(self, elapsed_ms):
        self.elapsed_ms = elapsed_ms
        self.commands = []

    def command(self, op, seconds, **fields):
        self.commands.append((op, fields))
        latency = {"p50_ns": 1, "p99_ns": 2, "p999_ns": 3}
        side = {"observation": {"live_nvmeof": None}}
        if self.commands[-1][1].get("set") == "shuffled":
            done = len(self.commands)
            before, side = ({"observation": {"live_nvmeof": {
                "completed_read_ops": 5 * reads, "completed_read_bytes": 4096 * reads}}}
                for reads in (done - 1, done))
        else:
            before = side
        return {"op": op, "wrong": 0, "missing": 0, "errors": 0, "values": 10, "multigets": 2,
                "value_bytes": 100, "elapsed_ns": self.elapsed_ms * 1_000_000, "whole_set": True,
                "latency": latency, "latency_two_or_more": latency, "before": before, "after": side}


class RowTests(unittest.TestCase):
    def rows(self, client):
        drops, kept = [], []
        read_bytes = iter(range(0, 10**9, 4096))
        store_trial_sui.read_rows(client, "distributed", "s0", lambda: drops.append(len(client.commands)),
                                  lambda: [next(read_bytes)], kept.append, callers=(1,), seconds=30)
        return drops, kept

    def test_a_short_cold_pass_is_repeated_from_a_dropped_cache(self):
        client = FakeClient(elapsed_ms=12_000)
        drops, kept = self.rows(client)
        cold = [row for row in kept if row["temperature"] == "cold"]
        self.assertEqual([(row["set"], row["pass"]) for row in cold],
                         [(name, number) for name in ("recorded", "shuffled") for number in range(3)])
        self.assertEqual(len(drops), 6)
        self.assertEqual([fields["millis"] for _, fields in client.commands[:3]],
                         [30_000, 18_000, 6_000])
        # The warm rows follow one priming pass that is no row.
        self.assertEqual(len(client.commands), 6 + 1 + 2)
        table = store_trial_sui.summaries(kept)
        row = table["distributed-s0-cold-recorded-c1"]
        self.assertEqual((row["passes"], row["values"], row["values_per_multiget"]), (3, 30, 5.0))
        self.assertEqual(row["device_bytes_per_value_byte"], 3 * 4096 / 300)
        self.assertNotIn("commands_per_multiget", row)
        row = table["distributed-s0-cold-shuffled-c1"]
        self.assertEqual((row["commands_per_multiget"], row["values_per_command"],
                          row["merged_members"]), (2.5, 2.0, 15))

    def test_a_wrong_value_ends_the_job_after_the_row_is_kept(self):
        client = FakeClient(elapsed_ms=60_000)
        client.command = lambda op, seconds, **fields: {
            "wrong": 1, "missing": 0, "errors": 0, "first_problem": "record 3", "elapsed_ns": 1,
            "values": 1}
        kept = []
        with self.assertRaisesRegex(RuntimeError, "record 3"):
            store_trial_sui.read_rows(client, "single", "s1", lambda: None, lambda: [0],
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
        self.assertEqual([bool(job.get("sui_trace")) for job in jobs], [False, True])
        rows, trace = jobs
        # The owners and the client are those of the fleet's rows.
        for key in ("keys", "owner_wal_geometry", "live_io_queues", "live_io_queue_size",
                    "server_memory_mib", "coordinator_cache_bytes"):
            self.assertEqual(trace[key], rows[key], key)
        config = store_trial_sui.trace_config(trace, {"kind": "tidehunter", "options": {}}, "t.bin")
        self.assertEqual(config["max_batch_records"], 512)


if __name__ == "__main__":
    unittest.main()
