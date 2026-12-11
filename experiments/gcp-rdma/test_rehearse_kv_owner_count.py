"""Local owner-count admission on the rehearsal route."""
import os
import unittest
from unittest import mock

import rehearse_kv


def cell(owner_count):
    job = {"case_id": f"fair-{owner_count}", "backend": "tidehunter",
           "durability_tier": "native", "keys": 1024}
    if owner_count is not None:
        job["owner_count"] = owner_count
    return job


class QualificationCell(unittest.TestCase):
    def test_a_replay_cell_becomes_a_synthetic_count_bound_probe(self):
        replay = {"case_id": "replay-1", "backend": "tidehunter", "case_kind": "mainnet_replay",
                  "repetitions": 4096, "minimum_measurement_seconds": 15,
                  "checkpoint_pipeline_depth": 4, "replay_node_db_id": 0,
                  "measurement_sizing": {"case_deadline_seconds": 600},
                  "measurement_seconds": 0, "warmup_seconds": 0,
                  "warmup_operations": 0, "measurement_operations": 1}
        probe = rehearse_kv.qualification_cell(replay)
        self.assertEqual(probe["case_id"], "replay-1-qualify")
        self.assertEqual(probe["keys"], 16)
        for dropped in ("case_kind", "measurement_sizing", "repetitions",
                        "minimum_measurement_seconds", "checkpoint_pipeline_depth",
                        "replay_node_db_id"):
            self.assertNotIn(dropped, probe)
        self.assertIsNone(probe["measurement_seconds"])
        self.assertIsNone(probe["warmup_seconds"])
        self.assertIsNone(probe["offered_ops_per_second"])
        self.assertEqual(probe["mix"]["read"], 100)

    def test_a_cell_with_a_zero_window_is_also_count_bound(self):
        probe = rehearse_kv.qualification_cell({"case_id": "synthetic-1", "keys": 4096,
                                                "measurement_seconds": 0,
                                                "warmup_seconds": 0})
        self.assertIsNone(probe["measurement_seconds"])
        self.assertIsNone(probe["warmup_seconds"])
        self.assertEqual(probe["measurement_operations"], 32)


class PrepareCellOwnerCount(unittest.TestCase):
    def test_the_local_rehearsal_honors_one_two_or_five_owners(self):
        with mock.patch.dict(os.environ, {"TH_LOCAL_UNREVIEWED_CELLS": "1"}):
            for count in (1, 2, 5):
                prepared = rehearse_kv.prepare_cell(cell(count), "abc123", 1024)
                self.assertEqual(prepared["owner_count"], count)
        self.assertEqual(rehearse_kv.prepare_cell(cell(None), "abc123", 1024)["owner_count"], 5)

    def test_a_non_default_owner_count_needs_the_local_guard(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            for count in (1, 2):
                with self.assertRaisesRegex(rehearse_kv.RehearsalError,
                                            "TH_LOCAL_UNREVIEWED_CELLS"):
                    rehearse_kv.prepare_cell(cell(count), "abc123", 1024)
        with mock.patch.dict(os.environ, {"TH_LOCAL_UNREVIEWED_CELLS": "1"}):
            for count in (3, 4, 0):
                with self.assertRaisesRegex(rehearse_kv.RehearsalError, "admits 1, 2 or 5"):
                    rehearse_kv.prepare_cell(cell(count), "abc123", 1024)


if __name__ == "__main__":
    unittest.main()
