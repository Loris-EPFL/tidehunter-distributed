import json
import tempfile
import unittest
from pathlib import Path

import sui_catchup


class CatchUpTests(unittest.TestCase):
    def test_parts_are_equal_ranges_after_the_warm_up(self):
        job = dict(catch_up=dict(warmup_checkpoints=10, ranges=3, range_checkpoints=20))
        warmup, ends = sui_catchup.plan(job, 100)
        self.assertEqual((warmup, ends), (110, [130, 150, 170]))

    def test_a_part_is_timed_between_interpolated_boundary_crossings(self):
        samples = [dict(t=float(t), checkpoint=c)
                   for t, c in ((0, 100), (2, 108), (4, 118), (6, 138), (8, 150))]
        row, = sui_catchup.parts(samples, 110, [130])
        # 110 is crossed at 2.4 s, 130 at 5.2 s.
        self.assertAlmostEqual(row["seconds"], 2.8)
        self.assertAlmostEqual(row["checkpoints_per_second"], 20 / 2.8)
        unfinished, = sui_catchup.parts(samples, 110, [160])
        self.assertIsNone(unfinished["checkpoints_per_second"])

    def test_only_perpetual_and_checkpoints_stay_on_owners(self):
        with tempfile.TemporaryDirectory() as temporary:
            names = [*sui_catchup.OWNER_STORES, "live/store/epoch_1349", "live/store/epoch_1350"]
            document = dict(root="/r", databases={name: dict(id=name) for name in names})
            (Path(temporary) / "config.json").write_text(json.dumps(document))
            kept = sui_catchup.store_config(temporary, "/r")
            self.assertEqual(sorted(kept["databases"]), sorted(sui_catchup.OWNER_STORES))
            del document["databases"]["live/checkpoints"]
            (Path(temporary) / "config.json").write_text(json.dumps(document))
            with self.assertRaises(sui_catchup.CatchUpError):
                sui_catchup.store_config(temporary, "/r")
        self.assertEqual(sui_catchup.store_config(None, "/r"), dict(root="/r", databases={}))


if __name__ == "__main__":
    unittest.main()
