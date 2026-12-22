"""Network and engine byte counters taken between phases."""
from pathlib import Path
import tempfile
import unittest

import fabric_counters
import paper_campaign


def host(root, value, drop=()):
    device = Path(root) / "class/infiniband/irdma0"
    files = {f"device/net/rdma0/statistics/{name}": value for name in fabric_counters.NETDEV}
    files |= {f"ports/1/hw_counters/{name}": value * 2 for name in fabric_counters.IRDMA}
    for name, number in files.items():
        path = device / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.name in drop:
            path.unlink(missing_ok=True)
        else:
            path.write_text(f"{number}\n")
    return fabric_counters.sample(Path(root))


class FabricCounterTest(unittest.TestCase):
    def test_deltas_of_netdev_and_irdma_counters(self):
        with tempfile.TemporaryDirectory() as temp:
            before, after = host(temp, 10), host(temp, 25)
        totals, reasons = fabric_counters.delta(before, after)
        self.assertEqual((totals["tx_bytes"], totals["OutRdmaSends"]), (15, 30))
        self.assertEqual(reasons, {})

    def test_a_missing_or_backward_counter_is_unavailable_not_zero(self):
        with tempfile.TemporaryDirectory() as temp:
            before = host(temp, 10, drop=("OutRdmaReads",))
            after = host(temp, 5, drop=("OutRdmaReads",))
        self.assertTrue(any("OutRdmaReads" in reason for reason in before["missing"]))
        totals, reasons = fabric_counters.delta(before, after)
        self.assertNotIn("tx_bytes", totals)
        self.assertNotIn("OutRdmaReads", totals)
        self.assertIn("backwards", reasons["tx_bytes"])
        self.assertIn("missing", reasons["OutRdmaReads"])

    def test_a_host_without_rdma_device_reports_why(self):
        with tempfile.TemporaryDirectory() as temp:
            sample = fabric_counters.sample(Path(temp))
        self.assertIn("no RDMA device", sample["missing"][0])
        totals, reasons = fabric_counters.delta(sample, sample)
        self.assertEqual(totals, {})
        self.assertEqual(set(reasons), set(fabric_counters.FIELDS))


class EngineIoTest(unittest.TestCase):
    def test_a_never_used_vector_is_zero_only_when_the_engine_is_scraped(self):
        before = {"local_wal_write_bytes": 100.0}
        after = {"local_wal_write_bytes": 612.0, "local_read_bytes": 4096.0}
        deltas = paper_campaign._engine_io_deltas(before, after)
        self.assertEqual(deltas["local_wal_write_bytes"], 512)
        self.assertEqual(deltas["local_read_bytes"], 4096)
        self.assertEqual(deltas["local_index_flush_bytes"], 0)
        self.assertNotIn("fabric_write_bytes", deltas)
        self.assertNotIn("local_read_bytes",
                         paper_campaign._engine_io_deltas({"fabric_write_bytes": 1.0},
                                                          {"fabric_write_bytes": 3.0}))
        self.assertIsNone(paper_campaign._engine_io_deltas(None, after))


if __name__ == "__main__":
    unittest.main()
