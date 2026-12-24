"""The campaign report over the evidence of desktop rehearsal 95321acc.

The fixture holds the files the report reads from six paper cells and the W2 and
W2N restores, and the package manifest and tool receipts of their binaries.
"""
import json
from pathlib import Path
import shutil
import tarfile
import tempfile
import unittest
from unittest import mock

import next_fleet_report as report

FIXTURE = Path(__file__).resolve().parent / "fixtures/rehearsal-95321acc.tar.xz"
READ_CELL = "REH-NXW1-paper-next-w1-4096"


class ReportTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.evidence = Path(cls.temp.name)
        with tarfile.open(FIXTURE) as bundle:
            bundle.extractall(cls.evidence, filter="data")
        cls.manifest = json.loads((cls.evidence / "manifest.json").read_text())
        cls.receipts = [json.loads(path.read_text())
                        for path in cls.evidence.glob("*.build.json")]
        # The fixture ran the four rows of its time: its cells are its own jobs.
        jobs = {}
        for path in (cls.evidence / "round").glob("*/receipt.json"):
            job = json.loads(path.read_text())["job"]
            size = None if job["selection"] in report.RESTORE else job["value_size"]
            jobs[(job["selection"], size)] = job
        cls.definitions = mock.patch.object(report, "definitions", lambda rehearsal: jobs)
        cls.definitions.start()
        # It also ran the 8 MiB WAL files of its time.
        cls.geometry = mock.patch.dict(
            report.matched_settings.DESKTOP_REHEARSAL_VALUES,
            wal_file_size=2 * (4 * 1024 * 1024 + 4096),
            owner_wal_file_bytes=8 * 1024 * 1024)
        cls.geometry.start()

    @classmethod
    def tearDownClass(cls):
        cls.geometry.stop()
        cls.definitions.stop()
        cls.temp.cleanup()

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def round(self, name):
        target = self.root / name
        shutil.copytree(self.evidence / "round", target)
        return target

    def cell(self, round_path, prefix):
        return next(path for path in round_path.iterdir() if path.name.startswith(prefix))

    def edit(self, path, change):
        value = json.loads(path.read_text())
        change(value)
        path.write_text(json.dumps(value))

    def build(self, rounds, **options):
        out = self.root / "report"
        report.build({name: [path] for name, path in rounds.items()}, out,
                     manifest=self.manifest, rehearsal=True,
                     tool_receipts=self.receipts, **options)
        values = json.loads((out / "values.json").read_text())
        return (out / "report.md").read_text(), {
            (metric, row["value"], row["workload"]): row
            for metric, rows in values.items() for row in rows}

    def line(self, text, title, value, workload):
        section = text.split(f"**{title} (", 1)[1].split("\n**", 1)[0]
        return next(row for row in section.splitlines()
                    if row.startswith(f"| {value} | {workload} |"))

    def test_one_round_reports_every_value_and_judges_it_against_noise(self):
        text, values = self.build({"r1": self.round("r1")})
        row = values[("throughput", "4 KiB", "read-c1")]
        self.assertEqual(round(row["distributed"][0]), 46485)
        self.assertIn("| clear: distributed/single = 0.116 (1 run) |",
                      self.line(text, "Throughput", "4 KiB", "read-c1"))
        # A claimed metric names both ranges; p99.9 is shown and claims nothing.
        self.assertRegex(self.line(text, "Latency p50", "4 KiB", "read-c1"),
                         r"clear: distributed/single = \S+; distributed \[\d.* to .*\], "
                         r"single node \[\d.* to .*\] \(1 run\)")
        self.assertIn("| shown only: distributed/single = ",
                      self.line(text, "Latency p99.9", "4 KiB", "read-c1"))
        self.assertIn("20 phase pairs compared", text)
        self.assertIn("- Rounds: r1 (desktop rehearsal: a correctness check", text)
        self.assertIn("95321acc1a62bc087ed6767b25b798729d06c904", text)
        self.assertEqual(round(values[("restore_s", "restore", "restore")]["distributed"][0]), 214)
        # The rehearsal predates the between-phase samples.
        self.assertEqual(values[("cpu_total", "4 KiB", "read-c1")]["distributed"], [None])
        self.assertTrue((self.root / "report/figures/throughput.pdf").is_file())
        self.assertIn(r"\begin{longtable}",
                      (self.root / "report/tables/p99.tex").read_text())

    def throughput(self, round_path, workload, factor):
        """Scale one 4 KiB throughput of the single node against the distributed one."""
        cell = self.cell(round_path, READ_CELL.replace("NXW1", "NXW3").replace("w1", "w3"))
        phases = json.loads((self.cell(round_path, READ_CELL) / "paper_result.json")
                            .read_text())["phases"]
        value = next(p for p in phases if p["workload"]["name"] == workload)["ops_per_second"]

        def change(result):
            phase = next(p for p in result["phases"] if p["workload"]["name"] == workload)
            phase["ops_per_second"] = value * factor

        self.edit(cell / "paper_result.json", change)

    def test_close_claim_rows_are_the_repeat_list_with_the_writes_before_them(self):
        first = self.round("r1")
        self.throughput(first, "mix50-c8", 1.01)
        self.throughput(first, "read-c16-post", 1.01)
        out = self.root / "report"
        plan = report.build({"r1": [first]}, out, manifest=self.manifest, rehearsal=True,
                            tool_receipts=self.receipts)
        text = (out / "report.md").read_text()
        self.assertRegex(self.line(text, "Throughput", "4 KiB", "mix50-c8"),
                         r"close: distributed/single = 0.99; .* \(within twice the noise of ")
        cell = plan[(report.campaign.W1A, 4096)]
        # A check row is never repeated, and no write after the row is needed.
        self.assertEqual((cell["rows"], cell["phases"]), (["mix50-c8"], ["mix50-c8"]))
        self.assertIn((report.campaign.W3A, 4096), plan)
        self.assertIn("| total |", text)
        # A claim read after the writes brings every one of them, and no read.
        with mock.patch.dict(report.CLAIMS, {"read-c16-post": ("throughput",)}):
            plan = report.build({"r1": [first]}, out, manifest=self.manifest, rehearsal=True,
                                tool_receipts=self.receipts)
        self.assertEqual(plan[(report.campaign.W1A, 4096)]["phases"],
                         ["mix50-c8", "write-batch-k4-c16", "read-c16-post"])

    def test_a_later_round_holds_exactly_the_repeat_list(self):
        first = self.round("r1")
        self.throughput(first, "mix50-c8", 1.01)
        with self.assertRaisesRegex(report.ReportError, "unexpected cell"):
            self.build({"r1": first, "r2": self.round("r2")})
        plan = report.build({"r1": [first]}, self.root / "report", manifest=self.manifest,
                            rehearsal=True, tool_receipts=self.receipts)
        second = self.round("r3")
        for path in list(second.iterdir()):
            receipt = json.loads((path / "receipt.json").read_text())
            job = receipt["job"]
            key = (job["selection"], None if job["selection"] in report.RESTORE
                   else job["value_size"])
            if key not in plan:
                shutil.rmtree(path)
                continue
            if job["selection"] not in report.RESTORE:
                self.edit(path / "paper_result.json", lambda result, phases=plan[key]["phases"]:
                          result.update(phases=[p for p in result["phases"]
                                                if p["workload"]["name"] in phases]))
        text, _ = self.build({"r1": first, "r2": second})
        line = self.line(text, "Throughput", "4 KiB", "mix50-c8")
        self.assertIn("close:", line)
        self.assertIn("not repeated", self.line(text, "Throughput", "4 KiB", "write-batch-k4-c16"))
        missing = next(second.iterdir())
        shutil.rmtree(missing)
        with self.assertRaisesRegex(report.ReportError, "lacks cells"):
            self.build({"r1": first, "r2": second})

    def test_reduced_queues_make_only_their_cell_not_comparable(self):
        rounds = self.round("r1")

        def reduce(result):
            phase = next(p for p in result["phases"] if p["workload"]["name"] == "read-c1")
            phase["queue_geometry"] = {"reduced": [{"line": "live archive budget gate reduced"}]}

        self.edit(self.cell(rounds, READ_CELL) / "paper_result.json", reduce)
        text, _ = self.build({"r1": rounds})
        for workload in ("read-c1", "mix50-c8"):
            self.assertIn("| not comparable (NVMe queues reduced) |",
                          self.line(text, "Throughput", "4 KiB", workload))
        self.assertIn("clear:", self.line(text, "Throughput", "16 KiB", "read-c1"))
        self.assertIn("NOT COMPARABLE: 4 KiB (round r1 read-c1: live archive budget gate", text)
        # A campaign's distributed phase without the record is refused.
        case = {(report.campaign.W1A, 4096): {"result": {"phases": [
            {"workload": {"name": "read-c1"}}]}}}
        with self.assertRaisesRegex(report.ReportError, "no record"):
            report.queue_reductions({"r1": case}, rehearsal=False)

    def test_implausible_rows_are_suspicious(self):
        rounds = self.round("r1")

        def counters(result):
            for phase in result["phases"]:
                phase["engine_io"] = {"fabric_read_bytes": 100, "fabric_recovery_read_bytes": 0}

        for prefix in (READ_CELL, READ_CELL.replace("NXW1", "NXW3").replace("w1", "w3")):
            self.edit(self.cell(rounds, prefix) / "paper_result.json", counters)
        text, _ = self.build({"r1": rounds})
        for title in ("Throughput", "Latency p50"):
            self.assertIn("suspicious:", self.line(text, title, "4 KiB", "read-c1"))
        self.assertIn("B read over the fabric per operation", text)

    def test_an_archived_cell_with_the_removed_polled_row_is_reported(self):
        rounds = self.round("r1")
        cell = self.cell(rounds, READ_CELL)
        row = "sweep-read-c1-polled"
        geometry = {"requested": None, "reduced": [],
                    "archive": [{"io_queues": 1, "queue_size": 64, "poll_queues": 0}]}

        def add_to_job(receipt):
            workloads = receipt["job"]["paper"]["workloads"]
            first = next(w for w in workloads if w["name"] == "read-c1")
            workloads.insert(1, {**first, "name": row, "live_poll_queues": 1,
                                 "live_polled_writes": False})

        def add_to_result(result):
            for phase in result["phases"]:
                phase["queue_geometry"] = geometry
            first = next(p for p in result["phases"] if p["workload"]["name"] == "read-c1")
            polled = json.loads(json.dumps(first))
            polled["workload"]["name"] = row
            result["phases"].insert(1, polled)

        self.edit(cell / "receipt.json", add_to_job)
        self.edit(cell / "paper_result.json", add_to_result)
        shutil.copytree(cell / "workloads/read-c1", cell / "workloads" / row)
        _, values = self.build({"r1": rounds})
        found = values[("throughput", "4 KiB", row)]
        self.assertEqual(found["distributed"],
                         values[("throughput", "4 KiB", "read-c1")]["distributed"])
        self.assertNotIn("single node", found)
        # The next build expects the current rows again.
        self.build({"r2": self.round("r2")})

    def test_cells_must_be_exactly_the_campaigns(self):
        missing = self.round("r1")
        shutil.rmtree(self.cell(missing, "REH-SUIRN"))
        with self.assertRaisesRegex(report.ReportError, "lacks cells"):
            self.build({"r1": missing})
        twice = self.round("r2")
        shutil.copytree(self.cell(twice, READ_CELL), twice / "again")
        with self.assertRaisesRegex(report.ReportError, "two copies"):
            self.build({"r2": twice})

    def test_an_unrecorded_workload_is_refused_and_a_skip_is_no_comparison(self):
        rounds = self.round("r1")
        path = self.cell(rounds, READ_CELL) / "paper_result.json"

        def drop(result):
            result["phases"] = [p for p in result["phases"]
                                if p["workload"]["name"] != "write-batch-k4-c16"]

        self.edit(path, drop)
        with self.assertRaisesRegex(report.ReportError, "write-batch-k4-c16"):
            self.build({"r1": rounds})
        self.edit(path, lambda result: result.update(skipped_workloads=[
            {"name": "write-batch-k4-c16", "reason": "201 s reopen exceeds 200 s"}]))
        text, _ = self.build({"r1": rounds})
        self.assertIn("not comparable (not run: distributed)",
                      self.line(text, "Throughput", "4 KiB", "write-batch-k4-c16"))
        self.assertIn("| 4 KiB | write-batch-k4-c16 | r1: 201 s reopen exceeds 200 s | ran |", text)

    def test_unmatched_settings_or_other_binaries_are_refused(self):
        rounds = self.round("r1")
        lone = self.round("r3")
        self.edit(self.cell(lone, READ_CELL) / "receipt.json",
                  lambda value: value["job"]["paper"].update(measurement_seconds=61))
        with self.assertRaisesRegex(report.ReportError, "measurement_seconds"):
            self.build({"r3": lone})
        path = self.cell(rounds, READ_CELL) / "workloads/read-c1/effective-settings.json"
        self.edit(path, lambda value: value["workload"].update(write_threads=5))
        with self.assertRaisesRegex(report.ReportError, "read-c1"):
            self.build({"r1": rounds})
        other = self.round("r2")
        self.edit(self.cell(other, READ_CELL) / "paper_result.json",
                  lambda result: result.update(binary_sha256="0" * 64))
        with self.assertRaisesRegex(report.ReportError, "paper-benchmark"):
            self.build({"r2": other})

    def test_samples_give_cpu_and_netdev_only_when_it_saw_the_payload(self):
        rounds = self.round("r1")

        def sample(tx, usage):
            fabric = {"devices": {"irdma0": {"tx_bytes": tx, "rx_bytes": 0}}}
            return {"coordinator_fabric": fabric,
                    "owners": [{"cpu_usage_nsec": usage, "fabric": fabric}]}

        def instrument(tx):
            def change(result):
                for phase in result["phases"]:
                    phase["between_phase"] = {"before": sample(0, 0),
                                              "after": sample(tx, 2_000_000_000)}
                    phase["engine_io"] = {"fabric_write_bytes": 1000,
                                          "local_wal_write_bytes": 0}
            return change

        for prefix in ("REH-NXW1-paper-next-w1-1024", "REH-NXW1-paper-next-w1-4096",
                       "REH-NXW1-paper-next-w1-16384", "REH-NXW3"):
            for directory in [p for p in rounds.iterdir() if p.name.startswith(prefix)]:
                self.edit(directory / "paper_result.json", instrument(5000))
        _, values = self.build({"r1": rounds})
        row = values[("cpu_total", "4 KiB", "read-c1")]
        self.assertGreater(row["distributed"][0], row["single node"][0] * 0 + 2e6 / 92975)
        self.assertEqual(values[("netdev", "4 KiB", "read-c1")]["distributed"][0], 5000 / 92975)
        for directory in [p for p in rounds.iterdir() if p.name.startswith("REH-NXW1")]:
            self.edit(directory / "paper_result.json", instrument(10))
        text, values = self.build({"r1": rounds})
        self.assertEqual(values[("netdev", "4 KiB", "read-c1")]["distributed"], [None])
        self.assertIn("does not count the RDMA payload", text)

    def test_the_empty_template_has_every_table_and_no_value(self):
        out = self.root / "empty"
        report.build({}, out)
        text = (out / "report.md").read_text()
        self.assertNotIn("{{", text)
        for title in [title for _, title, _ in report.PAPER_TABLES + report.RESTORE_TABLES]:
            self.assertIn(f"**{title} (", text)
        line = self.line(text, "Throughput", "4 KiB", "read-c1")
        self.assertEqual({cell.strip() for cell in line.split("|")[3:-1]}, {""}, line)


if __name__ == "__main__":
    unittest.main()
