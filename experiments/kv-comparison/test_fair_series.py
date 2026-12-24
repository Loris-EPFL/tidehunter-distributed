import json
import tempfile
import unittest
from pathlib import Path

import analyze


def point(concurrency, p50, scheduling, throughput, **extra):
    return {"point": f"c{concurrency}", "concurrency": concurrency,
            "api_p50_ns": p50, "mean_scheduling_ns": scheduling,
            "throughput_per_second": throughput, **extra}


class ClosedLoopSeriesQualification(unittest.TestCase):
    def test_labels_saturated_points_and_keeps_the_capacity_verdict(self):
        series = analyze.qualify_closed_loop_series([
            point(1, 1_000, 10, 100),
            point(4, 1_100, 40, 380),
            point(8, 1_300, 50, 700),
            point(16, 900, 900, 1_000),
            point(2, 1_000, 0, 400, sustained=False),
        ])
        verdicts = {item["concurrency"]: item for item in series["points"]}
        self.assertEqual(verdicts[1]["verdict"], "qualified")
        self.assertEqual(verdicts[4]["verdict"], "qualified")
        self.assertTrue(verdicts[4]["qualified"])
        self.assertEqual(verdicts[8]["verdict"], "waiting (saturated)")
        self.assertEqual(verdicts[8]["reasons"], ["api_p50_above_1.2x_c1"])
        self.assertEqual(verdicts[16]["verdict"], "waiting (saturated)")
        self.assertEqual(verdicts[16]["reasons"],
                         ["scheduling_above_5_percent_of_api_p50",
                          "throughput_below_0.8x_linear"])
        self.assertEqual(verdicts[2]["verdict"], "waiting (saturated)")
        self.assertEqual(verdicts[2]["reasons"],
                         ["existing_capacity_verdict_not_sustained"])
        self.assertEqual(series["pilot"]["concurrency"], 1)
        self.assertEqual(series["thresholds"]["api_p50_ratio_to_c1"], 1.2)

    def test_exactly_twenty_percent_drift_is_steady(self):
        series = analyze.qualify_closed_loop_series([
            point(1, 1_000, 0, 100),
            point(2, 1_200, 50, 200),
        ])
        self.assertTrue(series["points"][1]["qualified"])
        self.assertEqual(series["points"][1]["api_p50_ratio_to_c1"], 1.2)

    def test_series_requires_exactly_one_c1_pilot(self):
        with self.assertRaisesRegex(ValueError, "c1 pilot"):
            analyze.qualify_closed_loop_series([point(2, 1_000, 0, 100)])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            analyze.qualify_closed_loop_series([
                point(1, 1_000, 0, 100), point(1, 1_000, 0, 100)])

    def test_series_rejects_invalid_or_duplicate_points(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            analyze.qualify_closed_loop_series([
                point(1, 1_000, 0, 100), point(1, 1_100, 0, 100)])
        with self.assertRaisesRegex(ValueError, "api_p50_ns"):
            analyze.qualify_closed_loop_series([
                point(1, 0, 0, 100)])
        with self.assertRaisesRegex(ValueError, "finite"):
            analyze.qualify_closed_loop_series([
                point(1, 1_000, 0, float("nan"))])
        with self.assertRaisesRegex(ValueError, "sustained"):
            analyze.qualify_closed_loop_series([
                point(1, 1_000, 0, 100, sustained="yes")])


HEADER = ("phase,operation,outcome,scheduled_ns,dispatched_ns,dispatch_observed,"
          "completed_ns,api_ns,response_ns,scheduling_ns,logical_keys,bytes,"
          "error_kind,caller_sample_id\n")


def write_run(root, concurrency, api_ns, scheduling_ns, calls=10, value_size=64,
              window_ns=1_000_000_000):
    run = Path(root)
    (run / "result").mkdir(parents=True)
    config = {
        "backend": {"kind": "native", "options": {}},
        "seed": 1775,
        "dataset": {"keys": 1024, "value_size": value_size, "entropy": 1.0},
        "workload": {"kind": "synthetic", "distribution": "uniform",
                     "mix": {"read": 100, "put": 0, "delete": 0,
                             "missing_read": 0, "get_many": 0, "put_batch": 0},
                     "batch_size": 32},
        "execution": {"mode": "closed_loop", "concurrency": concurrency,
                      "client_shards": 1, "queue_capacity": 128,
                      "request_timeout_ms": 10000,
                      "offered_ops_per_second": None},
        "phases": {"preload": True, "warmup_operations": 0,
                   "warmup_seconds": 0, "aging_operations": 0,
                   "measurement_operations": calls},
    }
    (run / "config.json").write_text(json.dumps(config))
    (run / "result" / "manifest.json").write_text(json.dumps(
        {"run": {"phase_semantics": {"measurement_exposure_ns": 1_000_000_000}}}))
    rows = [HEADER]
    for index in range(calls):
        scheduled = index * 100_000_000
        dispatched = scheduled + scheduling_ns
        completed = dispatched + api_ns
        rows.append(f"measurement,read,success,{scheduled},{dispatched},true,"
                    f"{completed},{api_ns},{api_ns + scheduling_ns},"
                    f"{scheduling_ns},1,0,,{index}\n")
    (run / "result" / "samples.csv").write_text("".join(rows))
    return run


class SeriesFromRuns(unittest.TestCase):
    def test_series_reads_one_family_from_completed_runs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            c1 = write_run(root / "c1", 1, 1_000, 10)
            c4 = write_run(root / "c4", 4, 1_050, 20, calls=40)
            series = analyze.series_from_runs([c1, c4])
            verdicts = {item["concurrency"]: item for item in series["points"]}
            self.assertEqual(verdicts[1]["verdict"], "qualified")
            self.assertEqual(verdicts[4]["verdict"], "qualified")
            # 10 calls in the 1 s window means 10 calls/s at c1 and c4.
            self.assertEqual(verdicts[4]["throughput_fraction_of_linear"], 1.0)

    def test_series_refuses_runs_of_different_families(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            c1 = write_run(root / "c1", 1, 1_000, 10)
            other = write_run(root / "c4", 4, 1_000, 10, value_size=1024)
            with self.assertRaisesRegex(ValueError, "workload family"):
                analyze.series_from_runs([c1, other])

    def test_series_refuses_open_loop_runs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            run = write_run(root / "c1", 1, 1_000, 10)
            config = json.loads((run / "config.json").read_text())
            config["execution"]["mode"] = "open_loop"
            config["execution"]["offered_ops_per_second"] = 10.0
            (run / "config.json").write_text(json.dumps(config))
            with self.assertRaisesRegex(ValueError, "closed_loop"):
                analyze.series_from_runs([run])


if __name__ == "__main__":
    unittest.main()
