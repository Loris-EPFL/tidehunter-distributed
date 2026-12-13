import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
import nvmeof_path_probe as probe  # noqa: E402

FIO_READ = json.dumps({
    "jobs": [{
        "read": {
            "iops": 1000.0,
            "total_ios": 30000,
            "clat_ns": {
                "min": 100, "max": 9000, "mean": 1234.5,
                "percentile": {
                    "50.000000": 1000, "90.000000": 2000,
                    "99.000000": 5000, "99.900000": 8000,
                },
            },
        }
    }]
})

TRACE = """\
        kv-research-1234  [002] ..... 12345.000001: nvme_setup_cmd: nvme0: nvme0n1 qid=1, cmdid=7, nsid=1, flags=0x0, meta=0x0, cmd=(nvme_cmd_read slba=0, len=0)
        kv-research-1234  [002] ..... 12345.000026: nvme_complete_rq: nvme0: nvme0n1 qid=1, cmdid=7, res=0x0, retries=0, flags=0x0, status=0x0
        kworker/1:2-90  [001] ..... 12345.000010: nvmet_req_init: nvmet1: (disk) qid=1, cmdid=7, nsid=1, flags=0x0, meta=0x0, cmd=(nvme_cmd_read, slba=0)
        kworker/1:2-90  [001] ..... 12345.000019: nvmet_req_complete: nvmet1: qid=1, cmdid=7, res=0x0, status=0x0
        kv-research-1234  [002] ..... 12346.000001: nvme_setup_cmd: nvme0: nvme0n1 qid=2, cmdid=8, nsid=1, flags=0x0, meta=0x0, cmd=(nvme_cmd_write slba=8, len=0)
        kv-research-1234  [002] ..... 12346.000051: nvme_complete_rq: nvme0: nvme0n1 qid=2, cmdid=8, res=0x0, retries=0, flags=0x0, status=0x0
"""


def floor_job(rw="read", poll_queues=4, io_mode="polled"):
    return {
        "case_kind": probe.FLOOR_CASE_KIND,
        "case_id": "floor-1",
        "backend": "tidehunter_nvmeof",
        "transport": "rdma",
        "owner_index": 0,
        "io_mode": io_mode,
        "queue_geometry": {"io_queues": 4, "queue_size": 128,
                           "poll_queues": poll_queues},
        "workload": {"rw": rw, "bs": 4096, "iodepth": [1, 4],
                     "numjobs": 1, "direct": True,
                     "runtime_s": 10, "ramp_s": 2},
        "warm": {"namespace_bytes": 67108864},
        "timeout_s": 120,
    }


def trace_job():
    return {
        "case_kind": probe.TRACE_CASE_KIND,
        "case_id": "trace-1",
        "backend": "tidehunter_nvmeof",
        "transport": "rdma",
        "roles": ["coordinator", "owner"],
        "owner_index": 0,
        "io_mode": "polled",
        "queue_geometry": {"io_queues": 4, "queue_size": 128, "poll_queues": 4},
        "workload": {"rw": "read", "bs": 4096, "iodepth": 4,
                     "numjobs": 1, "operations": 20000},
        "trace": {"buffer_kb": 16384, "clock": "mono", "window_s": 10,
                  "events": ["nvme_setup_cmd", "nvme_complete_rq",
                             "nvmet_req_init", "nvmet_req_complete"]},
        "timeout_s": 300,
    }


class FloorTests(unittest.TestCase):
    def test_both_reviewed_transports_are_admitted(self):
        for transport in ("rdma", "tcp"):
            with self.subTest(transport=transport):
                self.assertEqual(probe.validate_floor_job(
                    dict(floor_job(), transport=transport))["transport"], transport)
        with self.assertRaises(ValueError):
            probe.validate_floor_job(dict(floor_job(), transport="tcp-fabric"))

    def test_rejects_interrupt_with_a_poll_queue(self):
        job = floor_job(poll_queues=4, io_mode="interrupt")
        with self.assertRaises(ValueError):
            probe.validate_floor_job(job)

    def test_namespace_bytes_must_be_positive_integer(self):
        for value in (0, -4096, "1g", 4095):
            job = floor_job()
            job["warm"]["namespace_bytes"] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                probe.validate_floor_job(job)

    def test_fio_argv_carries_hipri_only_when_polled(self):
        job = floor_job()
        polled = probe.fio_argv("fio", "/dev/nvme0n1", job["workload"], 4096, 4, True)
        self.assertIn("--hipri=1", polled)
        self.assertIn("--readonly", polled)
        event = probe.fio_argv("fio", "/dev/nvme0n1", job["workload"], 4096, 4, False)
        self.assertNotIn("--hipri=1", event)
        write = probe.fio_argv("fio", "/dev/nvme0n1",
                               {**job["workload"], "rw": "write"}, 4096, 4, True)
        self.assertNotIn("--readonly", write)
        self.assertIn("--rw=randwrite", write)
        self.assertIn("--ramp_time=2", write)

    def test_parse_fio_point_reads_every_percentile(self):
        point = probe.parse_fio_point(FIO_READ, "read", 4, 10)
        self.assertEqual(point["p50_ns"], 1000.0)
        self.assertEqual(point["p999_ns"], 8000.0)
        self.assertEqual(point["iops"], 1000.0)

    def test_floor_case_sweeps_qd(self):
        job = floor_job()
        seen = []

        class Ctx:
            def fio_binary(self):
                return "fio"

            def namespace_path(self, index):
                self.assert_index = index
                return "/dev/nvme0n1"

            def run(self, role, argv, timeout):
                seen.append((role, argv, timeout))
                return SimpleNamespace(returncode=0, stdout=FIO_READ, stderr="")

        receipt = probe.run_floor_case(job, Ctx())
        self.assertEqual([row["queue_depth"] for row in receipt["points"]], [1, 4])
        self.assertEqual(receipt["points"][0]["pattern"], "read")
        self.assertEqual(len(seen), 2)

    def test_write_floor_uses_the_write_section(self):
        raw = json.dumps({"jobs": [{"write": {
            "iops": 10.0, "total_ios": 100,
            "clat_ns": {"min": 1, "max": 2, "mean": 1.5,
                        "percentile": {"50.000000": 1, "90.000000": 2,
                                        "99.000000": 2, "99.900000": 2}}}}]})
        point = probe.parse_fio_point(raw, "write", 1, 10)
        self.assertEqual(point["p50_ns"], 1.0)
        self.assertEqual(point["pattern"], "write")


class TraceTests(unittest.TestCase):
    def test_both_reviewed_transports_are_admitted(self):
        for transport in ("rdma", "tcp"):
            with self.subTest(transport=transport):
                self.assertEqual(probe.validate_trace_job(
                    dict(trace_job(), transport=transport))["transport"], transport)
        with self.assertRaises(ValueError):
            probe.validate_trace_job(dict(trace_job(), transport="tcp-fabric"))

    def test_parser_gives_per_host_intervals(self):
        parsed = probe.parse_trace(TRACE)
        self.assertEqual(parsed["host"]["count"], 2)
        self.assertEqual(parsed["target"]["count"], 1)
        host = parsed["host"]["intervals"]
        self.assertEqual(host[0]["service_ns"], 25000)
        self.assertEqual(host[0]["opcode"], "read")
        self.assertEqual(host[0]["pid_submit"], 1234)
        self.assertEqual(host[1]["service_ns"], 50000)
        self.assertEqual(host[1]["opcode"], "write")
        target = parsed["target"]["intervals"][0]
        self.assertEqual(target["service_ns"], 9000)
        self.assertNotIn("cross_ns", host[0])
        self.assertEqual(parsed["host"]["by_qid"], {1: 1, 2: 1})
        self.assertEqual(parsed["host"]["task_context"], 2)
        self.assertEqual(parsed["target"]["task_context"], 1)

    def test_trace_case_arms_runs_and_collects(self):
        job = trace_job()
        calls = []

        class Ctx:
            def run(self, role, argv, timeout):
                calls.append((role, argv))
                if "trace" in " ".join(argv) and "cat" in " ".join(argv):
                    return SimpleNamespace(returncode=0, stdout=TRACE, stderr="")
                return SimpleNamespace(returncode=0, stdout="", stderr="")

            def workload(self, role, job):
                calls.append((role, "workload"))

        receipt = probe.run_trace_case(job, Ctx())
        self.assertEqual(receipt["parsed"]["coordinator"]["host"]["count"], 2)
        self.assertEqual(sum(1 for call in calls if call[1] == "workload"), 1)
        arm = [argv for role, argv in calls if role == "coordinator" and argv[0] == "sh"]
        self.assertTrue(any("nvmet_req_init" in " ".join(argv) for argv in arm))

    def test_trace_requires_every_event(self):
        job = trace_job()
        job["trace"]["events"] = ["nvme_setup_cmd"]
        with self.assertRaises(ValueError):
            probe.validate_trace_job(job)

    def test_trace_filter_is_scoped_and_checked(self):
        shell = probe.trace_arm_shell(
            4096, {"nvme/nvme_setup_cmd": "ctrl_id == 1"})
        self.assertIn('events/nvme/nvme_setup_cmd/filter', shell)
        self.assertIn("[ -f \"$root/events/nvme/nvme_setup_cmd/enable\" ]", shell)
        self.assertIn("tidehunter-trace-prior", shell)
        self.assertIn("tidehunter-trace-prior", probe.trace_collect_shell())
        with self.assertRaises(ValueError):
            probe.trace_arm_shell(4096, {"nvme/nvme_setup_cmd": "ctrl_id == 1; reboot"})
        with self.assertRaises(ValueError):
            probe.trace_arm_shell(4096, {"nvme/unknown": "ctrl_id == 1"})
        empty = probe.trace_arm_shell(4096)
        self.assertIn("then\n      :\n", empty)


if __name__ == "__main__":
    unittest.main()
