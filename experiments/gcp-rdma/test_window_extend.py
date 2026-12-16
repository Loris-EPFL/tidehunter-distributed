import json
from pathlib import Path
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "kv-comparison"))

import fair_campaign
import gcp_runtime
import window_extend


def deadline_document(*, base=100_000.0, deadline=None, max_extension=1800,
                      reserve=900):
    if deadline is None:
        deadline = base
    return {
        "schema_version": 1,
        "base_deadline_utc": window_extend._iso(base),
        "deadline_utc": window_extend._iso(deadline),
        "max_extension_seconds": max_extension,
        "export_reserve_seconds": reserve,
        "updated_utc": window_extend._iso(base),
        "extensions": [],
    }


class GuestApplyTests(unittest.TestCase):
    def test_apply_advances_deadline_and_records_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "deadline.json"
            path.write_text(json.dumps(deadline_document()))
            decision = window_extend.apply_extension(path, 10, now=99_000)
            self.assertTrue(decision["allowed"])
            self.assertEqual(decision["status"], "extended")
            updated = json.loads(path.read_text())
            self.assertEqual(updated["deadline_utc"],
                             window_extend._iso(100_600.0))
            self.assertEqual(updated["extensions"][0]["minutes"], 10)
            self.assertEqual(updated["base_deadline_utc"],
                             window_extend._iso(100_000.0))

    def test_refuses_after_export_reserve_has_started(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "deadline.json"
            original = deadline_document()
            path.write_text(json.dumps(original))
            with self.assertRaisesRegex(window_extend.ExtensionError,
                                        "export reserve has started"):
                window_extend.apply_extension(path, 10, now=99_100)
            self.assertEqual(json.loads(path.read_text()), original)

    def test_refuses_beyond_configured_max_extension(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "deadline.json"
            original = deadline_document(deadline=101_700.0)
            path.write_text(json.dumps(original))
            with self.assertRaisesRegex(window_extend.ExtensionError,
                                        "maximum"):
                window_extend.apply_extension(path, 2, now=99_000)
            self.assertEqual(json.loads(path.read_text()), original)
            decision = window_extend.apply_extension(path, 1, now=99_000)
            self.assertEqual(decision["extension_seconds"], 1760)

    def test_refuses_nonpositive_minutes(self):
        decision = window_extend.extension_decision(
            deadline_document(), 0, now=99_000)
        self.assertFalse(decision["allowed"])
        self.assertEqual(decision["reason"],
                         "minutes must be a positive integer")


class FakeMailbox:
    def __init__(self, response):
        self.response = response
        self.submits = []
        self.waits = []

    def submit(self, index, argv, *, operation_id, timeout_seconds):
        self.submits.append({"index": index, "argv": argv,
                             "operation_id": operation_id,
                             "timeout_seconds": timeout_seconds})
        return {"operation_id": operation_id}

    def wait(self, reference, *, timeout_seconds):
        self.waits.append({"reference": reference,
                           "timeout_seconds": timeout_seconds})
        return self.response


class OperatorExtendTests(unittest.TestCase):
    def _go(self, root, *, spent=549.75):
        import device_ra_campaign
        spec = device_ra_campaign.cloud_spec(device_ra_campaign.DIST)
        base = fair_campaign.fair_budget_document()["campaign"]
        budget = {"campaign": {**base, "spent_usd": spent}}
        budget_path = root / "budget.json"
        budget_path.write_text(json.dumps(budget))
        out = root / "out"
        out.mkdir()
        fleet = {
            "run_id": "bench-0123456789abcdef",
            "instances": [],
        }
        (out / "state.json").write_text(json.dumps(
            {"children": {"fleet": fleet}}))
        go_path = root / "go.json"
        go_path.write_text(json.dumps({
            "arguments": {"spec": spec, "output": str(out),
                          "skip_case_ids": []},
            "budget_document": str(budget_path),
            "watch_stop_usd": base["watch_stop_usd"],
        }))
        return go_path, out

    def test_extend_rechecks_budget_then_uses_guest_mailbox(self):
        with tempfile.TemporaryDirectory() as tmp:
            go_path, out = self._go(Path(tmp))
            mailbox = FakeMailbox({
                "exit_code": 0,
                "stdout": json.dumps({
                    "status": "extended", "minutes": 10,
                    "deadline_utc": "2026-12-16T03:00:00+00:00"}) + "\n",
            })
            record = window_extend.extend_window(
                go_path, 10, mailbox=mailbox, now=100.0)
            self.assertEqual(record["status"], "extended")
            self.assertEqual(record["budget_gate"]["max_extension_seconds"],
                             1800)
            self.assertEqual(len(mailbox.submits), 1)
            submit = mailbox.submits[0]
            self.assertEqual(submit["index"], 0)
            self.assertEqual(submit["argv"][0], gcp_runtime.GUEST_PYTHON)
            self.assertIn("window_extend.py", submit["argv"][1])
            self.assertEqual(submit["argv"][2:4], ["apply", "--deadline-file"])
            self.assertIn("/bench-0123456789abcdef/results/deadline.json",
                          submit["argv"][4])
            self.assertEqual(submit["argv"][5:], ["--minutes", "10"])
            log = [json.loads(line) for line in
                   (out / "extension-decisions.jsonl").read_text().splitlines()]
            self.assertEqual(log[-1]["status"], "extended")

    def test_extend_logs_budget_refusal_without_contacting_guest(self):
        with tempfile.TemporaryDirectory() as tmp:
            go_path, out = self._go(Path(tmp), spent=800.0)
            mailbox = FakeMailbox({"exit_code": 0, "stdout": "{}"})
            with self.assertRaisesRegex(window_extend.ExtensionError,
                                        "extended ceiling"):
                window_extend.extend_window(go_path, 10, mailbox=mailbox,
                                            now=100.0)
            self.assertEqual(mailbox.submits, [])
            log = [json.loads(line) for line in
                   (out / "extension-decisions.jsonl").read_text().splitlines()]
            self.assertEqual(log[-1]["status"], "refused")
            self.assertIn("extended ceiling", log[-1]["reason"])

    def test_extend_logs_guest_refusal(self):
        with tempfile.TemporaryDirectory() as tmp:
            go_path, out = self._go(Path(tmp))
            mailbox = FakeMailbox({
                "exit_code": 3,
                "stdout": json.dumps({
                    "status": "refused",
                    "reason": "export reserve has started"}) + "\n",
            })
            with self.assertRaisesRegex(window_extend.ExtensionError,
                                        "export reserve has started"):
                window_extend.extend_window(go_path, 10, mailbox=mailbox,
                                            now=100.0)
            log = [json.loads(line) for line in
                   (out / "extension-decisions.jsonl").read_text().splitlines()]
            self.assertEqual(log[-1]["status"], "refused")
            self.assertIn("export reserve has started", log[-1]["reason"])


if __name__ == "__main__":
    unittest.main()
