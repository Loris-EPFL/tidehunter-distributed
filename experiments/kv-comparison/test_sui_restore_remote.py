"""The W2 store-use proof over the cloud's remote owner path, without a cloud.

`sui_restore_case.run_case` runs unchanged. Its owner requests go through the
real `gcp_runtime.request_remote` to a local mailbox, which calls the same guest
functions; they start and stop transient units through the rehearsal
`systemd-run` / `systemctl` shim. The owner binary, the restore process, the
input copy and the kernel log read are fakes.
"""
import base64
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.append(str(HERE.parent / "gcp-rdma"))

import cloud_controller
import gcp_runtime
import next_fleet_campaign
import sui_restore_case as sui

SHIM = HERE.parent / "gcp-rdma" / "rehearse_systemd.py"
USED = ("live/store/perpetual", "live/checkpoints")

OWNER = """#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path
launch = Path(sys.argv[-1])
node = json.loads(launch.read_text())
Path(node["ready"]).write_text("ready")
while not Path(node["stop"]).exists() and launch.exists():
    time.sleep(0.02)
if os.environ.get("TIDEHUNTER_OWNER_EVENTS") == "1":
    events = [{"kind": "control_received"}] * node["requests"]
    (launch.parent / (launch.stem + ".owner-events.json")).write_text(
        json.dumps({"dropped": 0, "events": events}))
"""


class Mailbox:
    """Runs each submitted guest command as the guest's own functions would."""

    def __init__(self, objects, failing):
        self.objects = objects
        self.failing = failing

    def submit(self, host, argv, *, operation_id, timeout_seconds):
        options = dict(zip(argv[3::2], argv[4::2]))
        config, payload = (json.loads(base64.b64decode(options[name]))
                           for name in ("--config-base64", "--request-base64"))
        return host, config, payload

    def wait(self, reference, *, timeout_seconds):
        host, config, payload = reference
        request = payload["request"]
        action = request["action"]
        if self.failing.get(action) == "timeout":
            raise TimeoutError("mailbox wait expired")
        if self.failing.get(action) == "exit":
            return {"exit_code": 1, "stderr": "guest process died"}
        if self.failing.get(action) == "lost":
            # The guest runs the command; only its reply does not arrive.
            sui.guest_operation(config, request, {})
            raise TimeoutError("mailbox wait expired")
        if action == "sui_restore_prepare_host":
            # One machine plays both hosts: the owner host starts without the files.
            shutil.rmtree(sui._case_workspace(config, request["case_id"]) / "deploy")
        result = {"request": request,
                  "instance_id": config["fleet"]["nodes"][host - 1]["instance_id"]}
        try:
            result.update(result=sui.guest_operation(config, request, {}), status="completed")
        except Exception as error:
            result.update(status="failed", error=f"{type(error).__name__}: {error}")
        self.objects[payload["key"]] = json.dumps(result).encode()
        return {"exit_code": 0, "stderr": ""}


class Objects(dict):
    def head(self, key):
        return {"generation": 1}

    def get(self, key, *, generation, max_bytes):
        return self[key]


class Monitor:
    sample_interval = 60
    samples = []
    owner_telemetry_errors = {}

    def start(self):
        pass

    def stop(self):
        pass


def processes_under(root):
    """PIDs whose command line names `root`: owners and their unit supervisors."""
    found = []
    for command in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            if os.fsencode(root) in command.read_bytes():
                found.append(int(command.parent.name))
        except OSError:
            pass
    return found


class RemoteStoreUseTest(unittest.TestCase):
    def end_units(self, root):
        """Stop every unit the cell left, and wait until nothing writes to `root`."""
        for record in (root / "units").glob("*.json"):
            subprocess.run([str(root / "tools/systemctl"), "stop", record.stem], check=True,
                           timeout=60)
        deadline = time.monotonic() + 30
        while processes_under(root):
            self.assertLess(time.monotonic(), deadline,
                            f"processes of the cell still run: {processes_under(root)}")
            time.sleep(0.02)

    def run_cell(self, *, without_settings=(), requested=None, failing=None, log=None):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        tools = root / "tools"
        tools.mkdir()
        # The shim dispatches on the name it is run as. A test user cannot raise
        # the memlock and file limits, so those properties are left out.
        (tools / "systemd-run").write_text(
            "#!/bin/bash\nargs=()\nfor a; do case $a in --property=Limit*) ;; *) args+=(\"$a\") ;; "
            f"esac; done\nexec {sys.executable} {SHIM} \"${{args[@]}}\"\n")
        (tools / "systemctl").symlink_to(SHIM)
        (tools / "kv-research").write_text(OWNER)
        for tool in ("systemd-run", "kv-research"):
            (tools / tool).chmod(0o755)
        environment = mock.patch.dict(os.environ, {
            "PATH": f"{tools}:{os.environ['PATH']}",
            "TIDEHUNTER_REHEARSAL_UNITS": str(root / "units")})
        environment.start()
        self.addCleanup(environment.stop)
        # Runs before the environment and the directory go away.
        self.addCleanup(self.end_units, root)
        os.environ.pop("TIDEHUNTER_OWNER_EVENTS", None)

        job = next_fleet_campaign.fleet_cells(sui.SELECTION)[0]
        config = {
            "platform": {"name": "gcp"}, "prefix": "remote-proof",
            "deadline_utc": "2999-01-01T00:00:00Z", "binary": str(tools / "kv-research"),
            "repository_root": str(HERE), "fdb_library_dir": str(tools),
            "spec": {"selection": sui.SELECTION},
            "fleet": {"data_root": str(root / "data"), "server_cpus": 1,
                      "server_memory_mib": 1024,
                      "nodes": [{"instance_id": "owner-0", "address": "127.0.0.1"}]},
        }
        (root / "data").mkdir()
        objects = Objects()
        controller = types.SimpleNamespace(
            root=root, config=config, ids=["client", "owner-0"], sequence=0,
            sequence_lock=threading.Lock(), guard=lambda: None,
            remaining=lambda export=False: 3600, persist=lambda name, value: None,
            clients={"mailbox": Mailbox(objects, failing or {}), "objects": objects})
        controller.request = lambda index, request, **options: gcp_runtime.request_remote(
            controller, index, request, **options)
        nodes = []

        def prepare_deploy(config, job, workspace, restore_root, schema, shape_yamls):
            deploy = workspace / "deploy"
            deploy.mkdir(parents=True)
            (deploy / "tls").mkdir()
            for name in ("config.json", "nodes.json", "tls/ca.der", "tls/node-0.der",
                         "tls/node-0.pk8"):
                (deploy / name).write_text("{}")
            for number, namespace in enumerate(job["databases"]):
                node = deploy / f"node-{number}"
                node.mkdir()
                entry = {"namespace": namespace, "partition": 0,
                         "launch": str(node / "launch.yaml"), "ready": str(node / "ready"),
                         "stop": str(node / "stop")}
                (node / "launch.yaml").write_text(json.dumps(
                    {"host": {"root": str(node / "storage")}, "ready": entry["ready"],
                     "stop": entry["stop"], "requests": int(namespace == requested)}))
                nodes.append(entry)
            return deploy, {}, nodes

        def copy_input(job, workspace, clients, phase_state, deadline, stop_event):
            (workspace / "input").mkdir(parents=True)
            return workspace / "input", 1, 10

        def restore(*args, **kwargs):
            restore_root, receipt = args[5], args[10]
            # The owner is on GCP, so its coordinator proved the in-capsule writes.
            proof = ("nvmeof nqn.x:db-ab-p00000000-sub-1: in-capsule writes of 16384 "
                     "bytes proven (16 KiB: yes)\n")
            (args[2] / "logs").mkdir(parents=True, exist_ok=True)
            (args[2] / "logs/sui-tool.log").write_text(proof + (log or ""))
            for namespace in USED:
                store = restore_root / namespace
                store.mkdir(parents=True)
                if namespace not in without_settings:
                    (store / "effective-settings.json").write_text(json.dumps({
                        "schema_version": 1,
                        "remote_database_config": {"storage": {}, "index": {}},
                        "hybrid_index_config": {}, "key_shape_yaml": "key_spaces: []\n",
                        "owners": []}))
            receipt["restore"] = {"strict_verify": {"guard": {"triggered": False}},
                                  "timed_out": False, "watchdog_triggered": False}
            return 0, args[12], [], dict.fromkeys(
                ("strict_verify_banner", "restore_banner", "strict_verify_done",
                 "object_ingest_done", "accumulation_done", "backfill_complete"), True)

        api = types.SimpleNamespace(SafetyError=cloud_controller.SafetyError,
                                    InfrastructureError=cloud_controller.InfrastructureError)
        clean = {-1: {"counts": {"BUG:": 0}}, 0: {"counts": {"BUG:": 0}}}
        with mock.patch.object(sui, "_load_schema",
                               return_value=(dict.fromkeys(job["databases"]), {})), \
             mock.patch.object(sui, "_prepare_deploy", side_effect=prepare_deploy), \
             mock.patch.object(sui, "_copy_input", side_effect=copy_input), \
             mock.patch.object(sui, "_run_restore_process", side_effect=restore), \
             mock.patch.object(sui, "_kernel_summary", return_value=clean), \
             mock.patch.object(sui, "_RestoreMonitor", return_value=Monitor()):
            try:
                sui.run_case(controller, job, api)
            except RuntimeError:
                pass
        return json.loads((root / "cases" / job["case_id"] / "receipt.json").read_text())

    def test_owners_started_as_units_prove_the_unused_stores(self):
        receipt = self.run_cell()
        self.assertEqual(receipt["status"], "completed", receipt.get("error"))
        self.assertTrue(receipt["teardown"]["complete"])
        rows = receipt["teardown"]["owners"][0]["unused"]
        self.assertEqual([(row["control_requests"], row["changed_files"]) for row in rows],
                         [(0, []), (0, [])])
        self.assertEqual(receipt["effective_settings"]["errors"], [])

    def test_the_restore_records_queues_the_engine_reduced(self):
        receipt = self.run_cell(log="live controller budget gate: fewer queues\n")
        self.assertEqual(receipt["queue_geometry"]["reduced"],
                         [{"line": "live controller budget gate: fewer queues"}])

    def test_a_used_store_without_its_settings_file_fails(self):
        receipt = self.run_cell(without_settings=("live/checkpoints",))
        self.assertNotEqual(receipt["status"], "completed")
        self.assertIn("live/checkpoints", receipt["error"])

    def test_an_unused_owner_with_a_request_fails(self):
        requested = "live/store/epoch_1288"
        receipt = self.run_cell(requested=requested)
        self.assertNotEqual(receipt["status"], "completed")
        self.assertIn(f"{requested} storage-2: declared unused, got 1 requests", receipt["error"])

    def test_a_failed_or_expired_stop_command_is_unread_evidence(self):
        for failure in ("timeout", "exit"):
            with self.subTest(failure=failure):
                receipt = self.run_cell(failing={"sui_restore_stop_owners": failure})
                self.assertNotEqual(receipt["status"], "completed")
                errors = receipt["effective_settings"]["errors"]
                self.assertEqual(len(errors), 2)
                for error in errors:
                    self.assertIn("use evidence could not be read from host 0", error)
                    self.assertNotIn("declared unused", error)

    def test_a_start_that_loses_its_reply_still_stops_the_owners(self):
        receipt = self.run_cell(failing={"sui_restore_start_owners": "lost"})
        self.assertNotEqual(receipt["status"], "completed")
        self.assertEqual(len(receipt["teardown"]["owners"][0]["stopped"]), 4)


if __name__ == "__main__":
    unittest.main()
