#!/usr/bin/env python3
"""Desktop harness rehearsal for the W2 Sui restore case (SuiRestore fixture)."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time

HERE = Path(__file__).resolve().parent
EXP = HERE.parent
for path in (HERE, EXP, EXP / "gcp-rdma"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import cloud_controller
import next_fleet_campaign


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


class LocalRestoreMode:
    def __init__(self, config, clients):
        self.config = config
        self.clients = clients

    def validate_config(self, config):
        return config

    def guard(self):
        return {"scope": "local W2 fixture rehearsal"}

    def request(self, index, request, *, case, timeout, export):
        del case, timeout, export
        request = dict(request)
        request["index"] = index
        return cloud_controller.guest_operation(self.config, request, self.clients)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--schema", type=Path, required=True)
    parser.add_argument("--sui-tool", type=Path, required=True)
    parser.add_argument("--owner-binary", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--epoch", type=int, required=True)
    parser.add_argument("--network", default="testnet")
    parser.add_argument("--chain-override", default="testnet")
    parser.add_argument("--sample-interval", type=int, default=5)
    args = parser.parse_args()
    fixture = args.fixture.resolve(strict=True)
    schema = args.schema.resolve(strict=True)
    sui_tool = args.sui_tool.resolve(strict=True)
    owner_binary = args.owner_binary.resolve(strict=True)
    work = args.work.resolve()
    evidence = args.evidence.resolve()
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    evidence.mkdir(parents=True, exist_ok=False)
    data_root = work / "data"
    data_root.mkdir()
    package_root = work / "package"
    (package_root / "source").mkdir(parents=True)
    (package_root / "runtime/bin").mkdir(parents=True)
    shutil.copy2(sui_tool, package_root / "runtime/bin/sui-tool")
    (package_root / "runtime/bin/sui-tool").chmod(0o755)
    prefix = "SUIR-rehearsal-" + str(int(time.time()))
    nodes = [{"instance_id": f"local-{i}",
              "address": f"127.0.0.{11 + i}",
              "rdma_address": f"127.0.0.{11 + i}"} for i in range(5)]
    deadline = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=2)).isoformat()
    config = {
        "fleet": {"data_root": str(data_root), "nodes": nodes,
                  "coordinator": {"instance_id": "local-client", "address": "127.0.0.10"},
                  "server_cpus": 4, "server_memory_mib": 4096},
        "prefix": prefix,
        "binary": str(owner_binary),
        "binary_sha256": digest(owner_binary),
        "source_revision": "0" * 40,
        "source_sha256": "0" * 64,
        "binary_blake2b512": hashlib.blake2b(owner_binary.read_bytes()).hexdigest(),
        "repository_root": str(package_root / "source"),
        "fdb_library_dir": str(package_root / "runtime/lib"),
        "deadline_utc": deadline,
        "spec": {"selection": next_fleet_campaign.W2,
                 "hard_deadline_seconds": 7200, "export_reserve_seconds": 300},
    }
    clients = {}
    mode = LocalRestoreMode(config, clients)
    controller = cloud_controller.Controller(config, clients, local_mode=mode)
    controller.root.mkdir(parents=True, exist_ok=True)
    job = dict(next_fleet_campaign.W2_JOB)
    job.update({
        "case_id": "SUIR-rehearsal-fixture-r0",
        "selection": next_fleet_campaign.W2,
        "case_kind": "sui_restore",
        "epoch": args.epoch,
        "network": args.network,
        "chain_override": args.chain_override,
        "databases": ["live/store/perpetual", "live/checkpoints",
                      f"live/store/epoch_{args.epoch}",
                      f"live/store/epoch_{args.epoch + 1}"],
        "schema_dir": str(schema),
        "input_uri": str(fixture),
        "input_sha256sums": "SHA256SUMS",
        "input_manifest_sha256": digest(fixture / "SHA256SUMS"),
        "sui_tool_sha256": digest(package_root / "runtime/bin/sui-tool"),
        "num_parallel_downloads": 4,
        "num_parallel_chunks": 4,
        "metrics_port": 19187,
        "sample_interval_seconds": args.sample_interval,
        "transport": "tcp",
        "live_transport": "tcp",
        "memory_reserve_gib": 1,
    })
    print(json.dumps({"phase": "start", "case_id": job["case_id"],
                      "fixture": str(fixture), "schema": str(schema)}), flush=True)
    error = None
    receipt = None
    try:
        receipt = controller.run_case(job)
    except BaseException as exc:
        error = type(exc).__name__ + ": " + str(exc)
        path = controller.root / "cases" / job["case_id"] / "receipt.json"
        if path.is_file():
            receipt = json.loads(path.read_text())
    source_case = controller.root / "cases" / job["case_id"]
    if source_case.is_dir():
        shutil.copytree(source_case, evidence / "case")
        owner_logs = evidence / "owner-logs"
        owner_logs.mkdir(exist_ok=True)
        for log in (data_root / "sui-restore" / job["case_id"]).glob("deploy/**/owner.log"):
            target = owner_logs / ("-".join(log.parts[-3:-1]) + ".log")
            shutil.copy2(log, target)
    result = {"complete": bool(receipt and receipt.get("status") == "completed"),
              "error": error, "receipt": receipt}
    (evidence / "rehearsal.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"complete": result["complete"], "error": error,
                      "receipt_status": receipt.get("status") if receipt else None}), flush=True)
    return 0 if result["complete"] else 1


if __name__ == "__main__":
    sys.exit(main())
