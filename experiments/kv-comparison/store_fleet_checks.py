"""The pure checks a fleet's spec meets after its machines exist, run before
any of them: the runner's runtime config, the guest's view of it and the
controller's admission.

    store_fleet_checks.py PACKAGE_DIR SELECTION...

`PACKAGE_DIR` holds `package-receipt.json` and `package/manifest.json`.
"""
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "gcp-rdma")]

import cloud_controller
import fair_campaign
import gcp_runtime


def _qualification():
    """A pair proof of the shape the runner passes, for two machines of no fleet."""
    run_id = "bench-" + "1" * 16
    return {"image": "projects/mysten-research/global/images/bench-image", "rdma_device": "irdma0",
            "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com",
            "image_qualification": {"bucket": "mysten-research-bench-artifacts", "generation": "1",
                                    "object": f"runs/{run_id}/qualification/image-receipt.json",
                                    "sha256": "0" * 64},
            "pair_hosts": [{"name": f"{run_id}-{index}", "id": str(index + 1), "zone": "us-central1-a",
                            "internal_ip": f"10.2.0.{index + 1}", "rdma_ip": f"10.3.0.{index + 1}"}
                           for index in range(2)]}


def check(selection, receipt, package_root):
    """Raise where a guest of this fleet would refuse its spec."""
    spec = fair_campaign.cloud_spec(selection)
    fair_campaign.admit_guest_spec(spec)
    run_id = "bench-" + "0" * 16
    fleet = [{"index": index, "role": "coordinator" if index == 0 else "owner", "id": str(index + 1),
              "name": f"{run_id}-{index}", "zone": "us-central1-a", "internal_ip": f"10.0.0.{index + 1}",
              "rdma_ip": f"10.1.0.{index + 1}"} for index in range(spec["owner_hosts"] + 1)]
    deadline = datetime.fromtimestamp(time.time(), timezone.utc) + timedelta(hours=6)
    runtime = gcp_runtime.build_runtime_config(
        {"project_id": "mysten-research", "project_number": "514867804006",
         "bucket": "mysten-research-bench-artifacts", "machine_type": spec["machine_type"],
         # The runner adds the pair's proof before it builds a live runtime.
         "live_qualification": _qualification()},
        fleet,
        {**receipt, "object_key": f"runs/{run_id}/package.tar", "generation": "1"},
        spec, deadline.isoformat(), run_id=run_id)
    config = gcp_runtime._controller_config(runtime, package_root=package_root)
    cloud_controller.validate_config(config)


def main(argv):
    package = Path(argv[0])
    receipt = json.loads((package / "package-receipt.json").read_text())
    failed = 0
    for selection in argv[1:]:
        try:
            check(selection, receipt, package / "package")
            print("SPEC OK", selection, flush=True)
        except Exception as error:  # every refusal, of any kind, is a failed key
            failed += 1
            print(f"SPEC FAIL {selection}: {type(error).__name__}: {error}"[:600], flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
