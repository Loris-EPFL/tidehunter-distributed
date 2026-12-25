"""Every matrix fleet passes the proofs of the pair phase with its own spec.

The launcher deletes a fleet that fails them, after its machines started."""
import unittest
from unittest import mock

import next_fleet_campaign  # first: it puts the launcher on the import path
import gcp_live_qualification
import gcp_runtime
import manual_campaign


def pair_phase(spec):
    """What `manual_campaign` does between preparation and the workload, on the
    records its guests write."""
    hosts = [{"name": f"host-{index}", "rdma_ip": f"10.0.1.{index}",
              "internal_ip": f"10.0.0.{index}"} for index in range(spec["owner_hosts"] + 1)]
    # The status of a one-host fleet says it had no pair; only the native twin,
    # with its pinned image receipt, is admitted like that.
    if len(hosts) == 1 and spec.get("native_twin") is None:
        raise ValueError("a one-host fleet has no pair to qualify")
    # The transports the launcher asks the guests to prove, and what they record.
    transports = ([backend.removeprefix("tidehunter_nvme_") for backend in spec["backends"]
                   if backend in ("tidehunter_nvme_tcp", "tidehunter_nvme_rdma")]
                  if gcp_runtime.live_mode(spec) else [])
    result = {"coordinator_counters": {"before": {"device": "irdma0"}},
              "owner_counters": {"before": {"device": "irdma0"}}}
    record = {"live_nvmeof": {name: {"native": result} for name in transports}} if transports else {}
    with mock.patch.object(gcp_live_qualification, "admit_prepared_live_client"), \
            mock.patch.object(gcp_live_qualification, "admit"):
        manual_campaign._admit_live_pair([record, record], hosts[:2], spec, "irdma0")


class MatrixAdmission(unittest.TestCase):
    def test_every_matrix_fleet_passes_the_pair_phase(self):
        for selection in next_fleet_campaign.MATRIX:
            with self.subTest(selection):
                spec = next_fleet_campaign.cloud_spec(selection)
                next_fleet_campaign.admit_spec(spec)
                pair_phase(spec)

    def test_the_check_refuses_the_two_specs_that_cannot_pass(self):
        spec = next_fleet_campaign.cloud_spec(next_fleet_campaign.MATRIX[2])
        with self.assertRaisesRegex(ValueError, "proof missing"):
            pair_phase({**spec, "backends": ["kvrocks"]})
        with self.assertRaisesRegex(ValueError, "no pair"):
            pair_phase({**spec, "owner_hosts": 0})


if __name__ == "__main__":
    unittest.main()
