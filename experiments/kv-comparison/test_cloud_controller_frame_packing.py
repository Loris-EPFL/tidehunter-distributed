#!/usr/bin/env python3
"""The frame layout of a prepared campaign cell.

`frame_packing: pack` must reach the prepare document so the prepared
coordinator writes exact-length frames. An absent key is the block layout and
must not grow a key in the document; any other value is refused before a
container starts.
"""
import unittest

import cloud_controller as controller


def fleet_config():
    return {"fleet": {"nodes": [
        {"index": i, "address": f"10.0.0.{i + 2}", "instance_id": f"i-{i + 2:017x}"}
        for i in range(2)],
        "server_cpus": 4, "server_memory_mib": 8192,
        "client_cpus": 4, "client_memory_mib": 8192}}


def job(**extra):
    cell = {"case_id": "fp-put-new-s64-c1-o1",
            "backend": "tidehunter_nvme_tcp", "profile": "put",
            "batch_size": 1, "value_size": 64,
            "coordinator_cache_bytes": 0, "durability_tier": "native"}
    cell.update(extra)
    return cell


class FramePackingPrepareTests(unittest.TestCase):
    def test_absent_frame_packing_keeps_the_block_layout_out_of_the_document(self):
        prep = controller.external_prepare_input(
            fleet_config(), job(), "/guest", storage_batches=16384)
        self.assertNotIn("frame_packing", prep)

    def test_pack_frame_packing_reaches_the_document(self):
        prep = controller.external_prepare_input(
            fleet_config(), job(frame_packing="pack"), "/guest", storage_batches=16384)
        self.assertEqual(prep["frame_packing"], "pack")

    def test_an_unknown_frame_packing_is_refused(self):
        with self.assertRaises(ValueError):
            controller.external_prepare_input(
                fleet_config(), job(frame_packing="blocked"), "/guest",
                storage_batches=16384)


if __name__ == "__main__":
    unittest.main()
