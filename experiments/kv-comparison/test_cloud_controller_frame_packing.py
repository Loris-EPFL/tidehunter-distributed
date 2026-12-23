#!/usr/bin/env python3
"""A campaign job's frame packing label never reaches the engine.

The engine has one frame layout and refuses the removed `frame_packing` key.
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
    def test_no_packing_label_reaches_the_prepare_document(self):
        for label in ({}, {"frame_packing": "off"}, {"frame_packing": "pack"}):
            with self.subTest(label=label):
                prep = controller.external_prepare_input(
                    fleet_config(), job(**label), "/guest", storage_batches=16384)
                self.assertNotIn("frame_packing", prep)


if __name__ == "__main__":
    unittest.main()
