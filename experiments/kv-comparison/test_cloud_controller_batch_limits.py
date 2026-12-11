#!/usr/bin/env python3
"""The owner batch-limit derivation must not fire for read cells.

A read-many cell with batch_size > 32 and 64 KiB values must keep the stock
complete-batch limits. cloud_controller.external_prepare_input derives a wide
write bound only for write-batch cells; deriving one for a read cell produced a
bound larger than one 4 MiB group member, which the engine rejects with
"invalid partition capacity or WAL layout" before measurement (the
abba-readmany-b64-65536-c16 failure). These tests pin the gating.
"""
import unittest

import cloud_controller as controller


def fleet_config():
    return {"fleet": {"nodes": [
        {"index": i, "address": f"10.0.0.{i + 2}", "instance_id": f"i-{i + 2:017x}"}
        for i in range(2)],
        "server_cpus": 4, "server_memory_mib": 8192,
        "client_cpus": 4, "client_memory_mib": 8192}}


def job(profile, batch_size, value_size):
    return {"case_id": f"bl-{profile}-{batch_size}-{value_size}",
            "backend": "tidehunter_nvme_tcp", "profile": profile,
            "batch_size": batch_size, "value_size": value_size,
            "coordinator_cache_bytes": 0, "durability_tier": "native"}


class BatchLimitDerivationTests(unittest.TestCase):
    def test_read_many_cell_with_64kib_values_keeps_stock_batch_limits(self):
        # batch_size 64 > 32 with 64 KiB values. Deriving the write bound would
        # give 4,202,592 bytes, larger than one 4 MiB - 8 group member. A read
        # cell writes no complete batch, so the prepared document must carry no
        # batch_limits and the engine keeps its stock default.
        prep = controller.external_prepare_input(
            fleet_config(), job("read-many", 64, 65536), "/guest", storage_batches=16384)
        self.assertNotIn("batch_limits", prep)

    def test_write_batch_cell_still_derives_the_wide_bound(self):
        prep = controller.external_prepare_input(
            fleet_config(), job("write-batch", 64, 8192), "/guest", storage_batches=16384)
        self.assertEqual(prep["batch_limits"],
                         {"max_operations": 64, "max_encoded_bytes": 3 * 1024**2})

    def test_explicit_batch_limits_override_the_derivation(self):
        j = job("read-many", 64, 65536)
        j["batch_limits"] = {"max_operations": 32, "max_encoded_bytes": 320 * 1024}
        prep = controller.external_prepare_input(
            fleet_config(), j, "/guest", storage_batches=16384)
        self.assertEqual(prep["batch_limits"], {"max_operations": 32, "max_encoded_bytes": 320 * 1024})

    def test_large_write_plans_clamp_to_the_admission_bound(self):
        # A 320 GiB fill of 64 KiB values on five owners plans more than one
        # million batches per partition; kv-research rejects such a document.
        prep = controller.external_prepare_input(
            fleet_config(), job("put", 1, 65536), "/guest", storage_batches=1_052_672)
        self.assertEqual(prep["max_batches_per_partition"], controller.MAX_ADMITTED_BATCHES)


if __name__ == "__main__":
    unittest.main()