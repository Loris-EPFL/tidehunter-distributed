import ast
import inspect
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

import rehearse_kv

import cloud_campaign
import cloud_controller
import gcp_api
import rehearse_store


def job(number, profile, size, tier, *, backend="tidehunter_nvme_rdma",
        cohort="primary_rf1", rate=None):
    value = {"case_id": f"{number:04d}-{backend}-{size}-{profile}-{cohort}-r0",
             "backend": backend, "profile": profile, "value_size": size,
             "durability_tier": tier, "cohort": cohort, "keys": 4096}
    if rate is not None:
        value["offered_ops_per_second"] = rate
    return value


def matrix():
    jobs = []
    number = 0
    for size in (64, 256, 1024, 8192, 65536):
        for profile in ("point-mixed", "read-concurrent", "write-concurrent", "read-many32"):
            jobs.append(job(number, profile, size, "synchronous"))
            number += 1
        jobs.append(job(number, "write-batch32", size, "synchronous"))
        number += 1
    for rate in (1000, 10000, 50000):
        jobs.append(job(number, f"offered-{rate}", 1024, "synchronous", rate=rate))
        number += 1
    jobs.append(job(number, "zipf-read", 1024, "synchronous"))
    number += 1
    jobs.append(job(number, "cold-os-large", 65536, "synchronous", cohort="cold_os_cache"))
    return jobs


class SelectionTests(unittest.TestCase):
    def test_one_cell_for_every_family_and_tier(self):
        cells = rehearse_kv.select_cells(matrix())
        self.assertEqual(len(cells), 16)
        self.assertTrue(all("visibility" not in cell and "recovery" not in cell
                            for cell in cells), "the native arm must stay key-free")

    def test_a_contract_arm_suffixes_the_chosen_cells(self):
        live = {"schema_version": 1, "seed": 1775, "repeats": 1,
                "value_sizes": [64, 256, 1024, 8192, 65536],
                "backends": ["tidehunter_nvme_rdma"], "keys": 4096,
                "max_cases": 2000, "offered_rates": [1000, 10000, 50000],
                "offered_seconds": 10, "case_deadline_seconds": 300,
                "hard_deadline_seconds": 14400, "export_reserve_seconds": 300,
                "mode": "standard-with-live-nvmeof", "native_durability_cohort": False}
        with tempfile.TemporaryDirectory() as root:
            args = mock.Mock(spec=None, jobs=None, max_keys=4096, cells=None,
                             binary=Path(sys.executable), libs=Path(sys.executable).parent,
                             work=Path(root), tag="t1",
                             visibility="global_prefix", recovery="committed_witness")
            with mock.patch.object(rehearse_kv, "catalogue_spec", return_value=live), \
                    mock.patch.object(rehearse_kv, "catalogue_jobs", return_value=matrix()):
                _, cells = rehearse_kv.load_cells(args, "t1")
        suffix = "-vis-global_prefix-rec-committed_witness"
        for cell in cells:
            self.assertEqual(cell["visibility"], "global_prefix")
            self.assertEqual(cell["recovery"], "committed_witness")
            self.assertTrue(cell["case_id"].endswith(suffix), cell["case_id"])
            self.assertLessEqual(len(cell["case_id"]), 160)
        seen = {(rehearse_kv.family_of(cell), cell["durability_tier"]) for cell in cells}
        self.assertEqual(seen, {(family, tier) for family in rehearse_kv.FAMILIES
                               for tier in rehearse_kv.TIERS})

    def test_selection_is_deterministic_and_smallest(self):
        first = rehearse_kv.select_cells(matrix())
        second = rehearse_kv.select_cells(list(reversed(matrix())))
        self.assertEqual([cell["case_id"] for cell in first],
                         [cell["case_id"] for cell in second])
        synchronous = {rehearse_kv.family_of(cell): cell for cell in first
                       if cell["durability_tier"] == "synchronous"}
        for family in ("point-mixed", "read-concurrent", "write-concurrent",
                       "read-many32", "write-batch32"):
            self.assertEqual(synchronous[family]["value_size"], 64)
        self.assertEqual(synchronous["offered"]["offered_ops_per_second"], 1000)
        self.assertEqual(synchronous["cold-os-large"]["cohort"], "cold_os_cache")

    def test_other_backends_and_diagnostics_are_ignored(self):
        jobs = matrix()
        jobs.append(job(999, "read-concurrent", 1024, "synchronous", backend="native"))
        jobs.append(job(998, "coordinator-cache", 256, "synchronous",
                        cohort="coordinator_cache_configured"))
        cells = rehearse_kv.select_cells(jobs)
        self.assertEqual(len(cells), 16)
        self.assertTrue(all(cell["backend"].startswith("tidehunter_nvme_") for cell in cells))
        self.assertNotIn("coordinator-cache", {cell["profile"] for cell in cells})

    def test_a_missing_family_is_refused(self):
        jobs = [cell for cell in matrix() if cell["profile"] != "zipf-read"]
        with self.assertRaises(rehearse_kv.RehearsalError):
            rehearse_kv.select_cells(jobs)

    def test_prepare_cell_binds_the_tcp_route_and_the_local_budget(self):
        cell = rehearse_kv.prepare_cell(rehearse_kv.select_cells(matrix())[0], "abc123", 1024)
        self.assertEqual(cell["backend"], "tidehunter_nvme_tcp")
        self.assertTrue(cell["case_id"].startswith("reh-abc123-"))
        self.assertLessEqual(len(cell["case_id"]), 160)
        self.assertEqual(cell["keys"], 1024)
        self.assertEqual(cell["rehearsal_dataset_keys_from"], 4096)
        self.assertTrue(rehearse_kv.CASE_ID.fullmatch(cell["case_id"]))

    def test_prepare_cell_sizes_the_wal_file_from_the_cell_geometry(self):
        job = rehearse_kv.select_cells(matrix())[0]
        for geometry, expected in (("research", 64 * 1024**2), ("native_default", 256 * 1024**2)):
            cell = rehearse_kv.prepare_cell({**job, "owner_wal_geometry": geometry}, "abc123", 1024)
            self.assertEqual(cell["owner_wal_file_bytes"], expected, geometry)
        with self.assertRaises(rehearse_kv.RehearsalError):
            rehearse_kv.prepare_cell({**job, "owner_wal_geometry": "other"}, "abc123", 1024)


class ScopeTests(unittest.TestCase):
    def scope(self, root):
        return rehearse_kv.scope_for("t1", Path(root))

    def tree(self, root):
        configfs = Path(root) / "configfs"
        sysfs = Path(root) / "sys-class-nvme"
        scope = self.scope(root)
        (configfs / "subsystems").mkdir(parents=True)
        (configfs / "hosts").mkdir()
        (configfs / "ports").mkdir()
        sysfs.mkdir()
        own = "nqn.2026-01.local.tidehunter:db-" + "a" * 32 + "-p00000000-sub-own"
        foreign = "nqn.2026-01.local.tidehunter:db-" + "f" * 32 + "-p00000000-sub-foreign"
        own_host = "nqn.2026-01.local.tidehunter:db-" + "a" * 32 + "-p00000000-host"
        foreign_host = "nqn.2026-01.local.tidehunter:db-" + "f" * 32 + "-p00000000-host"
        (configfs / "subsystems" / own / "allowed_hosts").mkdir(parents=True)
        (configfs / "subsystems" / foreign / "allowed_hosts").mkdir(parents=True)
        (configfs / "hosts" / own_host).mkdir()
        (configfs / "hosts" / foreign_host).mkdir()
        (configfs / "subsystems" / own / "allowed_hosts" / own_host).symlink_to(
            configfs / "hosts" / own_host)
        (configfs / "subsystems" / foreign / "allowed_hosts" / foreign_host).symlink_to(
            configfs / "hosts" / foreign_host)
        port = configfs / "ports" / "1000"
        (port / "subsystems").mkdir(parents=True)
        (port / "addr_traddr").write_text(scope.addresses[0] + "\n")
        (port / "addr_trsvcid").write_text("4420\n")
        (port / "subsystems" / own).symlink_to(configfs / "subsystems" / own)
        foreign_port = configfs / "ports" / "2000"
        (foreign_port / "subsystems").mkdir(parents=True)
        (foreign_port / "addr_traddr").write_text("10.0.0.9\n")
        (foreign_port / "addr_trsvcid").write_text("4420\n")
        (foreign_port / "subsystems" / foreign).symlink_to(configfs / "subsystems" / foreign)
        return scope, configfs, sysfs, own, foreign, own_host, foreign_host

    def test_every_removal_path_is_scoped(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.subsystems, [own])
            self.assertEqual(plan.hosts, [own_host])
            self.assertEqual([port for port, _ in plan.ports], [1000])
            for kind, path, *payload in plan.steps:
                path = Path(path)
                self.assertNotIn("*", str(path))
                self.assertNotIn("..", path.parts)
                self.assertTrue(str(path).startswith(str(configfs)))
                if kind == "rmdir":
                    if path.parent == configfs / "ports":
                        self.assertIn(path.name, {"1000"})
                    elif path.parent == configfs / "hosts":
                        self.assertIn(path.name, plan.hosts)
                    elif path.parent == configfs / "subsystems":
                        self.assertIn(path.name, plan.subsystems)
                    elif path.parent.name == "namespaces":
                        self.assertIn(path.parent.parent.name, plan.subsystems)
                if kind == "unlink":
                    self.assertIn(path.parent.name, ("subsystems", "allowed_hosts"))
                    owner = path.parent.parent
                    self.assertTrue(owner in (configfs / "ports" / "1000",
                                              configfs / "subsystems" / own))
                if kind == "write":
                    self.assertEqual(path.name, "enable")
                if kind == "delete_controller":
                    self.assertIn(path.name, plan.controllers)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            self.assertFalse((configfs / "subsystems" / own).exists())
            self.assertFalse((configfs / "hosts" / own_host).exists())
            self.assertFalse((configfs / "ports" / "1000").exists())
            self.assertNotEqual(Path(configfs), Path(configfs) / "subsystems")
            self.assertTrue((configfs / "subsystems" / foreign).exists())
            self.assertTrue((configfs / "hosts" / foreign_host).exists())
            self.assertTrue((configfs / "ports" / "2000").exists())

    def test_cleanup_removes_this_tags_owner_storage_only(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            storage = scope.work / "fixture" / "cells" / "case-1" / "node-0" / "storage"
            (storage / "wal").mkdir(parents=True)
            (storage / "wal" / "segment-0").write_text("data")
            other = rehearse_kv.scope_for("t2", Path(root) / "other")
            foreign_storage = (other.work / "fixture" / "cells" / "case-1"
                               / "node-0" / "storage")
            (foreign_storage / "wal").mkdir(parents=True)
            (foreign_storage / "wal" / "segment-0").write_text("other")
            self.assertEqual(rehearse_kv.owner_storage_paths(scope), [str(storage)])
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.storage, [str(storage)])
            self.assertEqual([step[1] for step in plan.steps
                              if step[0] == "storage"], [Path(storage)])
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            self.assertFalse(storage.exists())
            self.assertTrue((foreign_storage / "wal" / "segment-0").is_file())

    def test_clean_previous_clears_this_tags_storage_and_recorded_hosts(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            commission = own_host.replace("-host", "-commission")
            (configfs / "hosts" / commission).mkdir()
            (configfs / "subsystems" / own / "allowed_hosts" / commission).symlink_to(
                configfs / "hosts" / commission)
            rehearse_kv.record_owned_hosts(configfs, scope)
            storage = scope.work / "fixture" / "cells" / "case-1" / "node-0" / "storage"
            (storage / "wal").mkdir(parents=True)
            other = rehearse_kv.scope_for("t2", Path(root) / "other")
            foreign_storage = (other.work / "fixture" / "cells" / "case-1"
                               / "node-0" / "storage")
            (foreign_storage / "wal").mkdir(parents=True)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)), \
                    mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                state, errors, decision = rehearse_kv.settle_previous(
                    scope, True,
                    report=lambda: rehearse_kv.teardown_report(configfs, sysfs, scope),
                    plan=lambda: rehearse_kv.cleanup_plan(configfs, sysfs, scope))
            self.assertEqual((errors, decision), ([], "clear"))
            self.assertTrue(state["empty"])
            self.assertFalse(storage.exists())
            self.assertFalse((configfs / "hosts" / commission).exists())
            self.assertTrue(foreign_storage.is_dir())

    def test_recorded_hosts_outlive_their_subsystem_and_are_removed(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            commission = own_host.replace("-host", "-commission")
            (configfs / "hosts" / commission).mkdir()
            (configfs / "subsystems" / own / "allowed_hosts" / commission).symlink_to(
                configfs / "hosts" / commission)
            stray = own_host.replace("-host", "-stray")
            (configfs / "hosts" / stray).mkdir()
            expected = sorted([commission, own_host])
            self.assertEqual(rehearse_kv.record_owned_hosts(configfs, scope), expected)
            record = json.loads((scope.work / rehearse_kv.RECORDED_HOSTS).read_text())
            self.assertEqual(record["hosts"], expected)
            # The owner removes its subsystem; only the record proves the host.
            (configfs / "ports" / "1000" / "subsystems" / own).unlink()
            shutil.rmtree(configfs / "subsystems" / own)
            self.assertEqual(rehearse_kv.record_owned_hosts(configfs, scope), expected)
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertFalse(report["empty"])
            self.assertEqual(report["owner_hosts"], expected)
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.subsystems, [])
            self.assertEqual(plan.recorded_hosts, expected)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            for name in (own_host, commission):
                self.assertFalse((configfs / "hosts" / name).exists())
            self.assertTrue((configfs / "hosts" / stray).is_dir())
            self.assertTrue((configfs / "hosts" / foreign_host).is_dir())
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertTrue(report["empty"])

    def test_a_commission_host_is_removed_after_its_service_host_is_gone(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            commission = own_host.replace("-host", "-commission")
            (configfs / "hosts" / commission).mkdir()
            rehearse_kv.merge_recorded_hosts(scope, [own_host])
            # The service host and its subsystem are gone; only the
            # commissioning host remains, and only the record proves it.
            (configfs / "subsystems" / own / "allowed_hosts" / own_host).unlink()
            (configfs / "hosts" / own_host).rmdir()
            (configfs / "ports" / "1000" / "subsystems" / own).unlink()
            shutil.rmtree(configfs / "subsystems" / own)
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertEqual(report["owner_hosts"], [commission])
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.subsystems, [])
            self.assertEqual(plan.recorded_hosts, [commission])
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            self.assertFalse((configfs / "hosts" / commission).exists())
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertTrue(report["empty"])

    def test_a_recorded_host_still_linked_elsewhere_is_kept(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            commission = own_host.replace("-host", "-commission")
            (configfs / "hosts" / commission).mkdir()
            ours = configfs / "subsystems" / own / "allowed_hosts" / commission
            ours.symlink_to(configfs / "hosts" / commission)
            rehearse_kv.record_owned_hosts(configfs, scope)
            (configfs / "subsystems" / foreign / "allowed_hosts" / commission).symlink_to(
                configfs / "hosts" / commission)
            (configfs / "ports" / "1000" / "subsystems" / own).unlink()
            ours.unlink()
            shutil.rmtree(configfs / "subsystems" / own)
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.recorded_hosts, [own_host])
            self.assertNotIn(commission, plan.hosts)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            self.assertFalse((configfs / "hosts" / own_host).exists())
            self.assertTrue((configfs / "hosts" / commission).is_dir())

    def test_launch_hosts_record_a_commission_host_never_seen_linked(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            commission = own_host[:-len("host")] + "commission"
            other = own_host.replace("p00000000", "p00000001")
            self.assertEqual(rehearse_kv.launch_host_nqns(
                {"node": {"live_target": {"host_nqn": own_host}}}), [own_host, commission])
            (configfs / "hosts" / commission).mkdir()
            (configfs / "hosts" / other).mkdir()
            rehearse_kv.merge_recorded_hosts(
                scope, rehearse_kv.launch_host_nqns(
                    {"node": {"live_target": {"host_nqn": own_host}}}))
            # The commissioning link is created and removed inside one publish,
            # so no subsystem links the host when the cell ends.
            self.assertNotIn(commission, rehearse_kv.scoped_linked_hosts(configfs, scope))
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertIn(commission, plan.recorded_hosts)
            self.assertNotIn(other, plan.hosts)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            self.assertFalse((configfs / "hosts" / commission).exists())
            self.assertTrue((configfs / "hosts" / other).is_dir())

    def test_an_owner_launch_without_a_database_scope_is_refused(self):
        for launch in ({"node": {"live_target": {"host_nqn": "nqn.other:uuid:1"}}},
                       {"node": {"live_target": {"host_nqn": rehearse_kv.NQN_PREFIX + "abc"}}},
                       {"node": {"live_target": []}},
                       []):
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.launch_host_nqns(launch)
        self.assertEqual(rehearse_kv.launch_host_nqns({"host": {"live_target_pool": {}}}), [])

    def test_teardown_reports_and_removes_a_launch_identified_host(self):
        import yaml
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            commission = own_host[:-len("host")] + "commission"
            cells = scope.work / "fixture" / "cells"
            launch = cells / "case-1" / "node-0" / "launch.yaml"
            launch.parent.mkdir(parents=True)
            launch.write_text(yaml.safe_dump({"node": {"live_target": {"host_nqn": own_host}}}))
            broken = cells / "case-1" / "node-1" / "launch.yaml"
            broken.parent.mkdir(parents=True)
            broken.write_text(": not a launch")
            other = cells / "case-1" / "node-2" / "launch.yaml"
            other.parent.mkdir(parents=True)
            other.write_text(yaml.safe_dump({"node": {"live_target": {"host_nqn": "nqn.other:1"}}}))
            (configfs / "hosts" / commission).mkdir()
            stray = own_host.replace("p00000000", "p00000001")
            (configfs / "hosts" / stray).mkdir()
            # The owner stopped: its subsystem and service host are gone, so no
            # scoped link can prove the commissioning host any more.
            (configfs / "ports" / "1000" / "subsystems" / own).unlink()
            shutil.rmtree(configfs / "subsystems" / own)
            (configfs / "hosts" / own_host).rmdir()
            self.assertEqual(rehearse_kv.read_recorded_hosts(scope), [])
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertFalse(report["empty"])
            self.assertEqual(report["owner_hosts"], [commission])
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.recorded_hosts, [commission])
            self.assertIn(commission, rehearse_kv.read_recorded_hosts(scope))
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            self.assertFalse((configfs / "hosts" / commission).exists())
            self.assertTrue((configfs / "hosts" / stray).is_dir())
            self.assertTrue((configfs / "hosts" / foreign_host).is_dir())
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertTrue(report["empty"])

    def test_planning_persists_a_scoped_link_before_removing_its_host(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            stray = own_host.replace("p00000000", "p00000001")
            (configfs / "hosts" / stray).mkdir()
            self.assertEqual(rehearse_kv.read_recorded_hosts(scope), [])
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.recorded_hosts, [own_host])
            self.assertIn(own_host, rehearse_kv.read_recorded_hosts(scope))
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            self.assertFalse((configfs / "hosts" / own_host).exists())
            self.assertTrue((configfs / "hosts" / stray).is_dir())
            self.assertTrue((configfs / "hosts" / foreign_host).is_dir())

    @staticmethod
    def host_launch(storage, partition):
        """The real host-schema launch.yaml shape: partition, host, no node."""
        parent = storage.parent
        return {
            "partition": partition,
            "host": {
                "root": str(storage),
                "max_databases": 1,
                "live_target_pool": {
                    "address": "198.18.0.15", "transport": "tcp",
                    "public_port_base": 1000, "public_service_base": 4420,
                    "commissioning_port_base": 1001,
                    "commissioning_service_base": 4421},
                "trusted_coordinator_id": [125] * 32,
                "wal_member_read_policy": "async",
                "wal_prewrite": False,
                "max_device_reads_per_status": 128,
                "durability": {"max_unsynced_age_ms": None,
                               "max_pending_completions": 4096},
            },
            "tls": {"transport": {"kind": "tcp"},
                    "ca": str(parent / "tls" / "ca.der"),
                    "cert": str(parent / "tls" / "tidehunter-node-4.der"),
                    "key": str(parent / "tls" / "tidehunter-node-4.pk8"),
                    "server_name": "tidehunter-node-4"},
            "limits": {"max_frame_bytes": 16777216, "max_connections": 134,
                       "max_reads": 256, "recovery_page_batches": 128,
                       "io_timeout": {"secs": 60, "nanos": 0}, "polling": "adaptive"},
            "listen": "198.18.0.15:9400",
            "ready_file": str(parent / "ready"),
            "stop_file": str(parent / "stop"),
            "r1_events": None,
            "durability": {"tier": "synchronous", "max_unsynced_age_ms": None,
                           "max_pending_completions": 4096},
            "launch_nonce": "ab" * 16,
        }

    @staticmethod
    def write_catalog(storage, database, partition, *, crc=True, frame_format=1,
                      inventory_database=None, entry_partition=None):
        """A durable host catalogue in its real CRC frame and YAML payload."""
        import yaml
        import zlib
        entry_partition = partition if entry_partition is None else entry_partition
        payload = yaml.safe_dump({
            "format": frame_format,
            "target_pool": {"address": "198.18.0.15", "transport": "tcp",
                            "public_port_base": 1000, "public_service_base": 4420,
                            "commissioning_port_base": 1001,
                            "commissioning_service_base": 4421},
            "entries": [{
                "database": list(bytes.fromhex(database)),
                "principal": [1] * 32,
                "slot": 0,
                "spec": {
                    "partition": {"partition": entry_partition,
                                  "inventory": {
                                      "partitions": [entry_partition],
                                      "database": list(bytes.fromhex(
                                          inventory_database or database))}},
                    "shape_yaml": "",
                    "live_target": {
                        "initiator_nqn": "nqn.2026-01.local.tidehunter:db-"
                                         + "0" * 32 + "-p%08x-host" % entry_partition,
                        "initiator_id": [2] * 16,
                        "durability_tier": "synchronous"}},
                "state": "Preparing"}]}).encode()
        checksum = zlib.crc32(payload)
        if not crc:
            checksum ^= 0xffffffff
        frame = (len(payload).to_bytes(4, "big")
                 + checksum.to_bytes(4, "big") + payload)
        (storage / rehearse_kv.CATALOG).write_bytes(frame)

    def test_a_host_schema_launch_names_its_crashed_setup_hosts(self):
        import yaml
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            storage = scope.work / "fixture" / "cells" / "case-9" / "node-4" / "storage"
            storage.mkdir(parents=True)
            launch = self.host_launch(storage, 4)
            (storage.parent / "launch.yaml").write_text(yaml.safe_dump(launch, sort_keys=False))
            database = "0123456789abcdef0123456789abcdef"
            expected = sorted([rehearse_kv.NQN_PREFIX + database + "-p00000004-host",
                               rehearse_kv.NQN_PREFIX + database + "-p00000004-commission"])
            self.assertEqual(sorted(rehearse_kv.database_host_nqns(database, 4)), expected)
            self.assertEqual(rehearse_kv.host_launch_scopes(scope, launch),
                             [{"root": str(storage), "partition": 4}])
            # Recorded before the owner starts, when no database exists yet.
            self.assertEqual(rehearse_kv.record_launch_identity(scope, launch), [])
            self.assertEqual(rehearse_kv.read_recorded_scopes(scope),
                             [{"root": str(storage), "partition": 4}])
            self.write_catalog(storage, database, 4)
            # setup created both hosts, then the owner crashed before export.
            (configfs / "ports" / "1000" / "subsystems" / own).unlink()
            shutil.rmtree(configfs / "subsystems" / own)
            (configfs / "hosts" / own_host).rmdir()
            for name in expected:
                (configfs / "hosts" / name).mkdir()
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertFalse(report["empty"])
            self.assertEqual(report["owner_hosts"], expected)
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.recorded_hosts, expected)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            for name in expected:
                self.assertFalse((configfs / "hosts" / name).exists())
            self.assertTrue((configfs / "hosts" / foreign_host).is_dir())
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertTrue(report["empty"])

    def test_a_host_capsule_records_before_its_storage_root_exists(self):
        import yaml
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            guest = scope.work / "fixture" / "cells" / "case-1" / "node-0"
            guest.mkdir(parents=True)
            (guest / "tls").mkdir()
            storage = guest / "storage"
            launch = self.host_launch(storage, 4)
            launch_path = guest / "launch.yaml"
            launch_path.write_text(yaml.safe_dump(launch, sort_keys=False))
            self.assertFalse(storage.exists())
            # start_owner records after extraction and before the owner runs.
            launch = yaml.safe_load(launch_path.read_text())
            self.assertEqual(rehearse_kv.host_launch_scopes(scope, launch),
                             [{"root": str(storage), "partition": 4}])
            self.assertEqual(rehearse_kv.record_launch_identity(scope, launch), [])
            self.assertEqual(rehearse_kv.read_recorded_scopes(scope),
                             [{"root": str(storage), "partition": 4}])
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertEqual(report["catalogue_rejected"], [])
            # The owner starts, creates the root and its durable catalogue.
            storage.mkdir()
            database = "0123456789abcdef0123456789abcdef"
            self.write_catalog(storage, database, 4)
            expected = sorted(rehearse_kv.database_host_nqns(database, 4))
            (configfs / "ports" / "1000" / "subsystems" / own).unlink()
            shutil.rmtree(configfs / "subsystems" / own)
            (configfs / "hosts" / own_host).rmdir()
            for name in expected:
                (configfs / "hosts" / name).mkdir()
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertFalse(report["empty"])
            self.assertEqual(report["owner_hosts"], expected)
            self.assertEqual(report["catalogue_rejected"], [])
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.recorded_hosts, expected)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            for name in expected:
                self.assertFalse((configfs / "hosts" / name).exists())

    def test_a_storage_path_component_that_is_a_file_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            guest = scope.work / "fixture" / "cells" / "case-1" / "node-0"
            guest.mkdir(parents=True)
            (guest / "storage").write_text("not a directory")
            launch = self.host_launch(guest / "storage", 4)
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.host_launch_scopes(scope, launch)
            self.assertEqual(rehearse_kv.read_recorded_scopes(scope), [])

    def test_a_symlinked_fixture_cannot_feed_a_foreign_catalogue(self):
        import yaml
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            outside = Path(root) / "outside"
            storage = outside / "cells" / "case-1" / "node-0" / "storage"
            storage.mkdir(parents=True)
            database = "fedcba9876543210fedcba9876543210"
            self.write_catalog(storage, database, 0)
            (storage.parent / "launch.yaml").write_text(
                yaml.safe_dump(self.host_launch(storage, 0), sort_keys=False))
            (scope.work / "fixture").symlink_to(outside)
            foreign_entry = rehearse_kv.database_host_nqns(database, 0)[1]
            (configfs / "hosts" / foreign_entry).mkdir()
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(rehearse_kv.read_recorded_hosts(scope), [])
            self.assertTrue((configfs / "hosts" / foreign_entry).is_dir())
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertTrue((configfs / "hosts" / foreign_entry).is_dir())

    def test_a_symlinked_catalogue_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            storage = scope.work / "fixture" / "cells" / "case-1" / "node-0" / "storage"
            storage.mkdir(parents=True)
            database = "00112233445566778899aabbccddeeff"
            self.write_catalog(storage, database, 2)
            (Path(root) / "real-catalogue").write_bytes(
                (storage / rehearse_kv.CATALOG).read_bytes())
            (storage / rehearse_kv.CATALOG).unlink()
            (storage / rehearse_kv.CATALOG).symlink_to(Path(root) / "real-catalogue")
            with self.assertRaises(rehearse_kv.CatalogueRejected):
                rehearse_kv.catalog_entries(scope, str(storage), 2)

    def test_a_rejected_catalogue_contributes_no_hosts(self):
        import yaml
        cases = {"crc": {"crc": False},
                 "partition": {"entry_partition": 3},
                 "database": {"inventory_database": "ff" * 16},
                 "format": {"frame_format": 2}}
        for name, options in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as root:
                scope, configfs, sysfs, own, foreign, own_host, foreign_host = \
                    self.tree(root)
                storage = scope.work / "fixture" / "cells" / "case-1" / "node-0" / "storage"
                storage.mkdir(parents=True)
                launch = self.host_launch(storage, 4)
                (storage.parent / "launch.yaml").write_text(
                    yaml.safe_dump(launch, sort_keys=False))
                database = "0123456789abcdef0123456789abcdef"
                self.write_catalog(storage, database, 4, **options)
                rehearse_kv.record_launch_identity(scope, launch)
                names = rehearse_kv.database_host_nqns(database, 4)
                (configfs / "ports" / "1000" / "subsystems" / own).unlink()
                shutil.rmtree(configfs / "subsystems" / own)
                (configfs / "hosts" / own_host).rmdir()
                for host in names:
                    (configfs / "hosts" / host).mkdir()
                with mock.patch.object(rehearse_kv, "docker") as docker:
                    docker.return_value.stdout = ""
                    report = rehearse_kv.teardown_report(configfs, sysfs, scope)
                self.assertFalse(report["empty"])
                self.assertEqual(report["owner_hosts"], [])
                self.assertEqual([item["root"] for item in
                                  report["catalogue_rejected"]], [str(storage)])
                plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
                self.assertEqual(plan.recorded_hosts, [])
                self.assertEqual(plan.storage, [])
                with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                       side_effect=lambda path: shutil.rmtree(path)):
                    self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
                for host in names:
                    self.assertTrue((configfs / "hosts" / host).is_dir())
                self.assertTrue(storage.is_dir())

    @staticmethod
    def write_dropping_catalog(storage, database, partition, generation=3):
        """A catalogue whose entry carries serde_yaml's `!Dropping` struct tag."""
        import yaml
        import zlib
        text = yaml.safe_dump({
            "format": 1,
            "target_pool": {"address": "198.18.0.15", "transport": "tcp",
                            "public_port_base": 1000, "public_service_base": 4420,
                            "commissioning_port_base": 1001,
                            "commissioning_service_base": 4421},
            "entries": [{
                "database": list(bytes.fromhex(database)),
                "principal": [1] * 32,
                "slot": 0,
                "spec": {
                    "partition": {"partition": partition,
                                  "inventory": {
                                      "partitions": [partition],
                                      "database": list(bytes.fromhex(database))}},
                    "shape_yaml": "",
                    "live_target": {
                        "initiator_nqn": "nqn.2026-01.local.tidehunter:db-"
                                         + "0" * 32 + "-p%08x-host" % partition,
                        "initiator_id": [2] * 16,
                        "durability_tier": "synchronous"}},
                "state": "STATE"}]}, sort_keys=False)
        text = text.replace(
            "state: STATE\n",
            "state: !Dropping\n"
            "    final_generation: %d\n"
            "    phase: TargetCleanup\n" % generation)
        assert "!Dropping" in text
        payload = text.encode()
        (storage / rehearse_kv.CATALOG).write_bytes(
            len(payload).to_bytes(4, "big")
            + zlib.crc32(payload).to_bytes(4, "big") + payload)

    def test_a_dropping_catalogue_state_is_accepted(self):
        import yaml
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            storage = scope.work / "fixture" / "cells" / "case-1" / "node-0" / "storage"
            storage.mkdir(parents=True)
            launch = self.host_launch(storage, 4)
            (storage.parent / "launch.yaml").write_text(
                yaml.safe_dump(launch, sort_keys=False))
            rehearse_kv.record_launch_identity(scope, launch)
            database = "0123456789abcdef0123456789abcdef"
            self.write_dropping_catalog(storage, database, 4)
            raw = (storage / rehearse_kv.CATALOG).read_bytes()
            with self.assertRaises(yaml.YAMLError):
                yaml.safe_load(raw[8:])
            loaded = yaml.load(raw[8:], Loader=rehearse_kv.catalog_loader())
            self.assertEqual(loaded["entries"][0]["state"],
                             {"tag": "Dropping",
                              "value": {"final_generation": 3,
                                        "phase": "TargetCleanup"}})
            expected = sorted(rehearse_kv.database_host_nqns(database, 4))
            self.assertEqual(rehearse_kv.catalog_entries(scope, str(storage), 4),
                             [(database, 4)])
            (configfs / "ports" / "1000" / "subsystems" / own).unlink()
            shutil.rmtree(configfs / "subsystems" / own)
            (configfs / "hosts" / own_host).rmdir()
            for name in expected:
                (configfs / "hosts" / name).mkdir()
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertEqual(report["owner_hosts"], expected)
            self.assertEqual(report["catalogue_rejected"], [])
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(plan.recorded_hosts, expected)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                self.assertEqual(rehearse_kv.apply_cleanup(plan), [])
            for name in expected:
                self.assertFalse((configfs / "hosts" / name).exists())

    def test_a_fifo_catalogue_is_rejected_without_blocking(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            storage = scope.work / "fixture" / "cells" / "case-1" / "node-0" / "storage"
            storage.mkdir(parents=True)
            os.mkfifo(storage / rehearse_kv.CATALOG)
            outcome = {}

            def attempt():
                try:
                    rehearse_kv.catalog_entries(scope, str(storage), 2)
                except rehearse_kv.CatalogueRejected as error:
                    outcome["reason"] = str(error)

            worker = threading.Thread(target=attempt, daemon=True)
            worker.start()
            worker.join(5)
            self.assertFalse(worker.is_alive(), "the catalogue read blocked on a FIFO")
            self.assertIn("regular", outcome.get("reason", ""))
            # The teardown reports it instead of waiting for a writer.
            rehearse_kv.merge_recorded_identity(
                scope, scopes=[{"root": str(storage), "partition": 2}])
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertFalse(report["empty"])
            self.assertEqual([item["root"] for item in report["catalogue_rejected"]],
                             [str(storage)])

    def test_storage_removal_refuses_a_symlinked_fixture_root(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            outside = Path(root) / "outside"
            storage = outside / "cells" / "case-1" / "node-0" / "storage"
            (storage / "wal").mkdir(parents=True)
            (storage / "wal" / "segment").write_text("keep")
            fixture = scope.work / "fixture"
            fixture.symlink_to(outside)
            target = fixture / "cells" / "case-1" / "node-0" / "storage"
            self.assertEqual(rehearse_kv.owner_storage_paths(scope), [str(target)])
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                errors = rehearse_kv.apply_cleanup(plan)
            self.assertTrue(any("symlink" in error for error in errors), errors)
            self.assertTrue((storage / "wal" / "segment").is_file())

    def test_storage_removal_refuses_a_symlinked_storage_directory(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            outside = Path(root) / "outside-storage"
            (outside / "wal").mkdir(parents=True)
            (outside / "wal" / "segment").write_text("keep")
            node = scope.work / "fixture" / "cells" / "case-1" / "node-0"
            node.mkdir(parents=True)
            (node / "storage").symlink_to(outside)
            plan = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            self.assertEqual(len(plan.storage), 1)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                errors = rehearse_kv.apply_cleanup(plan)
            self.assertTrue(any("symlink" in error for error in errors), errors)
            self.assertTrue((outside / "wal" / "segment").is_file())

    def test_storage_removal_refuses_a_symlinked_work_directory(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            real = Path(root) / "real-work"
            storage = real / "fixture" / "cells" / "case-1" / "node-0" / "storage"
            (storage / "wal").mkdir(parents=True)
            (storage / "wal" / "segment").write_text("keep")
            work = Path(root) / "work-link"
            work.symlink_to(real)
            fixture = work / "fixture"
            target = fixture / "cells" / "case-1" / "node-0" / "storage"
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                errors = rehearse_kv.apply_cleanup(
                    rehearse_kv.CleanupPlan(fixture=fixture,
                                            steps=[("storage", target)]))
            self.assertTrue(any("symlink" in error for error in errors), errors)
            self.assertTrue((storage / "wal" / "segment").is_file())

    def test_owner_storage_outside_the_fixture_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            fixture = scope.work / "fixture"
            outside = scope.work / "other" / "storage"
            outside.mkdir(parents=True)
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.remove_owner_storage(fixture, outside)
            self.assertTrue(outside.is_dir())

    def test_controllers_are_admitted_by_owned_nqn_address_and_service(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            for name, address, transport, nqn in (
                    ("nvme0", f"traddr={scope.addresses[0]},trsvcid=4420,trtype=tcp", "tcp", own),
                    ("nvme1", "traddr=10.0.0.9,trsvcid=4420,trtype=tcp", "tcp", own),
                    ("nvme2", f"traddr={scope.addresses[0]},trsvcid=4420,trtype=rdma", "rdma", own),
                    ("nvme3", f"traddr={scope.addresses[0]},trsvcid=4422,trtype=tcp", "tcp", own),
                    ("nvme4", f"traddr={scope.addresses[0]},trsvcid=4420,trtype=tcp", "tcp", foreign),
                    ("nvme5", f"traddr={scope.addresses[1]},trsvcid=4422,trtype=tcp", "tcp", own)):
                (sysfs / name).mkdir()
                (sysfs / name / "address").write_text(address)
                (sysfs / name / "transport").write_text(transport)
                (sysfs / name / "subsysnqn").write_text(nqn)
            self.assertEqual(rehearse_kv.owned_controllers(configfs, sysfs, scope), ["nvme0"])
            steps = rehearse_kv.cleanup_plan(configfs, sysfs, scope).steps
            self.assertEqual(len([step for step in steps
                                  if step[0] == "delete_controller"
                                  and step[1].name == "nvme0"]), 1)

    def test_a_reused_controller_ordinal_is_not_deleted(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            controller = sysfs / "nvme0"
            controller.mkdir()
            (controller / "address").write_text(
                f"traddr={scope.addresses[0]},trsvcid=4420,trtype=tcp")
            (controller / "transport").write_text("tcp")
            (controller / "subsysnqn").write_text(own)
            (controller / "cntlid").write_text("7")
            (controller / "delete_controller").write_text("")
            expected = rehearse_kv.owned_controller_identities(
                configfs, sysfs, scope)["nvme0"]
            shutil.rmtree(controller)
            controller.mkdir()
            (controller / "address").write_text(
                f"traddr={scope.addresses[0]},trsvcid=4420,trtype=tcp")
            (controller / "transport").write_text("tcp")
            (controller / "subsysnqn").write_text(own)
            (controller / "cntlid").write_text("8")
            (controller / "delete_controller").write_text("")
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.delete_pinned_controller(sysfs, "nvme0", expected)
            self.assertEqual((controller / "delete_controller").read_text(), "")

    def test_a_pinned_controller_is_deleted_through_its_directory(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            controller = sysfs / "nvme0"
            controller.mkdir()
            (controller / "address").write_text(
                f"traddr={scope.addresses[0]},trsvcid=4420,trtype=tcp")
            (controller / "transport").write_text("tcp")
            (controller / "subsysnqn").write_text(own)
            (controller / "cntlid").write_text("7")
            (controller / "delete_controller").write_text("")
            expected = rehearse_kv.owned_controller_identities(
                configfs, sysfs, scope)["nvme0"]
            rehearse_kv.delete_pinned_controller(sysfs, "nvme0", expected)
            self.assertEqual((controller / "delete_controller").read_text(), "1")

    def test_a_subsystem_linked_from_a_foreign_port_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            (configfs / "ports" / "2000" / "subsystems" / own).symlink_to(
                configfs / "subsystems" / own)
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertFalse(report["empty"])
            self.assertIn(own, report["foreign_links"])

    def test_a_foreign_object_with_our_port_id_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            (configfs / "ports" / "1000" / "addr_traddr").write_text("10.0.0.7\n")
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.cleanup_plan(configfs, sysfs, scope)

    def test_teardown_report_is_empty_only_when_every_surface_is_clean(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = self.tree(root)
            clean = rehearse_kv.cleanup_plan(configfs, sysfs, scope)
            with mock.patch.object(rehearse_kv, "remove_configfs_dir",
                                   side_effect=lambda path: shutil.rmtree(path)):
                rehearse_kv.apply_cleanup(clean)
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertTrue(report["empty"])
            rehearse_kv.assert_teardown_empty(report)
            report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertTrue(report["empty"])  # a foreign target is not ours
            (configfs / "ports" / "1000").mkdir()
            (configfs / "ports" / "1000" / "addr_traddr").write_text(
                scope.addresses[0] + "\n")
            (configfs / "ports" / "1000" / "addr_trsvcid").write_text("4420\n")
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = "reh-t1-coordinator\n"
                report = rehearse_kv.teardown_report(configfs, sysfs, scope)
            self.assertFalse(report["empty"])
            self.assertEqual(report["ports"], ["1000"])
            self.assertEqual(report["containers"], ["reh-t1-coordinator"])
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.assert_teardown_empty(report)


class FleetIdentityTests(unittest.TestCase):
    @staticmethod
    def expected(addresses):
        import uuid
        host = uuid.UUID(int=1)
        owners = {}
        for index, address in enumerate(addresses):
            identity = uuid.UUID(int=100 + index)
            owners[str(index)] = {
                "address": address, "service": 4420 + 2 * index,
                "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:" + str(identity),
                "host_id": list(identity.bytes)}
        return {"addresses": list(addresses), "transport": "tcp", "service": 4420,
                "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:" + str(host),
                "host_id": list(host.bytes), "identity_scope": "database",
                "owners": owners}

    def test_class_symlink_controllers_are_admitted_and_pinned(self):
        with tempfile.TemporaryDirectory() as root:
            scope, configfs, sysfs, own, foreign, own_host, foreign_host = \
                ScopeTests().tree(root)
            real = Path(root) / "devices" / "nvme0"
            real.mkdir(parents=True)
            (real / "address").write_text(
                f"traddr={scope.addresses[0]},trsvcid=4420,trtype=tcp")
            (real / "transport").write_text("tcp")
            (real / "subsysnqn").write_text(own)
            (real / "cntlid").write_text("9")
            (real / "delete_controller").write_text("")
            (sysfs / "nvme0").symlink_to(real)
            expected = rehearse_kv.owned_controller_identities(
                configfs, sysfs, scope)["nvme0"]
            rehearse_kv.delete_pinned_controller(sysfs, "nvme0", expected)
            self.assertEqual((real / "delete_controller").read_text(), "1")

    def test_the_benchmark_range_is_admitted_and_loopback_is_not(self):
        job = {"backend": "tidehunter_nvme_tcp", "owner_count": 5,
               "selection": None, "durability_tier": "synchronous"}
        backend = {"configuration": {"database": "ab" * 16}}
        accepted = cloud_campaign.qualify_live_nvme_route(
            {}, job, self.expected(rehearse_kv.OWNER_ADDRESSES), backend)
        self.assertNotIn("invalid admitted live NVMe fleet identity",
                         accepted["reasons"])
        rejected = cloud_campaign.qualify_live_nvme_route(
            {}, job, self.expected(tuple(f"127.0.0.{11 + i}" for i in range(5))),
            backend)
        self.assertIn("invalid admitted live NVMe fleet identity", rejected["reasons"])

    def test_the_scope_has_a_bounded_dummy_interface(self):
        import tempfile
        with tempfile.TemporaryDirectory() as root:
            scope = rehearse_kv.scope_for("abcdefghijkl", Path(root))
        self.assertTrue(scope.interface.startswith("reh"))
        self.assertLessEqual(len(scope.interface), 15)
        self.assertEqual(scope.addresses, rehearse_kv.OWNER_ADDRESSES)
        self.assertTrue(all(address.startswith("198.18.0.") for address in scope.addresses))


class GlobalLockTests(unittest.TestCase):
    def test_a_second_run_refuses_until_the_first_releases(self):
        with tempfile.TemporaryDirectory() as root:
            first = rehearse_kv.acquire_global_lock(Path(root))
            try:
                with self.assertRaises(rehearse_kv.RehearsalError):
                    rehearse_kv.acquire_global_lock(Path(root))
            finally:
                rehearse_kv.release_global_lock(first)
            second = rehearse_kv.acquire_global_lock(Path(root))
            rehearse_kv.release_global_lock(second)


class HostPlanTests(unittest.TestCase):
    def test_a_host_command_may_not_need_root(self):
        rehearse_kv.assert_host_command(["docker", "ps"])
        rehearse_kv.assert_host_command(["git", "-C", "/repo", "rev-parse", "HEAD"])
        for command in (["sudo", "true"], ["mount", "-t", "configfs", "none", "/x"],
                        ["modprobe", "nvmet"], ["systemctl", "stop", "x"]):
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.assert_host_command(command)

    def test_the_driver_has_no_host_root_check(self):
        source = Path(rehearse_kv.__file__).read_text()
        self.assertNotIn("os.geteuid", source)
        self.assertNotIn("sudo python3", source)

    def test_the_outer_command_is_unprivileged_and_mounts_the_driver_surface(self):
        argv = rehearse_kv.driver_argv(
            image="rehearsal:test", engine=Path(rehearse_kv.ENGINE),
            binary=Path(sys.executable), libs=Path(sys.executable).parent,
            tag="t1", inner=["--inside-driver", "--work", rehearse_kv.DRIVER_WORK])
        self.assertEqual(argv[:2], ["docker", "run"])
        self.assertIn("--privileged", argv)
        self.assertIn("/var/run/docker.sock:/var/run/docker.sock", argv)
        self.assertIn(f"{rehearse_kv.NVMET.parent}:/sys/kernel/config", argv)
        self.assertNotIn(f"{rehearse_kv.NVMET}:/sys/kernel/config", argv)
        self.assertIn(rehearse_kv.DRIVER_WORK + ":" + rehearse_kv.DRIVER_WORK, argv)
        self.assertIn(rehearse_kv.OWNER_WORK + ":" + rehearse_kv.OWNER_WORK, argv)
        self.assertIn("--inside-driver", argv)
        self.assertNotIn("sudo", argv)

    def test_the_driver_forwards_the_cgroup_parent(self):
        with mock.patch.dict(os.environ,
                             {"TH_REHEARSAL_CGROUP_PARENT": "th-lab.slice"}):
            argv = rehearse_kv.driver_argv(
                image="rehearsal:test", engine=Path(rehearse_kv.ENGINE),
                binary=Path(sys.executable), libs=Path(sys.executable).parent,
                tag="t1", inner=["--inside-driver"])
        self.assertIn("--cgroup-parent", argv)
        self.assertEqual(argv[argv.index("--cgroup-parent") + 1],
                         "th-lab.slice")
        self.assertIn("TH_REHEARSAL_CGROUP_PARENT=th-lab.slice", argv)

    def test_the_teardown_filter_excludes_the_driver_container(self):
        with tempfile.TemporaryDirectory() as root:
            scope = rehearse_kv.scope_for("t1", Path(root))
            pattern = rehearse_kv.container_filter(scope)
            self.assertNotRegex("reh-t1-driver", pattern)
            self.assertRegex("reh-t1-coordinator", pattern)
            self.assertRegex("reh-t1-o4", pattern)

    def test_the_driver_config_carries_source_sha256(self):
        with tempfile.TemporaryDirectory() as root:
            scope = rehearse_kv.scope_for("cfg", Path(root))
            config = rehearse_kv.build_config(
                scope=scope, spec={"hard_deadline_seconds": 60,
                                   "export_reserve_seconds": 10,
                                   "case_deadline_seconds": 10},
                cells=[], binary=Path(sys.executable),
                libs=Path(sys.executable).parent, engine=Path(rehearse_kv.ENGINE),
                revision="0" * 40, deadline="2030-01-01T00:00:00Z",
                source_sha256="ab" * 32)
            self.assertEqual(config["source_sha256"], "ab" * 32)
            self.assertIn("source_sha256", config)


class FixtureAndRouteTests(unittest.TestCase):
    def test_route_prefixes_own_the_range_regardless_of_gateway(self):
        import json
        default_host = json.loads("""
            [{"dst": "default", "gateway": "192.168.1.1", "dev": "wlp0s20f3"},
             {"dst": "192.168.1.0/24", "dev": "wlp0s20f3", "type": "unicast"},
             {"dst": "172.17.0.0/16", "dev": "docker0", "type": "unicast"},
             {"dst": "100.64.0.0/10", "dev": "tailscale0", "type": "unicast"},
             {"dst": "192.168.1.4", "dev": "wlp0s20f3", "type": "local"}]
        """)
        self.assertFalse(rehearse_kv.route_blocks_fleet(
            default_host, rehearse_kv.OWNER_ADDRESSES + (rehearse_kv.COORDINATOR_ADDRESS,)))
        device_route = json.loads(
            '[{"dst": "198.18.0.0/16", "dev": "tun0", "type": "unicast"}]')
        self.assertTrue(rehearse_kv.route_blocks_fleet(
            device_route, (rehearse_kv.COORDINATOR_ADDRESS,)))
        gateway_route = json.loads(
            '[{"dst": "198.18.0.0/15", "gateway": "10.75.76.77", "dev": "obscuravpn"}]')
        self.assertTrue(rehearse_kv.route_blocks_fleet(
            gateway_route, rehearse_kv.OWNER_ADDRESSES))
        allowed = json.loads("""
            [{"dst": "198.18.0.0/15", "type": "unreachable"},
             {"dst": "198.18.0.10", "type": "local"},
             {"dst": "198.18.0.255", "type": "broadcast"}]
        """)
        self.assertFalse(rehearse_kv.route_blocks_fleet(
            allowed, (rehearse_kv.COORDINATOR_ADDRESS,)))

    def test_dirty_startup_is_read_only_without_the_opt_in(self):
        with tempfile.TemporaryDirectory() as root:
            scope = rehearse_kv.scope_for("t1", Path(root))
            dirty = {"empty": False, "subsystems": ["left"]}
            clean = {"empty": True}
            calls = {"reports": 0, "cleans": 0}

            def report():
                calls["reports"] += 1
                return dirty if calls["reports"] == 1 else clean

            def cleanup(plan):
                calls["cleans"] += 1
                return []

            state, errors, decision = rehearse_kv.settle_previous(
                scope, False, report=report, plan=lambda: "plan", cleanup=cleanup)
            self.assertEqual(decision, "refuse")
            self.assertEqual(errors, [])
            self.assertEqual(calls["cleans"], 0)
            self.assertEqual(state, dirty)

            calls = {"reports": 0, "cleans": 0}
            state, errors, decision = rehearse_kv.settle_previous(
                scope, True, report=report, plan=lambda: "plan", cleanup=cleanup)
            self.assertEqual(decision, "clear")
            self.assertEqual(errors, [])
            self.assertEqual(calls["cleans"], 1)

    def test_fixture_survives_a_dirty_cleanup(self):
        clean = {"empty": True}
        dirty = {"empty": False}
        self.assertEqual(rehearse_kv.fixture_decision(clean, [], False), "clear")
        self.assertEqual(rehearse_kv.fixture_decision(clean, ["rmdir failed"], False), "retain")
        self.assertEqual(rehearse_kv.fixture_decision(dirty, [], False), "retain")
        self.assertEqual(rehearse_kv.fixture_decision(clean, [], True), "retain")
        self.assertFalse(rehearse_kv.may_clear(dirty, []))
        self.assertFalse(rehearse_kv.may_clear(clean, ["error"]))
        self.assertTrue(rehearse_kv.may_clear(clean, []))


class StopTests(unittest.TestCase):
    def test_only_a_timed_out_wait_is_killed(self):
        self.assertEqual(rehearse_kv.ContainerMode.stop_decision(None), "kill")
        self.assertEqual(rehearse_kv.ContainerMode.stop_decision(0), "graceful")
        self.assertEqual(rehearse_kv.ContainerMode.stop_decision(1), "exited")


class FakeOwnerProcess:
    """The ManagedProcess surface stop_owners uses, over a plain child."""

    def __init__(self, argv):
        self.process = subprocess.Popen(argv)
        self.pid = self.process.pid

    def alive(self):
        return self.process.poll() is None

    def poll(self):
        return self.process.poll()

    def wait(self, timeout):
        try:
            return self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None


class OwnerStopTests(unittest.TestCase):
    @staticmethod
    def script(root):
        path = Path(root) / "fake-owner.py"
        path.write_text(
            "import pathlib, sys, time\n"
            "publish, stop, delay = (pathlib.Path(sys.argv[1]),\n"
            "                         pathlib.Path(sys.argv[2]), float(sys.argv[3]))\n"
            "time.sleep(delay)\n"
            "publish.write_text('published')\n"
            "while not stop.exists():\n"
            "    time.sleep(0.01)\n")
        return path

    @staticmethod
    def mode(entries):
        mode = object.__new__(rehearse_kv.ContainerMode)
        mode.owners = {}
        mode.owner_processes = entries
        return mode

    def entry(self, process, case, index, stop_file, *, owner_pid=None,
              descriptor=None, unresolved=None):
        return {"process": process, "case": case, "index": index,
                "launch": {"stop_file": str(stop_file)},
                "owner_pid": process.pid if owner_pid is None else owner_pid,
                "pidfd": descriptor, "unresolved": unresolved}

    def test_a_late_publisher_is_waited_for_before_cleanup(self):
        with tempfile.TemporaryDirectory() as root:
            script = self.script(root)
            publish, stop = Path(root) / "host.marker", Path(root) / "stop"
            process = FakeOwnerProcess([sys.executable, str(script),
                                        str(publish), str(stop), "0.4"])
            descriptor = os.pidfd_open(process.pid)
            try:
                entries = [self.entry(process, "case-0", 4, stop,
                                      descriptor=descriptor)]
                live = self.mode(entries).stop_owners(10)
                self.assertEqual(live, [])
                self.assertTrue(publish.is_file())
                self.assertTrue(stop.is_file())
                self.assertTrue(rehearse_kv.pidfd_exited(descriptor))
                self.assertIsNotNone(process.poll())
            finally:
                os.close(descriptor)

    def test_an_owner_that_outlives_the_deadline_is_reported(self):
        with tempfile.TemporaryDirectory() as root:
            script = self.script(root)
            publish, stop = Path(root) / "host.marker", Path(root) / "stop"
            process = FakeOwnerProcess([sys.executable, str(script),
                                        str(publish), str(stop), "30"])
            descriptor = os.pidfd_open(process.pid)
            try:
                entries = [self.entry(process, "case-0", 3, stop,
                                      descriptor=descriptor)]
                live = self.mode(entries).stop_owners(0.3)
                self.assertEqual(live, [{"case": "case-0", "index": 3,
                                         "pid": process.pid}])
                self.assertFalse(rehearse_kv.pidfd_exited(descriptor))
                self.assertTrue(stop.is_file())
            finally:
                os.close(descriptor)
                process.process.kill()
                process.process.wait(10)

    def test_a_dead_launcher_does_not_prove_its_owner_exited(self):
        with tempfile.TemporaryDirectory() as root:
            owner = self.script(root)
            launcher = Path(root) / "launcher.py"
            launcher.write_text(
                "import subprocess, sys\n"
                "child = subprocess.Popen([sys.executable, sys.argv[1], sys.argv[2],\n"
                "                          sys.argv[3], sys.argv[4]])\n"
                "open(sys.argv[5], 'w').write(str(child.pid))\n")
            publish, stop = Path(root) / "host.marker", Path(root) / "stop"
            pidfile = Path(root) / "owner.pid"
            process = FakeOwnerProcess([sys.executable, str(launcher), str(owner),
                                        str(publish), str(stop), "0.4", str(pidfile)])
            self.assertIsNotNone(process.wait(10))
            self.assertIsNotNone(process.poll())
            owner_pid = int(pidfile.read_text())
            descriptor = os.pidfd_open(owner_pid)
            try:
                # The client is gone; the owner is still publishing.
                self.assertFalse(rehearse_kv.pidfd_exited(descriptor))
                entries = [self.entry(process, "case-0", 4, stop,
                                      owner_pid=owner_pid, descriptor=descriptor)]
                live = self.mode(entries).stop_owners(10)
                self.assertEqual(live, [])
                self.assertTrue(publish.is_file())
                # The dead client stays exited; the owner stop was observed
                # through its own pidfd, not through this handle.
                self.assertIsNotNone(process.poll())
            finally:
                os.close(descriptor)

    def test_an_unresolved_launch_is_reported_not_dropped(self):
        with tempfile.TemporaryDirectory() as root:
            stop = Path(root) / "stop"
            process = FakeOwnerProcess([sys.executable, "-c",
                                       "import time; time.sleep(0.05)"])
            process.wait(10)
            entry = self.entry(process, "case-0", 2, stop, owner_pid=0,
                               unresolved="owner did not publish its identity")
            entry["owner_pid"] = None
            live = self.mode([entry]).stop_owners(0.1)
            self.assertEqual(live, [{"case": "case-0", "index": 2, "pid": None,
                                     "unresolved": "owner did not publish its identity"}])

    def test_live_owners_keep_the_teardown_from_claiming_empty(self):
        with tempfile.TemporaryDirectory() as root:
            scope = rehearse_kv.scope_for("t1", Path(root))
            live = [{"case": "case-0", "index": 4, "pid": 4242}]
            parts = {"subsystems": [], "ports": [], "hosts": [], "owner_hosts": [],
                     "controllers": [], "foreign_links": []}
            with mock.patch.object(rehearse_kv, "docker") as docker:
                docker.return_value.stdout = ""
                report = rehearse_kv.assemble_teardown(scope, parts, [], live_owners=live)
            self.assertFalse(report["empty"])
            self.assertEqual(report["live_owners"], live)
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.assert_teardown_empty(report)

    def test_an_operator_stop_skips_the_cell_teardown_and_checkpoint(self):
        with tempfile.TemporaryDirectory() as root:
            controller = mock.Mock()
            controller.root = Path(root)
            controller.run_case.side_effect = rehearse_kv.RehearsalStopped("stopped")
            progress = []
            with self.assertRaises(rehearse_kv.RehearsalStopped):
                rehearse_kv.run_cell(controller, mock.Mock(), {"case_id": "c-1"}, progress)
            controller.stop_tide.assert_not_called()
            controller.checkpoint_case.assert_not_called()
            self.assertEqual(progress, [])

    def test_one_stop_signal_aborts_and_later_ones_are_ignored(self):
        ignore, restore = rehearse_kv.install_stop_signals()
        try:
            with self.assertRaises(rehearse_kv.RehearsalStopped):
                os.kill(os.getpid(), signal.SIGINT)
            ignore()
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(0.05)
        finally:
            restore()
            # Restored handlers must not linger after the run.
            self.assertNotEqual(signal.getsignal(signal.SIGINT), signal.SIG_IGN)


class DriverLaunchTests(unittest.TestCase):
    def test_an_occupied_driver_name_is_left_to_docker(self):
        import types
        args = types.SimpleNamespace(
            tag="t1", binary=Path(sys.executable),
            libs=Path(sys.executable).parent, spec=None, jobs=None,
            image="rehearsal:test", driver_image=None,
            source_revision=None, source_sha256="ab" * 32)
        with mock.patch.object(rehearse_kv, "host") as host, \
                mock.patch.object(rehearse_kv, "source_digest", return_value="ab" * 32), \
                mock.patch.object(rehearse_kv, "docker") as docker, \
                mock.patch.object(rehearse_kv.subprocess, "run") as launch:
            host.return_value.stdout = "0" * 40 + "\n"
            launch.return_value.returncode = 1
            code = rehearse_kv.run_driver_container(args, ["--kv-matrix"])
        self.assertEqual(code, 1)
        self.assertFalse(any("rm" in call.args[0] for call in docker.call_args_list))
        launch.assert_called_once()


class InnerArgsTests(unittest.TestCase):
    def test_relative_inputs_are_resolved_for_the_driver(self):
        inner = rehearse_kv.inner_driver_args(
            ["--kv-matrix", "--binary", "./rel-bin", "--libs=./rel-lib",
             "--spec", "./spec.json", "--jobs=./jobs.json", "--tag", "old"],
            tag="t1", binary=Path("./rel-bin"), libs=Path("./rel-lib"),
            spec=Path("./spec.json"), jobs=Path("./jobs.json"))
        def last(name):
            for index in range(len(inner) - 1, -1, -1):
                if inner[index] == name:
                    return inner[index + 1]
            raise AssertionError(name)
        for name, value in (("--binary", "./rel-bin"), ("--libs", "./rel-lib"),
                            ("--spec", "./spec.json"), ("--jobs", "./jobs.json")):
            self.assertEqual(last(name), str(Path(value).resolve()))
        self.assertEqual(last("--work"), rehearse_kv.OWNER_WORK)
        self.assertEqual(last("--tag"), "t1")
        self.assertIn("--inside-driver", inner)


class OwnerStorageTests(unittest.TestCase):
    def _mounts(self, ext4_target):
        return ["/dev/nvme0n1p1 / btrfs rw,noatime,compress=zstd:1 0 0",
                f"/dev/loop0 {ext4_target} ext4 rw,relatime 0 0"]

    def test_owner_storage_on_the_ext4_loop_is_accepted(self):
        with tempfile.TemporaryDirectory() as root:
            ext4 = str(Path(root) / "ext4")
            found = rehearse_kv.require_owner_storage(
                Path(ext4) / "reh-t1" / "fixture", self._mounts(ext4))
        self.assertEqual(found, (ext4, "/dev/loop0", "ext4"))

    def test_owner_storage_on_btrfs_names_the_path_and_filesystem(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "reh-t1" / "fixture"
            with self.assertRaises(rehearse_kv.RehearsalError) as caught:
                rehearse_kv.require_owner_storage(path, self._mounts(str(Path(root) / "ext4")))
        message = str(caught.exception)
        self.assertIn(str(path), message, message)
        self.assertIn("btrfs", message, message)
        self.assertIn(rehearse_kv.OWNER_WORK, message, message)

    def test_a_sibling_name_is_not_a_mount_prefix(self):
        with tempfile.TemporaryDirectory() as root:
            ext4 = str(Path(root) / "ext4")
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.require_owner_storage(ext4 + "x", self._mounts(ext4))


class SpecOrderTests(unittest.TestCase):
    def test_generation_keeps_the_live_transport_before_the_tcp_rewrite(self):
        live = {"schema_version": 1, "seed": 1775, "repeats": 1,
                "value_sizes": [64, 256, 1024, 8192, 65536],
                "backends": ["tidehunter_nvme_rdma"], "keys": 4096,
                "max_cases": 2000, "offered_rates": [1000, 10000, 50000],
                "offered_seconds": 10, "case_deadline_seconds": 300,
                "hard_deadline_seconds": 14400, "export_reserve_seconds": 300,
                "mode": "standard-with-live-nvmeof", "native_durability_cohort": False}
        with tempfile.TemporaryDirectory() as root:
            args = mock.Mock(spec=None, jobs=None, max_keys=4096, cells=None,
                             binary=Path(sys.executable), libs=Path(sys.executable).parent,
                             work=Path(root), tag="t1",
                             visibility="native", recovery="native")
            with mock.patch.object(rehearse_kv, "catalogue_spec", return_value=live), \
                    mock.patch.object(rehearse_kv, "catalogue_jobs",
                                      return_value=matrix()) as build:
                spec, cells = rehearse_kv.load_cells(args, "t1")
        self.assertEqual(build.call_args[0][0]["backends"], ["tidehunter_nvme_rdma"])
        self.assertEqual(spec["backends"], ["tidehunter_nvme_tcp"])
        self.assertEqual(len(cells), 16)


class CoordinatorMemoryTests(unittest.TestCase):
    def test_a_synthetic_chunk_keeps_the_base_coordinator_memory(self):
        cells = [{"case_id": "a"}, {"case_id": "b"}]
        self.assertEqual(rehearse_kv.coordinator_memory_mib(cells),
                         rehearse_kv.COORDINATOR_MEMORY_MIB)

    def test_a_replay_chunk_raises_the_coordinator_memory(self):
        cells = [{"case_id": "a"}, {"case_id": "r", "case_kind": "mainnet_replay"}]
        self.assertEqual(rehearse_kv.coordinator_memory_mib(cells),
                         rehearse_kv.REPLAY_COORDINATOR_MEMORY_MIB)

    def test_the_fleet_config_carries_the_chosen_limit(self):
        with tempfile.TemporaryDirectory() as root:
            scope = rehearse_kv.scope_for("mem", Path(root))
            for cells, expected in (
                    ([{"case_id": "a"}], rehearse_kv.COORDINATOR_MEMORY_MIB),
                    ([{"case_id": "r", "case_kind": "mainnet_replay"}],
                     rehearse_kv.REPLAY_COORDINATOR_MEMORY_MIB)):
                config = rehearse_kv.build_config(
                    scope=scope, spec={}, cells=cells, binary=Path(sys.executable),
                    libs=Path(sys.executable).parent, engine=Path(rehearse_kv.ENGINE),
                    revision="0" * 40, deadline="2030-01-01T00:00:00Z",
                    source_sha256="cd" * 32)
                self.assertEqual(config["fleet"]["client_memory_mib"], expected)


    def test_the_fleet_argument_does_not_read_the_config_first(self):
        tree = ast.parse(inspect.getsource(rehearse_kv.run_rehearsal))
        calls = [node for node in ast.walk(tree)
                 if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                 and node.func.id == "ContainerFleet"]
        self.assertEqual(len(calls), 1)
        keywords = {keyword.arg: keyword.value for keyword in calls[0].keywords}
        value = keywords["coordinator_memory_mib"]
        self.assertIsInstance(value, ast.Call, ast.dump(value))
        self.assertEqual(value.func.id, "coordinator_memory_mib")


class CheckpointStoreTests(unittest.TestCase):
    """The real checkpoint path against the real local store, no kernel."""

    def test_checkpoint_case_uploads_and_head_checks_driver_config(self):
        with tempfile.TemporaryDirectory() as root:
            scope = rehearse_kv.scope_for("ckpt", Path(root))
            config = rehearse_kv.build_config(
                scope=scope, spec={"hard_deadline_seconds": 3600,
                                   "export_reserve_seconds": 60,
                                   "case_deadline_seconds": 60},
                cells=[], binary=Path(sys.executable),
                libs=Path(sys.executable).parent, engine=Path(rehearse_kv.ENGINE),
                revision="0" * 40, deadline="2030-01-01T00:00:00Z",
                source_sha256="cd" * 32)
            server = rehearse_store.Server(Path(root) / "store", rehearse_kv.BUCKET,
                                           host="127.0.0.1", port=0)
            server.__enter__()
            try:
                with mock.patch.dict(os.environ,
                                     {gcp_api.REHEARSAL_ENDPOINT:
                                      f"http://127.0.0.1:{server.port}"}):
                    clients = {"objects": gcp_api.campaign_client(
                        {"project_id": rehearse_kv.PROJECT}).objects(rehearse_kv.BUCKET)}
                    mode = mock.Mock()
                    mode.validate_config.side_effect = lambda value: value
                    controller = cloud_controller.Controller(config, clients, local_mode=mode)
                    controller.root.mkdir(parents=True)
                    controller.root_owned = True
                    job = {"case_id": "reh-ckpt-cell"}
                    case = controller.root / "cases" / job["case_id"]
                    (case / "result").mkdir(parents=True)
                    (case / "receipt.json").write_text('{"status": "completed"}\n')
                    (case / "result" / "summary.json").write_text('{"status": "completed"}\n')
                    stored = controller.checkpoint_case(job, {"status": "completed"})
                    self.assertEqual(stored["key"], config["prefix"] +
                                     "/results/case-checkpoints/reh-ckpt-cell.json")
                    manifest = json.loads(clients["objects"].get(
                        config["prefix"] + "/results/case-checkpoints/reh-ckpt-cell.json",
                        max_bytes=1 << 20))
                    self.assertEqual(manifest["source_sha256"], "cd" * 32)
                    verified = rehearse_kv.verify_checkpoint(clients["objects"],
                                                             config["prefix"], job)
                    self.assertEqual(verified["key"], config["prefix"] +
                                     "/results/case-checkpoints/reh-ckpt-cell.tar.gz")
            finally:
                server.__exit__(None, None, None)


class RootGateTests(unittest.TestCase):
    def test_the_driver_refuses_without_nvmet_configfs(self):
        with tempfile.TemporaryDirectory() as root:
            missing = Path(root) / "nvmet"
            problems = rehearse_kv.root_setup_problems(configfs=missing,
                                                       dev=missing,
                                                       modules=())
            self.assertTrue(any("ROOT-SETUP.md" in item for item in problems))
            with self.assertRaises(rehearse_kv.RehearsalError):
                rehearse_kv.require_root_setup(True, configfs=missing, dev=missing, modules=())

    def test_confirmation_is_required_after_a_present_kernel_surface(self):
        with tempfile.TemporaryDirectory() as root:
            configfs = Path(root)
            mountinfo = "36 30 0:32 / /sys/kernel/config rw - configfs configfs rw\n"
            with mock.patch.object(rehearse_kv.Path, "read_text", return_value=mountinfo):
                with self.assertRaises(rehearse_kv.RehearsalError) as caught:
                    rehearse_kv.require_root_setup(False, configfs=configfs,
                                                   dev=Path("/dev/null"), modules=())
            self.assertIn("--root-setup-ok", str(caught.exception))


class PerfRehearsalSpecTest(unittest.TestCase):
    def test_a_perf_spec_keeps_the_cells_and_binds_tcp(self):
        import manual_campaign
        raw = manual_campaign.perf_spec()
        normalised = rehearse_kv.normalise_spec(raw)
        self.assertTrue(normalised["rehearsal"])
        self.assertEqual(normalised["backends"], ["tidehunter_nvme_tcp"])
        self.assertEqual(normalised["perf_variant"], raw["perf_variant"])
        jobs = cloud_campaign.make_matrix(
            {key: value for key, value in normalised.items() if key != "suite"})
        self.assertEqual(len(jobs), manual_campaign.workflow_input.cloud_campaign.PERF_CELL_COUNT)
        self.assertEqual({job["backend"] for job in jobs}, {"tidehunter_nvme_tcp"})

    def test_the_reviewed_perf_cells_and_digest_are_unchanged(self):
        import manual_campaign
        raw = manual_campaign.perf_spec()
        jobs = rehearse_kv.catalogue_jobs(rehearse_kv.generation_spec(raw))
        self.assertEqual(len(jobs), manual_campaign.workflow_input.cloud_campaign.PERF_CELL_COUNT)
        self.assertEqual(manual_campaign._digest(manual_campaign._json(jobs)),
                         manual_campaign.PERF_MATRIX_SHA256)


class NativeTwinRehearsalTest(unittest.TestCase):
    """The twin is rehearsed on the local perf-lab path, not the owner fleet."""

    def test_the_owner_rehearsal_refuses_the_native_twin(self):
        import manual_campaign
        with tempfile.TemporaryDirectory() as root:
            args = mock.Mock(spec=None, jobs=None, max_keys=4096, cells=None,
                             binary=Path(sys.executable), libs=Path(sys.executable).parent,
                             work=Path(root), tag="t1",
                             visibility="native", recovery="native")
            with mock.patch.object(rehearse_kv, "catalogue_spec",
                                   return_value=manual_campaign.native_twin_spec()):
                with self.assertRaisesRegex(rehearse_kv.RehearsalError, "local_dry_run.py"):
                    rehearse_kv.load_cells(args, "t1")

    def test_the_catalogue_keeps_native_cells_native(self):
        import manual_campaign
        jobs = rehearse_kv.catalogue_jobs(
            rehearse_kv.generation_spec(manual_campaign.native_twin_spec()))
        self.assertEqual(len(jobs), manual_campaign.NATIVE_TWIN_CELLS + 2)
        self.assertEqual({job["backend"] for job in jobs}, {"native"})
        self.assertEqual(manual_campaign._digest(manual_campaign._json(jobs)),
                         manual_campaign.NATIVE_TWIN_LAUNCH_SHA256)

    def test_a_real_native_cell_completes_in_each_durability_arm(self):
        import manual_campaign
        binary = Path(os.environ.get(
            "KV_RESEARCH_BIN",
            Path(rehearse_kv.ENGINE) / "target" / "debug" / "kv-research"))
        if not binary.is_file():
            self.skipTest("build kv-research or set KV_RESEARCH_BIN")
        cells = ["5n-0314-native-64-write-concurrent-primary_rf1-group_barrier-r0",
                 "5n-0314-native-64-write-concurrent-primary_rf1-page_cache-r0"]
        with tempfile.TemporaryDirectory() as root:
            spec = Path(root) / "spec.json"
            spec.write_text(json.dumps(manual_campaign.native_twin_spec()))
            self.assertEqual(rehearse_kv.main([
                "--native-cells", ",".join(cells), "--spec", str(spec),
                "--binary", str(binary), "--work", str(Path(root) / "work"),
                "--tag", "t1", "--source-revision", "a" * 40]), 0)
            receipt = json.loads(
                (Path(root) / "work/native/t1/native-rehearsal.json").read_text())
        self.assertTrue(receipt["complete"])
        self.assertEqual(receipt["matrix_sha256"], manual_campaign.NATIVE_TWIN_LAUNCH_SHA256)
        self.assertEqual({cell["native_durability"] for cell in receipt["cells"]},
                         {"value_wal_group_barrier", "page_cache"})
        self.assertTrue(all(cell["status"] == "completed" for cell in receipt["cells"]))

    def test_the_local_perf_lab_orders_every_native_cell(self):
        import local_dry_run
        import manual_campaign
        import risk_order
        spec = manual_campaign.native_twin_spec()
        jobs = manual_campaign._reviewed_jobs(spec)
        order = risk_order.generate_order(jobs)
        self.assertEqual(order["planned_cases"],
                         manual_campaign.NATIVE_TWIN_CELLS + len(manual_campaign.TWO_TIER_FLOOR_TWIN_CELLS))
        self.assertTrue(risk_order.validate_order(jobs, order))
        self.assertEqual([job["case_id"] for job in local_dry_run.ordered_jobs(spec, order)],
                         order["case_ids"])


if __name__ == "__main__":
    unittest.main()
