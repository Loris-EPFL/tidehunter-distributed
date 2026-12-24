"""Build every campaign and rehearsal engine document and check its keys.

The engine parsers are strict Rust structs. This test reproduces the documents
the cloud controller and the desktop rehearsals hand to those parsers and
checks every key against the accepted schema, so a removed or misspelt key
fails here instead of on a paid campaign.
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import next_fleet_campaign
from unittest import mock

HERE = Path(__file__).resolve().parent
for extra in (HERE / "observability", HERE.parent / "gcp-rdma",
              HERE.parent / "sui-checkpoint"):
    if str(extra) not in sys.path:
        sys.path.append(str(extra))
if str(HERE) in sys.path:
    sys.path.remove(str(HERE))
sys.path.insert(0, str(HERE))

import cloud_campaign
import cloud_controller
import desktop_counter_ab
import desktop_next_fleet_rehearsal
import engine_schema
import matched_settings
import next_fleet_campaign as campaign
import paper_campaign
import sui_restore_case


def _config(job):
    owners = job.get("owner_count", 0)
    count = max(owners, 1) if job.get("backend") != "native" else 1
    nodes = [{"index": index, "instance_id": f"node-{index}",
              "address": f"10.0.0.{10 + index}",
              "rdma_address": f"10.1.0.{10 + index}"}
             for index in range(count)]
    spec = {
        "schema_version": 1, "suite": "kv", "mode": "standard-with-live-nvmeof",
        "selection": job.get("selection"),
        "backends": [job.get("backend")] if job.get("backend") != "native" else [],
        "machine_type": "z4m-highmem-16", "owner_hosts": owners,
        "seed": 1775, "repeats": 1, "keys": job.get("keys", 4096),
    }
    return {
        "spec": spec,
        "fleet": {
            "schema_version": 1, "run_id": "offline-document-test",
            "data_root": "/tmp/tidehunter-document-test",
            "replication_factor": 1, "qualification_only": True,
            "nodes": nodes,
            "coordinator": {"instance_id": "client", "address": "10.0.0.1"},
            "client_cpus": 16, "server_cpus": 16,
            "client_memory_mib": 101 * 1024,
            "server_memory_mib": 101 * 1024,
        },
        "jobs": [job],
        "source_revision": "0" * 40,
    }


def _sample_remote(profile, owners=1):
    values = matched_settings.profile_values(profile)
    index = {name: copy.deepcopy(values[name])
             for name in matched_settings.HYBRID_INDEX_FIELDS}
    storage = {
        "partitions": list(range(owners)),
        "fragment_bytes": values["owner_fragment_bytes"],
        "wal_file_bytes": values["owner_wal_file_bytes"],
        "batch_limits": {"max_operations": 256, "max_encoded_bytes": 3 * 1024 ** 2},
        "group_limits": {"max_batches": 32, "max_encoded_bytes": 4 * 1024 ** 2},
        "max_batches_per_partition": 16384,
        "max_reference_metadata_bytes": 64 * 1024 ** 2,
    }
    endpoints = [{"partition": index, "address": f"10.0.0.{10 + index}",
                  "server_name": f"node-{index}"} for index in range(owners)]
    return {
        "storage": storage,
        "endpoints": endpoints,
        "tls": {"transport": {"kind": "tcp"}, "ca": "", "cert": "",
                "key": "", "server_name": "authority"},
        "timeout": {"secs": 30, "nanos": 0},
        "max_pending_batches": 128,
        "max_pending_bytes": 256 * 1024 ** 2,
        "read_cache_bytes": 0,
        "read_memory_allowance_bytes": values.get("read_memory_allowance_bytes",
                                                  512 * 1024 ** 2),
        "live_nvme": {
            "host_nqn": "nqn.2014-08.org.nvmexpress:uuid:00000000-0000-4000-8000-000000000001",
            "host_id": [0] * 15 + [1],
            "owner_identities": {},
            "max_inflight_requests": 32,
            "max_inflight_bytes": 16 * 1024 ** 2,
            "connect_timeout_ms": 30000,
            "io_timeout_ms": 30000,
            "queue_geometry": {"io_queues": 4, "queue_size": 128,
                               "poll_queues": 0},
        },
        "index": index,
    }


def setUpModule():
    # The run's single-node batch reads are off here: these tests hold the
    # six-window set, whose two arms run the same rows.
    for patch in (mock.patch.object(next_fleet_campaign, "NATIVE_BATCH_READS", False),
                  mock.patch.dict(next_fleet_campaign.NATIVE_FLEET,
                                  {"fills": ((4096, True), (16384, False))}),
                  mock.patch.dict(next_fleet_campaign._CACHE, clear=True)):
        patch.start()
        unittest.addModuleCleanup(patch.stop)


class _FakePrepareController:
    def __init__(self, options):
        self.options = options
        self.root = Path("/tmp/tidehunter-document-test")

    def prepare_tide(self, job, directory):
        return copy.deepcopy(self.options)


def _prepared_options(job, *, profile, owners=None):
    owners = owners if owners is not None else job.get("owner_count", 1)
    storage_batches = cloud_controller.planned_write_batches_per_partition(
        dict(job, owner_count=owners))
    prep = cloud_controller.external_prepare_input(
        _config(dict(job, owner_count=owners)), job,
        "/tmp/tidehunter-document-test/cells/" + job["case_id"],
        storage_batches=storage_batches)
    options = {
        "path": "/tmp/tidehunter-document-test/database",
        "evidence": "/tmp/tidehunter-document-test/evidence",
        "owners": owners,
        "key_count": max(1048576, job["keys"]),
        "max_batches_per_partition": prep["max_batches_per_partition"],
        "coordinator_read_cache_bytes": job.get("coordinator_cache_bytes", 0),
        "external_remote_config": _sample_remote(profile, owners),
        "transport": copy.deepcopy(prep["transport"]),
        "external_owner_durability_receipts": [
            f"/tmp/node-{index}.durability.json" for index in range(owners)],
    }
    if job.get("value_cache_size"):
        options["value_cache_size"] = job["value_cache_size"]
    return prep, options


def _paper_argv(job, parameters_path=None):
    paper = copy.deepcopy(job["paper"])
    if parameters_path is not None:
        paper["parameters_path"] = str(parameters_path)
    binary = "/tmp/paper-benchmark"
    is_dist = paper["client_backend"] == "dist"
    document = "/tmp/paper-config.json" if is_dist else None
    coordinator = Path("/tmp/database")
    yield paper_campaign._client_argv(binary, paper, "fill", db_path=coordinator,
                                      config_document=document)
    if paper.get("measure_open"):
        yield paper_campaign._client_argv(
            binary, paper, "reopen", db_path=coordinator,
            config_document=document,
            mixed={"duration": 0, "read_mode": "get",
                   "read_percentage": 100, "zipf": 0.0},
            measure_open=True)
    for workload in paper.get("workloads", ()):
        yield paper_campaign._client_argv(
            binary, paper, workload, db_path=coordinator,
            config_document=document,
            mixed=paper_campaign._mixed_arguments(paper, workload))


class CampaignDocumentsTest(unittest.TestCase):
    def test_every_next_fleet_case_document_has_accepted_keys(self):
        for selection in campaign.SELECTIONS:
            spec = campaign.cloud_spec(selection)
            cells = campaign.admit_spec(spec)
            for job in cells:
                if job.get("case_kind") == "sui_restore":
                    self.assertIs(sui_restore_case._job_validate(job), job)
                    self.assertEqual(job["selection"], selection)
                    continue
                with self.subTest(selection=selection, value_size=job["value_size"]):
                    for argv in _paper_argv(job):
                        engine_schema.check_paper_argv(argv)
                    if job["backend"] != "native":
                        prep, options = _prepared_options(
                            job, profile="paper_w1_w3")
                        engine_schema.check_prepare_input(prep)
                        engine_schema.check_prepared_options(options)
                    else:
                        self.assertEqual(job["backend"], "native")

    def test_sui_restore_deployment_documents_use_accepted_keys(self):
        job = campaign.fleet_cells(campaign.W2)[0]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            import deployment
            schema = {name: {"key_spaces": []} for name in job["databases"]}
            config, nodes = deployment.prepare(
                root / "deployment", schema, root / "remote",
                shape_yamls={name: "key_spaces: []\n" for name in schema},
                hosts=["127.0.0.1"] * 5, owners=5, port=24000,
                transport="tcp", coordinator_cache=0, shard_cache=0,
                owner_wal="paper")
            import yaml
            launches = {
                node["launch"]: yaml.safe_load(Path(node["launch"]).read_text())
                for node in nodes
            }
            engine_schema.check_deployment(config, launches)
        native_job = campaign.fleet_cells(campaign.W2N)[0]
        self.assertIs(sui_restore_case._job_validate(native_job), native_job)

    def test_desktop_rehearsal_documents_cover_all_six_arms(self):
        jobs = desktop_next_fleet_rehearsal.rehearsal_jobs()
        self.assertEqual(len(jobs), 6)
        self.assertEqual({job["value_size"] for job in jobs}, {1024, 4096, 16384})
        self.assertEqual({job["backend"] for job in jobs},
                         {"native", "tidehunter_nvme_rdma"})
        parameters = desktop_next_fleet_rehearsal.rehearsal_parameters()
        engine_schema.check_parameters(parameters)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parameters_path = root / "parameters.yaml"
            desktop_next_fleet_rehearsal.write_parameters(parameters_path)
            for job in jobs:
                with self.subTest(selection=job["selection"],
                                  value_size=job["value_size"]):
                    for argv in _paper_argv(job, parameters_path):
                        engine_schema.check_paper_argv(argv)
                    if job["backend"] == "native":
                        continue
                    prep = desktop_counter_ab.local_prepare_input(
                        job, guest_root="/tmp/dchk/guest",
                        address="127.0.0.1:41000", service=41000)
                    engine_schema.check_prepare_input(prep)
                    options = desktop_counter_ab.local_prepare_options(
                        job, coordinator=root / "coordinator",
                        remote=_sample_remote("desktop_rehearsal", 1),
                        receipt_path=root / "node-0.durability.json")
                    document, _ = paper_campaign._prepared_document(
                        _FakePrepareController(options), job, root, desktop_counter_ab.Api())
                    engine_schema.check_prepared_options(json.loads(document.read_text()))

    def test_existing_paper_rehearsals_use_accepted_arguments(self):
        jobs = paper_campaign.make_jobs(paper_campaign.REHEARSAL)
        jobs += paper_campaign._rehearsal_jobs()
        jobs.append(desktop_counter_ab.make_job(
            "after_writes", entries=32768, value_size=4096,
            wal_file_bytes=8 * 1024 * 1024))
        for job in jobs:
            with self.subTest(case_id=job["case_id"]):
                for argv in _paper_argv(job):
                    engine_schema.check_paper_argv(argv)
                if job.get("backend") != "native":
                    prep = desktop_counter_ab.local_prepare_input(
                        job, guest_root="/tmp/dchk/guest",
                        address="127.0.0.1:41000", service=41000)
                    engine_schema.check_prepare_input(prep)

    def test_schema_rejects_removed_and_misspelt_keys(self):
        overview = _sample_remote("desktop_rehearsal")
        engine_schema.check_remote_config("remote", overview)
        misspelt = copy.deepcopy(overview)
        misspelt["read_memory_allowance_byte"] = 1
        with self.assertRaises(engine_schema.UnknownDocumentField):
            engine_schema.check_remote_config("remote", misspelt)
        removed = copy.deepcopy(overview)
        removed["durability_tier"] = "native"
        with self.assertRaises(engine_schema.UnknownDocumentField):
            engine_schema.check_remote_config("remote", removed)
        prep = desktop_counter_ab.local_prepare_input(
            desktop_next_fleet_rehearsal.rehearsal_jobs()[0],
            guest_root="/tmp/dchk/guest", address="127.0.0.1:1", service=1000)
        bad = copy.deepcopy(prep)
        bad["owner_wal_geometri"] = "research"
        with self.assertRaises(engine_schema.UnknownDocumentField):
            engine_schema.check_prepare_input(bad)
        with self.assertRaises(engine_schema.UnknownDocumentField):
            engine_schema.check_paper_argv(["/bin/paper-benchmark", "--future-flag", "1"])

    def test_missing_effective_settings_postcheck_fails(self):
        job = desktop_next_fleet_rehearsal.rehearsal_jobs()[0]
        result = {"case_id": job["case_id"], "fill": {}, "reopen": {},
                  "phases": []}
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(RuntimeError):
                desktop_next_fleet_rehearsal._phase_evidence_paths(job, tmp, result)

    def test_postcheck_fails_on_bad_phase(self):
        job = desktop_next_fleet_rehearsal.rehearsal_jobs()[0]
        receipt = {"status": "completed"}
        result = {"case_id": job["case_id"],
                  "fill": {"phase_end_index_save": "clean_close",
                           "effective_settings": "effective-settings.json"},
                  "reopen": {"phase_end_index_save": "clean_close",
                             "effective_settings": "effective-settings.json",
                             "workload": {"name": "reopen", "kind": "reopen"}},
                  "phases": []}
        for workload in job["paper"]["workloads"]:
            result["phases"].append({
                "workload": workload,
                "phase_end_index_save": "clean_close",
                "effective_settings": "effective-settings.json",
                "read_counters": {},
                "grant_misses": 0, "submit_samples": 0,
            })
        # Row order failure is a postcheck failure and is caught first.
        result["phases"][0], result["phases"][1] = (
            result["phases"][1], result["phases"][0])
        with self.assertRaises(RuntimeError):
            desktop_next_fleet_rehearsal._postcheck_result(job, receipt, result)
        result["phases"][0], result["phases"][1] = (
            result["phases"][1], result["phases"][0])
        result["phases"][0].pop("phase_end_index_save")
        with self.assertRaises(RuntimeError):
            desktop_next_fleet_rehearsal._postcheck_result(job, receipt, result)


if __name__ == "__main__":
    unittest.main()
