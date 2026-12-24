"""Generated campaign and rehearsal documents must not name removed modes.

The engine main line has one durability contract, one visibility contract and
one recovery contract.  These checks build the campaign and rehearsal documents
that the launcher hands to the engine and refuse any removed key anywhere in
them.  They guard the Python side until the packaged engine's own configuration
parser can be run in this test.
"""
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
for directory in (HERE / "observability", HERE.parent / "gcp-rdma", HERE.parent / "sui-checkpoint"):
    if str(directory) in sys.path:
        sys.path.remove(str(directory))
    sys.path.append(str(directory))
if str(HERE) in sys.path:
    sys.path.remove(str(HERE))
sys.path.insert(0, str(HERE))

import cloud_campaign
import desktop_counter_ab
import desktop_next_fleet_rehearsal
import next_fleet_campaign
import paper_campaign
import put_profile_analyze
from observability import campaign_exporter
import deployment

REMOVED = frozenset((
    "durability_tier", "leased_durability", "leased_sync",
    "leased_flush_min_frame_bytes", "live_leased_sync",
    "live_leased_flush_min_frame_bytes", "recovery", "visibility",
    "parallel_publication", "publication_defer_finalize",
    "publication_combine_budget_us", "native_ack_waits_avoided",
    "leased_put_readable_own", "leased_put_readable_prefix",
    "synced_waits"))
REMOVED_METRICS = frozenset((
    "native_ack_waits_avoided", "leased_put_readable_own_ns",
    "leased_put_readable_own_samples", "leased_put_readable_prefix_ns",
    "leased_put_readable_prefix_samples", "publication_combine_hits",
    "publication_combine_gives_up", "max_publication_queue_depth",
    "inline_drained_messages", "inline_fallback_queue_nonempty",
    "inline_fallback_actor_draining", "inline_fallback_lock_busy",
    "inline_fallback_not_frontier"))


def assert_no_removed(test, value, path="document"):
    if isinstance(value, dict):
        for key, item in value.items():
            test.assertNotIn(key, REMOVED, f"{path}.{key}")
            if key == "durability" and isinstance(item, dict):
                test.assertNotIn("tier", item, f"{path}.durability.tier")
            assert_no_removed(test, item, f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            assert_no_removed(test, item, f"{path}[{index}]")


class RemovedModesAreAbsent(unittest.TestCase):
    def test_next_fleet_specs_and_cells(self):
        for selection in next_fleet_campaign.SELECTIONS:
            with self.subTest(selection=selection):
                assert_no_removed(self, next_fleet_campaign.cloud_spec(selection),
                                  f"{selection}.spec")
                assert_no_removed(self, next_fleet_campaign.fleet_cells(selection),
                                  f"{selection}.cells")

    def test_paper_rehearsal_and_selection_jobs(self):
        assert_no_removed(self, paper_campaign.make_jobs(paper_campaign.REHEARSAL),
                          "rehearsal.jobs")
        assert_no_removed(self, paper_campaign._rehearsal_jobs(), "rehearsal-jobs")
        jobs = desktop_next_fleet_rehearsal.rehearsal_jobs()
        assert_no_removed(self, jobs, "desktop-rehearsal.jobs")
        assert_no_removed(self, desktop_next_fleet_rehearsal.rehearsal_parameters(),
                          "desktop-rehearsal.parameters")
        for job in jobs:
            if job["backend"] == "native":
                continue
            assert_no_removed(
                self,
                desktop_counter_ab.local_prepare_input(
                    job, guest_root="/tmp/rehearsal-guest",
                    address="127.0.0.1:41000", service=41000),
                "desktop-rehearsal.prepare")

    def test_run_config_omits_removed_modes(self):
        spec = {
            "schema_version": 1, "seed": 1775, "repeats": 1,
            "value_sizes": [64, 256, 1024, 8192, 65536],
            "backends": ["tidehunter_nvme_rdma"], "keys": 4096, "max_cases": 200,
            "offered_rates": [1000, 10000, 50000], "offered_seconds": 8,
            "case_deadline_seconds": 600, "hard_deadline_seconds": 21600,
            "export_reserve_seconds": 900, "mode": "standard-with-live-nvmeof",
        }
        job = cloud_campaign.make_matrix(spec)[0]
        with tempfile.TemporaryDirectory() as tmp:
            config = cloud_campaign.make_run_config(
                job, Path(tmp), {"external_remote_config": {"live_nvme": {}}},
                "revision")
        assert_no_removed(self, config, "run-config")

    def test_generated_sui_deployment_documents(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config, nodes = deployment.prepare(
                root / "deployment", {"db": {}}, root / "remote",
                shape_yamls={"db": "key_spaces: []\n"}, hosts=["127.0.0.1"],
                owners=1, port=24000, transport="tcp-trusted",
                coordinator_cache=8 * deployment.MIB)
            assert_no_removed(self, config, "sui-config")
            for node in nodes:
                assert_no_removed(self, node, "sui-node")
                import yaml
                assert_no_removed(
                    self, yaml.safe_load(Path(node["launch"]).read_text()),
                    "sui-launch")

    def test_admission_helpers_do_not_require_removed_evidence(self):
        job = {"backend": "tidehunter_nvme_rdma", "case_id": "removed-mode-check"}
        self.assertIsNone(cloud_campaign.admit_durability_tier(
            job, {}, "/nonexistent/manifest.json"))
        with self.assertRaises(ValueError):
            cloud_campaign._strip_removed_mode_keys({"recovery": "native"})

    def test_observability_metric_lists_omit_removed_metrics(self):
        exporter_fields = set(campaign_exporter.LIVE_NVMEOF_EXTRA_FIELDS)
        exporter_fields |= set(campaign_exporter.LIVE_NVMEOF_EXTRA_STAGES)
        exporter_fields |= set(campaign_exporter.LIVE_NVMEOF_PEAKS)
        self.assertFalse(exporter_fields & REMOVED_METRICS)
        profile_fields = {name for name, _ in put_profile_analyze.PROFILE_STAGES}
        self.assertFalse(profile_fields & REMOVED_METRICS)


if __name__ == "__main__":
    unittest.main()
