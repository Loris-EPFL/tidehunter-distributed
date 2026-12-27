"""The harness names only settings and counters that the engine declares."""
import ast
import re
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
for directory in (HERE / "observability", HERE):
    if str(directory) in sys.path:
        sys.path.remove(str(directory))
    sys.path.insert(0, str(directory))

import campaign_exporter
import cloud_campaign
import engine_fields
import matched_settings
import paper_campaign
import put_profile_analyze

DIST = engine_fields.DISTRIBUTED

# The settings tables must have a row for every field the engine writes to the
# effective settings of a run.
SETTINGS_TABLES = (
    (matched_settings.NATIVE_CONFIG_FIELDS, "tidehunter/src/config.rs", "Config"),
    (matched_settings.HYBRID_INDEX_FIELDS + matched_settings.HYBRID_ONLY_INDEX_FIELDS,
     DIST + "/hybrid/config.rs", "HybridIndexConfig"),
    (matched_settings.REMOTE_CONFIG_FIELDS, DIST + "/remote_db.rs", "RemoteDatabaseConfig"),
)
# The campaign refuses an owner receipt whose keys differ from these.
RECEIPTS = (
    (cloud_campaign.OWNER_RECEIPT_FIELDS, "OwnerReceipt"),
    (frozenset(("max_pending_completions",)), "ReceiptDurability"),
)

# Stage timers: each name `x` reads the counters `x_ns` and `x_samples`.
STAGE_LISTS = {
    "LIVE_NVMEOF_STAGES": campaign_exporter.LIVE_NVMEOF_STAGES,
    "LIVE_NVMEOF_EXTRA_STAGES": campaign_exporter.LIVE_NVMEOF_EXTRA_STAGES,
    "LEASED_PUT_STAGES": campaign_exporter.LEASED_PUT_STAGES,
    "PROFILE_STAGES": tuple(name for name, _ in put_profile_analyze.PROFILE_STAGES),
}
# Counter lists the checks and the metrics export read by name. The exporter's
# ARCHIVE_* lists describe results of earlier engines and are not listed.
COUNTER_LISTS = {
    "LIVE_NVME_COUNTERS": cloud_campaign.LIVE_NVME_COUNTERS,
    "WRITE_METADATA_EXCHANGES": cloud_campaign.WRITE_METADATA_EXCHANGES,
    "LIVE_NVMEOF_FIELDS": campaign_exporter.LIVE_NVMEOF_FIELDS,
    "LIVE_NVMEOF_EXTRA_FIELDS": campaign_exporter.LIVE_NVMEOF_EXTRA_FIELDS,
    "LIVE_NVMEOF_PEAKS": campaign_exporter.LIVE_NVMEOF_PEAKS,
}

# Files whose checks decide whether a case counts.
CHECK_FILES = ("paper_campaign.py", "sui_restore_case.py", "matched_settings.py")
CHECK_FUNCTIONS = ("qualify_live_nvme_measurement", "admit_live_write_contract",
                   "admit_live_inflight", "validate_case_job")
_COUNTER_SUFFIX = re.compile(
    r"^[a-z][a-z0-9_]*_(ns|samples|ops|bytes|exchanges|frames|hits|misses|writes|"
    r"reads|count|waits|flushes|dropped|polls|requests|submissions|spins|skips|"
    r"failures|grants)$")
# Keys of harness-written documents that look like counter names.
HARNESS_KEYS = frozenset((
    "checkpoint_compressed_bytes", "compressed_bytes", "control_requests", "device_read_bytes",
    "device_read_ops", "device_recovery_read_bytes", "device_write_bytes",
    "device_write_ops", "disk_bytes", "live_max_inflight_requests",
    "owner_anon_samples", "owner_cache_residency_bytes", "owner_cache_served_bytes",
    "owner_disk_total_bytes", "owner_write_bytes", "page_cache_residency_bytes",
    "read_ops", "ref_download_bytes", "requested_max_pending_bytes", "rss_anon_bytes",
    "system_cpu_softirq_ns",
    "system_cpu_sys_ns", "system_cpu_user_ns",
    # A counter of the archived binary of the Q0 route, not of this source.
    "payload_rpc_requests"))


def read_keys(tree):
    """String keys a module reads with `x[key]` or `x.get(key)`."""
    for node in ast.walk(tree):
        key = None
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant):
            key = node.slice.value
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
              and node.func.attr == "get" and node.args
              and isinstance(node.args[0], ast.Constant)):
            key = node.args[0].value
        if isinstance(key, str) and _COUNTER_SUFFIX.match(key):
            yield key, node.lineno


def _key(node):
    """The constant key of `x[key]` or `x.get(key, ...)`, and `x`."""
    if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant):
        return node.slice.value, node.value
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr == "get" and node.args
            and isinstance(node.args[0], ast.Constant)):
        return node.args[0].value, node.func.value
    return None, None


def configuration_reads(tree):
    """`(section, key, line)` read from a recorded effective configuration."""
    for node in ast.walk(tree):
        key, base = _key(node)
        section = None if base is None else _key(base)[0]
        if (section in ("client", "coordinator") and isinstance(key, str)
                and "configuration" in ast.unparse(base)):
            yield section, key, node.lineno


class EngineFieldsTest(unittest.TestCase):
    def test_settings_tables_cover_every_engine_field(self):
        for table, relative, name in SETTINGS_TABLES:
            with self.subTest(struct=name):
                self.assertEqual(
                    sorted(engine_fields.struct_fields(relative, name) - set(table)), [])

    def test_receipt_keys_equal_the_engine_receipt(self):
        for keys, name in RECEIPTS:
            with self.subTest(struct=name):
                self.assertEqual(
                    sorted(keys),
                    sorted(engine_fields.struct_fields(engine_fields.CLUSTER, name)))

    def test_counter_lists_are_exported_by_the_engine(self):
        exported = engine_fields.counters()
        lists = dict(COUNTER_LISTS)
        for name, stages in STAGE_LISTS.items():
            lists[name] = [stage + suffix for stage in stages for suffix in ("_ns", "_samples")]
        for name, values in lists.items():
            with self.subTest(list=name):
                self.assertEqual(sorted(set(values) - exported), [])

    def test_paper_result_keys_are_on_the_raw_line(self):
        self.assertEqual(
            sorted(set(paper_campaign.RAW_LINE_KEYS) - engine_fields.raw_line_keys()), [])

    def test_paper_counter_metrics_are_published(self):
        published = engine_fields.live_metric_names()
        self.assertEqual(
            sorted(set(paper_campaign.READ_COUNTER_METRICS.values()) - published), [])

    def test_checks_read_only_recorded_configuration_keys(self):
        for filename in ("cloud_campaign.py", "cloud_controller.py", "paper_campaign.py"):
            tree = ast.parse((HERE / filename).read_text())
            with self.subTest(file=filename):
                self.assertEqual(
                    sorted({(section, key, line)
                            for section, key, line in configuration_reads(tree)
                            if key not in engine_fields.effective_configuration_keys(section)}), [])

    def test_read_profile_names_are_written_by_the_engine(self):
        written = engine_fields.read_profile_counters()
        for filename in ("observability/campaign_exporter.py", "cloud_campaign.py",
                         "cloud_controller.py", "../sui-checkpoint/run.py"):
            tree = ast.parse((HERE / filename).read_text())
            with self.subTest(file=filename):
                self.assertEqual(sorted(
                    {node.value for node in ast.walk(tree)
                     if isinstance(node, ast.Constant) and isinstance(node.value, str)
                     and re.fullmatch(r"read_profile_[a-z_0-9]*[a-z0-9]", node.value)}
                    - written), [])

    def test_checks_read_no_counter_that_the_engine_dropped(self):
        known = engine_fields.identifiers() | HARNESS_KEYS
        for filename in CHECK_FILES + ("cloud_campaign.py",):
            tree = ast.parse((HERE / filename).read_text())
            if filename == "cloud_campaign.py":
                trees = [node for node in tree.body
                         if isinstance(node, ast.FunctionDef) and node.name in CHECK_FUNCTIONS]
                self.assertEqual(len(trees), len(CHECK_FUNCTIONS))
            else:
                trees = [tree]
            with self.subTest(file=filename):
                self.assertEqual(sorted({(key, line) for part in trees
                                         for key, line in read_keys(part)
                                         if key not in known}), [])


if __name__ == "__main__":
    unittest.main()
