"""Accepted key sets of the engine documents the Python harness builds.

The Rust parsers use `serde(deny_unknown_fields)` for most of these documents.
Tests run in Python without a built engine, so the accepted keys are mirrored
from the parser structs here and any emitted key outside the set fails before
a paid fleet. Each set names the Rust definition it mirrors.
"""
from __future__ import annotations

import matched_settings


class UnknownDocumentField(ValueError):
    """A generated document carries a key the engine parser does not accept."""


def _require_keys(name, document, accepted):
    if not isinstance(document, dict):
        raise UnknownDocumentField(f"{name} is not an object")
    unknown = sorted(set(document) - set(accepted))
    if unknown:
        raise UnknownDocumentField(f"{name} has unaccepted keys: {unknown}")


def _require_nested(name, document, key, accepted):
    if isinstance(document, dict) and key in document:
        _require_keys(f"{name}.{key}", document[key], accepted)


# paper-benchmark StressArgs flags (benchmarks/paper-benchmark/src/configs.rs).
PAPER_CLI_FLAGS = frozenset({
    "--parameters-path", "--mixed-threads", "--write-threads", "--write-size",
    "--key-len", "--writes", "--mixed-duration-secs",
    "--pause-between-phases-secs", "--background-writes", "--no-snapshot",
    "--direct-io", "--metrics-enabled", "--path", "--report", "--key-layout",
    "--tldr", "--preserve", "--reuse", "--db-path", "--read-mode", "--backend",
    "--write-batch-size", "--read-batch-size", "--distributed-config",
    "--read-percentage", "--zipf-exponent", "--relocation",
    "--overwrite-ratio", "--delete-ratio", "--bloom-filter-rate",
    "--bloom-filter-count", "--cells-per-mutex", "--num-mutexes", "--max-maps",
    "--max-dirty-keys", "--snapshot-written-bytes",
    "--memory-gauge-interval-secs", "--measure-open", "--first-read-samples",
    "--crash-after-secs", "--clean-after-measure", "--epoch-budget-bytes",
    "--epoch-filter-mode", "--digest-dir",
})

PAPER_PARAMETERS_TOP = frozenset({"db_parameters", "stress_client_parameters"})
NATIVE_CONFIG_FIELDS = frozenset(matched_settings.NATIVE_CONFIG_FIELDS)
STRESS_CLIENT_FIELDS = frozenset({
    "mixed_threads", "write_threads", "write_size", "key_len", "writes",
    "mixed_duration_secs", "pause_between_phases_secs", "background_writes",
    "no_snapshot", "path", "report", "key_layout", "tldr", "preserve",
    "reuse", "db_path", "read_mode", "backend", "write_batch_size",
    "read_batch_size", "distributed_config", "read_percentage",
    "zipf_exponent", "relocation", "overwrite_ratio", "delete_ratio",
    "bloom_filter_rate", "bloom_filter_count", "cells_per_mutex",
    "num_mutexes", "measure_open", "first_read_samples", "crash_after_secs",
    "clean_after_measure", "epoch_budget_bytes", "epoch_filter_mode",
    "digest_dir",
})

# ExternalPreparationInput and ExternalLiveNvmeof
# (benchmarks/kv-research/src/backends/tidehunter.rs). Removed mode keys are
# deliberately absent from the accepted set.
PREPARE_INPUT_FIELDS = frozenset({
    "guest_root", "addresses", "transport", "batch_limits", "replay_node_db_id",
    "owner_transports", "live_nvmeof", "max_batches_per_partition",
    "owner_wal_geometry", "owner_wal_file_bytes", "max_admitted_batches",
    "coordinator_cache_bytes", "coordinator_read_memory_allowance_bytes",
    "read_lanes", "read_grants_per_lane", "read_pins_per_lane",
    "pin_read_lanes", "owner_wal_member_read", "frame_packing", "polling",
    "cpu_dma_latency",
})
PREPARE_LIVE_NVMEOF_FIELDS = frozenset({
    "addresses", "transport", "service", "port_id", "max_databases",
    "max_inflight_requests", "leased_write_window", "max_inflight_bytes",
    "connect_timeout_ms", "io_timeout_ms", "inline_reads", "queue_geometry",
    "archive_io_queues", "archive_queue_size", "archive_read_io_cap",
    "lease_ahead", "polled_writes",
})
QUEUE_GEOMETRY_FIELDS = frozenset({"io_queues", "queue_size", "poll_queues"})
BATCH_LIMIT_FIELDS = frozenset({"max_operations", "max_encoded_bytes"})
GROUP_LIMIT_FIELDS = frozenset({"max_batches", "max_encoded_bytes"})

# Options, the prepared-case document read by kv-research
# (benchmarks/kv-research/src/backends/tidehunter/options.rs).
OPTIONS_FIELDS = frozenset({
    "transport", "path", "evidence", "owners", "key_count",
    "max_batches_per_partition", "batch_limits",
    "coordinator_read_cache_bytes", "owner_append_occupancy",
    "external_remote_config", "durable_cut", "local_geometry",
    "external_owner_durability_receipts", "value_cache_size",
    "relocation_marker",
})

REMOTE_CONFIG_FIELDS = frozenset(matched_settings.REMOTE_CONFIG_FIELDS)
REMOTE_STORAGE_FIELDS = frozenset({
    "partitions", "batch_limits", "group_limits", "fragment_bytes",
    "wal_file_bytes", "max_batches_per_partition",
    "max_reference_metadata_bytes",
})
REMOTE_ENDPOINT_FIELDS = frozenset({"partition", "address", "server_name"})
TLS_FIELDS = frozenset({
    "transport", "ca", "cert", "key", "server_name", "resident_reads",
})
LIVE_CLIENT_FIELDS = frozenset({
    "host_nqn", "host_id", "owner_identities", "max_inflight_requests",
    "leased_write_window", "max_inflight_bytes", "connect_timeout_ms",
    "io_timeout_ms", "lease_ahead", "polled_writes", "inline_reads",
    "queue_geometry", "archive_io_queues", "archive_queue_size",
    "archive_read_io_cap",
})
OWNER_IDENTITY_FIELDS = frozenset({"host_nqn", "host_id"})
HYBRID_INDEX_FIELDS = frozenset(matched_settings.HYBRID_INDEX_FIELDS)
TRANSPORT_FIELDS = frozenset({"kind", "fabric", "security", "source_address"})
FABRIC_FIELDS = frozenset({"backend", "source_address"})

# Owner storage-node launch YAML (NodeLaunch, OwnerHostConfig, TlsFiles,
# TcpLimits, HostDurabilityDefaults in the engine).
LAUNCH_FIELDS = frozenset({
    "partition", "host", "tls", "limits", "listen", "ready_file", "stop_file",
    "r1_events", "durability", "cpu_dma_latency", "launch_nonce",
})
HOST_FIELDS = frozenset({
    "root", "max_databases", "live_target_pool", "trusted_coordinator_id",
    "wal_member_read_policy", "wal_prewrite", "durability",
})
LIVE_TARGET_POOL_FIELDS = frozenset({
    "address", "transport", "public_port_base", "public_service_base",
    "commissioning_port_base", "commissioning_service_base",
})
LAUNCH_LIMITS_FIELDS = frozenset({
    "max_frame_bytes", "max_connections", "max_reads",
    "recovery_page_batches", "io_timeout", "polling",
})
HOST_DURABILITY_FIELDS = frozenset({
    "max_unsynced_age_ms", "max_pending_completions",
})
DEPLOYMENT_CONFIG_FIELDS = frozenset({"root", "databases"})


def check_paper_argv(argv):
    if not isinstance(argv, (list, tuple)) or len(argv) < 2:
        raise UnknownDocumentField("paper client argv is empty")
    flags = set()
    for item in argv[1:]:
        text = str(item)
        if text.startswith("--"):
            flags.add(text.split("=", 1)[0])
    unknown = sorted(flags - PAPER_CLI_FLAGS)
    if unknown:
        raise UnknownDocumentField(f"paper client argv has unaccepted flags: {unknown}")


def check_parameters(document):
    _require_keys("paper parameters", document, PAPER_PARAMETERS_TOP)
    for key in PAPER_PARAMETERS_TOP:
        if key not in document:
            raise UnknownDocumentField(f"paper parameters lacks {key}")
    _require_keys("paper parameters.db_parameters", document["db_parameters"],
                  NATIVE_CONFIG_FIELDS)
    _require_keys("paper parameters.stress_client_parameters",
                  document["stress_client_parameters"], STRESS_CLIENT_FIELDS)


def check_transport(name, value):
    if isinstance(value, str):
        return
    _require_keys(name, value, TRANSPORT_FIELDS)
    _require_nested(name, value, "fabric", FABRIC_FIELDS)


def check_batch_limits(name, value):
    _require_keys(name, value, BATCH_LIMIT_FIELDS)


def check_remote_config(name, remote):
    _require_keys(name, remote, REMOTE_CONFIG_FIELDS)
    if "storage" in remote:
        storage = remote["storage"]
        if isinstance(storage, dict) and "database" in storage:
            raise UnknownDocumentField(
                f"{name}.storage.database is provisioned and must not appear")
        _require_keys(f"{name}.storage", storage, REMOTE_STORAGE_FIELDS)
        if isinstance(storage, dict):
            _require_nested(f"{name}.storage", storage, "batch_limits",
                            BATCH_LIMIT_FIELDS)
            _require_nested(f"{name}.storage", storage, "group_limits",
                            GROUP_LIMIT_FIELDS)
    if isinstance(remote.get("endpoints"), list):
        for index, endpoint in enumerate(remote["endpoints"]):
            _require_keys(f"{name}.endpoints[{index}]", endpoint,
                          REMOTE_ENDPOINT_FIELDS)
    if "tls" in remote:
        _require_keys(f"{name}.tls", remote["tls"], TLS_FIELDS)
        if isinstance(remote["tls"], dict) and "transport" in remote["tls"]:
            check_transport(f"{name}.tls.transport", remote["tls"]["transport"])
    if "live_nvme" in remote:
        live = remote["live_nvme"]
        _require_keys(f"{name}.live_nvme", live, LIVE_CLIENT_FIELDS)
        if isinstance(live, dict):
            _require_nested(f"{name}.live_nvme", live, "queue_geometry",
                            QUEUE_GEOMETRY_FIELDS)
            if isinstance(live.get("owner_identities"), dict):
                for partition, identity in live["owner_identities"].items():
                    _require_keys(
                        f"{name}.live_nvme.owner_identities[{partition}]",
                        identity, OWNER_IDENTITY_FIELDS)
    if "index" in remote:
        _require_keys(f"{name}.index", remote["index"], HYBRID_INDEX_FIELDS)


def check_prepare_input(document):
    _require_keys("prepare input", document, PREPARE_INPUT_FIELDS)
    check_transport("prepare input.transport", document.get("transport"))
    if "owner_transports" in document:
        if not isinstance(document["owner_transports"], list):
            raise UnknownDocumentField("prepare input.owner_transports is not a list")
        for index, value in enumerate(document["owner_transports"]):
            check_transport(f"prepare input.owner_transports[{index}]", value)
    _require_nested("prepare input", document, "batch_limits", BATCH_LIMIT_FIELDS)
    if "live_nvmeof" in document:
        live = document["live_nvmeof"]
        _require_keys("prepare input.live_nvmeof", live,
                      PREPARE_LIVE_NVMEOF_FIELDS)
        if isinstance(live, dict):
            _require_nested("prepare input.live_nvmeof", live, "queue_geometry",
                            QUEUE_GEOMETRY_FIELDS)


def check_prepared_options(document):
    _require_keys("prepared options", document, OPTIONS_FIELDS)
    check_transport("prepared options.transport", document.get("transport"))
    _require_nested("prepared options", document, "batch_limits",
                    BATCH_LIMIT_FIELDS)
    if "external_remote_config" in document:
        check_remote_config("prepared options.external_remote_config",
                            document["external_remote_config"])


def check_launch_document(document):
    _require_keys("owner launch", document, LAUNCH_FIELDS)
    if "host" in document:
        host = document["host"]
        _require_keys("owner launch.host", host, HOST_FIELDS)
        if isinstance(host, dict):
            _require_nested("owner launch.host", host, "live_target_pool",
                            LIVE_TARGET_POOL_FIELDS)
            _require_nested("owner launch.host", host, "durability",
                            HOST_DURABILITY_FIELDS)
            if isinstance(host.get("live_target_pool"), dict):
                check_transport("owner launch.host.live_target_pool.transport",
                                host["live_target_pool"].get("transport"))
    if "tls" in document:
        _require_keys("owner launch.tls", document["tls"], TLS_FIELDS)
        if isinstance(document["tls"], dict):
            check_transport("owner launch.tls.transport",
                            document["tls"].get("transport"))
    _require_nested("owner launch", document, "limits", LAUNCH_LIMITS_FIELDS)
    if "durability" in document:
        _require_keys("owner launch.durability", document["durability"],
                      HOST_DURABILITY_FIELDS)


def check_deployment(config, launches):
    _require_keys("deployment config", config, DEPLOYMENT_CONFIG_FIELDS)
    if not isinstance(config.get("databases"), dict):
        raise UnknownDocumentField("deployment config.databases is not an object")
    for namespace, database in config["databases"].items():
        check_remote_config(f"deployment config.databases[{namespace}]", database)
    for path, launch in launches.items():
        check_launch_document(launch)
