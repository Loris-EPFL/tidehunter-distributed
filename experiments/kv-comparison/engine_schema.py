"""Accepted key sets of the engine documents the Python harness builds.

The Rust parsers use `serde(deny_unknown_fields)` for most of these documents.
The key sets are read from the parser structs in the engine source, so a key
the engine does not declare fails in Python before a paid fleet.
"""
from __future__ import annotations

import engine_fields
from engine_fields import CLUSTER, DISTRIBUTED, KV, PAPER

_fields = engine_fields.struct_fields
_REMOTE_DB = DISTRIBUTED + "/remote_db.rs"
_TCP = DISTRIBUTED + "/tcp.rs"
_HOST = DISTRIBUTED + "/tcp/host.rs"
_LIVE_CLIENT = DISTRIBUTED + "/tcp/live_client.rs"
_TIDEHUNTER = KV + "/backends/tidehunter"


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


PAPER_CLI_FLAGS = engine_fields.cli_flags(PAPER + "/configs.rs", "StressArgs")
PAPER_PARAMETERS_TOP = frozenset({"db_parameters", "stress_client_parameters"})
NATIVE_CONFIG_FIELDS = _fields("tidehunter/src/config.rs", "Config")
STRESS_CLIENT_FIELDS = _fields(PAPER + "/configs.rs", "StressClientParameters")

PREPARE_INPUT_FIELDS = _fields(_TIDEHUNTER + ".rs", "ExternalPreparationInput")
PREPARE_LIVE_NVMEOF_FIELDS = _fields(_TIDEHUNTER + ".rs", "ExternalLiveNvmeof")
QUEUE_GEOMETRY_FIELDS = _fields(DISTRIBUTED + "/nvmeof/mod.rs", "LiveQueueGeometry")
BATCH_LIMIT_FIELDS = _fields(DISTRIBUTED + "/codec.rs", "BatchLimits")
GROUP_LIMIT_FIELDS = _fields(DISTRIBUTED + "/group.rs", "GroupLimits")
OPTIONS_FIELDS = _fields(_TIDEHUNTER + "/options.rs", "Options")

REMOTE_CONFIG_FIELDS = _fields(_REMOTE_DB, "RemoteDatabaseConfigDef")
REMOTE_STORAGE_FIELDS = _fields(DISTRIBUTED + "/storage/local_types.rs",
                                "LocalInventoryConfig")
REMOTE_ENDPOINT_FIELDS = _fields(_REMOTE_DB, "RemoteEndpoint")
TLS_FIELDS = _fields(_TCP, "TlsFiles")
LIVE_CLIENT_FIELDS = _fields(_LIVE_CLIENT, "LiveClientConfigInput",
                             "LiveClientConfigDef", "LiveClientConfig")
OWNER_IDENTITY_FIELDS = _fields(_LIVE_CLIENT, "LiveInitiatorIdentity")
HYBRID_INDEX_FIELDS = _fields(DISTRIBUTED + "/hybrid/config.rs", "HybridIndexConfig")
# The transport is a hand-written enum parser, not a struct.
TRANSPORT_FIELDS = frozenset({"kind", "fabric", "security", "source_address"})
FABRIC_FIELDS = frozenset({"backend", "source_address"})

# Owner storage-node launch YAML.
LAUNCH_FIELDS = _fields(CLUSTER, "NodeLaunch")
HOST_FIELDS = _fields(_HOST, "OwnerHostConfig")
LIVE_TARGET_POOL_FIELDS = _fields(DISTRIBUTED + "/tcp/host/catalog.rs", "LiveTargetPool")
LAUNCH_LIMITS_FIELDS = _fields(_TCP, "TcpLimits")
HOST_DURABILITY_FIELDS = _fields(_HOST, "HostDurabilityDefaults")
# The deployment document of the Sui adapter.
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
