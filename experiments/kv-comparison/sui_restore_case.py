"""W2: one fresh distributed Sui mainnet formal-snapshot restore.

The controller drives six guests: host 0 runs the coordinator/sui-tool and the
five owner hosts each run one storage process for every live database
(perpetual, checkpoints, epoch_{E}, epoch_{E+1}).  The coordinator copies the
reviewed bucket prefix to its local SSD, verifies SHA256SUMS, starts the
owners, runs sui-tool with strict verification, samples every 60 s, stops
before host OOM (MemAvailable below 8 GiB), and records phase events, kernel
logs and teardown evidence.

The mainnet epoch-1287 case records node reopen as skipped: its protocol
version 138 is newer than this fork's MAX_PROTOCOL_VERSION 137.  The local
desktop rehearsal uses the same run_case and guest_operation entry points
with a fixture snapshot and a local controller adapter.
"""
import base64
import hashlib
import http.client
import io
import gzip
import json
import math
import os
import queue
import fabric_counters
import matched_settings
from pathlib import Path
import re
import resource
import selectors
import shutil
import signal
import subprocess
import sys
import tarfile
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

GIB = 1024 ** 3
MIB = 1024 ** 2
CASE_KIND = "sui_restore"
SELECTION = "fair_sui_restore"
NATIVE_SELECTION = "fair_sui_restore_native"
SELECTIONS = (SELECTION, NATIVE_SELECTION)
# Stores the formal-snapshot restore opens. Every other store of a job is
# declared unused: its owners must get no request and change no file.
RESTORE_OPENS = ("live/store/perpetual", "live/checkpoints")
SCHEMA_ROOT = Path(__file__).resolve().parent / "sui_restore_schema"
SAMPLE_INTERVAL_SECONDS = 60
STRICT_VERIFY_GUARD_SECONDS = 10 * 60
STRICT_VERIFY_PROJECTED_LIMIT_SECONDS = 2 * 60 * 60
ADAPTER_METRICS_TIMEOUT_SECONDS = 2.0
ADAPTER_METRICS_EVENTS = (
    "PHASE_MAIN:strict_verify_start", "PHASE_VERIFY:start",
    "PHASE_VERIFY:done", "PHASE_MAIN:strict_verify_done",
)
OWNER_READY_SECONDS = 90
OWNER_STOP_GRACE_SECONDS = 30
INPUT_COPY_WORKERS = 32
DOWNLOAD_RETRIES = 5
MAX_SUMMARY = 4096
KERNEL_BAD_PATTERNS = ("Bad page", "BUG:", "Oops", "general protection")


def _utc():
    return datetime.now(timezone.utc).isoformat()


def _digest(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _text_digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode("utf-8")


def _write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(_json_bytes(value))


def _unused_store_errors(namespace, receipt, owner_hosts):
    """Why the owners of a declared unused store do not prove it was unused."""
    hosts = (receipt.get("teardown") or {}).get("owners", [])
    unread = f"{namespace}: use evidence could not be read"
    errors = [f"{unread} from host {host.get('host_index')}: "
              f"{host.get('error', 'no owner report')}"
              for host in hosts if "unused" not in host]
    rows = [row for host in hosts for row in host.get("unused", [])
            if row["namespace"] == namespace]
    if not errors and len(rows) != owner_hosts:
        errors.append(f"{unread}: {len(rows)} of {owner_hosts} owners reported")
    for row in rows:
        if row.get("error"):
            errors.append(f"{unread} from {row['role']}: {row['error']}")
        elif row["control_requests"] or row["dropped_events"] or row["changed_files"]:
            errors.append(
                f"{namespace} {row['role']}: declared unused, got "
                f"{row['control_requests']} requests ({row['dropped_events']} events dropped) "
                f"and changed files {row['changed_files']}")
    return errors


def _collect_effective_settings(job, restore_root, directory, receipt,
                                instance_type=None, memory_limit_mib=None,
                                binary=None, owner_hosts=0):
    """Settings evidence of each opened store, proof of no use of the others.

    `owner_hosts` is the number of owners each store has; a native restore has none.
    """
    output = directory / "effective-settings"
    output.mkdir(exist_ok=True)
    environment = receipt.get("effective_environment") or {}
    workload = matched_settings.sui_workload(job)
    binary_sha256 = job.get("sui_tool_sha256")
    written, missing, errors = [], [], []
    databases = job.get("databases", [])
    opened = [name for name in databases if name in RESTORE_OPENS]
    unused = [name for name in databases if name not in RESTORE_OPENS]
    for namespace in databases:
        relative = namespace[len("live/"):] if namespace.startswith("live/") else namespace
        candidates = (
            restore_root / namespace,
            restore_root / "live" / relative,
            restore_root / relative,
        )
        database_dir = next((path for path in candidates if path.is_dir()), None)
        if namespace in unused:
            if database_dir is not None:
                errors.append(f"{namespace}: declared unused, but the restore created it")
            errors.extend(_unused_store_errors(namespace, receipt, owner_hosts))
            continue
        try:
            if database_dir is None:
                raise matched_settings.MatchedSettingsError(
                    f"database directory missing for {namespace}")
            distributed_file = database_dir / "effective-settings.json"
            if distributed_file.is_file():
                document = matched_settings.distributed_phase_document(
                    distributed_file, environment=environment, workload=workload,
                    binary_sha256=binary_sha256, database=namespace,
                    instance_type=instance_type, memory_limit_mib=memory_limit_mib,
                    binary=binary)
            else:
                document = matched_settings.native_phase_document(
                    database_dir, environment=environment, workload=workload,
                    binary_sha256=binary_sha256, database=namespace,
                    instance_type=instance_type, memory_limit_mib=memory_limit_mib,
                    binary=binary)
            name = namespace.replace("/", "__") + ".json"
            matched_settings.write_phase_evidence(output / name, document)
            written.append(name)
        except Exception as error:
            message = f"{namespace}: {type(error).__name__}: {error}"
            errors.append(message)
            if database_dir is None:
                missing.append(namespace)
    receipt["effective_settings"] = {
        "directory": "effective-settings",
        "opened": opened,
        "unused": unused,
        "databases": written,
        "missing": missing,
        "errors": errors,
    }
    return receipt["effective_settings"]


def _case_workspace(config, case_id):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,160}", case_id):
        raise ValueError("unsafe sui restore case identity")
    root = Path(config["fleet"]["data_root"])
    if not root.is_absolute() or ".." in root.parts:
        raise ValueError("invalid fleet data_root")
    return root / "sui-restore" / case_id


def _inside(base, value, *, must_exist=False):
    base = Path(base).resolve()
    path = Path(value)
    if not path.is_absolute():
        path = base / path
    path = path.resolve()
    try:
        path.relative_to(base)
    except ValueError as exc:
        raise ValueError(f"path escapes owned root: {path}") from exc
    if must_exist and not path.exists():
        raise FileNotFoundError(path)
    return path


def _parse_tokens(line):
    tokens = {}
    for part in line.split()[1:]:
        if "=" in part:
            key, value = part.split("=", 1)
            tokens[key] = value
    return tokens


def _int_token(tokens, name, default=None):
    value = tokens.get(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError:
        return default


def _parse_restore_line(line, elapsed):
    """Classify one sui-tool output line and its structured tokens."""
    text = line.strip()
    if not text:
        return None
    name = text.split(None, 1)[0]
    tokens = _parse_tokens(text)
    event = {"line": text[:MAX_SUMMARY], "name": name, "utc": _utc(),
             "elapsed_s": round(elapsed, 3), "tokens": tokens}
    if text.startswith("PHASE_READER") or text.startswith("PHASE_BACKFILL") or text.startswith("PHASE_MAIN"):
        if text.startswith("PHASE_READER") and len(text.split()) > 1:
            event["name"] = "PHASE_READER:" + text.split()[1]
        elif text.startswith("PHASE_BACKFILL") and len(text.split()) > 1:
            event["name"] = "PHASE_BACKFILL:" + text.split()[1]
        elif text.startswith("PHASE_MAIN") and len(text.split()) > 1:
            event["name"] = "PHASE_MAIN:" + text.split()[1]
        return event
    if text.startswith("PHASE_VERIFY"):
        parts = text.split()
        if len(parts) > 1:
            if parts[1] in ("start", "done"):
                event["name"] = "PHASE_VERIFY:" + parts[1]
            elif parts[1].startswith("shard="):
                event["name"] = "PHASE_VERIFY:progress"
        return event
    if text.startswith("OBJECT_PARTITION_DONE") or text.startswith("CHECKPOINT_FETCH"):
        return event
    if text.startswith("Waiting for tidehunter background threads"):
        event["name"] = "shutdown_background_wait_start"
        return event
    if text.startswith("Tidehunter background threads finished"):
        event["name"] = "shutdown_background_wait_done"
        return event
    if text.startswith("Successfully restored state from snapshot"):
        event["name"] = "restore_complete"
        return event
    if text.startswith("DB live object state verification completed successfully"):
        event["name"] = "strict_verify_banner"
        return event
    return None


def _parse_sha256sums(text):
    entries = []
    seen = set()
    for number, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) != 2 or not re.fullmatch(r"[0-9a-f]{64}", parts[0]):
            raise ValueError(f"invalid SHA256SUMS line {number}")
        rel = parts[1].lstrip("*")
        if rel.startswith("./"):
            rel = rel[2:]
        path = Path(rel)
        if path.is_absolute() or ".." in path.parts or not rel or "\\" in rel:
            raise ValueError(f"unsafe SHA256SUMS path at line {number}")
        if rel in seen:
            raise ValueError(f"duplicate SHA256SUMS path: {rel}")
        seen.add(rel)
        entries.append((rel, parts[0]))
    if not entries:
        raise ValueError("empty SHA256SUMS")
    return entries


def _input_source(uri):
    if uri.startswith("gs://"):
        rest = uri[5:]
        if "/" not in rest:
            bucket, prefix = rest, ""
        else:
            bucket, prefix = rest.split("/", 1)
        if not bucket:
            raise ValueError("invalid gs:// input URI")
        return "gs", (bucket, prefix.rstrip("/") + "/" if prefix else "")
    if uri.startswith("file://"):
        return "file", Path(urllib.parse.unquote(uri[7:]))
    return "file", Path(uri)


class _TokenCache:
    def __init__(self):
        self.lock = threading.Lock()
        self.token = None
        self.expiry = 0.0

    def get(self, api):
        with self.lock:
            now = time.monotonic()
            if self.token is None or now >= self.expiry - 60:
                self.token = api.token_provider()
                self.expiry = now + 3300
            return self.token


def _gcs_download(api, bucket, key, target, expected_sha, token_cache, deadline):
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    url = (api.endpoint + "/storage/v1/b/" + urllib.parse.quote(bucket, safe="")
           + "/o/" + urllib.parse.quote(key, safe="") + "?alt=media")
    temporary = target.with_name(target.name + f".{threading.get_ident()}.part")
    last = None
    for attempt in range(DOWNLOAD_RETRIES):
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("input copy deadline")
        try:
            token = token_cache.get(api)
            request = urllib.request.Request(url, headers={"Authorization": "Bearer " + token})
            digest = hashlib.sha256()
            size = 0
            with api.opener(request, timeout=300) as response, temporary.open("wb") as output:
                while True:
                    if deadline is not None and time.monotonic() >= deadline:
                        raise TimeoutError("input copy deadline")
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    digest.update(chunk)
                    output.write(chunk)
                    size += len(chunk)
            if digest.hexdigest() != expected_sha:
                raise ValueError(f"input checksum mismatch: {key}")
            temporary.replace(target)
            return size
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in (408, 429, 500, 502, 503, 504) or attempt + 1 == DOWNLOAD_RETRIES:
                raise RuntimeError(f"GCS download failed {exc.code} for {key}") from exc
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, ValueError) as exc:
            last = exc
            if attempt + 1 == DOWNLOAD_RETRIES:
                raise
        finally:
            temporary.unlink(missing_ok=True)
        time.sleep(min(2 ** attempt, 8))
    raise RuntimeError(f"GCS download failed for {key}: {last}")


def _check_input_checkpoints(job, entries, epochs_bytes):
    """Fail before the long copy when the manifest lacks any checkpoint sui-tool reads."""
    epoch = job.get("epoch")
    if type(epoch) is not int or epoch < 0:
        raise ValueError("sui restore job requires a nonnegative integer epoch")
    entry_map = dict(entries)
    epochs_rel = "checkpoints/epochs.json"
    expected_epochs = entry_map.get(epochs_rel)
    if expected_epochs is None:
        raise ValueError("input manifest lacks checkpoints/epochs.json")
    if hashlib.sha256(epochs_bytes).hexdigest() != expected_epochs:
        raise ValueError("checkpoints/epochs.json differs from SHA256SUMS")
    try:
        epochs = json.loads(epochs_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("checkpoints/epochs.json is not valid JSON") from exc
    if (not isinstance(epochs, list) or len(epochs) <= epoch
            or any(type(value) is not int or value < 0 for value in epochs)):
        raise ValueError("checkpoints/epochs.json does not cover the restore epoch")
    end_seqs = epochs[:epoch + 1]
    backfill_start = 0 if epoch == 0 else epochs[epoch - 1] + 1
    backfill_end = epochs[epoch]
    if backfill_start > backfill_end:
        raise ValueError("epoch backfill range is empty")
    required = set(end_seqs)
    required.update(range(backfill_start, backfill_end + 1))
    available = set()
    prefix, suffix = "checkpoints/", ".binpb.zst"
    for rel in entry_map:
        if rel.startswith(prefix) and rel.endswith(suffix):
            stem = rel[len(prefix):-len(suffix)]
            if stem.isdigit():
                available.add(int(stem))
    missing = sorted(required - available)
    if missing:
        raise ValueError(
            f"input manifest lacks {len(missing)} required checkpoints "
            f"(first missing {missing[:5]})")
    return {
        "epoch": epoch,
        "epochs_json_entries": len(epochs),
        "end_of_epoch_required": len(set(end_seqs)),
        "backfill_start": backfill_start,
        "backfill_end": backfill_end,
        "backfill_required": backfill_end - backfill_start + 1,
        "unique_required": len(required),
        "available_checkpoints": len(available),
        "missing_count": 0,
    }


def _copy_input(job, workspace, clients, phase_state, deadline, stop_event):
    """Copy the reviewed input prefix to host-0 local SSD and verify SHA256SUMS."""
    input_root = workspace / "input"
    if input_root.exists():
        shutil.rmtree(input_root)
    input_root.mkdir(parents=True, exist_ok=False)
    kind, source = _input_source(job["input_uri"])
    manifest_name = job.get("input_sha256sums", "SHA256SUMS")
    expected_manifest = job.get("input_manifest_sha256")
    phase_state["phase"] = "input_copy"
    began = time.monotonic()
    if kind == "gs":
        bucket, prefix = source
        objects = clients.get("objects")
        if objects is None:
            raise RuntimeError("coordinator lacks the GCS objects client")
        manifest_target = input_root / manifest_name
        objects.download(prefix + manifest_name, manifest_target)
        try:
            objects.download(prefix + "mirror-state.json", input_root / "mirror-state.json")
        except Exception:
            pass
        manifest = manifest_target.read_text()
        if expected_manifest and _digest(manifest_target) != expected_manifest:
            raise ValueError("input SHA256SUMS differs from the pinned manifest hash")
        entries = _parse_sha256sums(manifest)
        epochs_key = prefix + "checkpoints/epochs.json"
        head = objects.head(epochs_key)
        epochs_bytes = objects.get(epochs_key, generation=head["generation"],
                                   max_bytes=4 * 1024 * 1024)
        phase_state["checkpoint_validation"] = _check_input_checkpoints(
            job, entries, epochs_bytes)
        api = objects.api
        tokens = _TokenCache()
        done = 0
        copied = 0
        total = len(entries)

        def one(rel, expected):
            if stop_event.is_set():
                raise RuntimeError("input copy stopped")
            target = _inside(input_root, rel)
            return _gcs_download(api, bucket, prefix + rel, target, expected, tokens, deadline)

        with ThreadPoolExecutor(max_workers=INPUT_COPY_WORKERS) as pool:
            for start in range(0, len(entries), 1024):
                batch = entries[start:start + 1024]
                futures = {pool.submit(one, rel, sha): rel for rel, sha in batch}
                for future in as_completed(futures):
                    if stop_event.is_set():
                        raise RuntimeError("input copy stopped")
                    copied += future.result()
                    done += 1
                    phase_state.update(input_files=done, input_bytes=copied,
                                       input_total_files=total)
        phase_state["input_files"] = done
        phase_state["input_bytes"] = copied
    else:
        source = Path(source)
        if not source.is_dir():
            raise FileNotFoundError(f"input directory missing: {source}")
        manifest_source = source / manifest_name
        if not manifest_source.is_file():
            raise FileNotFoundError(manifest_source)
        manifest = manifest_source.read_text()
        if expected_manifest and _digest(manifest_source) != expected_manifest:
            raise ValueError("input SHA256SUMS differs from the pinned manifest hash")
        entries = _parse_sha256sums(manifest)
        epochs_file = _inside(source, "checkpoints/epochs.json", must_exist=True)
        phase_state["checkpoint_validation"] = _check_input_checkpoints(
            job, entries, epochs_file.read_bytes())
        shutil.copy2(manifest_source, input_root / manifest_name)
        copied = 0
        for number, (rel, expected) in enumerate(entries, 1):
            if stop_event.is_set():
                raise RuntimeError("input copy stopped")
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("input copy deadline")
            source_file = _inside(source, rel, must_exist=True)
            target = _inside(input_root, rel)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source_file, target)
            if _digest(target) != expected:
                raise ValueError(f"input checksum mismatch: {rel}")
            copied += target.stat().st_size
            phase_state.update(input_files=number, input_bytes=copied,
                               input_total_files=len(entries))
    phase_state["input_copy_seconds"] = round(time.monotonic() - began, 3)
    phase_state["input_files"] = phase_state.get("input_files", len(entries))
    phase_state["input_bytes"] = copied
    return input_root, len(entries), copied


def _load_schema(job):
    root = Path(job.get("schema_dir") or SCHEMA_ROOT)
    if not root.is_absolute():
        root = Path(__file__).resolve().parent / root
    if not root.is_dir():
        raise ValueError(f"Sui restore schema directory missing: {root}")
    wanted = list(job.get("databases") or [])
    if len(wanted) != 4 or len(set(wanted)) != 4:
        raise ValueError("Sui restore needs four distinct live databases")
    wanted = sorted(wanted)
    schema, shapes = {}, {}
    for manifest in sorted(root.rglob("manifest.json")):
        entry = json.loads(manifest.read_text())
        namespace = entry.get("namespace")
        if not isinstance(namespace, str):
            continue
        if namespace.startswith("staging/"):
            namespace = "live/" + namespace[len("staging/"):]
        if namespace not in wanted:
            continue
        if namespace in schema:
            raise ValueError(f"duplicate schema namespace: {namespace}")
        schema[namespace] = json.loads((manifest.parent / "shape.json").read_text())
        shapes[namespace] = (manifest.parent / "shape.yaml").read_text()
    if set(schema) != set(wanted):
        missing = sorted(set(wanted) - set(schema))
        raise ValueError("schema lacks namespaces: " + ", ".join(missing))
    order = sorted(wanted)
    return {name: schema[name] for name in order}, {name: shapes[name] for name in order}


def _deployment_module():
    experiments = Path(__file__).resolve().parents[1]
    for path in (experiments, experiments / "sui-checkpoint"):
        if str(path) not in sys.path:
            sys.path.insert(0, str(path))
    import deployment
    return deployment


def _prepare_deploy(config, job, workspace, restore_root, schema, shape_yamls):
    deploy_root = workspace / "deploy"
    if deploy_root.exists():
        shutil.rmtree(deploy_root)
    nodes_list = config["fleet"]["nodes"]
    if len(nodes_list) != int(job.get("owners_per_database", 5)):
        raise ValueError("Sui restore owner count differs from fleet nodes")
    hosts = [node["address"] for node in nodes_list]
    live_transport = job.get("live_transport")
    if live_transport is None:
        live_transport = "rdma" if config.get("platform") else "tcp"
    live_hosts = [node.get("rdma_address") or node["address"] for node in nodes_list] \
        if live_transport == "rdma" else hosts
    deployment = _deployment_module()
    transport = deployment.canonical_transport(job.get("transport", "tcp"))
    config_doc, nodes = deployment.prepare(
        deploy_root, schema, restore_root,
        shape_yamls=shape_yamls, hosts=hosts, port=int(job.get("port", 25000)),
        transport=transport, coordinator_cache=0, shard_cache=0,
        guest_root=deploy_root, owners=len(hosts),
        owner_wal="paper", live_transport=live_transport,
        live_addresses=live_hosts,
        memory_gauge_interval_secs=job.get("memory_gauge_interval_secs"))
    return deploy_root, config_doc, nodes


def _tar_host_capsule(deploy_root, nodes, host_index, trusted):
    files = []
    for node in nodes:
        if node.get("partition") != host_index:
            continue
        files.append(Path(node["launch"]))
    if not trusted:
        tls = Path(deploy_root) / "tls"
        files.extend([tls / "ca.der", tls / f"node-{host_index}.der",
                      tls / f"node-{host_index}.pk8"])
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for path in files:
            if not path.is_file():
                raise FileNotFoundError(path)
            archive.add(path, arcname=str(path.relative_to(deploy_root)))
    return base64.b64encode(buffer.getvalue()).decode("ascii")


def _extract_capsule(archive_b64, destination, root):
    data = base64.b64decode(archive_b64, validate=True)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        members = archive.getmembers()
        if len(members) > 256:
            raise ValueError("owner capsule has too many files")
        for member in members:
            if not member.isfile():
                raise ValueError("owner capsule may contain only regular files")
            target = _inside(root, str(Path(destination) / member.name))
            if target.exists():
                raise ValueError("owner capsule destination already exists: " + str(target))
        for member in members:
            target = _inside(root, str(Path(destination) / member.name))
            target.parent.mkdir(parents=True, exist_ok=True)
            source = archive.extractfile(member)
            if source is None:
                raise ValueError("owner capsule member is unreadable")
            with target.open("wb") as output:
                shutil.copyfileobj(source, output)
    return len(members)


def _proc_sample(pid):
    try:
        status = Path(f"/proc/{pid}/status").read_text()
        stat = Path(f"/proc/{pid}/stat").read_text()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None
    rss = hwm = anon = None
    for line in status.splitlines():
        if line.startswith("VmRSS:"):
            rss = int(line.split()[1]) * 1024
        elif line.startswith("VmHWM:"):
            hwm = int(line.split()[1]) * 1024
        elif line.startswith("RssAnon:"):
            anon = int(line.split()[1]) * 1024
    try:
        rest = stat.rsplit(")", 1)[1].split()
        ticks = int(rest[11]) + int(rest[12])
    except (IndexError, ValueError):
        ticks = None
    return {"pid": int(pid), "rss_bytes": rss, "anon_bytes": anon,
            "hwm_bytes": hwm, "cpu_ticks": ticks}


def _net_bytes():
    total = 0
    try:
        for line in Path("/proc/net/dev").read_text().splitlines()[2:]:
            parts = line.split(":")
            if len(parts) != 2:
                continue
            fields = parts[1].split()
            if len(fields) >= 9:
                total += int(fields[0]) + int(fields[8])
    except (OSError, ValueError):
        return None
    return total


def _meminfo():
    values = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            name, _, rest = line.partition(":")
            if name in ("MemTotal", "MemFree", "MemAvailable", "Cached", "Dirty", "Writeback"):
                values[name] = int(rest.split()[0]) * 1024
    except OSError:
        pass
    return values


def _du_bytes(paths):
    paths = [Path(p) for p in paths if Path(p).exists()]
    if not paths:
        return {}
    result = {}
    try:
        out = subprocess.run(["du", "-sb", *map(str, paths)], capture_output=True,
                             text=True, timeout=30)
        for line in out.stdout.splitlines():
            parts = line.split(None, 1)
            if len(parts) == 2 and parts[0].isdigit():
                result[str(Path(parts[1]))] = int(parts[0])
    except (OSError, subprocess.SubprocessError):
        pass
    for path in paths:
        result.setdefault(str(path), 0)
    return result


def _owner_state_file(workspace, host_index):
    return workspace / f"owners-host-{host_index}.json"


def _phase_summary(events, counters):
    first = {}
    for event in events:
        first.setdefault(event["name"], event["elapsed_s"])
    times = {name: first[name] for name in (
        "PHASE_READER:ref_download_done", "PHASE_READER:checksum_done",
        "PHASE_READER:objects_inserted", "PHASE_READER:object_ingest_done",
        "PHASE_READER:accumulation_done", "PHASE_BACKFILL:start",
        "PHASE_BACKFILL:done", "PHASE_MAIN:strict_verify_start",
        "PHASE_MAIN:strict_verify_done", "PHASE_MAIN:control_rebuild_start",
        "PHASE_MAIN:control_rebuild_done", "PHASE_MAIN:shutdown_wait_start",
        "PHASE_MAIN:shutdown_wait_done", "restore_complete") if name in first}
    rates = {}
    obj_at = times.get("PHASE_READER:objects_inserted")
    objects = counters.get("objects")
    compressed = counters.get("compressed_bytes")
    if obj_at and obj_at > 0 and objects:
        rates["object_insert_objects_per_second"] = round(objects / obj_at, 3)
    if obj_at and obj_at > 0 and compressed:
        rates["object_insert_compressed_mb_per_second"] = round(compressed / obj_at / 1_000_000, 3)
    backfill_at = times.get("PHASE_BACKFILL:done")
    checkpoints = (counters.get("backfill_done") or {}).get("checkpoints") or counters.get("checkpoint_fetches")
    if backfill_at and backfill_at > 0 and checkpoints:
        rates["backfill_checkpoints_per_second"] = round(checkpoints / backfill_at, 3)
    if backfill_at and backfill_at > 0 and counters.get("checkpoint_compressed_bytes"):
        rates["backfill_compressed_mb_per_second"] = round(
            counters["checkpoint_compressed_bytes"] / backfill_at / 1_000_000, 3)
    return {"phase_elapsed_seconds": times, "rates": rates}


def _local_mode(config):
    return config.get("platform") is None


def _owner_env(config):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SUI_", "TH_", "RUST_LOG"))}
    # The package supplies its own runtime libraries through LD_LIBRARY_PATH.
    runtime_lib = Path(config["binary"]).resolve().parent.parent / "lib"
    existing = env.get("LD_LIBRARY_PATH", "")
    parts = [str(runtime_lib)] + ([existing] if existing else [])
    env["LD_LIBRARY_PATH"] = ":".join(parts)
    env["RUST_LOG"] = "info"
    return env


def _unit_status(cc, name):
    return cc.unit_status(name)


def _root_state(root):
    """Size and write time of every file under an owner store root."""
    root = Path(root)
    return {str(path.relative_to(root)): [info.st_size, info.st_mtime_ns]
            for path in root.rglob("*") if path.is_file()
            for info in (path.stat(),)}


def _unused_owner_use(entry):
    """What one owner of a declared unused store did between ready and stop."""
    row = {"namespace": entry["namespace"], "role": entry["role"]}
    launch = Path(entry["launch"])
    try:
        record = json.loads((launch.parent / (launch.stem + ".owner-events.json")).read_text())
        before, after = entry["ready_state"], _root_state(entry["root"])
        row.update(
            control_requests=sum(event["kind"] == "control_received"
                                 for event in record["events"]),
            dropped_events=record["dropped"],
            changed_files=sorted(name for name in before.keys() | after.keys()
                                 if before.get(name) != after.get(name)))
    except (OSError, ValueError, KeyError) as error:
        row["error"] = type(error).__name__ + ": " + str(error)[:256]
    return row


def _start_owner_entries(config, request, workspace):
    cc = __import__("cloud_controller")
    case_id = request["case_id"]
    host_index = int(request["host_index"])
    nodes = request["nodes"]
    seconds = int(request.get("timeout_seconds", 3600))
    if seconds < 1:
        raise ValueError("owner timeout is not positive")
    local = _local_mode(config)
    state_entries = []
    for node in nodes:
        launch = _inside(workspace, node["launch"], must_exist=True)
        ready = _inside(workspace, node["ready"])
        stop = _inside(workspace, node["stop"])
        log = _inside(workspace, node["log"])
        log.parent.mkdir(parents=True, exist_ok=True)
        Path(node["root"]).mkdir(parents=True, exist_ok=True)
        stop.unlink(missing_ok=True)
        ready.unlink(missing_ok=True)
        role = node["role"]
        namespace = node["namespace"]
        binary = Path(config["binary"])
        if not binary.is_file():
            raise FileNotFoundError(binary)
        unused = namespace not in RESTORE_OPENS
        # The owner writes its received requests at shutdown.
        events = {"TIDEHUNTER_OWNER_EVENTS": "1"} if unused else {}
        if local:
            stream = log.open("ab")
            proc = subprocess.Popen([str(binary), "--experimental-storage-node", str(launch)],
                                    stdout=stream, stderr=subprocess.STDOUT,
                                    env=_owner_env(config) | events, start_new_session=True)
            stream.close()
            state_entries.append({"namespace": namespace, "role": role, "launch": str(launch),
                                  "ready": str(ready), "stop": str(stop), "log": str(log),
                                  "root": node["root"], "pid": proc.pid, "unit": None,
                                  "local": True, "unused": unused})
        else:
            unit = cc.unit_name(config, case_id, role)
            cpus = config["fleet"]["server_cpus"]
            memory = max(256, config["fleet"]["server_memory_mib"] // max(1, len(nodes)))
            argv = cc.systemd_argv(config, case_id, role, cpus, memory, seconds,
                                   [str(binary), "--experimental-storage-node", str(launch)],
                                   setenv=events)
            subprocess.run(argv, check=True, capture_output=True, text=True, timeout=30)
            state_entries.append({"namespace": namespace, "role": role, "launch": str(launch),
                                  "ready": str(ready), "stop": str(stop), "log": str(log),
                                  "root": node["root"], "pid": None, "unit": unit,
                                  "local": False, "unused": unused})
    _write_json(_owner_state_file(workspace, host_index), {"case_id": case_id,
                "host_index": host_index, "entries": state_entries})
    deadline = time.monotonic() + OWNER_READY_SECONDS
    while time.monotonic() < deadline:
        missing = [entry["namespace"] for entry in state_entries
                   if not Path(entry["ready"]).is_file()]
        if not missing:
            break
        for entry in state_entries:
            if entry["local"]:
                try:
                    os.kill(entry["pid"], 0)
                except ProcessLookupError as exc:
                    raise RuntimeError(f"owner {entry['namespace']} exited before ready") from exc
            else:
                status = _unit_status(cc, entry["unit"])
                if status.get("SubState") == "exited" or status.get("ActiveState") in ("failed", "inactive"):
                    raise RuntimeError(f"owner {entry['namespace']} unit exited before ready: {status}")
        time.sleep(0.2)
    else:
        raise RuntimeError("owners not ready: " + ",".join(missing))
    for entry in state_entries:
        if entry["unused"]:
            entry["ready_state"] = _root_state(entry["root"])
    result = []
    for entry in state_entries:
        pid = entry["pid"]
        if not entry["local"]:
            status = _unit_status(cc, entry["unit"])
            pid = int(status.get("MainPID") or 0)
            entry["pid"] = pid
        result.append({"namespace": entry["namespace"], "role": entry["role"],
                       "unit": entry["unit"], "pid": pid, "ready": entry["ready"],
                       "root": entry["root"]})
    _write_json(_owner_state_file(workspace, host_index), {"case_id": case_id,
                "host_index": host_index, "entries": state_entries})
    return {"host_index": host_index, "owners": result}


def _stop_owner_entries(config, request, workspace):
    cc = __import__("cloud_controller")
    case_id = request["case_id"]
    host_index = int(request["host_index"])
    state_path = _owner_state_file(workspace, host_index)
    if not state_path.is_file():
        return {"host_index": host_index, "stopped": [], "already_stopped": True}
    state = json.loads(state_path.read_text())
    entries = state.get("entries", [])
    for entry in entries:
        try:
            Path(entry["stop"]).touch(exist_ok=True)
        except OSError:
            pass
    deadline = time.monotonic() + OWNER_STOP_GRACE_SECONDS
    stopped = []
    for entry in entries:
        pid = entry.get("pid")
        if entry.get("local"):
            alive = True
            while time.monotonic() < deadline:
                try:
                    waited, _ = os.waitpid(pid, os.WNOHANG)
                    if waited == pid:
                        alive = False
                        break
                except ChildProcessError:
                    try:
                        os.kill(pid, 0)
                    except (ProcessLookupError, PermissionError):
                        alive = False
                        break
                time.sleep(0.05)
            if alive:
                try:
                    os.killpg(pid, signal.SIGTERM)
                except (ProcessLookupError, PermissionError):
                    try:
                        os.kill(pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
                time.sleep(1)
                if alive:
                    try:
                        os.killpg(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            stopped.append({"namespace": entry["namespace"], "pid": pid, "method": "local"})
        else:
            unit = entry["unit"]
            status = _unit_status(cc, unit)
            stop_deadline = time.monotonic() + 20
            while (time.monotonic() < stop_deadline
                   and status.get("LoadState") != "not-found"
                   and status.get("MainPID") not in (None, "0")):
                time.sleep(0.2)
                status = _unit_status(cc, unit)
            if status.get("LoadState") != "not-found":
                try:
                    cc.command(["systemctl", "stop", unit], timeout=45)
                except Exception:
                    pass
                after = _unit_status(cc, unit)
                if after.get("LoadState") != "not-found" and (
                        after.get("ActiveState") not in ("inactive", "failed")
                        or after.get("MainPID") != "0"):
                    raise RuntimeError(f"owner unit did not stop: {unit} {after}")
            stopped.append({"namespace": entry["namespace"], "unit": unit,
                            "method": "systemd"})
    unused = [_unused_owner_use(entry) for entry in entries if entry.get("unused")]
    state_path.unlink(missing_ok=True)
    return {"host_index": host_index, "stopped": stopped, "unused": unused}


def _sample_owners(config, request, workspace):
    cc = __import__("cloud_controller")
    host_index = int(request["host_index"])
    state_path = _owner_state_file(workspace, host_index)
    result = {"host_index": host_index, "meminfo": _meminfo(), "owners": [],
              "filesystem": {}, "net_bytes": _net_bytes(),
              "fabric": fabric_counters.sample()}
    try:
        usage = shutil.disk_usage(config["fleet"]["data_root"])
        result["filesystem"] = {"total_bytes": usage.total, "used_bytes": usage.used,
                                "free_bytes": usage.free}
    except OSError:
        pass
    if not state_path.is_file():
        return result
    state = json.loads(state_path.read_text())
    roots = []
    for entry in state.get("entries", []):
        pid = entry.get("pid")
        if entry.get("local"):
            proc = _proc_sample(pid) if pid else None
        else:
            status = _unit_status(cc, entry["unit"])
            main = int(status.get("MainPID") or 0)
            proc = _proc_sample(main) if main > 0 else None
            if proc is not None:
                proc["unit"] = entry["unit"]
        roots.append(entry["root"])
        if entry.get("local"):
            ticks = (proc or {}).get("cpu_ticks")
            usage = None if ticks is None else ticks * (10**9 // os.sysconf("SC_CLK_TCK"))
        else:
            text = str(status.get("CPUUsageNSec"))
            usage = int(text) if text.isdigit() else None
        result["owners"].append({"namespace": entry["namespace"], "role": entry["role"],
                                "pid": (proc or {}).get("pid"), "process": proc,
                                "cpu_usage_nsec": usage})
    disk = _du_bytes(roots)
    for owner, root in zip(result["owners"], roots):
        owner["disk_bytes"] = disk.get(str(root), 0)
    result["owner_disk_total_bytes"] = sum(owner["disk_bytes"] for owner in result["owners"])
    return result


def _kernel_logs():
    import kernel_logs
    return kernel_logs.document()


def guest_operation(config, request, clients):
    """Guest-side W2/W2N actions, dispatched before generic cloud_controller actions."""
    if not isinstance(request, dict) or config.get("spec", {}).get("selection") not in SELECTIONS:
        raise ValueError("sui restore guest action requires admitted selection")
    action = request.get("action")
    if not isinstance(action, str) or not action.startswith("sui_restore_"):
        raise ValueError("not a sui restore guest action")
    case_id = request.get("case_id")
    if not isinstance(case_id, str):
        raise ValueError("sui restore request lacks case_id")
    workspace = _case_workspace(config, case_id)
    index = request.get("index")
    if action == "sui_restore_prepare_host":
        target_index = int(request["host_index"])
        if target_index != index:
            raise ValueError("sui restore host index differs from request index")
        if not _local_mode(config):
            _extract_capsule(request["archive_b64"], workspace / "deploy", workspace)
        return {"host_index": target_index,
                "files": int(request.get("file_count", 0))}
    if action == "sui_restore_start_owners":
        if int(request["host_index"]) != index:
            raise ValueError("sui restore host index differs from request index")
        return _start_owner_entries(config, request, workspace)
    if action == "sui_restore_stop_owners":
        return _stop_owner_entries(config, request, workspace)
    if action == "sui_restore_sample":
        return _sample_owners(config, request, workspace)
    if action == "sui_restore_kernel_logs":
        return _kernel_logs()
    raise ValueError("unsupported sui restore guest action: " + action)


def _parse_restore_output(output_text, began, counters):
    events = []
    for line in output_text.splitlines():
        # The caller also feeds lines live; this helper is used for saved logs.
        event = _parse_restore_line(line, time.monotonic() - began)
        if event is not None:
            events.append(event)
    return events


def _apply_event(event, state):
    name = event["name"]
    tokens = event.get("tokens", {})
    if name == "PHASE_READER:ref_download_done":
        state["ref_download_files"] = _int_token(tokens, "files", state.get("ref_download_files"))
        state["ref_download_bytes"] = _int_token(tokens, "compressed_bytes", state.get("ref_download_bytes"))
        state["ref_download_done"] = True
    elif name == "PHASE_READER:checksum_done":
        state["checksum_parts"] = _int_token(tokens, "parts", state.get("checksum_parts"))
        state["checksum_done"] = True
    elif name == "OBJECT_PARTITION_DONE":
        for key in ("objects", "compressed_bytes", "partitions"):
            val = _int_token(tokens, key)
            if val is not None:
                state[key] = max(state.get(key, 0), val)
    elif name == "PHASE_READER:objects_inserted":
        for key in ("objects", "compressed_bytes", "partitions"):
            val = _int_token(tokens, key)
            if val is not None:
                state[key] = val
        state["objects_inserted"] = True
    elif name == "PHASE_READER:object_ingest_done":
        state["object_ingest_done"] = True
    elif name == "PHASE_READER:accumulation_done":
        state["accumulation_parts"] = _int_token(tokens, "parts", state.get("accumulation_parts"))
        state["accumulation_done"] = True
    elif name == "CHECKPOINT_FETCH":
        state["checkpoint_fetches"] = state.get("checkpoint_fetches", 0) + 1
        cb = _int_token(tokens, "compressed_bytes", 0)
        state["checkpoint_compressed_bytes"] = state.get("checkpoint_compressed_bytes", 0) + cb
    elif name == "PHASE_BACKFILL:start":
        state["backfill_start"] = {k: _int_token(tokens, k) for k in
                                   ("epoch", "start_cp", "end_cp", "checkpoints")}
    elif name == "PHASE_BACKFILL:done":
        state["backfill_done"] = {k: _int_token(tokens, k) for k in
                                  ("epoch", "checkpoints", "txs")}
        state["backfill_complete"] = True
    elif name == "PHASE_MAIN:strict_verify_start":
        state["strict_verify_start"] = True
    elif name == "PHASE_MAIN:strict_verify_done":
        state["strict_verify_done"] = True
    elif name == "PHASE_VERIFY:start":
        state["strict_verify_start"] = True
        state["verify_shards_expected"] = _int_token(tokens, "shards")
        state["verify_threads"] = _int_token(tokens, "threads")
    elif name == "PHASE_VERIFY:progress":
        shard = tokens.get("shard")
        objects = _int_token(tokens, "objects")
        if shard is not None and objects is not None:
            state.setdefault("verify_shards", {})[shard] = objects
            state["verify_objects"] = sum(state["verify_shards"].values())
    elif name == "PHASE_VERIFY:done":
        state["strict_verify_done"] = True
        state["verify_objects"] = _int_token(tokens, "objects", state.get("verify_objects"))
        state["verify_done_elapsed_s"] = tokens.get("elapsed_s")
    elif name == "PHASE_MAIN:control_rebuild_start":
        state["control_rebuild_start"] = True
    elif name == "PHASE_MAIN:control_rebuild_done":
        state["control_rebuild_done"] = True
    elif name == "PHASE_MAIN:shutdown_wait_start":
        state["shutdown_wait_start"] = True
    elif name == "PHASE_MAIN:shutdown_wait_done":
        state["shutdown_wait_done"] = True
    elif name == "strict_verify_banner":
        state["strict_verify_banner"] = True
    elif name == "restore_complete":
        state["restore_banner"] = True
    elif name == "shutdown_background_wait_start":
        state["shutdown_wait_start"] = True
    elif name == "shutdown_background_wait_done":
        state["shutdown_wait_done"] = True


def _native_restore(job):
    return (job.get("selection") == NATIVE_SELECTION
            or job.get("backend") == "native"
            or job.get("native_restore") is True)


def _restore_command(config, job, deploy_root, input_root, restore_root):
    package_root = Path(config["repository_root"]).parent
    native_restore = _native_restore(job)
    binary = package_root / ("runtime/bin/sui-tool-native" if native_restore else "runtime/bin/sui-tool")
    if not binary.is_file():
        raise FileNotFoundError("sealed sui-tool missing: " + str(binary))
    digest = job.get("sui_tool_sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("Sui restore job requires a lowercase sui_tool_sha256")
    if _digest(binary) != digest:
        raise ValueError("sealed sui-tool sha256 differs from the reviewed job")
    epoch = int(job["epoch"])
    network = job.get("network", "mainnet")
    if network not in ("mainnet", "testnet", "devnet", "localnet"):
        raise ValueError("unsupported Sui network")
    argv = [str(binary), "download-formal-snapshot",
            "--epoch", str(epoch),
            "--genesis", str(input_root / job.get("genesis_relpath", "genesis.blob")),
            "--path", str(restore_root),
            "--snapshot-bucket-type", "file",
            "--snapshot-path", str(input_root / job.get("snapshot_relpath", "snapshot")),
            "--network", network,
            "--verify", job.get("verify", "strict"),
            "--num-parallel-downloads", str(int(job.get("num_parallel_downloads", 32))),
            "--num-parallel-chunks", str(int(job.get("num_parallel_chunks", 8))),
            "--metrics-port", str(int(job.get("metrics_port", 19189)))]
    if job.get("num_verify_threads") is not None:
        value = job["num_verify_threads"]
        if type(value) is not int or value <= 0:
            raise ValueError("num_verify_threads must be a positive integer")
        argv += ["--num-verify-threads", str(value)]
    if job.get("num_parallel_ingest") is not None:
        value = job["num_parallel_ingest"]
        if type(value) is not int or value <= 0:
            raise ValueError("num_parallel_ingest must be a positive integer")
        argv += ["--num-parallel-ingest", str(value)]
    # A TH_* variable would override the pinned engine settings of an arm.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SUI_SHARDED_WAL_", "SUI_FORMAL_SNAPSHOT_", "SUI_PROTOCOL_CONFIG",
                                "TH_"))}
    if native_restore:
        env["SUI_SHARDED_WAL_ROOT"] = str(restore_root)
    else:
        if deploy_root is None:
            raise ValueError("distributed Sui restore requires a deploy root")
        env["SUI_SHARDED_WAL_CONFIG"] = str(deploy_root / "config.json")
    env["SUI_FORMAL_SNAPSHOT_INGESTION_URL"] = (
        "file://" + str(input_root / job.get("ingestion_relpath", "checkpoints")))
    if job.get("chain_override"):
        env["SUI_PROTOCOL_CONFIG_CHAIN_OVERRIDE"] = str(job["chain_override"])
    env["RUST_LOG"] = "info"
    runtime_lib = package_root / "runtime/lib"
    if runtime_lib.is_dir():
        env["LD_LIBRARY_PATH"] = str(runtime_lib) + (
            ":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")
    memory_max = job.get("sui_tool_memory_max_mib")
    if memory_max:
        # A scope execs the tool in place, so its PID and process group stay.
        # Past the limit the kernel kills the tool instead of the host stalling.
        argv = ["systemd-run", "--scope", "--quiet", "--collect",
                f"--unit=sui-restore-{os.getpid()}-{time.monotonic_ns()}",
                f"--property=MemoryMax={int(memory_max)}M", "--property=MemorySwapMax=0", "--",
                "prlimit", "--nofile=524288:524288", *argv]
    return binary, argv, env


def _kernel_summary(controller, case_id, hosts):
    rows = {}
    for index in hosts:
        try:
            if index == -1:
                value = _kernel_logs()
            else:
                value = controller.request(index, {"action": "sui_restore_kernel_logs",
                                                   "case_id": case_id},
                                           case=case_id, timeout=30)
            rows[index] = value
        except Exception as exc:
            rows[index] = {"error": type(exc).__name__ + ": " + str(exc)[:300],
                           "counts": {name: 0 for name in KERNEL_BAD_PATTERNS}}
    return rows


def _counts_bad(rows):
    counts = {}
    for row in rows.values():
        for name, value in (row.get("counts") or {}).items():
            counts[name] = counts.get(name, 0) + int(value or 0)
    return counts


def _kernel_has_new_bad(before, after):
    for row_after in after.values():
        text = row_after.get("text", "") if isinstance(row_after, dict) else ""
        for pattern in KERNEL_BAD_PATTERNS:
            # Compare per-host counts when both snapshots exist; exact line
            # matching is unavailable across two tails, so fall back to counts.
            pass
    before_counts = _counts_bad(before)
    after_counts = _counts_bad(after)
    return {name: after_counts.get(name, 0) - before_counts.get(name, 0)
            for name in set(before_counts) | set(after_counts)
            if after_counts.get(name, 0) > before_counts.get(name, 0)}


def _campaign_stop_requested(controller):
    root = getattr(controller, "root", None)
    return root is not None and (Path(root) / "campaign-stop").is_file()


def _between_phase_sample(controller, case_id, owner_hosts):
    """Network counters of every host, owner CPU, and this host's child CPU.

    Read before the restore starts and after it ends. The restore tool is this
    process's child, so its CPU time is in the children's usage once it is
    reaped (the sampler's short `du` runs are in it too).
    """
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    owners = []
    for host_index in range(owner_hosts):
        try:
            sample = controller.request(
                host_index, {"action": "sui_restore_sample", "case_id": case_id,
                             "host_index": host_index}, case=case_id, timeout=90)
            owners.append({"host_index": host_index, "fabric": sample.get("fabric"),
                           "owners": [{key: row.get(key) for key in
                                       ("namespace", "role", "cpu_usage_nsec")}
                                      for row in sample.get("owners", [])]})
        except Exception as exc:
            owners.append({"host_index": host_index, "error": repr(exc)[:256]})
    return {"children_cpu_seconds": usage.ru_utime + usage.ru_stime,
            "coordinator_fabric": fabric_counters.sample(), "owners": owners}


def _between_phase_sample(controller, case_id, owner_hosts):
    """Network counters of every host, owner CPU, and this host's child CPU.

    Read before the restore starts and after it ends. The restore tool is this
    process's child, so its CPU time is in the children's usage once it is
    reaped (the sampler's short `du` runs are in it too).
    """
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    owners = []
    for host_index in range(owner_hosts):
        try:
            sample = controller.request(
                host_index, {"action": "sui_restore_sample", "case_id": case_id,
                             "host_index": host_index}, case=case_id, timeout=90)
            owners.append({"host_index": host_index, "fabric": sample.get("fabric"),
                           "owners": [{key: row.get(key) for key in
                                       ("namespace", "role", "cpu_usage_nsec")}
                                      for row in sample.get("owners", [])]})
        except Exception as exc:
            owners.append({"host_index": host_index, "error": repr(exc)[:256]})
    return {"children_cpu_seconds": usage.ru_utime + usage.ru_stime,
            "coordinator_fabric": fabric_counters.sample(), "owners": owners}


def _start_stop_watcher(controller, stop_event):
    """Stop the running restore/copy when the operator's stop marker appears."""
    def watch():
        while not stop_event.is_set():
            if _campaign_stop_requested(controller):
                stop_event.set()
                return
            stop_event.wait(0.5)
    thread = threading.Thread(target=watch, name="sui-restore-stop-watcher", daemon=True)
    thread.start()
    return thread


def _export_case_progress(controller, case_id, samples, phase_events):
    """Persist the latest partial case telemetry without failing the case."""
    root = getattr(controller, "root", None)
    if root is not None:
        directory = Path(root) / "cases" / case_id
        directory.mkdir(parents=True, exist_ok=True)
        for name, value in (("time-series.json", samples),
                            ("phase-events.json", phase_events)):
            path = directory / name
            temporary = path.with_suffix(path.suffix + ".tmp")
            temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
            os.replace(temporary, path)
    persist = getattr(controller, "persist", None)
    if persist is None:
        return
    base = "cases/" + case_id
    persist(base + "/time-series.json", samples)
    persist(base + "/phase-events.json", phase_events)


MEMORY_STAT_NAMES = (
    "index_flat_bytes",
    "index_blob_bytes",
    "index_flat_entries",
    "data_map_entries",
    "data_map_key_bytes",
    "data_map_bytes",
    "index_resident_bytes",
    "bloom_bytes",
    "value_cache_bytes",
    "index_loaded_cells",
    "index_loaded_clean_cells",
    "index_dirty_loaded_cells",
    "index_dirty_unloaded_cells",
    "index_dirty_cells",
    "index_empty_cells",
    "index_unloaded_cells",
    "index_loaded_bytes",
    "index_dirty_bytes",
    "entry_state_empty",
    "entry_state_unloaded",
    "entry_state_loaded",
    "entry_state_dirty_unloaded",
    "entry_state_dirty_loaded",
    "entry_state_bytes_empty",
    "entry_state_bytes_unloaded",
    "entry_state_bytes_loaded",
    "entry_state_bytes_dirty_unloaded",
    "entry_state_bytes_dirty_loaded",
)
ALLOCATOR_STAT_NAMES = (
    "allocator_arena_bytes",
    "allocator_in_use_bytes",
    "allocator_free_bytes",
    "allocator_mmap_bytes",
)
ENTRY_STATE_GAUGE_NAMES = ("entry_state", "entry_state_bytes")
ENGINE_GAUGE_NAMES = (
    frozenset(MEMORY_STAT_NAMES)
    | frozenset(ENTRY_STATE_GAUGE_NAMES)
    | {"flat_index_bytes", "loaded_key_bytes", "dirty_keys", "value_cache_size"}
)


def _parse_engine_memory(text):
    """Parse the engine's per-keyspace memory gauges from the same scrape.

    The engine registers these families on the database registry; the adapter
    also publishes the aggregate per database through `tidehunter_adapter`.
    Both forms are recorded when present. `process_allocator_bytes` is
    process-global, not per database, and is keyed by `kind`.
    """
    labels_pattern = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:\\.|[^"\\])*)"')
    gauges, allocator = {}, {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name_part, _, rest = line.rpartition(" ")
        if not name_part or not rest:
            continue
        base = name_part.split("{", 1)[0]
        if base not in ENGINE_GAUGE_NAMES and base != "process_allocator_bytes":
            continue
        try:
            value = float(rest)
        except ValueError:
            continue
        if not math.isfinite(value):
            continue
        if base == "process_allocator_bytes":
            labels = dict(labels_pattern.findall(name_part))
            kind = labels.get("kind")
            if kind:
                allocator[f"allocator_{kind}_bytes"] = value
        elif base in ENTRY_STATE_GAUGE_NAMES:
            labels = dict(labels_pattern.findall(name_part))
            state = labels.get("state")
            if state:
                key = f"{base}_{state}"
                gauges[key] = gauges.get(key, 0.0) + value
        else:
            gauges[base] = gauges.get(base, 0.0) + value
    if not gauges and not allocator:
        return None
    return {"gauges": gauges, "process_allocator": allocator}


def _memory_summary(adapter):
    """Index-memory components and one process-allocator copy from a scrape.

    Index totals sum over database namespaces (per database metrics). The
    process allocator is the same glibc process state under every namespace,
    so it is taken once instead of summed.
    """
    if not isinstance(adapter, dict):
        return None
    totals = adapter.get("totals") or {}
    index = {name: totals[name] for name in MEMORY_STAT_NAMES if name in totals}
    allocator = {}
    for row in (adapter.get("namespaces") or {}).values():
        if not isinstance(row, dict):
            continue
        for name in ALLOCATOR_STAT_NAMES:
            value = row.get(name)
            if isinstance(value, (int, float)) and math.isfinite(value):
                allocator[name] = max(allocator.get(name, value), value)
    engine = adapter.get("engine_memory") or {}
    for name, value in (engine.get("process_allocator") or {}).items():
        allocator.setdefault(name, value)
    return {
        "index": index,
        "process_allocator": allocator,
        "engine_memory": engine.get("gauges") or {},
    }


def _parse_adapter_metrics(text):
    """Parse tidehunter_adapter Prometheus gauges into totals and namespaces."""
    labels_pattern = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:\\.|[^"\\])*)"')
    totals, namespaces = {}, {}
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("tidehunter_adapter{"):
            continue
        match = re.match(r"^tidehunter_adapter\{([^}]*)\}\s+(\S+)", line)
        if match is None:
            continue
        labels = dict(labels_pattern.findall(match.group(1)))
        stat = labels.get("stat")
        if not stat:
            continue
        raw = match.group(2)
        if re.fullmatch(r"-?\d+", raw):
            value = int(raw)
        else:
            try:
                value = float(raw)
            except ValueError:
                continue
            if not math.isfinite(value):
                continue
        if stat in ALLOCATOR_STAT_NAMES:
            # Process-global glibc state is repeated under every database
            # namespace; keep one copy instead of summing it N times.
            totals[stat] = max(totals.get(stat, value), value)
        else:
            totals[stat] = totals.get(stat, 0) + value
        namespace = labels.get("namespace")
        if namespace:
            namespaces.setdefault(namespace, {})[stat] = value
    if not totals:
        return None
    return {"totals": totals, "namespaces": namespaces}


def _fetch_metrics(port, timeout):
    """The local Sui tool `/metrics` page, or None when it is not served."""
    try:
        connection = http.client.HTTPConnection("127.0.0.1", int(port), timeout=timeout)
        try:
            connection.request("GET", "/metrics")
            response = connection.getresponse()
            if response.status != 200:
                return None
            return response.read(8 * 1024 * 1024)
        finally:
            connection.close()
    except (OSError, ValueError, http.client.HTTPException):
        return None


# sui-tool dumps jemalloc heap profiles when SUI_TOOL_HEAP_DIR is set.
HEAP_DIAGNOSTIC_ENV = {
    # rocksdb links jemalloc unprefixed, so the variable has no `_RJEM_` prefix.
    "MALLOC_CONF": "prof:true,prof_active:true,lg_prof_sample:21",
    "TH_MEMORY_GAUGE_INTERVAL_SECS": "10",
}
HEAP_SCRAPE_SECONDS = 10
HEAP_STATS_EVERY = 6


class _HeapDiagnostics:
    """Upload heap dumps, allocator statistics and `/metrics` while sui-tool runs.

    The run can end at the memory limit, so each file goes to the bucket as soon
    as it exists. An upload failure is recorded and never ends the case."""

    def __init__(self, controller, case_id, directory, metrics_port, phase_state, api_module):
        self.controller = controller
        self.prefix = controller.config["prefix"] + "/results/heap/" + case_id + "/"
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.metrics_port = metrics_port
        self.phase_state = phase_state
        self.api = api_module
        self.uploaded = set()
        self.dumps = queue.Queue()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def env(self):
        return {"SUI_TOOL_HEAP_DIR": str(self.directory), **HEAP_DIAGNOSTIC_ENV}

    def line(self, line):
        if line.startswith("HEAP_DUMP "):
            self.dumps.put(Path(line[len("HEAP_DUMP "):].strip()))

    def close(self):
        self.dumps.put(None)
        self.thread.join(timeout=600)
        for path in sorted(self.directory.iterdir()):
            self._upload(path)

    def _loop(self):
        tick = 0
        next_tick = time.monotonic()
        while True:
            try:
                dump = self.dumps.get(timeout=max(0.0, next_tick - time.monotonic()))
            except queue.Empty:
                self._tick(tick)
                tick += 1
                next_tick = time.monotonic() + HEAP_SCRAPE_SECONDS
                continue
            if dump is None:
                return
            for path in sorted(dump.parent.glob(dump.stem + ".*")):
                self._upload(path)

    def _tick(self, tick):
        try:
            body = _fetch_metrics(self.metrics_port, ADAPTER_METRICS_TIMEOUT_SECONDS)
            if body is not None:
                path = self.directory / f"metrics-{tick:05d}.txt.gz"
                path.write_bytes(gzip.compress(body, compresslevel=1))
                self._upload(path)
            if tick % HEAP_STATS_EVERY == 0:
                for name in ("stats", "snapshot"):
                    source = self.directory / (name + ".tsv")
                    if source.is_file():
                        path = self.directory / f"{name}-{tick:05d}.tsv"
                        shutil.copyfile(source, path)
                        self._upload(path)
        except OSError as error:
            self.phase_state["heap_upload_error"] = repr(error)[:256]

    def _upload(self, path):
        if path.name in self.uploaded or not path.is_file():
            return
        try:
            self.api.upload_object(self.controller.clients, self.controller.config,
                                   self.prefix + path.name, path)
        except Exception as error:
            self.phase_state["heap_upload_error"] = repr(error)[:256]
            return
        self.uploaded.add(path.name)


def _scrape_adapter_metrics(port, *, timeout=ADAPTER_METRICS_TIMEOUT_SECONDS):
    """Read the local Sui tool Prometheus endpoint once; missing means unavailable."""
    body = _fetch_metrics(port, timeout)
    if body is None:
        return None
    try:
        text = body.decode("utf-8")
    except UnicodeError:
        return None
    parsed = _parse_adapter_metrics(text)
    engine_memory = _parse_engine_memory(text)
    if parsed is None and engine_memory is not None:
        parsed = {"totals": {}, "namespaces": {}}
    if parsed is not None:
        if engine_memory is not None:
            parsed["engine_memory"] = engine_memory
        parsed["collected_utc"] = _utc()
    return parsed


def _verify_progress_event(event, state, now):
    """Track strict verification progress and elapsed wall time from events."""
    name = event.get("name")
    tokens = event.get("tokens") or {}
    if name in ("PHASE_MAIN:strict_verify_start", "PHASE_VERIFY:start"):
        if state.get("started") is None:
            state["started"] = now
        if name == "PHASE_VERIFY:start":
            state["shards_expected"] = _int_token(
                tokens, "shards", state.get("shards_expected"))
            state["threads"] = _int_token(tokens, "threads", state.get("threads"))
    elif name == "PHASE_VERIFY:progress":
        shard = tokens.get("shard")
        objects = _int_token(tokens, "objects")
        if shard is not None and objects is not None and objects >= 0:
            state.setdefault("shards", {})[str(shard)] = objects
            state["objects"] = sum(state["shards"].values())
    elif name == "PHASE_VERIFY:done":
        objects = _int_token(tokens, "objects")
        if objects is not None and objects >= 0:
            state["objects"] = objects
        state["done"] = True
        state["done_elapsed_s"] = tokens.get("elapsed_s")
    elif name == "PHASE_MAIN:strict_verify_done":
        state["done"] = True
    if state.get("started") is not None:
        elapsed = max(0.0, now - state["started"])
        objects = state.get("objects", 0)
        rate = objects / elapsed if elapsed > 0 else None
        state["elapsed_s"] = round(elapsed, 3)
        state["rate_objects_per_s"] = round(rate, 3) if rate is not None else None
    return state


def _strict_verify_snapshot(state, expected_objects, now):
    """Project strict verification from measured progress and decide the guard."""
    started = state.get("started")
    threshold = STRICT_VERIFY_GUARD_SECONDS
    limit = STRICT_VERIFY_PROJECTED_LIMIT_SECONDS
    if started is None:
        return {"triggered": False, "reason": None, "elapsed_s": None,
                "objects": state.get("objects", 0), "rate_objects_per_s": None,
                "projected_seconds": None, "threshold_seconds": threshold,
                "projected_limit_seconds": limit}
    elapsed = max(0.0, now - started)
    objects = state.get("objects", 0)
    rate = objects / elapsed if elapsed > 0 else None
    projected = (expected_objects / rate
                 if expected_objects and rate and rate > 0 else None)
    state["elapsed_s"] = round(elapsed, 3)
    state["rate_objects_per_s"] = round(rate, 3) if rate is not None else None
    state["projected_seconds"] = round(projected, 3) if projected is not None else None
    triggered = False
    reason = None
    if not state.get("done") and elapsed >= threshold and expected_objects:
        if rate is None or rate <= 0:
            triggered = True
            reason = (
                f"strict verification made no measurable progress after "
                f"{threshold / 60:g} min")
        elif projected > limit:
            triggered = True
            reason = (
                f"projected strict verification {projected:.0f}s exceeds {limit}s "
                f"at {rate:.0f} objects/s")
    return {"triggered": triggered, "reason": reason,
            "elapsed_s": state["elapsed_s"], "objects": objects,
            "rate_objects_per_s": state["rate_objects_per_s"],
            "projected_seconds": state["projected_seconds"],
            "threshold_seconds": threshold, "projected_limit_seconds": limit}


class _RestoreMonitor:
    def __init__(self, controller, job, workspace, restore_root, input_root,
                 phase_state, stop_event, watchdog_event, watchdog_reason,
                 sample_interval, reserve_bytes, *, events=None, export_progress=None):
        self.controller = controller
        self.job = job
        self.workspace = workspace
        self.restore_root = restore_root
        self.input_root = input_root
        self.phase_state = phase_state
        self.stop_event = stop_event
        self.watchdog_event = watchdog_event
        self.watchdog_reason = watchdog_reason
        self.sample_interval = sample_interval
        self.reserve_bytes = reserve_bytes
        self.samples = []
        self.lock = threading.Lock()
        self.thread = None
        self.sui_pid = None
        self.previous_cpu = {}
        self.previous_time = None
        self.events = events if events is not None else []
        self.export_progress = export_progress
        self.adapter_metrics = None
        self.owner_telemetry_errors = {
            str(index): 0
            for index in range(len(controller.config.get("fleet", {}).get("nodes", [])))}

    def start(self):
        self.thread = threading.Thread(target=self._loop, name="sui-restore-sampler", daemon=True)
        self.thread.start()

    def stop(self):
        if self.thread is not None:
            self.thread.join(timeout=self.sample_interval + 10)

    def sample(self):
        now = time.monotonic()
        elapsed = now - self.started if hasattr(self, "started") else 0.0
        mem = _meminfo()
        proc = _proc_sample(self.sui_pid) if self.sui_pid else None
        adapter = None
        if self.sui_pid:
            adapter = _scrape_adapter_metrics(self.job.get("metrics_port", 19189))
            if adapter is not None:
                self.adapter_metrics = adapter
        cpu = {}
        if proc and proc.get("cpu_ticks") is not None and self.previous_time is not None and now > self.previous_time:
            prev = self.previous_cpu.get("sui_tool")
            if prev is not None:
                cpu["sui_tool"] = round((proc["cpu_ticks"] - prev) / os.sysconf("SC_CLK_TCK")
                                        / (now - self.previous_time) * 100.0, 2)
            self.previous_cpu["sui_tool"] = proc["cpu_ticks"]
        owners = {}
        for index in range(len(self.controller.config["fleet"]["nodes"])):
            try:
                owners[index] = self.controller.request(
                    index, {"action": "sui_restore_sample", "case_id": self.job["case_id"],
                            "host_index": index},
                    case=self.job["case_id"], timeout=30)
            except Exception as exc:
                key = str(index)
                self.owner_telemetry_errors[key] = self.owner_telemetry_errors.get(key, 0) + 1
                owners[index] = {"error": type(exc).__name__ + ": " + str(exc)[:256]}
        disk = _du_bytes([self.restore_root, self.input_root])
        try:
            usage = shutil.disk_usage(self.workspace)
            fs = {"total_bytes": usage.total, "used_bytes": usage.used, "free_bytes": usage.free}
        except OSError:
            fs = {}
        owner_cpu = {}
        hz = os.sysconf("SC_CLK_TCK")
        dt = (now - self.previous_time) if self.previous_time is not None else None
        for index, owner in owners.items():
            if not isinstance(owner, dict):
                continue
            for proc_row in owner.get("owners", []):
                p = proc_row.get("process") or {}
                ticks = p.get("cpu_ticks")
                key = (index, proc_row.get("namespace"))
                if ticks is not None and dt and dt > 0:
                    prev = self.previous_cpu.get(key)
                    if prev is not None:
                        owner_cpu[f"{index}:{proc_row.get('namespace')}"] = round(
                            (ticks - prev) / hz / dt * 100.0, 2)
                    self.previous_cpu[key] = ticks
                elif ticks is not None:
                    self.previous_cpu[key] = ticks
        entry = {"utc": _utc(), "elapsed_s": round(elapsed, 3),
                 "phase": self.phase_state.get("phase", "setup"),
                 "phase_seconds": self.phase_state.get("phase_seconds"),
                 "verify_objects": self.phase_state.get("verify_objects"),
                 "verify_rate_objects_s": self.phase_state.get("verify_rate_objects_s"),
                 "verify_elapsed_s": self.phase_state.get("verify_elapsed_s"),
                 "verify_projected_seconds": self.phase_state.get("verify_projected_seconds"),
                 "strict_verify_guard_triggered":
                     bool(self.phase_state.get("strict_verify_guard_triggered", False)),
                 "sui_tool": proc, "sui_tool_cpu_pct": cpu.get("sui_tool"),
                 "owner_cpu_pct": owner_cpu,
                 "coordinator_meminfo": mem, "coordinator_disk": disk,
                 "coordinator_filesystem": fs,
                 "input_files": self.phase_state.get("input_files"),
                 "input_bytes": self.phase_state.get("input_bytes"),
                 "objects_inserted": self.phase_state.get("objects", 0),
                 "compressed_object_bytes": self.phase_state.get("compressed_bytes", 0),
                 "partitions_done": self.phase_state.get("partitions", 0),
                 "checkpoint_fetches": self.phase_state.get("checkpoint_fetches", 0),
                 "net_bytes": _net_bytes(),
                 "owners": {str(k): v for k, v in owners.items()}}
        if adapter is not None:
            entry["adapter_metrics"] = adapter["totals"]
            memory = _memory_summary(adapter)
            if memory is not None:
                entry["memory"] = memory
            entry["iterator_metrics"] = {
                name: value for name, value in sorted(adapter["totals"].items())
                if name.startswith("iterator_")}
        previous_sample = self.samples[-1] if self.samples else None
        if previous_sample and dt and dt > 0:
            owner_rates = {}
            for index, owner in owners.items():
                if isinstance(owner, dict) and isinstance(previous_sample.get("owners", {}).get(str(index)), dict):
                    before = previous_sample["owners"][str(index)].get("owner_disk_total_bytes")
                    after = owner.get("owner_disk_total_bytes")
                    if isinstance(before, int) and isinstance(after, int) and after >= before:
                        owner_rates[str(index)] = round((after - before) / dt / 1_000_000, 3)
            entry["owner_disk_mb_s"] = owner_rates
            prev_disk = previous_sample.get("coordinator_disk") or {}
            cur_disk = disk or {}
            prev_root = prev_disk.get(str(self.restore_root))
            cur_root = cur_disk.get(str(self.restore_root))
            if isinstance(prev_root, int) and isinstance(cur_root, int) and cur_root >= prev_root:
                entry["coordinator_restore_mb_s"] = round((cur_root - prev_root) / dt / 1_000_000, 3)
        with self.lock:
            self.samples.append(entry)
        if self.export_progress is not None:
            try:
                self.export_progress(list(self.samples), list(self.events))
            except Exception as exc:
                self.phase_state["telemetry_export_error"] = (
                    type(exc).__name__ + ": " + str(exc)[:256])
        # Memory watchdog: stop cleanly before any host reaches 8 GiB free.
        total = mem.get("MemTotal", 0)
        available = mem.get("MemAvailable", total)
        if total and available < self.reserve_bytes:
            self._trigger("coordinator MemAvailable below 8 GiB")
        if proc and proc.get("rss_bytes") and total and proc["rss_bytes"] > total - self.reserve_bytes:
            self._trigger("coordinator sui-tool RSS exceeds MemTotal minus 8 GiB")
        for index, owner in owners.items():
            if not isinstance(owner, dict):
                continue
            omem = owner.get("meminfo") or {}
            ototal = omem.get("MemTotal", 0)
            oavail = omem.get("MemAvailable", ototal)
            if ototal and oavail < self.reserve_bytes:
                self._trigger(f"owner host {index} MemAvailable below 8 GiB")
        if proc:
            self.previous_time = now
        delta_now = now
        self.previous_time = delta_now

    def _trigger(self, reason):
        with self.lock:
            if not self.watchdog_event.is_set():
                self.watchdog_reason.append(reason)
                self.watchdog_event.set()

    def _loop(self):
        self.started = time.monotonic()
        try:
            self.sample()
        except Exception:
            pass
        while not self.stop_event.wait(self.sample_interval):
            try:
                self.sample()
            except Exception:
                continue


def _oom_killed(pid, kernel_log):
    """True when the kernel's memory controller killed this process."""
    return any(f"Killed process {pid} " in line and "emory" in line
               for line in kernel_log.splitlines())


def _run_restore_process(controller, job, workspace, deploy_root, input_root,
                        restore_root, phase_state, stop_event, watchdog_event,
                        watchdog_reason, receipt, deadline, monitor, *, events=None,
                        api_module=None):
    binary, argv, env = _restore_command(controller.config, job, deploy_root,
                                         input_root, restore_root)
    heap = None
    if job.get("heap_diagnostics"):
        heap = _HeapDiagnostics(controller, job["case_id"], workspace / "heap",
                                job.get("metrics_port", 19189), phase_state, api_module)
        env.update(heap.env())
    receipt["effective_environment"] = matched_settings.capture_environment(env)
    log_path = workspace / "logs" / "sui-tool.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    began = time.monotonic()
    phase_state["phase"] = "restore"
    phase_state["phase_seconds"] = 0
    events = events if events is not None else []
    counters = {}
    verify_state = {}
    verify_guard = None
    throughput_triggered = False
    throughput_stop_time = None
    expected_objects = int(job.get("expected_objects") or 0)
    adapter_snapshots = {}

    def _capture_adapter(event_name):
        snapshot = _scrape_adapter_metrics(job.get("metrics_port", 19189))
        if snapshot is not None:
            snapshot["event"] = event_name
            adapter_snapshots[event_name] = snapshot
        return snapshot
    with log_path.open("wb") as log:
        process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   env=env, cwd=workspace, start_new_session=True)
        monitor.sui_pid = process.pid
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        buffer = b""
        timed_out = False
        watchdog_triggered = False
        try:
            while True:
                now = time.monotonic()
                snapshot = _strict_verify_snapshot(verify_state, expected_objects, now)
                if snapshot["triggered"] and not throughput_triggered:
                    throughput_triggered = True
                    throughput_stop_time = now
                    verify_guard = dict(snapshot)
                    try:
                        os.killpg(process.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
                if verify_state.get("started") is not None:
                    phase_state.update(
                        verify_objects=snapshot["objects"],
                        verify_rate_objects_s=snapshot["rate_objects_per_s"],
                        verify_elapsed_s=snapshot["elapsed_s"],
                        verify_projected_seconds=snapshot["projected_seconds"],
                        strict_verify_guard_triggered=bool(
                            throughput_triggered or snapshot["triggered"]))
                if (throughput_triggered and process.poll() is None
                        and throughput_stop_time is not None
                        and now - throughput_stop_time > 30):
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                if watchdog_event.is_set() and not watchdog_triggered:
                    watchdog_triggered = True
                    try:
                        os.killpg(process.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
                if now >= deadline and process.poll() is None:
                    timed_out = True
                    try:
                        os.killpg(process.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
                if stop_event.is_set() and process.poll() is None:
                    try:
                        os.killpg(process.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass
                events_now = selector.select(0.5)
                if events_now:
                    chunk = process.stdout.read1(65536) if hasattr(process.stdout, "read1") else process.stdout.read(65536)
                    if chunk:
                        log.write(chunk)
                        log.flush()
                        buffer += chunk
                        while b"\n" in buffer:
                            raw, buffer = buffer.split(b"\n", 1)
                            line = raw.decode("utf-8", "replace")
                            if heap is not None:
                                heap.line(line)
                            event = _parse_restore_line(line, time.monotonic() - began)
                            if event is not None:
                                events.append(event)
                                _apply_event(event, counters)
                                _verify_progress_event(event, verify_state, time.monotonic())
                                if event["name"] in ADAPTER_METRICS_EVENTS:
                                    _capture_adapter(event["name"])
                                phase_state.update(counters)
                                phase_state["last_event"] = event["name"]
                    elif process.poll() is not None:
                        break
                    else:
                        time.sleep(0.1)
                elif process.poll() is not None:
                    break
                if process.poll() is not None and not events_now:
                    # Drain any final bytes.
                    continue
            # Drain remaining output after exit.
            remaining = process.stdout.read()
            if remaining:
                log.write(remaining)
                log.flush()
                buffer += remaining
                for raw in buffer.split(b"\n"):
                    line = raw.decode("utf-8", "replace")
                    event = _parse_restore_line(line, time.monotonic() - began)
                    if event is not None:
                        events.append(event)
                        _apply_event(event, counters)
                        _verify_progress_event(event, verify_state, time.monotonic())
                        if event["name"] in ADAPTER_METRICS_EVENTS:
                            _capture_adapter(event["name"])
                        phase_state.update(counters)
            rc = process.wait(timeout=30)
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                    process.wait(timeout=15)
                except Exception:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    try:
                        process.wait(timeout=5)
                    except Exception:
                        pass
            selector.close()
            try:
                process.stdout.close()
            except Exception:
                pass
            time.sleep(0.5)
            if heap is not None:
                heap.close()
    phase_state["phase_seconds"] = round(time.monotonic() - began, 3)
    if (rc == -signal.SIGKILL and job.get("sui_tool_memory_max_mib")
            and not (timed_out or watchdog_triggered or throughput_triggered
                     or stop_event.is_set())):
        kernel_log = subprocess.run(["dmesg"], capture_output=True, text=True, timeout=30).stdout
        if _oom_killed(process.pid, kernel_log):
            receipt["memory_limit_kill_mib"] = job["sui_tool_memory_max_mib"]
    final_snapshot = _strict_verify_snapshot(
        verify_state, expected_objects, time.monotonic())
    final_guard = dict(final_snapshot)
    if throughput_triggered:
        final_guard["triggered"] = True
        final_guard["reason"] = ((verify_guard or {}).get("reason")
                                 or final_guard.get("reason"))
    if verify_state.get("started") is not None:
        phase_state.update(
            verify_objects=final_snapshot["objects"],
            verify_rate_objects_s=final_snapshot["rate_objects_per_s"],
            verify_elapsed_s=final_snapshot["elapsed_s"],
            verify_projected_seconds=final_snapshot["projected_seconds"],
            strict_verify_guard_triggered=bool(final_guard.get("triggered")))
    adapter_metrics = (
        adapter_snapshots.get("PHASE_MAIN:strict_verify_done")
        or adapter_snapshots.get("PHASE_VERIFY:done")
        or getattr(monitor, "adapter_metrics", None))
    receipt["restore"] = {"exit_code": rc, "wall_seconds": phase_state["phase_seconds"],
                          "argv": argv, "events": events, "counters": counters,
                          "phase_summary": _phase_summary(events, counters),
                          "timed_out": timed_out, "watchdog_triggered": watchdog_triggered,
                          "watchdog_reasons": list(watchdog_reason),
                          "max_parallel_downloads": int(job.get("num_parallel_downloads", 32)),
                          "max_parallel_chunks": int(job.get("num_parallel_chunks", 8)),
                          "num_verify_threads": job.get("num_verify_threads"),
                          "num_parallel_ingest": job.get("num_parallel_ingest"),
                          "adapter_metrics": adapter_metrics,
                          "memory": _memory_summary(adapter_metrics),
                          "adapter_metrics_snapshots": adapter_snapshots,
                          "strict_verify": {
                              "started": verify_state.get("started") is not None,
                              "done": bool(verify_state.get("done")),
                              "objects": final_snapshot["objects"],
                              "elapsed_s": final_snapshot["elapsed_s"],
                              "rate_objects_per_s": final_snapshot["rate_objects_per_s"],
                              "projected_seconds": final_snapshot["projected_seconds"],
                              "expected_objects": expected_objects,
                              "shards_expected": verify_state.get("shards_expected"),
                              "shards": dict(verify_state.get("shards", {})),
                              "threads": verify_state.get("threads"),
                              "guard": final_guard}}
    receipt["samples"] = {"interval_seconds": monitor.sample_interval,
                          "count": len(monitor.samples),
                          "path": "time-series.json"}
    return rc, monitor, events, counters


def _owner_host_nodes(nodes, host_index):
    result = []
    namespaces = sorted({node["namespace"] for node in nodes})
    for node in nodes:
        if node.get("partition") != host_index:
            continue
        db_index = namespaces.index(node["namespace"])
        import yaml
        launch = yaml.safe_load(Path(node["launch"]).read_text())
        root = launch.get("host", {}).get("root") or launch.get("node", {}).get("host", {}).get("root")
        if not root:
            raise ValueError("owner launch lacks host.root")
        result.append({"namespace": node["namespace"], "role": f"storage-{db_index}",
                       "launch": node["launch"], "ready": node["ready"],
                       "stop": node["stop"], "root": root,
                       "log": str(Path(node["launch"]).parent / "owner.log")})
    return result


def _job_validate(job):
    if job.get("case_kind") != CASE_KIND or job.get("selection") not in SELECTIONS:
        raise ValueError("not a W2/W2N Sui restore job")
    for field in ("case_id", "input_uri", "databases", "epoch", "network"):
        if field not in job:
            raise ValueError("Sui restore job lacks " + field)
    if "memory_gauge_interval_secs" in job:
        value = job["memory_gauge_interval_secs"]
        if type(value) is not int or value < 0:
            raise ValueError("Sui restore memory_gauge_interval_secs must be a nonnegative integer")
    if _native_restore(job) and job.get("backend") not in (None, "native"):
        raise ValueError("native Sui restore requires the native backend")
    for field in ("num_verify_threads", "num_parallel_ingest"):
        value = job.get(field)
        if type(value) is not int or value <= 0:
            raise ValueError("Sui restore job requires positive " + field)
    digest = job.get("sui_tool_sha256")
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("Sui restore job requires a lowercase sui_tool_sha256")
    return job


def run_case(controller, job, api_module):
    """Run the W2 restore case through the cloud controller harness."""
    _job_validate(job)
    config = controller.config
    if config.get("spec", {}).get("selection") != job["selection"]:
        raise api_module.SafetyError("Sui restore selection differs from admitted fleet")
    native_restore = _native_restore(job)
    case_id = job["case_id"]
    directory = controller.root / "cases" / case_id
    directory.mkdir(parents=True, exist_ok=False)
    workspace = _case_workspace(config, case_id)
    restore_root = workspace / "restore_root"
    deploy_root = workspace / "deploy"
    input_root = workspace / "input"
    if workspace.exists():
        shutil.rmtree(workspace)
    workspace.mkdir(parents=True, exist_ok=False)
    (directory / "owner-logs").mkdir(exist_ok=True)
    started = time.monotonic()
    started_utc = _utc()
    resume = int(job.get("memory_reserve_gib", 8)) * GIB
    epoch = int(job["epoch"])
    protocol = int(job.get("protocol_version", 138))
    fork_max = int(job.get("fork_max_protocol_version", 137))
    receipt = {
        "schema_version": 1, "case_id": case_id, "job": job,
        "status": "failed", "started_utc": started_utc,
        "binary_sha256": config.get("binary_sha256"),
        "sui_tool_sha256": job.get("sui_tool_sha256"),
        "raw_artifacts_validated": False,
        "node_reopen_skipped": protocol > fork_max,
        "node_reopen_skip_reason": (
            f"epoch {epoch} protocol version {protocol} > MAX_PROTOCOL_VERSION {fork_max} "
            "(crates/sui-protocol-config/src/lib.rs:32)"),
        "artifacts_sha256": {},
    }
    phase_state = {"phase": "setup", "input_files": 0, "input_bytes": 0}
    stop_event = threading.Event()
    watchdog_event = threading.Event()
    watchdog_reason = []
    owners_started = False
    sampler = None
    before_kernel = {}
    after_kernel = {}
    failure = None
    restore_monitor = None
    events = []
    counters = {}
    stop_watcher = None
    nodes = []
    deploy_config = None

    def export_case_progress(samples, phase_events):
        _export_case_progress(controller, case_id, samples, phase_events)

    stop_watcher = _start_stop_watcher(controller, stop_event)
    try:
        controller.guard()
        restore_root.mkdir(parents=True, exist_ok=False)
        if native_restore:
            if config.get("fleet", {}).get("nodes"):
                raise ValueError("native Sui restore requires the zero-owner single-host fleet")
            receipt["native_restore"] = True
            deploy_root = None
            deploy_config = None
            nodes = []
        else:
            schema, shape_yamls = _load_schema(job)
            deploy_root, deploy_config, nodes = _prepare_deploy(
                config, job, workspace, restore_root, schema, shape_yamls)
            (directory / "deploy").mkdir(exist_ok=True)
            shutil.copy2(deploy_root / "config.json", directory / "deploy/config.json")
            shutil.copy2(deploy_root / "nodes.json", directory / "deploy/nodes.json")
            receipt["deploy"] = {
                "config_sha256": _digest(deploy_root / "config.json"),
                "nodes_sha256": _digest(deploy_root / "nodes.json"),
                "config_path": "deploy/config.json", "nodes_path": "deploy/nodes.json",
                "databases": sorted(schema), "nodes": len(nodes),
                "launch_sha256": {node["namespace"] + ":" + str(node["partition"]):
                                  _digest(node["launch"]) for node in nodes},
            }
        if hasattr(controller, "remaining"):
            restore_deadline = started + max(60, int(controller.remaining()) - 120)
        else:
            restore_deadline = started + 10800
        before_kernel = _kernel_summary(controller, case_id, [-1, *range(len(config["fleet"]["nodes"]))])
        if not native_restore:
            # Prepare each owner host with its own TLS leaf and launch YAMLs.
            deployment = _deployment_module()
            trusted = deployment.is_trusted(deployment.canonical_transport(job.get("transport", "tcp")))
            for host_index in range(len(config["fleet"]["nodes"])):
                host_nodes = _owner_host_nodes(nodes, host_index)
                archive_b64 = _tar_host_capsule(deploy_root, nodes, host_index, trusted)
                controller.request(host_index, {
                    "action": "sui_restore_prepare_host", "case_id": case_id,
                    "host_index": host_index, "archive_b64": archive_b64,
                    "file_count": len(host_nodes)}, case=case_id, timeout=90)
            # Before the first start: a start that fails or loses its reply may
            # have left owners running, and every host is asked to stop them.
            owners_started = True
            for host_index in range(len(config["fleet"]["nodes"])):
                host_nodes = _owner_host_nodes(nodes, host_index)
                service_seconds = max(60, int(restore_deadline - time.monotonic()) + 60)
                result = controller.request(host_index, {
                    "action": "sui_restore_start_owners", "case_id": case_id,
                    "host_index": host_index, "nodes": host_nodes,
                    "timeout_seconds": service_seconds}, case=case_id, timeout=120)
                receipt.setdefault("owners", []).extend(result["owners"])
        restore_monitor = _RestoreMonitor(
            controller, job, workspace, restore_root, workspace / "input",
            phase_state, stop_event, watchdog_event, watchdog_reason,
            int(job.get("sample_interval_seconds", SAMPLE_INTERVAL_SECONDS)),
            int(job.get("memory_reserve_gib", 8)) * GIB,
            events=events, export_progress=export_case_progress)
        restore_monitor.start()
        phase_state["phase"] = "input_copy"
        input_root, input_count, input_bytes = _copy_input(
            job, workspace, getattr(controller, "clients", {}), phase_state,
            restore_deadline, stop_event)
        receipt["input"] = {"uri": job["input_uri"], "manifest_sha256": job.get("input_manifest_sha256"),
                            "files": input_count, "bytes": input_bytes,
                            "copy_seconds": phase_state.get("input_copy_seconds"),
                            "checkpoints": phase_state.get("checkpoint_validation")}
        mirror_state = input_root / "mirror-state.json"
        if mirror_state.is_file():
            receipt["input"]["mirror_state_sha256"] = _digest(mirror_state)
        owner_hosts = 0 if native_restore else len(config["fleet"]["nodes"])
        receipt["between_phase"] = {
            "before": _between_phase_sample(controller, case_id, owner_hosts)}
        rc, restore_monitor, events, counters = _run_restore_process(
            controller, job, workspace, deploy_root, input_root, restore_root,
            phase_state, stop_event, watchdog_event, watchdog_reason,
            receipt, restore_deadline, restore_monitor, events=events,
            api_module=api_module)
        receipt["between_phase"]["after"] = _between_phase_sample(
            controller, case_id, owner_hosts)
        restore_info = receipt.get("restore") or {}
        restore_ok = (rc == 0 and counters.get("strict_verify_banner")
                      and counters.get("restore_banner")
                      and counters.get("strict_verify_done")
                      and counters.get("object_ingest_done")
                      and counters.get("accumulation_done")
                      and counters.get("backfill_complete")
                      and not restore_info.get("timed_out")
                      and not watchdog_event.is_set())
        if not restore_ok:
            if "memory_limit_kill_mib" in receipt:
                raise RuntimeError("memory limit: the kernel killed sui-tool at MemoryMax "
                                   f"{receipt['memory_limit_kill_mib']} MiB")
            if watchdog_event.is_set():
                raise RuntimeError("memory limit: the guest watchdog stopped sui-tool: "
                                   + "; ".join(watchdog_reason))
            guard = ((restore_info.get("strict_verify") or {}).get("guard") or {})
            if guard.get("triggered"):
                raise RuntimeError(
                    "strict verification throughput guard: " + str(guard.get("reason")))
            raise RuntimeError("sui-tool restore did not complete strict verification")
    except BaseException as exc:
        failure = exc
        receipt["error"] = (type(exc).__name__ + ": " + str(exc))[:MAX_SUMMARY]
    finally:
        stop_event.set()
        if restore_monitor is not None:
            restore_monitor.stop()
        if owners_started:
            stop_results = []
            for host_index in range(len(config["fleet"]["nodes"])):
                try:
                    stop_results.append(controller.request(
                        host_index, {"action": "sui_restore_stop_owners", "case_id": case_id,
                                     "host_index": host_index},
                        case=case_id, timeout=90, export=True))
                except Exception as exc:
                    stop_results.append({"host_index": host_index,
                                         "error": type(exc).__name__ + ": " + str(exc)[:256]})
            receipt["teardown"] = {"owners": stop_results,
                                   "complete": all("error" not in item for item in stop_results)}
        try:
            after_kernel = _kernel_summary(controller, case_id,
                                           [-1, *range(len(config["fleet"]["nodes"]))])
            (directory / "kernel-logs").mkdir(exist_ok=True)
            for index, value in after_kernel.items():
                _write_json(directory / "kernel-logs" / f"host-{index + 2}.json", value)
            new_bad = _kernel_has_new_bad(before_kernel, after_kernel)
            receipt["kernel_logs"] = {
                "before": _counts_bad(before_kernel), "after": _counts_bad(after_kernel),
                "new_bad": new_bad, "hosts": sorted(after_kernel),
                "path": "kernel-logs"}
            if any(new_bad.values()):
                receipt["kernel_errors"] = new_bad
                if failure is None:
                    failure = RuntimeError("new kernel bad-pattern counts during restore: " + str(new_bad))
                    receipt["error"] = str(failure)
        except Exception as exc:
            receipt["kernel_logs"] = {"error": type(exc).__name__ + ": " + str(exc)[:256]}
        try:
            fleet = config.get("fleet") or {}
            tool = (Path(config["repository_root"]).parent / "runtime/bin"
                    / ("sui-tool-native" if native_restore else "sui-tool"))
            _collect_effective_settings(
                job, restore_root, directory, receipt,
                fleet.get("instance_type"),
                fleet.get("client_memory_mib", fleet.get("server_memory_mib")),
                tool if tool.is_file() else None,
                owner_hosts=0 if native_restore else len(config["fleet"]["nodes"]))
        except Exception as exc:
            receipt["effective_settings_error"] = type(exc).__name__ + ": " + str(exc)[:256]
        settings = receipt.get("effective_settings") or {}
        problem = receipt.get("effective_settings_error") or "; ".join(settings.get("errors", []))
        if failure is None and problem:
            failure = RuntimeError("settings evidence incomplete: " + problem)
            receipt["error"] = str(failure)[:MAX_SUMMARY]
        if failure is None:
            receipt["status"] = "completed"
        phase_path = directory / "phase_timing.json"
        _write_json(phase_path, {
            "schema_version": 1, "case_id": case_id, "spans": [{
                "operation": "standalone_case", "host_index": 0,
                "monotonic_start_ns": int(started * 1e9),
                "monotonic_end_ns": time.monotonic_ns(),
                "status": receipt["status"]}]})
        receipt["phase_timing"] = {"path": phase_path.name,
                                   "sha256": _digest(phase_path)}
        receipt["finished_utc"] = _utc()
        receipt["wall_seconds"] = round(time.monotonic() - started, 3)
        if restore_monitor is not None:
            restore_monitor.stop()
            receipt["samples"] = {
                "interval_seconds": restore_monitor.sample_interval,
                "count": len(restore_monitor.samples),
                "path": "time-series.json",
                "owner_telemetry_errors": dict(restore_monitor.owner_telemetry_errors)}
            _write_json(directory / "time-series.json", restore_monitor.samples)
        _write_json(directory / "phase-events.json", events)
        _write_json(directory / "run-summary.json", {
            "counters": counters, "phase_state": {k: v for k, v in phase_state.items()
                                                  if k not in ("phase_state",)},
            "failure": None if failure is None else type(failure).__name__ + ": " + str(failure),
        })
        if (workspace / "logs/sui-tool.log").is_file():
            shutil.copy2(workspace / "logs/sui-tool.log", directory / "sui-tool.log")
            if not native_restore:
                receipt["queue_geometry"] = matched_settings.queue_geometry_evidence(
                    (directory / "sui-tool.log").read_text(errors="replace"))
        try:
            export_case_progress(
                list(restore_monitor.samples) if restore_monitor is not None else [],
                list(events))
        except Exception as exc:
            phase_state["telemetry_export_error"] = type(exc).__name__ + ": " + str(exc)[:256]
        for name in ("config.json", "nodes.json"):
            path = directory / "deploy" / name
            if path.is_file():
                receipt["artifacts_sha256"][f"deploy/{name}"] = _digest(path)
        _write_json(directory / "receipt.json", receipt)
        if stop_watcher is not None:
            stop_watcher.join(timeout=1.0)
        try:
            if workspace.exists() and failure is None:
                # Keep small evidence; restore_root/input/deploy are large and
                # already live on ephemeral local SSD, so leave them for host teardown.
                pass
        except Exception:
            pass
    if stop_watcher is not None:
        stop_watcher.join(timeout=1.0)
    if failure is not None:
        if isinstance(failure, (api_module.SafetyError, api_module.InfrastructureError)):
            raise failure
        raise RuntimeError(receipt.get("error", str(failure))) from failure
    return receipt
