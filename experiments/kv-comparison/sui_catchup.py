"""Catch-up phase of the Sui restore case: a full node executes real checkpoints.

Runs on the coordinator after a successful restore, while the owners are still
up. The node reads the checkpoints of the epoch after the snapshot from local
files (`sync-without-peers`), without peers, and stops at a fixed checkpoint.
The range after the warm-up is cut into equal parts; the same parts are
compared between the distributed and the native arm.

Job field `catch_up`: `warmup_checkpoints`, `ranges`, `range_checkpoints`.
The desktop rehearsal also sets `restarts`, a list of `[signal, checkpoint]`
that stops the node (`TERM` or `KILL`) and starts it again, `audit`, the state
auditor that hashes both stores after the node ended, and `sample_seconds` and
`env`, to slow a short replay down until it can be interrupted.
Job field `sui_node_sha256`: digest of the sealed `runtime/bin/sui-node`, the
one binary of both arms.
"""
import http.client
import json
import os
import signal
import subprocess
import time
from pathlib import Path

import fabric_counters

METRICS_PORT = 9184
# The largest checkpoint commit a node's owner stores take. A limit, not a
# reservation; it needs the paper owner fragment of almost 1 GiB. The largest
# mainnet checkpoint of epochs 1349 and 1350 is 7 MB uncompressed.
MAX_BATCH_BYTES = 768 * 1024 * 1024
SAMPLE_SECONDS = 2.0
OWNER_SAMPLE_SECONDS = 30.0
STALL_SECONDS = 300
EXIT_SECONDS = 120
# The stores a catch-up node keeps on owners; every other store is local.
OWNER_STORES = ("live/store/perpetual", "live/checkpoints")


class CatchUpError(RuntimeError):
    pass


def plan(job, epoch_last):
    """(last checkpoint of the warm-up, last checkpoint of every part)."""
    spec = job["catch_up"]
    warmup = epoch_last + int(spec["warmup_checkpoints"])
    size = int(spec["range_checkpoints"])
    ends = [warmup + size * number for number in range(1, int(spec["ranges"]) + 1)]
    return warmup, ends


def node_yaml(restore_root, input_root, genesis):
    """A full node without peers, consensus or indexes."""
    return "\n".join([
        f'db-path: "{restore_root}"',
        'network-address: "/ip4/127.0.0.1/tcp/8080/http"',
        f'metrics-address: "127.0.0.1:{METRICS_PORT}"',
        "rpc:",
        '  http-address: "127.0.0.1:9000"',
        "enable-index-processing: false",
        "enable-event-processing: false",
        "p2p-config:",
        '  listen-address: "127.0.0.1:8084"',
        "genesis:",
        f'  genesis-file-location: "{genesis}"',
        "state-archive-read-config:",
        f'  - ingestion-url: "file://{input_root}/checkpoints"',
        "    concurrency: 32",
        "    sync-without-peers: true",
        "",
    ])


def store_config(deploy_root, restore_root):
    """The node's `SUI_SHARDED_WAL_CONFIG`: owners for two stores, or for none."""
    if deploy_root is None:
        return dict(root=str(restore_root), databases={})
    document = json.loads((Path(deploy_root) / "config.json").read_text())
    missing = [name for name in OWNER_STORES if name not in document["databases"]]
    if missing:
        raise CatchUpError(f"deploy config lacks {missing}")
    document["databases"] = {name: document["databases"][name] for name in OWNER_STORES}
    return document


def scrape():
    try:
        connection = http.client.HTTPConnection("127.0.0.1", METRICS_PORT, timeout=2)
        connection.request("GET", "/metrics")
        body = connection.getresponse().read().decode("utf-8", "replace")
        connection.close()
        return body
    except (OSError, http.client.HTTPException):
        return None


def metric(text, name):
    for line in text.splitlines():
        if line.startswith(name) and line[len(name):len(name) + 1] in (" ", "{"):
            return float(line.rsplit(" ", 1)[1])
    return None


def _read(path):
    try:
        return Path(path).read_text()
    except OSError:
        return ""


def diskstats():
    """Sectors read and written per NVMe device; page-cache hits cause none."""
    rows = {}
    for line in _read("/proc/diskstats").splitlines():
        fields = line.split()
        if len(fields) > 9 and fields[2].startswith("nvme") and "p" not in fields[2][4:]:
            rows[fields[2]] = dict(read_ios=int(fields[3]), read_sectors=int(fields[5]),
                                   write_ios=int(fields[7]), write_sectors=int(fields[9]))
    return rows


def node_sample(pid):
    io = dict(line.split(": ") for line in _read(f"/proc/{pid}/io").splitlines())
    stat = _read(f"/proc/{pid}/stat").rsplit(")", 1)[-1].split()
    status = dict(line.split(":", 1) for line in _read(f"/proc/{pid}/status").splitlines())
    memory = dict(line.split(":", 1) for line in _read("/proc/meminfo").splitlines())
    ticks = os.sysconf("SC_CLK_TCK")
    return dict(
        read_bytes=int(io.get("read_bytes", 0)), write_bytes=int(io.get("write_bytes", 0)),
        cpu_seconds=(int(stat[11]) + int(stat[12])) / ticks if len(stat) > 12 else None,
        major_faults=int(stat[9]) if len(stat) > 9 else None,
        rss_kib=int(status.get("VmRSS", "0 kB").split()[0]),
        cached_kib=int(memory.get("Cached", "0 kB").split()[0]),
        disks=diskstats(), fabric=fabric_counters.sample())


def crossing(samples, checkpoint):
    """Seconds at which the executed checkpoint reached `checkpoint`."""
    previous = None
    for row in samples:
        if row["checkpoint"] >= checkpoint:
            if previous is None or row["checkpoint"] == previous["checkpoint"]:
                return row["t"]
            share = (checkpoint - previous["checkpoint"]) / (row["checkpoint"] - previous["checkpoint"])
            return previous["t"] + share * (row["t"] - previous["t"])
        previous = row
    return None


def parts(samples, warmup, ends):
    rows = []
    start = warmup
    for end in ends:
        began, ended = crossing(samples, start), crossing(samples, end)
        seconds = None if began is None or ended is None else ended - began
        rows.append(dict(first=start + 1, last=end, seconds=seconds,
                         checkpoints_per_second=(end - start) / seconds if seconds else None))
        start = end
    return rows


def audit(binary, restore_root, store_path, schema_root, directory):
    """Row hashes of the two stores, read after the node ended."""
    document = json.loads(Path(store_path).read_text())
    result = {}
    for name in OWNER_STORES:
        relative = name[len("live/"):]
        shape = Path(schema_root) / name / "shape.json"
        rows = Path(directory) / "rows" / relative.replace("/", "-")
        rows.mkdir(parents=True)
        database = Path(restore_root) / name
        argv = [str(binary)] + (
            ["remote", str(database), str(shape), str(store_path), name]
            if document["databases"] else ["native", str(database), str(shape)])
        done = subprocess.run([*argv, f"--rows={rows}"], capture_output=True, text=True,
                              timeout=900)
        if done.returncode != 0:
            raise CatchUpError(f"audit of {name}: {done.stderr[-2000:]}")
        result[relative] = json.loads(done.stdout)["tables"]
    (Path(directory) / "audit.json").write_text(json.dumps(result, indent=2, sort_keys=True))


def table_rows(directory, store, name):
    data = (Path(directory) / "rows" / store.replace("/", "-") / f"{name}.rows").read_bytes()
    return {data[at:at + 32] for at in range(0, len(data), 32)}


def compare_audits(first, second):
    """Differences of the two arms' `audit.json`, and those that fail the proof.

    The arms may differ in rows written ahead of the last executed checkpoint and
    in superseded object versions; executed effects and the newest version of
    every object may not.
    """
    audits = [json.loads((Path(path) / "audit.json").read_text()) for path in (first, second)]
    differences, failures = [], []
    for store in sorted(set(audits[0]) | set(audits[1])):
        tables = [audit.get(store, {}) for audit in audits]
        for table in sorted(set(tables[0]) | set(tables[1])):
            if table not in tables[0] or table not in tables[1]:
                failures.append(f"{store} {table}: only one arm has the table")
                continue
            names = [table] + (["objects.latest"] if table == "objects" else [])
            for name in names:
                if name == table and tables[0][table] == tables[1][table]:
                    continue
                rows = [table_rows(path, store, name) for path in (first, second)]
                row = dict(store=store, table=name, rows=[len(part) for part in rows],
                           only_first=len(rows[0] - rows[1]), only_second=len(rows[1] - rows[0]))
                differences.append(row)
                if name in ("executed_effects", "objects.latest") and (
                        row["only_first"] or row["only_second"]):
                    failures.append(f"{store} {name}: {row['only_first']} rows only in the "
                                    f"first arm, {row['only_second']} only in the second")
    return dict(differences=differences, failures=failures)


def run(controller, job, case_id, directory, workspace, restore_root, input_root,
        deploy_root, deadline, monitor, stop_event, watchdog_event, phase_state,
        events, owner_hosts, digest_of):
    """Execute the range; returns the receipt section, raises on any failure."""
    config = controller.config
    package_root = Path(config["repository_root"]).parent
    binary = package_root / "runtime/bin/sui-node"
    if digest_of(binary) != job["sui_node_sha256"]:
        raise CatchUpError("sealed sui-node sha256 differs from the reviewed job")
    epochs = json.loads((input_root / "checkpoints/epochs.json").read_text())
    epoch_last = epochs[int(job["epoch"])]
    warmup, ends = plan(job, epoch_last)
    end = ends[-1]
    for number in (epoch_last + 1, end):
        if not (input_root / f"checkpoints/{number}.binpb.zst").is_file():
            raise CatchUpError(f"input lacks checkpoint {number}")

    yaml_path = workspace / "fullnode.yaml"
    yaml_path.write_text(node_yaml(restore_root, input_root, input_root / "genesis.blob"))
    store_path = workspace / "node-stores.json"
    store_path.write_text(json.dumps(store_config(deploy_root, restore_root)))
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("SUI_SHARDED_WAL_", "SUI_PROTOCOL_CONFIG", "TH_"))}
    env.update(SUI_SHARDED_WAL_CONFIG=str(store_path), RUST_LOG="warn", RUST_BACKTRACE="1")
    if job.get("chain_override"):
        env["SUI_PROTOCOL_CONFIG_CHAIN_OVERRIDE"] = str(job["chain_override"])
    env.update(job["catch_up"].get("env", {}))
    sample_seconds = float(job["catch_up"].get("sample_seconds", SAMPLE_SECONDS))
    runtime_lib = package_root / "runtime/lib"
    if runtime_lib.is_dir():
        env["LD_LIBRARY_PATH"] = str(runtime_lib)
    argv = [str(binary), "--config-path", str(yaml_path),
            "--run-with-range-checkpoint", str(end)]
    memory_max = job.get("sui_tool_memory_max_mib")

    def command():
        if not memory_max:
            return argv
        return ["systemd-run", "--scope", "--quiet", "--collect",
                f"--unit=sui-catchup-{os.getpid()}-{time.monotonic_ns()}",
                f"--property=MemoryMax={int(memory_max)}M", "--property=MemorySwapMax=0", "--",
                "prlimit", "--nofile=524288:524288", *argv]

    restarts = [(signal.Signals[f"SIG{name}"], int(at))
                for name, at in job["catch_up"].get("restarts", [])]

    out = Path(directory) / "catch-up"
    out.mkdir(parents=True, exist_ok=True)
    samples, owner_samples = [], []
    boundaries = [warmup, *ends]
    log_path = out / "sui-node.log"
    began = time.monotonic()
    phase_state["phase"] = "catch_up"
    with log_path.open("wb") as log:

        def start():
            node = subprocess.Popen(command(), stdout=log, stderr=subprocess.STDOUT, env=env,
                                    cwd=workspace, start_new_session=True)
            monitor.sui_pid = node.pid
            return node

        process = start()
        resumed_at = None
        try:
            highest, highest_at = epoch_last, began
            owner_due = began
            reached = 0
            exited_at = None
            while process.poll() is None:
                now = time.monotonic()
                if stop_event.is_set() or watchdog_event.is_set():
                    raise CatchUpError("stopped by the case or its memory watchdog")
                if now >= deadline:
                    raise CatchUpError(f"deadline at checkpoint {highest} of {end}")
                if now - highest_at > STALL_SECONDS and highest < end:
                    raise CatchUpError(f"no progress for {STALL_SECONDS}s at checkpoint {highest}")
                if highest >= end:
                    exited_at = exited_at or now
                    if now - exited_at > EXIT_SECONDS:
                        break
                text = scrape()
                value = None if text is None else metric(text, "last_executed_checkpoint")
                if value is not None and resumed_at is None and value > 0:
                    resumed_at = int(value)
                    events.append(dict(name=f"PHASE_CATCHUP process executing from "
                                            f"checkpoint={resumed_at}", seconds=now - began))
                if value is not None:
                    if value > highest:
                        highest, highest_at = int(value), now
                    samples.append(dict(t=now - began, checkpoint=int(value),
                                        node=node_sample(process.pid)))
                    # The first scrape at or past each boundary, with every metric.
                    while reached < len(boundaries) and value >= boundaries[reached]:
                        (out / f"boundary-{reached}.prom").write_text(text)
                        reached += 1
                    phase_state["checkpoint"] = int(value)
                # Only interrupt a process that has executed checkpoints of its
                # own, so that a restart is never hit while it is still opening.
                if (restarts and resumed_at is not None and value is not None
                        and value > resumed_at and highest >= restarts[0][1]
                        and highest < end):
                    how, at = restarts.pop(0)
                    os.killpg(process.pid, how)
                    code = process.wait(timeout=120)
                    events.append(dict(name=f"PHASE_CATCHUP restart signal={how.name} "
                                            f"checkpoint={highest} requested={at} exit={code}",
                                       seconds=now - began))
                    process = start()
                    resumed_at = None
                    highest_at = time.monotonic()
                if now >= owner_due:
                    owner_due = now + OWNER_SAMPLE_SECONDS
                    events.append(dict(name=f"PHASE_CATCHUP checkpoint={highest} t={int(time.time())}",
                                       seconds=now - began))
                    for index in range(owner_hosts):
                        row = controller.request(
                            index, {"action": "sui_restore_sample", "case_id": case_id,
                                    "host_index": index}, case=case_id, timeout=30)
                        owner_samples.append(dict(t=now - began, host_index=index, sample=row))
                time.sleep(sample_seconds)
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=30)
            (out / "samples.json").write_text(json.dumps(samples))
            (out / "owner-samples.json").write_text(json.dumps(owner_samples))
    highest = max((row["checkpoint"] for row in samples), default=epoch_last)
    # A node that ends by itself with exit 0 has executed the bound of its range;
    # it may stop serving metrics before the last scrape sees it.
    if process.returncode == 0 and highest < end:
        samples.append(dict(t=time.monotonic() - began, checkpoint=end, node=None))
        highest = end
    result = dict(first=epoch_last + 1, warmup_last=warmup, last=end, reached=highest,
                  exit_code=process.returncode, wall_seconds=time.monotonic() - began,
                  parts=parts(samples, warmup, ends), directory="catch-up")
    if highest < end or process.returncode != 0 or restarts:
        tail = log_path.read_bytes()[-2000:].decode("utf-8", "replace")
        raise CatchUpError(f"node ended at {highest} of {end}, exit {process.returncode}, "
                           f"restarts left {len(restarts)}: {tail}")
    if job["catch_up"].get("audit"):
        audit(job["catch_up"]["audit"], restore_root, store_path, job["catch_up"]["schema_dir"], out)
    return result
