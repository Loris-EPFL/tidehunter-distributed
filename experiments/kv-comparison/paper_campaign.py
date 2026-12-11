"""W4 paper replica: the paper's evaluation client on native and distributed
TideHunter, packaged and run by the cloud controller.

One harness case per (backend, value size): a fill, the paper's cooldown, then
the measured workloads with `--reuse`. The paper stress client
(`benchmarks/paper-benchmark`) is a vendored driver; this module builds the
reviewed job list and runs the binary sequence on the coordinator host. It
never re-derives the client's workload semantics.

Memory-scaled replica (plan section 2.2): the usable RAM and the data scale by
the same factor, so data:RAM and index:RAM equal the paper's at every value
size. The scale point is a single constant set so the parent can move it after
the rehearsal.

Labelled deviation from the paper client's defaults, equal on both backends:
each --reuse workload phase carries a 900 s open allowance
(PAPER_OPEN_ALLOWANCE_SECONDS) so a slow reopen is measured, not killed.
"""
import hashlib
import json
import os
import re
import signal
import subprocess
import time
import urllib.request
from pathlib import Path

import cloud_campaign

# The W4 paper scale: no memory cap on any host. Every host keeps its full RAM
# and the dataset exceeds the native host's RAM instead: PAPER_HOST_RAM_BYTES
# is the measured MemAvailable of an uncapped z4m-highmem-16 host (117.4 GiB),
# and 150 GB of keys and values is 1.19 x that. A distributed owner holds a
# fifth (30 GB) in its own 117 GiB, so distributed has 6 x the aggregate RAM
# (labelled in the report).
PAPER_HOST_RAM_BYTES = 117 * 1024**3
PAPER_DATA_BYTES = 150_000_000_000

PAPER_VALUE_SIZES = (64, 128, 1024)
# The paper's generator runs 36 client threads on a 48-thread host (§6.1;
# benchmarks/paper-benchmark/generator/src/main.rs). Scaled to the 16-vCPU
# z4m-highmem-16 hosts at the same ratio, 36 x 16 / 48 = 12. At 36 the client
# oversubscribed 16 vCPUs 2.25 x before TideHunter's own background threads.
PAPER_THREADS = 12
PAPER_KEY_BYTES = 32          # the paper's fixed key size
PAPER_COOLDOWN_SECONDS = 600  # the paper's 10-minute cooldown
PAPER_GAP_SECONDS = 30        # the gap between measured workloads
PAPER_FRAG_BYTES = 1024**3    # Tidehunter fragment size; the client default
PAPER_COORDINATOR_CACHE_BYTES = 1024**3  # "cache on": the reviewed W2 value
# The W4 measurement bound is 3 minutes per workload (a labelled deviation from
# the paper's 10 minutes); the rehearsal runs a few seconds.
PAPER_MEASUREMENT_SECONDS = 180
PAPER_REHEARSAL_MEASUREMENT_SECONDS = 10
PAPER_REHEARSAL_COOLDOWN_SECONDS = 10
PAPER_REHEARSAL_GAP_SECONDS = 2
# The lifecycle rehearsal fills at the conservative W1 distributed put rate
# (~84k/s at c8), so a 60 s fill is about 5 million keys.
PAPER_LIFECYCLE_FILL_SECONDS = 60
PAPER_CONSERVATIVE_FILL_RATE = 84_000
# The fill-rate rehearsal bounds each fill to three minutes through the client's
# time-bound mixed phase at read_percentage 0 (pure fresh-key inserts).
PAPER_FILLRATE_SECONDS = 180

# The client's 128 GiB periodic-snapshot default, equal on both backends. A
# 1 GiB cadence (an earlier labelled deviation) made a size-triggered snapshot
# of a larger-than-memory index run during measured workloads: in native
# 128 B (seal 280d550c) one insert blocked about 1.7 h in mix50-get-t2 and the
# close took about 73 min. A --reuse reopen now replays the WAL tail since the
# last snapshot; the open allowance below covers it.
PAPER_SNAPSHOT_WRITTEN_BYTES = 128 * 1024**3
# The paper generator's Large Table dirty-key bound per cell
# (benchmarks/paper-benchmark/generator/src/main.rs DEFAULT_MAX_DIRTY_KEYS).
# The client default 16384 x 131072 cells never flushes a cell during a
# 150 GB fill: native 64 B (seal 1aecc99a) reached 122 GB anonymous memory and
# the kernel OOM killer stopped it. The distributed coordinator holds the
# index (owners keep only value logs) and builds it from these same client
# db_parameters (kv-research open_with_native_index), so both clients take it.
PAPER_MAX_DIRTY_KEYS = 1024
# A slow reopen is measured, not killed: every --reuse workload phase carries
# this open allowance on top of its measurement time and the 120 s reserve.
PAPER_OPEN_ALLOWANCE_SECONDS = 900
# NVMe-oF RDMA I/O queue depth of the distributed paper client. Each controller
# registers one memory-region pool of queue_size entries per I/O queue, and the
# coordinator keeps one controller per owner export; every writing invocation
# adds one export per owner. At the default 4 x 128 the coordinator's RDMA
# device refused the 31st controller ("failed to initialize MR pool sized 128",
# ENOMEM) in the 12th invocation (rehearsals bccb3b65, 9a577802, uncapped
# 280d550c). The client keeps at most 32 requests in flight per lane
# (max_inflight_requests), so a 32-entry queue loses no depth and the same
# device budget holds 4 x as many controllers.
PAPER_LIVE_QUEUE_SIZE = 32

# Dry-run planning rates. The fill dominates a paper case. The distributed rate
# lies between the W4-K 64 B put rates at 8 callers (131k/s) and 36 callers
# (203k/s); the fill deadline is twice the planned time. The native rate is the
# single-host planning estimate. They never enter a measured row.
DRY_RUN_DIST_FILL_RATE = 150_000   # 12-caller distributed fill planning rate (64 B)
DRY_RUN_NATIVE_FILL_RATE = 200_000  # native single-host planning estimate

SELECTIONS = {
    "campaign_b_w4_paper_native": "native",
    "campaign_b_w4_paper_dist": "dist",
    "campaign_b_w4_paper_rehearsal": "rehearsal",
}
NATIVE = "campaign_b_w4_paper_native"
DIST = "campaign_b_w4_paper_dist"
REHEARSAL = "campaign_b_w4_paper_rehearsal"


def scale_factor():
    """s = host RAM / 256 GiB, the paper's machine size."""
    return PAPER_HOST_RAM_BYTES / (256 * 1024**3)


def paper_max_maps():
    """Tidehunter map cache: round(100 x s) 1 GiB fragments (plan section 2.2)."""
    return max(1, round(100 * scale_factor()))


def paper_entries(value_size):
    """The dataset entries at one value size: data / (key + value)."""
    return PAPER_DATA_BYTES // (PAPER_KEY_BYTES + value_size)


def _workload(name, read_mode, read_percentage, zipf):
    return {"name": name, "read_mode": read_mode,
            "read_percentage": read_percentage, "zipf": zipf}


# Each --reuse invocation restarts the write counter at parameters.writes (main.rs
# run_mixed_operations), so the mix50 and write workloads insert over the same
# key range; a later writing workload overwrites the earlier one's keys instead
# of adding fresh ones. Recorded in each writing workload's evidence.
_WRITE_OFFSET_REUSE = ("restarts at parameters.writes each invocation; overwrites "
                       "the prior writing workload's keys")


def paper_workloads():
    """The 13 measured workloads of one case, in execution order.

    Order: read-get/exists/lt at theta 0 then 2, mix50-get/exists/lt at theta 0
    then 2, then write once. The write workload is theta-independent in this
    client: with the default delete_ratio = overwrite_ratio = 0 every write
    branch is a fresh sequential insert, which never consults the Zipf draw
    (main.rs `run_mixed_operations`). The Lt workloads are also theta-
    independent here: Lt query keys are uniform-random, not Zipf-selected; both
    theta rows are kept because the plan names them. The reverse iterator is
    the `lt` mode (Lt(1)): the largest key strictly below the query key and
    its value, one pair, as the paper's read operation defines it. The E7
    digest queries a deeper Lt(4) set for a stronger equivalence check.

    Labelled deviation: each mix50 and write workload restarts the write counter
    at the same offset, so a later writing workload overwrites the earlier one's
    keys rather than inserting into a growing dataset. Each carries
    `write_offset_reuse` in its evidence.
    """
    workloads = []
    for mode, percentage, prefix in (
            ("get", 100, "read"), ("exists", 100, "read"), ("lt", 100, "read"),
            ("get", 50, "mix50"), ("exists", 50, "mix50"), ("lt", 50, "mix50")):
        op = mode.split(":")[0]
        for theta in (0.0, 2.0):
            tag = "t0" if theta == 0.0 else "t2"
            workload = _workload(f"{prefix}-{op}-{tag}", mode, percentage, theta)
            if percentage < 100:
                workload["write_offset_reuse"] = _WRITE_OFFSET_REUSE
            workloads.append(workload)
    # The write workload: read_percentage 0 makes every mixed operation a write.
    write = _workload("write", "get", 0, 0.0)
    write["write_offset_reuse"] = _WRITE_OFFSET_REUSE
    workloads.append(write)
    return workloads


def _cache_off_workloads():
    """The distributed extra rows: read-get at theta 0 and 2 with the
    coordinator read cache off (a second prepared document, same dataset)."""
    return [_workload("read-get-t0-cacheoff", "get", 100, 0.0),
            _workload("read-get-t2-cacheoff", "get", 100, 2.0)]


def _case_id(group, label, repeat, job):
    identity = hashlib.sha256(json.dumps(
        {key: value for key, value in job.items() if key != "case_id"},
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
    return f"{group}-{label}-r{repeat}-{identity}"


def _paper_job(selection, group, label, *, backend, value_size, mode,
               entries, writes_per_thread, repeat=0, **paper):
    """One paper job. `backend` is the fleet backend that admits the case; the
    paper client backend lives in `paper["client_backend"]`."""
    job = {
        "case_kind": "paper_case",
        "selection": selection,
        "group": group,
        "backend": backend,
        "repeat": repeat,
        "profile": f"{group}-{label}-r{repeat}",
        "cohort": "primary_rf1",
        "value_size": value_size,
        "keys": entries,
        "paper": {"mode": mode, "value_size": value_size,
                  "entries": entries, "writes_per_thread": writes_per_thread,
                  "threads": PAPER_THREADS, "key_len": PAPER_KEY_BYTES,
                  "max_maps": paper_max_maps(), "frag_bytes": PAPER_FRAG_BYTES,
                  **paper},
    }
    if backend == "tidehunter_nvme_rdma":
        job.update(owner_count=5,
                   coordinator_cache_bytes=PAPER_COORDINATOR_CACHE_BYTES,
                   nvmeof_route="live", durability_tier="native",
                   owner_wal_geometry="paper", history_persistence="wal_replay",
                   live_io_queue_size=PAPER_LIVE_QUEUE_SIZE,
                   remote_config_overrides=dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES))
    job["case_id"] = _case_id(group, label, repeat, job)
    return job


def make_jobs(selection):
    """The reviewed W4 paper job list of one selection, in execution order."""
    if selection not in SELECTIONS:
        raise ValueError("unknown paper selection: " + str(selection))
    kind = SELECTIONS[selection]
    if kind == "rehearsal":
        return _rehearsal_jobs()
    backend = "native" if kind == "native" else "tidehunter_nvme_rdma"
    group = "CBPN" if kind == "native" else "CBPD"
    jobs = []
    for value_size in PAPER_VALUE_SIZES:
        entries = paper_entries(value_size)
        writes_per_thread = entries // PAPER_THREADS
        paper = {
            "client_backend": "thdb" if kind == "native" else "dist",
            "cooldown_seconds": PAPER_COOLDOWN_SECONDS,
            "measurement_seconds": PAPER_MEASUREMENT_SECONDS,
            "gap_seconds": PAPER_GAP_SECONDS,
            "workloads": paper_workloads(),
        }
        if kind == "dist":
            paper["cache_off_workloads"] = _cache_off_workloads()
        jobs.append(_paper_job(selection, group, f"paper-{kind}-{value_size}",
                               backend=backend, value_size=value_size, mode="case",
                               entries=entries, writes_per_thread=writes_per_thread,
                               **paper))
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate paper case ID")
    return jobs


def _rehearsal_jobs():
    """The W4 paper rehearsal: tiny datasets, error-prone cases first.

    (a) distributed open -> fill -> close, three cycles;
    (b) Get/Exists/Lt digests native vs distributed;
    (c) memory-cap proof per role with the owner anonymous memory recorded;
    (d) distributed paper-caller fill rate, three minutes each at 64 B and 1 KB;
    (e) one short case per backend running every workload once.
    """
    jobs = []
    tiny = PAPER_THREADS * 1_000
    lifecycle_entries = PAPER_LIFECYCLE_FILL_SECONDS * PAPER_CONSERVATIVE_FILL_RATE
    lifecycle_writes = lifecycle_entries // PAPER_THREADS
    # (a) lifecycle: three open/fill/close cycles on one prepared fleet.
    jobs.append(_paper_job(REHEARSAL, "CBPR", "lifecycle",
                           backend="tidehunter_nvme_rdma", value_size=64,
                           mode="lifecycle", entries=lifecycle_entries,
                           writes_per_thread=lifecycle_writes, cycles=3,
                           client_backend="dist", measurement_seconds=0,
                           cooldown_seconds=0, gap_seconds=0))
    # (b) digest: native and distributed over the same tiny dataset.
    jobs.append(_paper_job(REHEARSAL, "CBPR", "digest",
                           backend="tidehunter_nvme_rdma", value_size=64,
                           mode="digest", entries=tiny,
                           writes_per_thread=tiny // PAPER_THREADS,
                           client_backend="dist", measurement_seconds=0,
                           cooldown_seconds=0, gap_seconds=0,
                           digest_compare=True))
    # (c) memory cap: a distributed fill with the owner anonymous memory sampled.
    jobs.append(_paper_job(REHEARSAL, "CBPR", "memcap",
                           backend="tidehunter_nvme_rdma", value_size=64,
                           mode="memcap", entries=tiny * 4,
                           writes_per_thread=(tiny * 4) // PAPER_THREADS,
                           client_backend="dist", measurement_seconds=0,
                           cooldown_seconds=0, gap_seconds=0,
                           owner_anon_samples=3))
    # (d) fill rate: three minutes each at 64 B and 1 KB, one size per case.
    # A case prepares the fleet once: the guest keys the prepared owner state
    # (TLS material, cells) by case, so a second prepare inside one case
    # collides (rehearsal 7ac49045: FileExistsError on cells/<case>/tls).
    for size in (64, 1024):
        jobs.append(_paper_job(REHEARSAL, "CBPR", f"fillrate-{size}",
                               backend="tidehunter_nvme_rdma", value_size=size,
                               mode="fillrate", entries=tiny,
                               writes_per_thread=tiny // PAPER_THREADS,
                               client_backend="dist", measurement_seconds=0,
                               cooldown_seconds=0, gap_seconds=0,
                               fillrate_seconds=PAPER_FILLRATE_SECONDS))
    # (e) one short case per backend running every workload once.
    for kind, backend in (("native", "native"), ("dist", "tidehunter_nvme_rdma")):
        paper = {
            "client_backend": "thdb" if kind == "native" else "dist",
            "cooldown_seconds": PAPER_REHEARSAL_COOLDOWN_SECONDS,
            "measurement_seconds": PAPER_REHEARSAL_MEASUREMENT_SECONDS,
            "gap_seconds": PAPER_REHEARSAL_GAP_SECONDS,
            "workloads": paper_workloads(),
        }
        if kind == "dist":
            # The W4-P distributed case reprepares a cache-off document on the
            # same dataset; rehearse that path too.
            paper["cache_off_workloads"] = _cache_off_workloads()
        jobs.append(_paper_job(REHEARSAL, "CBPR", f"workloads-{kind}",
                               backend=backend, value_size=64, mode="case",
                               entries=tiny, writes_per_thread=tiny // PAPER_THREADS,
                               **paper))
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate paper rehearsal case ID")
    return jobs


def dry_run_case_minutes(job):
    """The planned minutes of one paper case, from its own parameters.

    The fill dominates. The rate is the documented planning assumption for the
    client backend; the parent refines it with the rehearsal's measured rate.
    """
    paper = job["paper"]
    rate = (DRY_RUN_NATIVE_FILL_RATE if paper["client_backend"] == "thdb"
            else DRY_RUN_DIST_FILL_RATE)
    seconds = paper["entries"] / rate
    seconds += paper.get("cooldown_seconds", 0)
    seconds += len(paper.get("workloads", ())) * paper.get("measurement_seconds", 0)
    seconds += len(paper.get("cache_off_workloads", ())) * paper.get("measurement_seconds", 0)
    seconds += (len(paper.get("workloads", ())) + len(paper.get("cache_off_workloads", ()))) \
        * paper.get("gap_seconds", 0)
    if paper["mode"] == "lifecycle":
        seconds = paper["cycles"] * (paper["entries"] / rate + 60)
    elif paper["mode"] == "fillrate":
        seconds = paper["fillrate_seconds"] + 120
        seconds += 10 + PAPER_OPEN_ALLOWANCE_SECONDS  # the reopen probe after the rate phase
    elif paper["mode"] == "memcap":
        seconds = paper["entries"] / rate + 300
    elif paper["mode"] == "digest":
        seconds = 2 * (paper["entries"] / rate + 300)
    return round(seconds / 60, 1)


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------

SAMPLE_INTERVAL_SECONDS = 5
METRICS_URL = "http://127.0.0.1:9092/metrics"
_REPORT_OPS = re.compile(r"(?:Write|Mixed) test done in .*?: ([\d.]+)([KMG])? ?(?:writes|ops)/s")
# The client prints each percentile as its histogram bucket, a Rust inclusive
# range `lo..=hi` (for example `p50: 131..=131`); a plain number is accepted too.
_LATENCY_VALUE = r"(\d+(?:\.\d+)?)(?:\.\.=(\d+(?:\.\d+)?))?"
_REPORT_LATENCY = re.compile(
    r"Latency\(mcs\): " + ", ".join(
        name + ": " + _LATENCY_VALUE
        for name in ("p50", "p90", "p99", r"p99\.9", r"p99\.99", r"p99\.999")))
_LATENCY_NAMES = ("p50", "p90", "p99", "p99.9", "p99.99", "p99.999")
_RAW_LINE = re.compile(r"RAW phase=(\w+) ops=(\d+) elapsed_ns=(\d+)")


def paper_binary(controller, api):
    """The sealed paper stress client beside the research binary."""
    binary = Path(controller.config["binary"]).with_name("paper-benchmark")
    if binary.is_symlink() or not binary.is_file() or not os.access(binary, os.X_OK):
        raise api.InfrastructureError(
            "sealed runtime/bin/paper-benchmark executable unavailable")
    return binary


def failure_evidence(exc):
    """Bounded chained diagnostics, as the F9 tools keep them."""
    import traceback
    causes = []
    current = exc
    while current is not None and len(causes) < 8:
        causes.append(type(current).__name__ + ": " + str(current))
        current = current.__cause__ or current.__context__
    text = "".join(traceback.format_exception(exc))
    return {"schema_version": 1, "causes": causes,
            "traceback": text[-16384:], "traceback_truncated": len(text) > 16384}


def safe_remaining(controller, reserve=120):
    """The campaign window less a cleanup reserve; never negative."""
    try:
        return max(reserve, controller.remaining() - reserve)
    except Exception:
        return 10**9


def _scrape_metrics(db_label):
    """One (writes, reads) counter sample from the client's Prometheus endpoint."""
    try:
        with urllib.request.urlopen(METRICS_URL, timeout=2) as response:
            body = response.read().decode("utf-8", "ignore")
    except Exception:
        return None
    writes = reads = 0
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        if db_label and f'db="{db_label}"' not in line:
            continue
        name, _, rest = line.rpartition(" ")
        # The client's histograms carry a db label, so a sample line reads
        # bench_writes_count{db="tidehunter"} 12. The metric name is the part
        # before the brace; the histogram _count is the observation total.
        base = name.split("{", 1)[0]
        try:
            value = int(float(rest))
        except ValueError:
            continue
        if base == "bench_writes_count":
            writes += value
        elif base == "bench_reads_count":
            reads += value
    return {"writes": writes, "reads": reads}


FABRICS_RELEASE_SECONDS = 60


def _fabrics_controllers():
    """The NVMe-oF controllers on this host (every non-PCIe /sys/class/nvme entry)."""
    names = set()
    for entry in Path("/sys/class/nvme").glob("nvme*"):
        try:
            if (entry / "transport").read_text().strip() != "pcie":
                names.add(entry.name)
        except OSError:
            continue  # deleted during the scan
    return names


def _await_fabrics_release(before):
    """(seconds, leaked controller names) once the client's controllers are gone.

    Polls every 0.5 s for at most FABRICS_RELEASE_SECONDS.
    """
    started = time.monotonic()
    for _ in range(int(FABRICS_RELEASE_SECONDS / 0.5)):
        left = _fabrics_controllers() - before
        if not left:
            break
        time.sleep(0.5)
    return time.monotonic() - started, sorted(left)


def _meminfo_kib(names, path="/proc/meminfo"):
    """The named `Key: value kB` fields of `path` in KiB; {} once it is gone."""
    values = {}
    try:
        text = Path(path).read_text()
    except OSError:
        return values  # the process exited between polls
    for line in text.splitlines():
        key, _, rest = line.partition(":")
        if key in names:
            values[key] = int(rest.split()[0])
    return values


def _process_cpu(pid):
    """(utime, stime) in clock ticks from /proc/<pid>/stat, or None."""
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
        return int(fields[11]), int(fields[12])
    except (OSError, IndexError, ValueError):
        return None


def _thread_cpu(pid):
    """A per-thread (name, utime, stime) snapshot, or None."""
    try:
        tasks = list(Path(f"/proc/{pid}/task").iterdir())
    except OSError:
        return None
    rows = []
    for task in tasks:
        try:
            stat = (task / "stat").read_text().rsplit(") ", 1)[1].split()
            name = (task / "comm").read_text().strip()
            rows.append({"tid": int(task.name), "name": name,
                         "utime": int(stat[11]), "stime": int(stat[12])})
        except (OSError, IndexError, ValueError):
            continue
    return rows or None


def _parse_report(text):
    """Throughput and latency rows from the client report, as plain numbers."""
    result = {}
    ops = _REPORT_OPS.search(text)
    if ops:
        scale = {"K": 1e3, "M": 1e6, "G": 1e9}.get(ops.group(2), 1.0)
        result["ops_per_second"] = float(ops.group(1)) * scale
    latency = _REPORT_LATENCY.search(text)
    if latency:
        # The bucket's upper bound is the conservative value; both bounds stay
        # in the evidence.
        groups = latency.groups()
        bounds = {name: (float(groups[2 * i]),
                         float(groups[2 * i + 1] if groups[2 * i + 1] is not None
                               else groups[2 * i]))
                  for i, name in enumerate(_LATENCY_NAMES)}
        result["latency_micros"] = {name: hi for name, (_, hi) in bounds.items()}
        result["latency_micros_bucket"] = {name: [lo, hi] for name, (lo, hi) in bounds.items()}
    return result


def _parse_raw(text):
    """The machine-readable phase line: exact ops and elapsed, not the print.

    The client prints RAW phase=<name> ops=<u64> elapsed_ns=<u64> after each
    phase. This is the primary rate source; the printed ops/s is rounded, and
    the Prometheus series stays the fill-rate time series.
    """
    match = _RAW_LINE.search(text)
    if match is None:
        return None
    ops = int(match.group(2))
    elapsed_ns = int(match.group(3))
    rate = ops / (elapsed_ns / 1e9) if elapsed_ns > 0 else None
    return {"phase": match.group(1), "ops": ops, "elapsed_ns": elapsed_ns,
            "ops_per_second": rate}


_REOPEN_LINE = re.compile(r"^\[(\d+)\] (BENCHMARK_START|Distributed effective configuration)")


def _reopen_seconds(output):
    """Seconds from client start to the post-open config line, or None.

    The distributed client stamps every line and prints `Distributed effective
    configuration` only after `DistributedTidehunter::open` returns, so the gap
    between the two stamped lines is the reopen time (snapshot load plus WAL
    tail replay). None if either line is missing.
    """
    stamps = {}
    for line in output.splitlines():
        match = _REOPEN_LINE.match(line)
        if match is None:
            continue
        stamps.setdefault(match.group(2), int(match.group(1)))
    if len(stamps) < 2:
        return None
    return (stamps["Distributed effective configuration"]
            - stamps["BENCHMARK_START"]) / 1000.0


def _client_argv(binary, paper, phase, *, db_path, config_document=None,
                 digest_dir=None, mixed=None):
    """One paper client invocation. `phase` is 'fill' or a workload dict."""
    argv = [str(binary), "--backend", paper["client_backend"],
            "--write-threads", str(paper["threads"]),
            "--writes", str(paper["writes_per_thread"]),
            "--write-size", str(paper["value_size"]),
            "--key-len", str(paper["key_len"]),
            "--max-maps", str(paper["max_maps"]),
            "--max-dirty-keys", str(PAPER_MAX_DIRTY_KEYS),
            "--snapshot-written-bytes", str(PAPER_SNAPSHOT_WRITTEN_BYTES),
            "--pause-between-phases-secs", "0"]
    if config_document is not None:
        argv += ["--distributed-config", str(config_document)]
    if phase == "fill":
        argv += ["--db-path", str(db_path), "--mixed-duration-secs", "0"]
    else:
        argv += ["--reuse", str(db_path),
                 "--mixed-threads", str(paper["threads"]),
                 "--mixed-duration-secs", str(mixed["duration"]),
                 "--read-mode", mixed["read_mode"],
                 "--read-percentage", str(mixed["read_percentage"]),
                 "--zipf-exponent", repr(mixed["zipf"])]
    if digest_dir is not None:
        argv += ["--digest-dir", str(digest_dir)]
    return argv


def run_phase(controller, job, paper, argv, log_path, api, *, deadline,
              db_label=None, owner_anon_samples=0, owner_count=0):
    """Run one client invocation to a confirmed clean exit; collect evidence.

    The client's stdout goes to `log_path` (never a pipe that can block it).
    While it runs, this loop samples the client's Prometheus counters (the
    fill-rate series), its process and thread CPU, and, on request, the owner
    anonymous memory. A non-zero exit, a missing BENCHMARK_END, a missing
    distributed close, or a lifecycle-errors file fails the phase. A spent
    deadline kills the process group and fails the phase.
    """
    directory = Path(log_path).parent
    directory.mkdir(parents=True, exist_ok=True)
    is_dist = paper["client_backend"] == "dist"
    fabrics_before = None
    if is_dist:
        # Every distributed invocation connects one NVMe-oF controller set and
        # must delete it on close; the release check below makes a leaked
        # controller a clear phase failure.
        fabrics_before = _fabrics_controllers()
    memory_before = _meminfo_kib(("MemFree", "MemAvailable"))
    clock = os.sysconf("SC_CLK_TCK") or 100
    started = time.monotonic()
    timed_out = False
    with open(log_path, "wb") as log:
        # The client runs in its own transient scope, outside the guest worker
        # service. A kernel OOM kill of the client in the worker's cgroup made
        # systemd stop and restart the whole worker (OOMPolicy=stop,
        # Restart=on-failure), and the redelivered campaign request then failed
        # on its started marker (native 64 B, seals 280d550c and dba7eae4). In
        # its own scope an OOM kill fails only this phase. systemd-run --scope
        # execs the client in place, so proc.pid is the client.
        scope = f"paperclient-{os.getpid()}-{time.monotonic_ns()}"
        proc = subprocess.Popen(["systemd-run", "--scope", "--quiet", "--collect",
                                 "--unit=" + scope, "--", *argv],
                                stdout=log, stderr=subprocess.STDOUT,
                                start_new_session=True,
                                env=api.environment(controller.config))
        cpu_start = _process_cpu(proc.pid)
        cpu_last = cpu_start
        series, thread_cpu, anon_samples = [], None, []
        peak_rss_anon_kib = 0
        next_anon = started + SAMPLE_INTERVAL_SECONDS
        try:
            while proc.poll() is None:
                time.sleep(min(SAMPLE_INTERVAL_SECONDS,
                               max(0.1, deadline - time.monotonic())))
                point = _scrape_metrics(db_label)
                if point is not None:
                    point["elapsed_seconds"] = time.monotonic() - started
                    if is_dist:
                        point["fabrics_controllers"] = len(_fabrics_controllers())
                    series.append(point)
                snapshot = _thread_cpu(proc.pid)
                if snapshot is not None:
                    thread_cpu = snapshot
                cpu_now = _process_cpu(proc.pid)
                if cpu_now is not None:
                    cpu_last = cpu_now
                peak_rss_anon_kib = max(peak_rss_anon_kib,
                                        _meminfo_kib(("RssAnon",), f"/proc/{proc.pid}/status")
                                        .get("RssAnon", 0))
                if owner_anon_samples and len(anon_samples) < owner_anon_samples:
                    if time.monotonic() >= next_anon:
                        for owner in range(owner_count):
                            try:
                                sample = controller.request(
                                    owner, {"action": "owner_anon_sample",
                                            "case_id": job["case_id"]},
                                    case=job["case_id"], timeout=30)
                                sample["elapsed_seconds"] = time.monotonic() - started
                                anon_samples.append(sample)
                            except Exception as exc:
                                anon_samples.append({"error": repr(exc)[:256]})
                        next_anon = time.monotonic() + SAMPLE_INTERVAL_SECONDS
                if time.monotonic() >= deadline:
                    timed_out = True
                    break
        finally:
            if proc.poll() is None:
                # A spent deadline stops the client: kill its process group so
                # no child survives. The phase is not clean and fails below.
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
            status = proc.wait(timeout=30)
    if cpu_last is None:
        cpu_last = cpu_start
    output = Path(log_path).read_text(errors="ignore")
    cpu_seconds = None
    if cpu_start and cpu_last:
        cpu_seconds = (sum(cpu_last) - sum(cpu_start)) / clock
    if timed_out:
        raise api.DeadlineError(
            "paper phase deadline reached; preserving cleanup reserve")
    clean = status == 0 and "BENCHMARK_END" in output
    fabrics_release_seconds, fabrics_leaked = None, []
    if is_dist:
        clean = clean and "DISTRIBUTED_CLOSE_OK" in output
        if (directory / "lifecycle-errors.txt").exists():
            clean = False
        fabrics_release_seconds, fabrics_leaked = _await_fabrics_release(fabrics_before)
        clean = clean and not fabrics_leaked
        if owner_count:
            # Owner and coordinator kernel state after every invocation: the
            # export count per owner and the RDMA connect failures (see
            # PAPER_LIVE_QUEUE_SIZE). A failed phase keeps the file.
            owners = []
            for owner in range(owner_count):
                try:
                    owners.append(controller.request(
                        owner, {"action": "owner_anon_sample", "case_id": job["case_id"]},
                        case=job["case_id"], timeout=30))
                except Exception as exc:
                    owners.append({"error": repr(exc)[:256]})
            dmesg = subprocess.run(["dmesg"], capture_output=True, text=True,
                                   timeout=10).stdout.splitlines()
            coordinator = {
                "meminfo_kib": _meminfo_kib(("MemFree", "MemAvailable", "Cached", "Slab",
                                             "SUnreclaim", "PageTables", "Percpu")),
                "buddyinfo": Path("/proc/buddyinfo").read_text(),
                "dmesg_nvme_tail": [line for line in dmesg
                                    if re.search(r"nvme|alloc|oom", line)][-20:]}
            (directory / "owners-after.json").write_text(
                json.dumps({"coordinator": coordinator, "owners": owners}))
    parsed = _parse_report(output)
    raw = _parse_raw(output)
    if raw is not None:
        # The RAW phase line is the exact rate; the printed ops/s is rounded.
        parsed["raw_phase"] = {"phase": raw["phase"], "ops": raw["ops"],
                               "elapsed_ns": raw["elapsed_ns"]}
        if raw["ops_per_second"] is not None:
            parsed["ops_per_second"] = raw["ops_per_second"]
    kernel_oom = []
    if status != 0:
        dmesg = subprocess.run(["dmesg"], capture_output=True, text=True, timeout=10).stdout
        kernel_oom = [line for line in dmesg.splitlines()
                      if re.search(r"oom|out of memory|killed process", line, re.IGNORECASE)][-10:]
    result = {"argv": argv, "exit_status": status, "clean_exit": clean,
              "elapsed_seconds": time.monotonic() - started,
              "cpu_seconds": cpu_seconds, "thread_cpu": thread_cpu,
              "rate_series_path": "phase-rate.jsonl",
              "owner_anon_samples": anon_samples,
              "memory_before_kib": memory_before,
              "client_peak_rss_anon_kib": peak_rss_anon_kib,
              "kernel_oom": kernel_oom,
              "fabrics_release_seconds": fabrics_release_seconds,
              "fabrics_leaked": fabrics_leaked,
              **parsed}
    (directory / "phase-rate.jsonl").write_text(
        "".join(json.dumps(point) + "\n" for point in series))
    if not clean:
        # A client that failed is a measurement failure of this case; the
        # window continues once cleanup is confirmed. The first failure line
        # names the cause; the tail is usually the configuration dump.
        first = next((line for line in output.splitlines()
                      if re.search(r"failed|error|panic", line, re.IGNORECASE)), "")
        raise RuntimeError(
            "paper client did not exit cleanly (status " + str(status)
            + ", leaked controllers " + (",".join(fabrics_leaked) or "none")
            + ", peak RssAnon " + str(peak_rss_anon_kib) + " KiB, kernel OOM "
            + (" | ".join(kernel_oom) or "none") + "): "
            + first[:1024] + " ... " + output[-1024:])
    return result


def _admit_paper_arm(options, api):
    """A distributed paper case must execute the P publication arm.

    E1 makes parallel publication the engine default and always serializes the
    three mode keys, so the prepared remote document names the arm it ran. A
    document missing a P value means a mis-ordered merge measured the wrong
    arm; refuse the case before it runs. Native cases carry no remote document
    and never reach this guard.
    """
    remote = options.get("external_remote_config") or {}
    for key, expected in api.cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES.items():
        actual = remote.get(key)
        if type(actual) is not type(expected) or actual != expected:
            raise api.SafetyError(
                "prepared remote document is not the P publication arm: "
                + f"{key}={actual!r}, expected {expected!r}")


def _prepared_document(controller, job, directory, api):
    """The prepared-case document the distributed client reads.

    `prepare_tide` starts the owners and prepares the coordinator directory;
    its options are the document. The prepared remote.json carries the prepare
    process defaults, so the job's P publication arm overrides are applied to
    the in-memory remote config here, the way make_run_config does for
    kv-research; `_admit_paper_arm` then refuses any document that is not the P
    arm before the client runs. A case prepares once: the cache-off rows of a
    distributed case reuse these options with the coordinator cache at zero.
    On any refusal the error propagates
    unchanged; the case runner's finally block stops the owners prepare_tide
    started, so a refusal fails only its own case.
    """
    options = controller.prepare_tide(job, directory)
    remote = options.get("external_remote_config")
    overrides = job.get("remote_config_overrides") or {}
    if remote is not None and overrides:
        remote = dict(remote)
        for key, value in overrides.items():
            remote[key] = {**remote.get(key, {}), **value} if isinstance(value, dict) else value
        options["external_remote_config"] = remote
    _admit_paper_arm(options, api)
    document = directory / "paper-config.json"
    api.dump(document, options)
    return document, options


def _phase_deadline(controller, estimate_seconds, reserve=120):
    return time.monotonic() + min(estimate_seconds + reserve,
                                  safe_remaining(controller, reserve))


def _fill_estimate(paper):
    """The fill deadline budget: the fill at half its planning rate.

    A paper phase that reaches its deadline is fatal, and neither fill rate was
    measured at 150 GB, so a slower fill than planned is measured, not killed.
    """
    rate = (DRY_RUN_NATIVE_FILL_RATE if paper["client_backend"] == "thdb"
            else DRY_RUN_DIST_FILL_RATE)
    return 2 * paper["entries"] / rate


def run_harness_case(controller, job, paper, binary, directory, api):
    """fill -> cooldown -> measured workloads (-> distributed cache-off rows)."""
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "phases": []}
    is_dist = paper["client_backend"] == "dist"
    config_document = None
    coordinator = directory / "database"
    if is_dist:
        config_document, options = _prepared_document(controller, job, directory, api)
        coordinator = Path(options["path"])
        db_label = "tidehunter-distributed"
    else:
        db_label = "tidehunter"
    try:
        fill = run_phase(controller, job, paper,
                         _client_argv(binary, paper, "fill", db_path=coordinator,
                                      config_document=config_document),
                         directory / "fill" / "client.log", api,
                         deadline=_phase_deadline(controller, _fill_estimate(paper)),
                         db_label=db_label,
                         owner_anon_samples=paper.get("owner_anon_samples", 0),
                         owner_count=job.get("owner_count", 0))
        result["fill"] = fill
        (directory / "fill-rate.jsonl").write_text(
            (directory / "fill" / "phase-rate.jsonl").read_text())
        if paper["cooldown_seconds"]:
            time.sleep(min(paper["cooldown_seconds"],
                           max(0, safe_remaining(controller, 60))))
        for workload in paper["workloads"]:
            if paper["gap_seconds"]:
                time.sleep(min(paper["gap_seconds"],
                               max(0, safe_remaining(controller, 60))))
            phase = run_phase(controller, job, paper,
                              _client_argv(binary, paper, workload, db_path=coordinator,
                                           config_document=config_document,
                                           mixed={"duration": paper["measurement_seconds"],
                                                  "read_mode": workload["read_mode"],
                                                  "read_percentage": workload["read_percentage"],
                                                  "zipf": workload["zipf"]}),
                              directory / "workloads" / workload["name"] / "client.log", api,
                              deadline=_phase_deadline(controller,
                                                      paper["measurement_seconds"]
                                                      + PAPER_OPEN_ALLOWANCE_SECONDS),
                              db_label=db_label, owner_count=job.get("owner_count", 0))
            phase["workload"] = workload
            result["phases"].append(phase)
        for workload in paper.get("cache_off_workloads", ()):
            # The same prepared fleet and dataset with the coordinator read
            # cache off. A second prepare_tide would relaunch the owners.
            off_document = directory / "paper-config-cacheoff.json"
            api.dump(off_document, dict(options, coordinator_read_cache_bytes=0))
            phase = run_phase(controller, job, paper,
                              _client_argv(binary, paper, workload, db_path=coordinator,
                                           config_document=off_document,
                                           mixed={"duration": paper["measurement_seconds"],
                                                  "read_mode": workload["read_mode"],
                                                  "read_percentage": workload["read_percentage"],
                                                  "zipf": workload["zipf"]}),
                              directory / "workloads" / workload["name"] / "client.log", api,
                              deadline=_phase_deadline(controller,
                                                      paper["measurement_seconds"]
                                                      + PAPER_OPEN_ALLOWANCE_SECONDS),
                              db_label=db_label, owner_count=job.get("owner_count", 0))
            phase["workload"] = workload
            result["phases"].append(phase)
    finally:
        if is_dist:
            controller.stop_tide()
            controller.shared_tide = None
    return result


def run_lifecycle(controller, job, paper, binary, directory, api):
    """(a) distributed open -> fill -> close, repeated `cycles` times."""
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "cycles": []}
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    try:
        for cycle in range(paper["cycles"]):
            phase = run_phase(controller, job, paper,
                              _client_argv(binary, paper, "fill", db_path=coordinator,
                                           config_document=config_document),
                              directory / f"cycle-{cycle}" / "client.log", api,
                              deadline=_phase_deadline(controller, _fill_estimate(paper)),
                              db_label="tidehunter-distributed")
            phase["cycle"] = cycle
            result["cycles"].append(phase)
    finally:
        controller.stop_tide()
        controller.shared_tide = None
    return result


def _host_setup_receipts(controller):
    """The per-host host-setup receipts the controller wrote before the cases."""
    directory = Path(controller.root) / "host-setup"
    receipts = {}
    if directory.is_dir():
        for path in sorted(directory.glob("host-*.json")):
            try:
                receipts[path.name] = json.loads(path.read_text())
            except (OSError, json.JSONDecodeError):
                receipts[path.name] = {"error": "unreadable receipt"}
    return receipts


def run_memcap(controller, job, paper, binary, directory, api):
    """(c) memory-cap proof per role with the owner anonymous memory recorded.

    The controller's host-setup receipts (written before the first case) are the
    per-role cap proof; this case runs a distributed fill while sampling the
    owner anonymous memory and records the derived owner cap.
    """
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary),
              "host_setup": _host_setup_receipts(controller)}
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    try:
        fill = run_phase(controller, job, paper,
                         _client_argv(binary, paper, "fill", db_path=coordinator,
                                      config_document=config_document),
                         directory / "fill" / "client.log", api,
                         deadline=_phase_deadline(controller, _fill_estimate(paper)),
                         db_label="tidehunter-distributed",
                         owner_anon_samples=paper.get("owner_anon_samples", 3),
                         owner_count=job.get("owner_count", 0))
        result["fill"] = fill
        anon = [row["rss_anon_bytes"] for row in fill["owner_anon_samples"]
                if isinstance(row.get("rss_anon_bytes"), int)]
        result["owner_anon_bytes_max"] = max(anon) if anon else None
    finally:
        controller.stop_tide()
        controller.shared_tide = None
    return result


def run_fillrate(controller, job, paper, binary, directory, api):
    """(d) distributed paper-caller fill rate of one value size.

    The case prepares a fresh fleet, runs a small fill, then the client's
    time-bound mixed phase at read_percentage 0 (pure fresh-key inserts) for
    `fillrate_seconds`. A reopen probe then reopens the coordinator with
    `--reuse` for 10 s and records how long the reopen took over the dataset
    the rate phase wrote; that is the snapshot-cadence payoff.
    """
    size = paper["value_size"]
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "fills": []}
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    try:
        fill_phase = run_phase(controller, job, paper,
                               _client_argv(binary, paper, "fill", db_path=coordinator,
                                            config_document=config_document),
                               directory / f"fill-{size}" / "client.log", api,
                               deadline=_phase_deadline(controller, _fill_estimate(paper)),
                               db_label="tidehunter-distributed")
        rate_phase = run_phase(controller, job, paper,
                               _client_argv(binary, paper,
                                            _workload("fillrate", "get", 0, 0.0),
                                            db_path=coordinator,
                                            config_document=config_document,
                                            mixed={"duration": paper["fillrate_seconds"],
                                                   "read_mode": "get",
                                                   "read_percentage": 0, "zipf": 0.0}),
                               directory / f"fillrate-{size}" / "client.log", api,
                               deadline=_phase_deadline(
                                   controller,
                                   paper["fillrate_seconds"] + PAPER_OPEN_ALLOWANCE_SECONDS),
                               db_label="tidehunter-distributed")
        entry = {"value_size": size, "fill": fill_phase, "rate": rate_phase}
        probe_log = directory / f"reopen-{size}" / "client.log"
        entry["reopen_probe"] = run_phase(
            controller, job, paper,
            _client_argv(binary, paper,
                         _workload("reopen-probe", "get", 100, 0.0),
                         db_path=coordinator,
                         config_document=config_document,
                         mixed={"duration": 10, "read_mode": "get",
                                "read_percentage": 100, "zipf": 0.0}),
            probe_log, api,
            deadline=_phase_deadline(controller, 10 + PAPER_OPEN_ALLOWANCE_SECONDS),
            db_label="tidehunter-distributed")
        entry["reopen_seconds_after_rate"] = _reopen_seconds(
            probe_log.read_text(errors="ignore"))
        result["fills"].append(entry)
    finally:
        controller.stop_tide()
        controller.shared_tide = None
    return result


def _read_digest(digest_dir):
    try:
        return (Path(digest_dir) / "digest.sha256").read_text().strip() or None
    except OSError:
        return None


def run_digest_case(controller, job, paper, binary, directory, api):
    """(b) Get/Exists/Lt digests native vs distributed; the digests must be equal."""
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "digest_compare": True}
    # Native: a private directory on the coordinator host, no fleet.
    native_dir = directory / "native-database"
    native_digest = directory / "native-digest"
    # The job's paper block names the distributed backend; the native leg runs
    # the same dataset through the single-host engine.
    native_paper = dict(paper, client_backend="thdb")
    native = run_phase(controller, job, native_paper,
                       _client_argv(binary, native_paper, "fill", db_path=native_dir,
                                    digest_dir=str(native_digest)),
                       directory / "native" / "client.log", api,
                       deadline=_phase_deadline(controller, _fill_estimate(paper)),
                       db_label="tidehunter")
    result["native"] = native
    native_sha = _read_digest(native_digest)
    # Distributed: the prepared fleet over the same tiny dataset.
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    dist_digest = directory / "dist-digest"
    try:
        dist = run_phase(controller, job, paper,
                         _client_argv(binary, paper, "fill", db_path=coordinator,
                                      config_document=config_document,
                                      digest_dir=str(dist_digest)),
                         directory / "dist" / "client.log", api,
                         deadline=_phase_deadline(controller, _fill_estimate(paper)),
                         db_label="tidehunter-distributed")
        result["dist"] = dist
    finally:
        controller.stop_tide()
        controller.shared_tide = None
    dist_sha = _read_digest(dist_digest)
    result["native_sha256"], result["dist_sha256"] = native_sha, dist_sha
    if native_sha is None or native_sha != dist_sha:
        raise api.SafetyError(
            "paper digests differ: native " + str(native_sha) + " dist " + str(dist_sha))
    return result


def run_paper_case(controller, job, api):
    """Dispatch one paper job to its runner mode."""
    paper = job["paper"]
    binary = paper_binary(controller, api)
    mode = paper["mode"]
    directory = Path(controller.root) / "cases" / job["case_id"]
    if mode == "case":
        return run_harness_case(controller, job, paper, binary, directory, api)
    if mode == "lifecycle":
        return run_lifecycle(controller, job, paper, binary, directory, api)
    if mode == "memcap":
        return run_memcap(controller, job, paper, binary, directory, api)
    if mode == "fillrate":
        return run_fillrate(controller, job, paper, binary, directory, api)
    if mode == "digest":
        return run_digest_case(controller, job, paper, binary, directory, api)
    raise api.SafetyError("unknown paper mode: " + str(mode))


def run_case(controller, job, api):
    """One paper harness case (mirrors the F9 tool case envelope)."""
    directory = api.guarded(controller.root / "cases" / job["case_id"], controller.root)
    directory.mkdir(parents=True, exist_ok=False)
    receipt = {"job": job, "status": "failed",
               "binary_blake2b512": controller.config["binary_blake2b512"],
               "artifacts_sha256": {}, "measurement_evidence": {},
               "counter_evidence": {}, "raw_artifacts_validated": False}
    started, failure = time.monotonic(), None
    controller.select_monitoring(job, directory)
    try:
        api.cloud_campaign.validate_case_job(job)
        controller.guard()
        controller.stop_tide()
        controller.shared_tide = None
        if controller.active_tide is not None or controller.active_backend is not None:
            raise api.SafetyError("paper cases require a quiescent fleet")
        result = run_paper_case(controller, job, api)
        path = directory / "paper_result.json"
        api.dump(path, result)
        receipt["paper_result"] = {"path": path.name, "sha256": api.digest(path)}
        receipt["status"] = "completed"
    except Exception as exc:
        failure = exc
        receipt["error"] = type(exc).__name__ + ": " + str(exc)
        api.dump(directory / "failure.json", failure_evidence(exc))
    finally:
        # A paper case that started the tide must stop it even on failure.
        if controller.active_tide is not None:
            try:
                controller.stop_tide()
                controller.shared_tide = None
            except Exception as exc:
                receipt["tide_stop_error"] = repr(exc)[:256]
        api.dump(directory / "phase_timing.json", {
            "schema_version": 1, "case_id": job["case_id"], "spans": [
                {"operation": "paper_case", "host_index": 0,
                 "monotonic_start_ns": int(started * 1e9),
                 "monotonic_end_ns": time.monotonic_ns(),
                 "status": receipt["status"]}]})
        receipt["phase_timing"] = {"path": "phase_timing.json",
                                   "sha256": api.digest(directory / "phase_timing.json")}
        api.dump(directory / "receipt.json", receipt)
        controller.finish_monitoring(job, directory, receipt)
        api.dump(directory / "receipt.json", receipt)
    if isinstance(failure, (api.SafetyError, api.InfrastructureError, OSError,
                            subprocess.TimeoutExpired)):
        raise failure
    return receipt