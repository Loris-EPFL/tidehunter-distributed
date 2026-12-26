"""Explicit, bounded manual GCP campaign; importing this module never allocates.

Compute operations use an injected asynchronous command callback: MCP is
preferred; a CLI fallback must preserve argv and exit status. Storage uses
an injected ObjectStore-compatible transport (or DelegatedArtifacts). The persisted
parent lease owns one admitted fleet with a shared absolute expiry.
Cleanup is recoverable without GitHub. Compute describe/delete is necessarily a
TOCTOU: the API does not provide an ID precondition for name-based deletion.
"""
import asyncio
import copy
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import signal
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import uuid

import gcp_budget
import gcp_campaign as campaign
import gcp_image
import gcp_image_receipt
import gcp_lease
import gcp_manual_preflight
import gcp_qualify_bootstrap as qualify
import fleet_roles
import gcp_runtime
import prepare
import workflow_input
import w4_campaign
import q0_campaign
from q1_package import PROFILE as Q1_PROFILE
from cloud_campaign import NVMEOF_PATH_SELECTIONS, REDRAIN_AB_SELECTION
import paper_campaign
import gcp_api
from gcp_api import ApiError
from gcp_manual_storage import ACCOUNT, PROJECT, CredentialUnavailable, DelegatedArtifacts, TRANSPORT
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'sui-checkpoint'))
import campaign_ledger as ledger_module
import gcs_ledger

PREPARATION_SECONDS = 900
PAIR_SECONDS = 1200
# The pair child has its own bound. Leave a separate five minutes inside the
# controller wait for child exit, guest cleanup, status polling and evidence.
PAIR_CLEANUP_SECONDS = 300
WORKER_READY_SECONDS = 180
FLEET_SECONDS = 21600
# Qualification-only spends one preparation (900 s) plus the pair phase (480 s)
# plus teardown; one hour is the reviewed ceiling, not the suite's window.
QUALIFICATION_SECONDS = 3600
EXPORT_RESERVE_SECONDS = 900
# Export reserve is inside the campaign; this margin leaves time after its
# deadline for the terminal receipt and cleanup before VM expiry.
CAMPAIGN_MARGIN_SECONDS = 720  # 600 s bounded Compute cleanup + 120 s terminal receipt.
# One host request for the pre-teardown kernel evidence; the fleet is deleted
# after that collection, so a missing response is recorded, never waited on.
KERNEL_LOG_SECONDS = 20
# A stop request to the coordinator is tiny; the launcher then waits up to this
# bounded export interval for the guest to stop its running case, checkpoint
# and export what exists before the fleet is deleted.
STOP_REQUEST_SECONDS = 15
STOP_EXPORT_SECONDS = 900


class CampaignInterrupted(Exception):
    """A SIGINT or SIGTERM took the graceful teardown path."""

    def __init__(self, signum):
        self.signum = int(signum)
        super().__init__('campaign interrupted by ' + signal.Signals(self.signum).name)

    @property
    def exit_code(self):
        return 128 + self.signum


class Shutdown:
    """One graceful-stop request shared by the launcher and the campaign.

    Signal dispositions are installed explicitly, so an inherited SIG_IGN
    (an asynchronous shell start) cannot swallow the operator's SIGINT.
    ``cancel`` unblocks the hours-long mailbox wait; cleanup disarms the
    cancellation so a signal during export never abandons the teardown.
    """

    def __init__(self):
        self.signum = None
        self.requests = 0
        self.cancel = threading.Event()
        self.armed = True
        self.installed = False
        self._task = None
        self._loop = None

    def install(self):
        if self.installed:
            return self
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGINT, self.request, signal.SIGINT)
        loop.add_signal_handler(signal.SIGTERM, self.request, signal.SIGTERM)
        self._loop, self._task, self.installed = loop, asyncio.current_task(), True
        return self

    def request(self, signum):
        self.requests += 1
        if self.signum is not None:
            # Cleanup and export are already on their way; absorb repeats and
            # never cancel the task that performs them.
            return
        self.signum = int(signum)
        self.cancel.set()
        if self.armed and self._task is not None:
            self._task.cancel()

    def disarm(self):
        self.armed = False

    def interrupt(self, error):
        """Map the delivered cancellation to the operator's signal."""
        if isinstance(error, CampaignInterrupted):
            return error
        if isinstance(error, asyncio.CancelledError) and self.signum is not None:
            return CampaignInterrupted(self.signum)
        return error


CEILING_CENTS = 14500
# The coordinator publishes a heartbeat every 30 s; its owners power off after
# 30 minutes without one.
STALLED_COORDINATOR_SECONDS = 300
HEARTBEAT_CHECK_SECONDS = 60
# Rounded-up compute for six six-hour guests at $3.287109973 per host-hour.
# Iowa on-demand: https://cloud.google.com/products/compute/pricing/storage-optimized
Z4M_HIGHMEM_16_USD_PER_HOUR = 3.287109973
Z4M_HIGHMEM_32_USD_PER_HOUR = 6.574219945
# The -48 rate is linear in vCPU, the same rule that prices -32 at exactly
# 2 x -16 (PARALLEL-PLAN section 7); the on-demand table has no -48 row.
Z4M_HIGHMEM_48_USD_PER_HOUR = 9.861329919
MACHINE_RATE_NANODOLLARS = {'z4m-highmem-16': 3287109973, 'z4m-highmem-32': 6574219945,
                            'z4m-highmem-48': 9861329919}
COMPUTE_CENTS = (3287109973 * 6 * FLEET_SECONDS * 100 + 3600 * 10**9 - 1) // (3600 * 10**9)
COMPACT_COMPUTE_CENTS = (3287109973 * 2 * FLEET_SECONDS * 100 + 3600 * 10**9 - 1) // (3600 * 10**9)
COMPACT_CEILING_CENTS = (COMPACT_COMPUTE_CENTS * CEILING_CENTS + COMPUTE_CENTS - 1) // COMPUTE_CENTS
# Standard leased NVMe-oF and external-store comparison.
REVIEWED_SPEC = {
    'schema_version': 1, 'suite': 'kv', 'mode': 'standard-with-live-nvmeof', 'seed': 1775,
    'repeats': 1, 'value_sizes': [64, 256, 1024, 8192, 65536],
    'backends': ['native', 'tidehunter_nvme_rdma', 'valkey_tcp', 'valkey_rdma',
                 'tikv', 'cassandra', 'foundationdb', 'kvrocks', 'garnet'], 'keys': 4096,
    'native_durability_cohort': True,
    'valkey_reproduction_profiles': ['published-as-written', 'matched-ram'],
    'max_cases': 2000, 'offered_rates': [1000, 10000, 50000],
    'offered_seconds': 8, 'case_deadline_seconds': 600, 'hard_deadline_seconds': FLEET_SECONDS,
    'export_reserve_seconds': 900,
    'diagnostics': {'write_profile_limit': 256, 'read_profile_limit': 256, 'write_timeline_limit': 8192,
                    'valkey_profile_limit': 256},
}

REVIEWED_CONTRACT_SPEC = {
    **{key: copy.deepcopy(value) for key, value in REVIEWED_SPEC.items()
       if key != 'valkey_reproduction_profiles'},
    'backends': ['native', 'tidehunter_nvme_rdma', 'valkey_tcp', 'valkey_rdma', 'kvrocks'],
    'repeats': 2, 'shapes': 'contract_core',
    'arms': {'native': ['value_wal_barrier', 'page_cache'],
             'tidehunter_nvme_rdma': ['synchronous', 'native'],
             'valkey_tcp': ['synced'],
             'valkey_rdma': ['synced', 'os_buffered', 'periodic_sync'],
             'kvrocks': ['synced', 'page_cache']},
}

# F2b keeps the intermediate value sizes without the owner RPC arms.
REVIEWED_CONTRACT_MID_SPEC = {**copy.deepcopy(REVIEWED_CONTRACT_SPEC), 'value_sizes': [512, 4096]}

# Five-owner pairing matrix. The 30 Tidehunter cells the old GCP matrix ran at
# the synchronous tier, each repeated for the native tier, plus two extra
# repeats of the four headline cells (8 KiB read-concurrent c16 and 8 KiB
# write-concurrent c16, at both tiers), plus four native read cells that widen
# the live NVMe-oF queues to 8 and 16. The reviewed source matrix has 72 cells;
# the launch matrix drops its two `cold_os_cache` cells because the admitted
# image predates the TRACE_BOOT_ARG prepare recipe that storage bootstrap
# requires for a cold trace. The remaining 70 cells keep their exact ids and
# bytes. The coordinator read cache and the value LRU stay disabled in every
# cell by owner decision. `legacy_case_ids` keeps the old matrix numbers
# traceable; the digests below bind the exact cell order, ids and fields.
TWO_TIER_SOURCE_CELLS = 109
TWO_TIER_HEADLINE_REPEATS = {
    'profiles': ['read-concurrent', 'write-concurrent'], 'value_size': 8192,
    'concurrency': 16, 'repeats': [1, 2]}
# The native tier carries the live NVMe-oF initiator, so the queue-width probes
# run there. Only the queue count changes from the matching r0 cell; the native
# twin has no live queues and never mirrors these four cells.
TWO_TIER_QUEUE_CELLS = {
    'profiles': ['read-concurrent', 'read-many32'], 'value_size': 8192,
    'concurrency': 16, 'tier': 'native', 'io_queues': [8, 16]}
# Measured time model from the 2026-11-30 relaunch (run bench-0963c110e1cd45d3):
# 70 cells ran from the first to the last checkpoint in 06:30:02Z -> 07:14:29Z,
# 44 min 27 s = 44.45 min, so 0.635 min per cell. The reviewed cell model is
# 0.7 min per cell: it covers that measurement plus the ten seconds each
# duration-bound probe adds.
# The window is per-cell time plus the reviewed fleet overhead (in-place runtime
# preparation, export reserve and cleanup margin). With the capacity ladder the
# launch matrix holds 93 cells after the synchronous read copies are dropped, so
# at 0.7 min per cell the model is 93 x 0.7 + 45 = 110.1 min inside two and a half
# hours, leaving 39.9 min of spare above the 15 min margin. The 2.5 h window is the owner's budget decision:
# a three-hour fleet would put the five-owner plus native-twin gate at 497.38,
# above the 495.00 watch stop.
TWO_TIER_WINDOW_HOURS = 2.5
TWO_TIER_CELL_MINUTES = 0.7
TWO_TIER_FLEET_MINUTES = 45
TWO_TIER_MARGIN_MINUTES = 15
# M3 capacity series and M5 latency series, plus the M1 read-profile cell.
# The capacity probe keeps the reviewed 8 KiB read and write cells and changes
# only the client shard count, so a sharded client series is comparable with the
# single-shard rows. The capacity probes, the read latency probes and the durable
# write latency probes are all duration-bound: ten seconds of closed-loop calls at
# 1, 4, 8 and 16 callers, and one PM QoS arm (L2) at 1 and 16 callers.
#
# A duration-bound cell must never end on its operation ceiling before its
# wall-clock bound. The 2-owner stage3-4 rehearsal stopped on S3-B1-c8-native-cache0
# when a one-million-call ceiling arrived at 18.4 s, so each ceiling is the bound
# times a generous peak for that operation times three. The one-host native twin
# answers 8 KiB reads above one million calls per second and page-cache writes
# above three hundred thousand per second, and the ceilings below cover that
# fastest arm for both.
#
# Measured bases for those peaks on one laptop with the release binary, 8 KiB
# values, sixteen callers, the in-process native backend: 8 KiB reads near
# 600k/s and page-cache writes at 18.6k/s. A server guest is faster, so the peaks
# used are 1.5M reads/s and 100k writes/s.
#
# Bounds of one ten-second cell at its ceiling. The raw sample writer streams one
# row per call through its bounded 4096-row queue, about 160 bytes per row, so a
# 45 million-call read ceiling bounds samples.csv at about 7.2 GB and a 3 million
# write ceiling at about 480 MB. A write cell stores a new 8 KiB version per call:
# 3 million writes bound the WAL growth of one cell at 24 GB (8 GB at the
# reachable 100k/s), against the 128 MiB fragments in 10 GiB owner WAL files and
# the guest local SSD. The write ceiling also fits the prepared owner capacity:
# (keys + warmup + ceiling) / 5 owners + 4096 = 604,921 batches per partition,
# below the 1,000,000 the prepare step admits. A read cell's write batches stay at
# the preload count, so its ceiling has no prepared-owner bound.
TWO_TIER_BOUND_SECONDS = 10
TWO_TIER_LATENCY_READ_LANES = 8
TWO_TIER_CAPACITY_CALLERS = 128
TWO_TIER_CAPACITY_SHARDS = 16
TWO_TIER_READ_CEILING = 45_000_000   # 10 s x 1.5M reads/s x 3
TWO_TIER_WRITE_CEILING = 3_000_000   # 10 s x 100k writes/s x 3
# Sui checkpoints are prepared with the largest batch the shared kv-research
# owner layout admits: its live prep fixes the group bound at 4 MiB - 8
# (`backends/tidehunter.rs:388-391`), so storage.rs:154-157 admits at most this
# batch byte bound. The Sui deployment bound is 8 MiB encoded; the measured
# batches are 256 x 1 KiB (about 278 KiB encoded), far below either bound, so the
# bound changes only admission and recovery sizing, not the measured work.
SUI_CHECKPOINT_BATCH_LIMITS = {
    'max_operations': 65536,
    'max_encoded_bytes': workflow_input.cloud_campaign.admitted_group_batch_bytes(),
}
SUI_CHECKPOINT_LIVE_REQUESTS = (
    workflow_input.cloud_campaign.required_live_inflight_requests(
        SUI_CHECKPOINT_BATCH_LIMITS))
SUI_CHECKPOINT_LIVE_OVERRIDE = (
    {'live_max_inflight_requests': SUI_CHECKPOINT_LIVE_REQUESTS}
    if SUI_CHECKPOINT_LIVE_REQUESTS
    > workflow_input.cloud_campaign.DEFAULT_LIVE_MAX_INFLIGHT_REQUESTS else {})

TWO_TIER_CELL_SERIES = [
    # Sui-shaped series (WriteResearch / SUI-CONCURRENCY §1.2-1.3, §4; mainnet
    # sizes RESULTS.md). The 57 historical comparison cells stay untouched; every
    # entry below is a new probe. Reads are duration-bound, profile off, and use
    # client_shards = concurrency (<=16) so the benchmark generator is not the
    # dispatch gate at c8/c16 (CpuResearch R1: one dispatcher reached 9.33 of 16).
    *[{'profiles': ['read-concurrent'], 'cohort': 'primary_rf1', 'value_size': 1024,
       'repeat': 0, 'tiers': ['native'], 'suffix': 'sui-read-c' + str(c),
       'overrides': {'concurrency': c, 'client_shards': c, 'caller_dispatch': True,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': TWO_TIER_READ_CEILING}}
      for c in (1, 2, 4, 8, 16)],
    *[{'profiles': ['read-concurrent'], 'cohort': 'primary_rf1', 'value_size': 8192,
       'repeat': 0, 'tiers': ['native'], 'suffix': 'sui-read-8k-c' + str(c),
       'overrides': {'concurrency': c, 'client_shards': c, 'caller_dispatch': True,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': TWO_TIER_READ_CEILING}}
      for c in (1, 16)],
    *[{'profiles': ['read-many32'], 'cohort': 'primary_rf1', 'value_size': 1024,
       'repeat': 0, 'tiers': ['native'], 'suffix': 'sui-getmany8-c' + str(c),
       'overrides': {'concurrency': c, 'client_shards': c, 'batch_size': 8,
                     'caller_dispatch': True,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': TWO_TIER_READ_CEILING}}
      for c in (1, 4, 16)],
    # Existence checks are not an engine operation; absent keys at c16 are the
    # reviewed proxy (index/bloom negative lookup, no value fetch).
    {'profiles': ['read-concurrent'], 'cohort': 'primary_rf1', 'value_size': 1024,
     'repeat': 0, 'tiers': ['native'], 'suffix': 'sui-exists-proxy-c16',
     'overrides': {'concurrency': 16, 'client_shards': 16, 'caller_dispatch': True,
                   'mix': {'read': 0, 'put': 0, 'delete': 0, 'missing_read': 100,
                           'get_many': 0, 'put_batch': 0},
                   'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                   'measurement_operations': TWO_TIER_READ_CEILING}},
    # Checkpoint-shaped put_batch: 256 x 1 KiB, Sui deployment batch limits
    # (max_operations 65,536 / max_encoded_bytes 8,388,608; local://WriteResearch.md
    # section 1 lines 38-40 cite the Sui deployment config).
    *[{'profiles': ['write-concurrent'], 'cohort': 'primary_rf1', 'value_size': 1024,
       'repeat': 0, 'tiers': ['synchronous', 'native'],
       'suffix': 'sui-checkpoint-batch256-c' + str(c),
       'overrides': {'concurrency': c, 'client_shards': c, 'caller_dispatch': True,
                     'batch_size': 256,
                     'mix': {'read': 0, 'put': 0, 'delete': 0, 'missing_read': 0,
                             'get_many': 0, 'put_batch': 100},
                     'batch_limits': dict(SUI_CHECKPOINT_BATCH_LIMITS),
                     **SUI_CHECKPOINT_LIVE_OVERRIDE,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': TWO_TIER_WRITE_CEILING}}
      for c in (1, 2, 4)],
    {'profiles': ['write-concurrent'], 'cohort': 'primary_rf1', 'value_size': 1024,
     'repeat': 0, 'tiers': ['synchronous', 'native'],
     'suffix': 'sui-checkpoint-batch256-catchup-c16',
     'overrides': {'concurrency': 16, 'client_shards': 16, 'caller_dispatch': True,
                   'batch_size': 256,
                   'mix': {'read': 0, 'put': 0, 'delete': 0, 'missing_read': 0,
                           'get_many': 0, 'put_batch': 100},
                   'batch_limits': dict(SUI_CHECKPOINT_BATCH_LIMITS),
                   **SUI_CHECKPOINT_LIVE_OVERRIDE,
                   'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                   'measurement_operations': TWO_TIER_WRITE_CEILING}},
    # One large checkpoint value: 64 KiB scalar put (the harness value bound is
    # 64 KiB, so the 129 KiB mainnet value is represented by this proxy).
    {'profiles': ['write-concurrent'], 'cohort': 'primary_rf1', 'value_size': 65536,
     'repeat': 0, 'tiers': ['synchronous', 'native'], 'suffix': 'sui-checkpoint-64k-c1',
     'overrides': {'concurrency': 1, 'client_shards': 1, 'caller_dispatch': True,
                   'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                   'measurement_operations': TWO_TIER_WRITE_CEILING}},
    *[{'profiles': ['write-concurrent'], 'cohort': 'primary_rf1', 'value_size': 1024,
       'repeat': 0, 'tiers': ['synchronous', 'native'], 'suffix': 'sui-put-c' + str(c),
       'overrides': {'concurrency': c, 'client_shards': c, 'caller_dispatch': True,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': TWO_TIER_WRITE_CEILING}}
      for c in (1, 2, 4)],
    # Scalar write probes with the per-put stage profile armed. The native write
    # profiler covers scalar puts, so the twin mirrors these.
    *[{'profiles': ['write-concurrent'], 'cohort': 'primary_rf1', 'value_size': size,
       'repeat': 0, 'tiers': ['native'], 'suffix': 'write-diag-' + str(size) + '-c16',
       'overrides': {'concurrency': 16, 'client_shards': 16, 'caller_dispatch': True,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': TWO_TIER_WRITE_CEILING,
                     # A plain job field, so these cells do not ask the image
                     # for the cold-trace ring (any `diagnostics` object does).
                     'write_profile_limit': 2048}}
      for size in (64, 1024, 65536)],
    # Closed-loop dispatch copies: one caller per shard keeps ~concurrency calls
    # in flight instead of the worker hop. Duration-bound with the Sui ceilings.
    *[{'profiles': [profile], 'cohort': 'primary_rf1', 'value_size': size,
       'repeat': 0, 'tiers': ['synchronous', 'native'],
       'suffix': 'dispatch-' + profile.split('-')[0] + '-' + str(size) + '-c16',
       'overrides': {'concurrency': 16, 'client_shards': 16, 'caller_dispatch': True,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': (TWO_TIER_READ_CEILING
                                                if profile == 'read-concurrent'
                                                else TWO_TIER_WRITE_CEILING)}}
      for profile in ('read-concurrent', 'write-concurrent')
      for size in (1024, 65536)],
    *[{'profiles': ['read-concurrent'], 'cohort': 'primary_rf1', 'value_size': 1024,
       'repeat': 0, 'tiers': ['native'], 'suffix': 'sui-cap-read-' + str(rate),
       'overrides': {'concurrency': TWO_TIER_CAPACITY_CALLERS,
                     'client_shards': TWO_TIER_CAPACITY_SHARDS,
                     'offered_ops_per_second': rate,
                     'measurement_operations': rate * TWO_TIER_BOUND_SECONDS,
                     'capacity_step': {'operation': 'read'}}}
      for rate in (100_000, 200_000, 400_000, 800_000)],
    *[{'profiles': ['read-concurrent'], 'cohort': 'primary_rf1', 'value_size': 1024,
       'repeat': 0, 'tiers': ['native'], 'suffix': 'sui-diag-c' + str(c),
       'overrides': {'concurrency': c, 'client_shards': c, 'caller_dispatch': True,
                     'measurement_seconds': TWO_TIER_BOUND_SECONDS,
                     'measurement_operations': TWO_TIER_READ_CEILING,
                     'read_profile': 4096, 'diagnostic': 'read_profile'}}
      for c in (1, 16)],
]
# Cells each source-series entry adds per durability tier of its source cell.
TWO_TIER_SERIES_CELLS = 44

TWO_TIER_SOURCE_SPEC = {
    'schema_version': 1, 'suite': 'kv', 'mode': 'standard-with-live-nvmeof', 'seed': 1775,
    'repeats': 1, 'value_sizes': [64, 256, 1024, 8192, 65536],
    'backends': ['tidehunter_nvme_rdma'], 'keys': 4096,
    'native_durability_cohort': False,
    'max_cases': TWO_TIER_SOURCE_CELLS, 'offered_rates': [1000, 10000, 50000],
    'offered_seconds': 8, 'case_deadline_seconds': 600,
    'hard_deadline_seconds': FLEET_SECONDS, 'export_reserve_seconds': 900,
    'headline_repeats': TWO_TIER_HEADLINE_REPEATS,
    'queue_cells': TWO_TIER_QUEUE_CELLS,
    'tiers': ['synchronous', 'native'],
    'cohorts': ['primary_rf1', 'cold_os_cache'],
    'cache': ['off'],
    'client_shards': 1, 'oracle_presence': 'legacy',
    # W1 parity: the distributed owner WAL runs the native geometry (128 MiB
    # fragments in 10 GiB files) instead of the earlier research geometry, so the
    # write cells compare the same WAL geometry as their native twin.
    'owner_wal_geometry': 'native_default',
    'capture_block_sizes': True,
    # Reads never touch the durability path, so one native-tier copy of every pure
    # read cell stays, marked read-path-tier-independent, and its synchronous copy
    # is dropped. Write-only and mixed cells keep both tiers.
    'drop_synchronous_reads': True,
    # Reviewed one-variable probes appended after the historical cells. Each
    # clone keeps the source cell's workload and changes only the named fields.
    'cell_series': TWO_TIER_CELL_SERIES,
    'legacy_case_ids': {
        'prefix': '5o-',
        'numbers': {
            'tidehunter_nvme_rdma-65536-read-concurrent-primary_rf1-r0': 284,
            'tidehunter_nvme_rdma-8192-read-many32-primary_rf1-r0': 286,
            'tidehunter_nvme_rdma-1024-offered-50000-primary_rf1-r0': 288,
            'tidehunter_nvme_rdma-65536-point-mixed-primary_rf1-r0': 290,
            'tidehunter_nvme_rdma-65536-write-concurrent-primary_rf1-r0': 292,
            'tidehunter_nvme_rdma-1024-read-many32-primary_rf1-r0': 294,
            'tidehunter_nvme_rdma-64-point-mixed-primary_rf1-r0': 296,
            'tidehunter_nvme_rdma-8192-write-concurrent-primary_rf1-r0': 298,
            'tidehunter_nvme_rdma-65536-write-batch32-primary_rf1-r0': 300,
            'tidehunter_nvme_rdma-8192-point-mixed-primary_rf1-r0': 302,
            'tidehunter_nvme_rdma-256-point-mixed-primary_rf1-r0': 304,
            'tidehunter_nvme_rdma-256-read-concurrent-primary_rf1-r0': 306,
            'tidehunter_nvme_rdma-256-write-batch32-primary_rf1-r0': 308,
            'tidehunter_nvme_rdma-1024-point-mixed-primary_rf1-r0': 310,
            'tidehunter_nvme_rdma-65536-read-many32-primary_rf1-r0': 312,
            'tidehunter_nvme_rdma-64-write-concurrent-primary_rf1-r0': 314,
            'tidehunter_nvme_rdma-256-write-concurrent-primary_rf1-r0': 316,
            'tidehunter_nvme_rdma-256-read-many32-primary_rf1-r0': 318,
            'tidehunter_nvme_rdma-8192-read-concurrent-primary_rf1-r0': 320,
            'tidehunter_nvme_rdma-1024-offered-10000-primary_rf1-r0': 322,
            'tidehunter_nvme_rdma-64-write-batch32-primary_rf1-r0': 324,
            'tidehunter_nvme_rdma-8192-write-batch32-primary_rf1-r0': 326,
            'tidehunter_nvme_rdma-1024-read-concurrent-primary_rf1-r0': 328,
            'tidehunter_nvme_rdma-1024-write-batch32-primary_rf1-r0': 330,
            'tidehunter_nvme_rdma-1024-zipf-read-primary_rf1-r0': 332,
            'tidehunter_nvme_rdma-64-read-concurrent-primary_rf1-r0': 334,
            'tidehunter_nvme_rdma-64-read-many32-primary_rf1-r0': 336,
            'tidehunter_nvme_rdma-1024-offered-1000-primary_rf1-r0': 338,
            'tidehunter_nvme_rdma-1024-write-concurrent-primary_rf1-r0': 340,
            'tidehunter_nvme_rdma-65536-cold-os-large-cold_os_cache-r0': 348,
        },
    },
}
TWO_TIER_FLOOR_CELLS = workflow_input.cloud_campaign.FLOOR_CELLS_V1
TWO_TIER_FLOOR_TWIN_CELLS = workflow_input.cloud_campaign.FLOOR_TWIN_CELLS_V1

TWO_TIER_SOURCE_MATRIX_SHA256 = '6c7c0ba07233d62f5b471fbae9dcb25a386ef0729f7e1c27c6cb9dca6f955ee2'
# The launch matrix: the reviewed source without its two cold-OS-cache cells.
# The legacy number 348 named only those cells, so it is not part of the 70-cell
# mapping; every other cell keeps its exact id, fields and legacy number.
TWO_TIER_CELLS = 108
TWO_TIER_SPEC = copy.deepcopy(TWO_TIER_SOURCE_SPEC)
TWO_TIER_SPEC['cohorts'] = ['primary_rf1']
TWO_TIER_SPEC['max_cases'] = TWO_TIER_CELLS
TWO_TIER_SPEC['legacy_case_ids']['numbers'].pop(
    'tidehunter_nvme_rdma-65536-cold-os-large-cold_os_cache-r0')
TWO_TIER_MATRIX_SHA256 = 'd0f1185155fa43b7fa16c7bbeb33d853440487cb0332b732d2a28c816cd419ec'

# Native single-host twin. The 68 mirrorable distributed cells map one to one
# onto 68 native cells on one z4m-highmem-16 host: the same profile, operation
# mix, value size, keys, seed, concurrency, warmup and measurement counts,
# offered rate and window, repeat index, oracle rule and one client shard, with
# both caches off. The four queue-width probes (live NVMe-oF queues 8 and 16)
# have no native counterpart and are not mirrored. The only differences are the
# backend, the case-id prefix and the durability arm. The distributed `native`
# tier acknowledges before its sync, so its native twin runs `page_cache`; the
# distributed `synchronous` tier persists once per covering group, so its twin
# runs `value_wal_group_barrier`. Native runs in one process on one host, which
# is the topology difference this campaign labels.
NATIVE_TWIN_CELLS = 96
# The launched native-twin matrix is the mirrored cells plus the two local-SSD
# floor cells (cloud_campaign.FLOOR_TWIN_CELLS_V1). Campaign accounting uses the
# launched count; the mirrored count names the derivation digest only.
NATIVE_TWIN_LAUNCH_CELLS = NATIVE_TWIN_CELLS + len(
    workflow_input.cloud_campaign.FLOOR_TWIN_CELLS_V1)
NATIVE_TWIN_WINDOW_HOURS = 4
# Same measured per-cell model as the distributed cells: 0.635 min per cell from
# the 2026-11-30 relaunch, raised to 0.7 min for the ten-second probes, which
# leaves 122.9 min of spare inside the twin's four-hour window.
NATIVE_TWIN_CELL_MINUTES = 0.7
# One host: 900 s runtime preparation + 900 s export reserve + 720 s campaign
# margin = 2520 s, rounded up to 45 minutes.
NATIVE_TWIN_FLEET_MINUTES = 45
# The whole-hour window must clear the model by this reviewed margin.
NATIVE_TWIN_MARGIN_MINUTES = 15
NATIVE_TWIN_MATRIX_SHA256 = 'b0380aca290d2cda0c887e5c5a53ae071020d7542fd1205dd3f58a0f9536f103'
# The launch matrix adds the two local-SSD floor cells to the derived twin.
NATIVE_TWIN_LAUNCH_SHA256 = '3fe25d630c93f741c5aa4915c8ee3e0d440a0e06f9854314f4abf43f2f9c3810'
NATIVE_TWIN_SPEC = {
    'schema_version': 1, 'suite': 'kv', 'mode': workflow_input.cloud_campaign.NATIVE_TWIN_MODE,
    'seed': 1775, 'repeats': 1, 'value_sizes': [64, 256, 1024, 8192, 65536],
    'backends': ['native'], 'keys': 4096, 'max_cases': NATIVE_TWIN_CELLS,
    'offered_rates': [1000, 10000, 50000], 'offered_seconds': 8,
    'case_deadline_seconds': 600, 'hard_deadline_seconds': FLEET_SECONDS,
    'export_reserve_seconds': 900,
    # One coordinator host and no owners: the native client runs in process.
    'owner_hosts': 0, 'machine_type': workflow_input.cloud_campaign.NATIVE_TWIN_MACHINE,
    'topology': workflow_input.cloud_campaign.NATIVE_TWIN_TOPOLOGY,
    'capture_block_sizes': True,
    'native_twin': {
        'source_spec': {key: copy.deepcopy(value) for key, value in TWO_TIER_SOURCE_SPEC.items()
                        if key != 'suite'},
        'source_matrix_sha256': TWO_TIER_SOURCE_MATRIX_SHA256,
        'matrix_sha256': NATIVE_TWIN_MATRIX_SHA256,
        'case_prefix': workflow_input.cloud_campaign.NATIVE_TWIN_CASE_PREFIX,
        'durability': dict(workflow_input.cloud_campaign.NATIVE_TWIN_DURABILITY),
        'case_labels': dict(workflow_input.cloud_campaign.NATIVE_TWIN_CASE_LABELS),
        'native_wal_geometry': workflow_input.cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY,
    },
}
# Performance-plan experiment (checkpoint-work/research/PERF-PLAN-2026-11-29.md,
# items 1, 2, 3 and 5). One base read cell and one-variable controls around it
# on the reviewed six-host layout. The cell list lives in
# `cloud_campaign.PERF_CELLS_V1`; the digest below binds its exact order, ids
# and knob values. The transport decomposition runs inside the same window and
# adds no cells.
PERF_WINDOW_HOURS = 4
PERF_CELL_MINUTES = 2.6
PERF_FLEET_MINUTES = 45
PERF_DIAGNOSTIC_MINUTES = 25
PERF_SPEC = {
    'schema_version': 1, 'suite': 'kv', 'mode': 'standard-with-live-nvmeof', 'seed': 1775,
    'repeats': 1, 'value_sizes': [8192], 'backends': ['tidehunter_nvme_rdma'], 'keys': 65536,
    'native_durability_cohort': False,
    'max_cases': workflow_input.cloud_campaign.PERF_CELL_COUNT,
    'offered_rates': [1000, 10000, 50000], 'offered_seconds': 8,
    'case_deadline_seconds': 600,
    'hard_deadline_seconds': FLEET_SECONDS, 'export_reserve_seconds': 900,
    'perf_variant': workflow_input.cloud_campaign.PERF_VARIANT,
    'perf_diagnostics': True, 'owner_hosts': 5,
}
PERF_MATRIX_SHA256 = '80c15a208980f0ba2e8fc135719cee32ca6a900487ff53b77945bce653718d2d'

# Matrix digests bind the exact reviewed job order and content.
FOCUSED_MATRIX_SHA256 = {
    'nvmeof_path_compact': '8596d2b1c97a6d36bf69aeffc3cf705ff597e7cc169811804d6c4c24180e6cae',
    'nvmeof_path_core': 'b101ca7a5e39d80fcfc7698759bd4f03500470c248b163d198cb359c5f4ff284',
    'nvmeof_path_fix': '0dac463ba1d7daf4e5aad28cfd50ab2f9979078b74371c75d6161a73e7c87740',
    'nvmeof_first_put': 'bc17406e8712b9ad7f49662554bcca316cff7c87774216c39c5cc42aebe1efdc',
    'nvmeof_contracts': 'cb960b1bcddd75fe950d5648b79644b217f3243e1fa6e45b3b427c5964ea699a',
    'nvmeof_contracts_crossing': 'df39156bd7680bb8702a4270f87ea98a68af9321564e2634f54a7d09170db150',
    'nvmeof_contracts_crossing2': 'a51a42c7606fbc98afa436fca1695ce621cce20603f6497b9baa2b75a4af2ea9',
    'nvmeof_parallel_writes': '64def2342711b6f17b65796ff907fcc6b390c9d7cee9e93ed85d8623c8e32aa4',
    'nvmeof_single_caller': '294b50957b21d6acafadcf1b682c71d1b424524a144ecd6c2c18e2b1cc40fd4e',
    'nvmeof_f6': '1186674f1706550f0faaac6d7852dcee711b43dba8c87b22be4dd071d768e8a7',
    'nvmeof_f6b': 'f5e680e6959f3a74369bae97c21354b6dc2911f0b6e15f048c6e7172e4c823de',
    'nvmeof_f8': '30e7121a926003ebe18e691425db063c4093a942efdf5528913003720b9d5e1a',
    'nvmeof_f7_highmem32': '25ef27bc334edc0d07a84061427893063e162f16f8f1a986ea99d758ca2c05dd',
    'nvmeof_reads_geometry': '329fc9c24a1d0cca27dd0368535f294dcd82e266f8415cfc1c00cf66b9cf9b0a',
    'nvmeof_reads_geometry_rest': 'c2dca3767f92ad198cc2b4529b21a964032829dace6dd432a383ac9c9488305e',
    'nvmeof_reads_geometry_rest2': '1614f7de371b6127d0691a3141c9bc44bc51b32a56ec6bbd7405ab686d630be7',
    'valkey_rdma_reads': 'fbbecb9ecba897a624c388dc7ab51fe080fd2ce3363edfebf4b6069c5454c0a2',
    'nvmeof_f9_tools': '68915419fabaa9f74f52c3f4f29beedbf1aa64550c81109682bc0db1eada682d',
    'nvmeof_p9_small_put': 'e4c667a6080f8cc19efc3b35ba4ed7120d864a7d20c0eca12b998e753095f176',
    'nvmeof_p9_write_engine': '7e9089717674ec2980a652984005bf6c210a52a21d94e3ba393e12ed47b275b9',
    'nvmeof_p13_write_engine': '674cd71e117824550abb4624747e462b739cb9535912b5a6415782e186e03d18',
    REDRAIN_AB_SELECTION: '36681e83990a39f3c36e730d805e05f1f58f3ecf5a67bf64b49888e45795e152',
    q0_campaign.SELECTION: 'ec7b1e585125b53a952b97f8da54b4fb10376c9b54db1f45163c8d442b9a82ec',
}
REVIEWED_SPECS = {
    selection: {
        'schema_version': 1, 'suite': 'kv', 'mode': 'focused', 'selection': selection,
        'matrix_sha256': digest, 'job_count': count, 'seed': 1775, 'repeats': 3,
        'backends': ['native', 'tidehunter_nvme_rdma'],
        'keys': 4096, 'max_cases': count, 'direct_control_arm': True,
        'case_deadline_seconds': 600, 'hard_deadline_seconds': FLEET_SECONDS,
        'export_reserve_seconds': EXPORT_RESERVE_SECONDS,
        'diagnostics': {'write_profile_limit': 256, 'read_profile_limit': 256, 'write_timeline_limit': 8192},
        'owner_hosts': 1,
    }
    for selection in NVMEOF_PATH_SELECTIONS if selection not in workflow_input.cloud_campaign.M3_SELECTIONS
    for digest, count in [(FOCUSED_MATRIX_SHA256[selection], workflow_input.cloud_campaign.FOCUSED_COUNTS[selection])]
}
REVIEWED_SPECS['valkey_rdma_reads'] = {
    **copy.deepcopy(REVIEWED_SPECS['nvmeof_parallel_writes']),
    'selection': 'valkey_rdma_reads', 'job_count': 22, 'max_cases': 22,
    'matrix_sha256': FOCUSED_MATRIX_SHA256['valkey_rdma_reads'],
    'backends': ['valkey_rdma', 'tidehunter_nvme_rdma'], 'owner_hosts': 1,
}
REVIEWED_SPECS['nvmeof_f6']['machine_type'] = 'z4m-highmem-16'
REVIEWED_SPECS['nvmeof_f6b']['machine_type'] = 'z4m-highmem-16'
REVIEWED_SPECS['nvmeof_f8']['machine_type'] = 'z4m-highmem-16'
REVIEWED_SPECS['nvmeof_f9_tools'] = {
    **copy.deepcopy(REVIEWED_SPECS['nvmeof_f8']),
    'selection': 'nvmeof_f9_tools', 'job_count': 34, 'max_cases': 34, 'repeats': 1,
    'matrix_sha256': FOCUSED_MATRIX_SHA256['nvmeof_f9_tools'],
    'backends': ['native', 'tidehunter_nvme_rdma'], 'owner_hosts': 1,
}
REVIEWED_SPECS['nvmeof_f7_highmem32'].update(
    machine_type='z4m-highmem-32', backends=['tidehunter_nvme_rdma'])

# One immutable matrix and one fleet size per M3 selection.
M3_MATRIX_BINDINGS = {
    1: ("nvmeof_m3_t1", 8, "df343feef5fc4568d44e98f28ad1486f5882e559ac23d935ea6a4ac4b5a5ac21"),
    2: ("nvmeof_m3_t2_2", 8, "115bc93da0f8bca91cd1c5c09214e9ef5c4d91153f940218f7fef0cf0fff548a"),
    5: ("nvmeof_m3_t2_5", 8, "9ec5b0dcf21131e3e4c1296862561a2660389b30aed0cbac18f548cc18cbf094"),
}
for owners, (selection, count, digest) in M3_MATRIX_BINDINGS.items():
    REVIEWED_SPECS[selection] = {
        **copy.deepcopy(REVIEWED_SPECS["nvmeof_f8"]),
        "selection": selection, "owner_hosts": owners, "job_count": count, "max_cases": count,
        "matrix_sha256": digest, "backends": ["tidehunter_nvme_rdma"],
        "case_deadline_seconds": max(job["measurement_sizing"]["case_deadline_seconds"]
                                     for job in workflow_input.cloud_campaign.make_focused_matrix(selection)),
    }
    FOCUSED_MATRIX_SHA256[selection] = digest

REVIEWED_SPECS["nvmeof_p9_small_put"] = {
    **copy.deepcopy(REVIEWED_SPECS["nvmeof_m3_t2_5"]),
    "selection": "nvmeof_p9_small_put", "job_count": 7, "max_cases": 7, "repeats": 2,
    "matrix_sha256": FOCUSED_MATRIX_SHA256["nvmeof_p9_small_put"],
    "case_deadline_seconds": 386,
    "diagnostics": {"write_timeline_limit": 2048, "write_timeline_sample_every": 256},
}
REVIEWED_SPECS["nvmeof_p9_write_engine"] = {
    **copy.deepcopy(REVIEWED_SPECS["nvmeof_m3_t2_2"]),
    "selection": "nvmeof_p9_write_engine", "owner_hosts": 2, "job_count": 18, "max_cases": 18, "repeats": 1,
    "matrix_sha256": FOCUSED_MATRIX_SHA256["nvmeof_p9_write_engine"],
    "case_deadline_seconds": 600, "arms": ["file"],
}
REVIEWED_SPECS["nvmeof_p13_write_engine"] = {
    **copy.deepcopy(REVIEWED_SPECS["nvmeof_p9_write_engine"]),
    "selection": "nvmeof_p13_write_engine", "job_count": 50, "max_cases": 50,
    "reservation_hours": 5.5, "hard_deadline_seconds": 19800,
    "matrix_sha256": FOCUSED_MATRIX_SHA256["nvmeof_p13_write_engine"],
}
REVIEWED_SPECS[REDRAIN_AB_SELECTION] = {
    **{key: copy.deepcopy(value) for key, value in REVIEWED_SPECS["nvmeof_m3_t2_2"].items()
       if key != "diagnostics"},
    "selection": REDRAIN_AB_SELECTION, "job_count": 20, "max_cases": 20, "repeats": 2,
    "reservation_hours": 4.5, "hard_deadline_seconds": 16200, "case_deadline_seconds": 386,
    "matrix_sha256": FOCUSED_MATRIX_SHA256[REDRAIN_AB_SELECTION],
}
REVIEWED_SPECS[q0_campaign.SELECTION] = {
    **copy.deepcopy(REVIEWED_SPECS[REDRAIN_AB_SELECTION]),
    'selection': q0_campaign.SELECTION, 'machine_type': 'z4m-highmem-16',
    'job_count': 60, 'max_cases': 60, 'repeats': q0_campaign.REPEATS,
    'reservation_hours': q0_campaign.RESERVATION_HOURS,
    'hard_deadline_seconds': q0_campaign.RESERVATION_HOURS * 3600,
    'matrix_sha256': FOCUSED_MATRIX_SHA256[q0_campaign.SELECTION],
}
SELECTED_MATRIX_SHA256 = {
    "nvmeof_p13_write_engine": {
        "file": "fd9a0184200cb938a0a81407aaf3a7a38aa5956bd73b10337bf3e2521c9d490c",
        "prewritten": "2080413ba4e1fb6202fc6d4510d45dfbc141678ca4d6ebbc75be33c2047eb43d",
    },
}


def m3_spec(owner_hosts):
    if type(owner_hosts) is not int or owner_hosts not in M3_MATRIX_BINDINGS:
        raise ValueError("M3 requires one, two or five owner VMs")
    selection = M3_MATRIX_BINDINGS[owner_hosts][0]
    return copy.deepcopy(REVIEWED_SPECS[selection])


def _utc(seconds):
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).isoformat(timespec='seconds')


def _run_id():
    return 'bench-' + uuid.uuid4().hex[:16]


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _json(value):
    return campaign.json_bytes(value)

# Campaign B (GCP, 2026-12): the reviewed campaign-B specifications - the W1,
# W2 and twin windows, the W3 window and the W3 GCP rehearsal. Their matrix
# digests are computed from the canonical job lists, never retyped.
FOCUSED_MATRIX_SHA256["campaign_b_w1"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w1")))
FOCUSED_MATRIX_SHA256["campaign_b_w2"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w2")))
FOCUSED_MATRIX_SHA256["campaign_b_twin"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_twin")))
FOCUSED_MATRIX_SHA256["campaign_b_w3"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w3")))
FOCUSED_MATRIX_SHA256["campaign_b_w3_rehearsal"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w3_rehearsal")))
FOCUSED_MATRIX_SHA256["campaign_b_w4_paper_native"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_native")))
FOCUSED_MATRIX_SHA256["campaign_b_w4_paper_dist"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_dist")))
FOCUSED_MATRIX_SHA256["campaign_b_w4_paper_rehearsal"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_rehearsal")))
FOCUSED_MATRIX_SHA256["campaign_b_w4_k"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_k")))
FOCUSED_MATRIX_SHA256["campaign_b_w4_k_rehearsal"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_k_rehearsal")))
FOCUSED_MATRIX_SHA256["campaign_b_w4_k_twin"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_k_twin")))
FOCUSED_MATRIX_SHA256["campaign_b_w4_k_twin_k3"] = _digest(_json(
    workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_k_twin_k3")))

CAMPAIGN_B_HOST_SETUP = {'apply': True, 'dirty_bytes': 2147483648,
                         'dirty_background_bytes': 536870912}

REVIEWED_SPECS["campaign_b_w1"] = {
    'schema_version': 1, 'suite': 'kv', 'mode': 'standard-with-live-nvmeof',
    'selection': 'campaign_b_w1',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w1"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w1"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w1"],
    'seed': 1775, 'repeats': 1,
    'backends': ['tidehunter_nvme_rdma'], 'keys': 4096, 'direct_control_arm': True,
    'case_deadline_seconds': 600, 'hard_deadline_seconds': 10800,
    'export_reserve_seconds': EXPORT_RESERVE_SECONDS, 'reservation_hours': 3,
    'owner_hosts': 5,
    'continue_on_case_failure': True, 'max_failed_cases': 3,
    'case_telemetry': True,
    'host_setup': {**CAMPAIGN_B_HOST_SETUP, 'owner_page_cache_bytes': None,
                   'twin_page_cache_bytes': None},
}
REVIEWED_SPECS["campaign_b_w2"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w1"]),
    'selection': 'campaign_b_w2',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w2"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w2"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w2"],
    'case_deadline_seconds': 3600, 'hard_deadline_seconds': 14400,
    'reservation_hours': 4,
    'host_setup': {**CAMPAIGN_B_HOST_SETUP, 'owner_page_cache_bytes': 17179869184,
                   'twin_page_cache_bytes': None},
}
REVIEWED_SPECS["campaign_b_twin"] = {
    'schema_version': 1, 'suite': 'kv', 'mode': workflow_input.cloud_campaign.NATIVE_TWIN_MODE,
    'selection': 'campaign_b_twin',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_twin"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_twin"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_twin"],
    'seed': 1775, 'repeats': 1,
    'backends': ['native'], 'keys': 4096, 'direct_control_arm': True,
    # The native surcharge 297 is calibrated for this window (ceiling 1612 −
    # compute 1315 = 297), exactly as in the reviewed native-twin campaign.
    # The reviewed-jobs path pins this document without window normalization,
    # and expected_case_count mirrors that skip for the campaign-B selections,
    # so the hard deadline stays at the reviewed 10800 under the 4 h window.
    'case_deadline_seconds': 3600, 'hard_deadline_seconds': 10800,
    'export_reserve_seconds': EXPORT_RESERVE_SECONDS, 'reservation_hours': 4,
    # One coordinator host and no owners: the native client runs in process.
    'owner_hosts': 0,
    'topology': workflow_input.cloud_campaign.NATIVE_TWIN_TOPOLOGY,
    'native_twin': {'native_wal_geometry': workflow_input.cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY},
    'continue_on_case_failure': True, 'max_failed_cases': 3,
    'case_telemetry': True,
    'host_setup': {**CAMPAIGN_B_HOST_SETUP, 'owner_page_cache_bytes': None,
                   'twin_page_cache_bytes': 85899345920},
}
# W3 re-runs the sealed five-owner matrix (minus the seven floor cells W1
# measured) under the campaign-B source fixes. The window is four hours, the
# W2 pattern: the dry-run model is 103 x 0.7 + 45 = 117.1 min and the
# reviewed sizing rule needs at least 1.3 x the modeled cell time plus 30 min
# (123.7 min); at the measured 1.5-2.5 min-per-case GCP pace, 103 cells plus
# fleet setup run 165-268 min, so four hours removes the hard-deadline abort
# risk. Billing follows actual fleet time.
REVIEWED_SPECS["campaign_b_w3"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w1"]),
    'selection': 'campaign_b_w3',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w3"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w3"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w3"],
    'case_deadline_seconds': 600, 'hard_deadline_seconds': 14400,
    'reservation_hours': 4,
}
# The W3 rehearsal launches on GCP on the real W3 layout (one coordinator +
# five owners) so one short fleet shows every W3 failure at once: every cell
# must run, so the failure bound is the cell count. Two hours: the model is
# 33 x 0.7 + 45 = 68.1 min and the measured GCP pace runs 33 cells plus fleet
# setup in 60-93 min. At two hours the standard six-host surcharge 889 fits
# the ceiling slack exactly (4834 - 3945), so no special quote exists.
REVIEWED_SPECS["campaign_b_w3_rehearsal"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w3"]),
    'selection': 'campaign_b_w3_rehearsal',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w3_rehearsal"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w3_rehearsal"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w3_rehearsal"],
    'max_failed_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w3_rehearsal"],
    'reservation_hours': 2, 'hard_deadline_seconds': 7200,
}
# W4 paper replica windows. The scale is set in paper_campaign
# (PAPER_HOST_RAM_BYTES / PAPER_DATA_BYTES): no host is memory-capped, and the
# 150 GB dataset exceeds the native host's RAM. The native window is a one-host
# fleet (the native twin layout); the distributed and rehearsal windows are the
# six-host campaign-B layout. A case subset runs per window through
# skip_case_ids, because the three sizes exceed one six-hour window.
REVIEWED_SPECS["campaign_b_w4_paper_native"] = {
    'schema_version': 1, 'suite': 'kv', 'mode': workflow_input.cloud_campaign.NATIVE_TWIN_MODE,
    'selection': 'campaign_b_w4_paper_native',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w4_paper_native"],
    'job_count': len(workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_native")),
    'max_cases': len(workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_native")),
    'seed': 1775, 'repeats': 1,
    'backends': ['native'], 'keys': 4096, 'direct_control_arm': True,
    # One coordinator host and no owners: the paper native client runs in process.
    'case_deadline_seconds': 19800, 'hard_deadline_seconds': 21600,  # 150 GB 64 B case: fill at half the 200k/s plan, cooldown, 13 x ~400 s
    'export_reserve_seconds': EXPORT_RESERVE_SECONDS, 'reservation_hours': 6,
    'owner_hosts': 0,
    'topology': workflow_input.cloud_campaign.NATIVE_TWIN_TOPOLOGY,
    'native_twin': {'native_wal_geometry': workflow_input.cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY},
    'continue_on_case_failure': True, 'max_failed_cases': 3,
    'case_telemetry': True,
    'host_setup': {**CAMPAIGN_B_HOST_SETUP, 'owner_page_cache_bytes': None,
                   'twin_page_cache_bytes': None},
}
REVIEWED_SPECS["campaign_b_w4_paper_dist"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w1"]),
    'selection': 'campaign_b_w4_paper_dist',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w4_paper_dist"],
    'job_count': len(workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_dist")),
    'max_cases': len(workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_dist")),
    'case_deadline_seconds': 19800, 'hard_deadline_seconds': 21600,  # 150 GB 64 B case: 2 h fill at 222k/s, cooldown, 15 x ~400 s
    'reservation_hours': 6,
    'host_setup': {**CAMPAIGN_B_HOST_SETUP,
                   'coordinator_page_cache_bytes': None,
                   'owner_page_cache_bytes': None,
                   'twin_page_cache_bytes': None},
}
REVIEWED_SPECS["campaign_b_w4_paper_rehearsal"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w4_paper_dist"]),
    'selection': 'campaign_b_w4_paper_rehearsal',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w4_paper_rehearsal"],
    'job_count': len(workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_rehearsal")),
    'max_cases': len(workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_rehearsal")),
    'max_failed_cases': len(workflow_input.cloud_campaign.make_focused_matrix("campaign_b_w4_paper_rehearsal")),
    'backends': ['native', 'tidehunter_nvme_rdma'],
    'reservation_hours': 2, 'hard_deadline_seconds': 7200,
    'case_deadline_seconds': 1800,  # largest tiny rehearsal case + margin
    'host_setup': {**CAMPAIGN_B_HOST_SETUP,
                   'coordinator_page_cache_bytes': None,
                   'owner_page_cache_bytes': None,
                   'twin_page_cache_bytes': None},
}

# Parallel-regime windows (PARALLEL-PLAN section 1): three fleets over one
# 360 GB dataset, each with a 4 h reservation. The window documents (matrix,
# machine type, host caps, cell list) are owned by parallel_campaign, so this
# route and the plan cannot describe different fleets.
def _reviewed_parallel_specs():
    import parallel_campaign
    return {selection: parallel_campaign.cloud_spec(selection)
            for selection in parallel_campaign.SELECTIONS}


REVIEWED_SPECS.update(_reviewed_parallel_specs())


# Parallel-pack windows (the fit-73 plan): the same harness with the packing
# arm and 360 GB fills, 2.5 h on the priced fleets and 1 h for the rehearsal.
# The window documents own the machine type, caps and cell list; the review
# table must not describe a different fleet.
def _reviewed_parallel_pack_specs():
    import parallel_pack_campaign
    return {selection: parallel_pack_campaign.cloud_spec(selection)
            for selection in parallel_pack_campaign.SELECTIONS}


REVIEWED_SPECS.update(_reviewed_parallel_pack_specs())


# Device-tier windows: the 360 GB dataset with equal aggregate page-cache
# memory, coordinator read cache 0, and the 4 KiB randread kernel floors.
def _reviewed_device_specs():
    import device_tier_campaign
    return {selection: device_tier_campaign.cloud_spec(selection)
            for selection in device_tier_campaign.SELECTIONS}


REVIEWED_SPECS.update(_reviewed_device_specs())
# W4-K: the kv-research decomposition and A/B on the leased six-host fleet.
# Every cell runs the P-default binary except the explicit D-arm overrides;
# the window dataset is 64 GiB at 1 KiB and the owners are capped so their
# file cache is a 4:1 data-to-cache ratio (the coordinator keeps 32 GiB
# usable). Each live cell refills its own dataset: a 64 GiB fill dominates
# the cell time, so the rehearsal measures the real preload rate before the
# window is scheduled. The dry-run model (26 x 0.7 + 45 = 63.2 min)
# understates it.
REVIEWED_SPECS["campaign_b_w4_k"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w1"]),
    'selection': 'campaign_b_w4_k',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w4_k"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k"],
    # The first W4-K window ran 10 of 26 cells in 2 h (about 9 min per cell:
    # each live cell prepares owners and refills its dataset), so the window
    # is four hours.
    'case_deadline_seconds': 1800, 'hard_deadline_seconds': 14400,
    'reservation_hours': 4,
    'host_setup': {**CAMPAIGN_B_HOST_SETUP, **w4_campaign.host_setup(),
                   'twin_page_cache_bytes': None},
}
# The W4-K rehearsal: one cell per kind at rehearsal scale plus the fio and
# perftest floors. Every cell must run, so the failure bound is the cell
# count.
REVIEWED_SPECS["campaign_b_w4_k_rehearsal"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w4_k"]),
    'selection': 'campaign_b_w4_k_rehearsal',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w4_k_rehearsal"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_rehearsal"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_rehearsal"],
    'max_failed_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_rehearsal"],
    'reservation_hours': 2, 'hard_deadline_seconds': 7200,
}
# The native twin of W4-K: every kv-research measure with a native meaning
# except the K3 cache cohort, on the one-host native twin fleet with the
# same datasets, callers and durations. These cells are page-cache-resident
# on distributed too (like W1), so the host stays uncapped.
REVIEWED_SPECS["campaign_b_w4_k_twin"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_twin"]),
    'selection': 'campaign_b_w4_k_twin',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w4_k_twin"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_twin"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_twin"],
    # The reviewed twin window: one host needs four hours of quote before its
    # price-based ceiling covers the native non-compute surcharge. Billing
    # follows the run, not the reservation.
    'case_deadline_seconds': 1800, 'hard_deadline_seconds': 10800,
    'reservation_hours': 4,
    'host_setup': {**CAMPAIGN_B_HOST_SETUP, 'owner_page_cache_bytes': None,
                   'twin_page_cache_bytes': None},
}
# The K3 cache window of the twin: the six 8 GiB cache cells on the capped
# host. twin_page_cache_bytes = 6 GiB leaves usable memory about 10 GiB
# (the native process/index allowance plus about the distributed owners'
# 2 GiB total value cache); the effective value cache is the case host
# meminfo `Cached` in the report.
REVIEWED_SPECS["campaign_b_w4_k_twin_k3"] = {
    **copy.deepcopy(REVIEWED_SPECS["campaign_b_w4_k_twin"]),
    'selection': 'campaign_b_w4_k_twin_k3',
    'matrix_sha256': FOCUSED_MATRIX_SHA256["campaign_b_w4_k_twin_k3"],
    'job_count': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_twin_k3"],
    'max_cases': workflow_input.cloud_campaign.FOCUSED_COUNTS["campaign_b_w4_k_twin_k3"],
    'host_setup': {**CAMPAIGN_B_HOST_SETUP, 'owner_page_cache_bytes': None,
                   'twin_page_cache_bytes': w4_campaign.W4K_TWIN_K3_PAGE_CACHE_BYTES},
}

CAMPAIGN_B_SEAL_NAMES = {'w1': 'campaign_b_w1', 'w2': 'campaign_b_w2',
                         'twin': 'campaign_b_twin', 'w3': 'campaign_b_w3',
                         'w3-rehearsal': 'campaign_b_w3_rehearsal',
                         'w4-k': 'campaign_b_w4_k',
                         'w4-k-rehearsal': 'campaign_b_w4_k_rehearsal',
                         'w4-k-twin': 'campaign_b_w4_k_twin',
                         'w4-k-twin-k3': 'campaign_b_w4_k_twin_k3',
                         'w4-paper-native': 'campaign_b_w4_paper_native',
                         'w4-paper-dist': 'campaign_b_w4_paper_dist',
                         'w4-paper-rehearsal': 'campaign_b_w4_paper_rehearsal'}


def campaign_b_spec(which, *, rehearsal=False):
    """The submitted specification of one campaign-B window."""
    if which not in CAMPAIGN_B_SEAL_NAMES:
        raise ValueError('unknown campaign-B window: ' + str(which))
    spec = copy.deepcopy(REVIEWED_SPECS[CAMPAIGN_B_SEAL_NAMES[which]])
    if not rehearsal:
        return spec
    # The local rehearsal twin: a 5 GiB dataset, a 5 s measurement bound and
    # one injected failing case. It is never sealed and never admissible in a
    # cloud campaign without the rehearsal flag.
    rehearsal_selection = workflow_input.cloud_campaign.CAMPAIGN_B_REHEARSAL_SELECTION
    spec.update(selection=rehearsal_selection, job_count=5, max_cases=5,
                case_deadline_seconds=600,
                matrix_sha256=_digest(_json(
                    workflow_input.cloud_campaign.make_focused_matrix(rehearsal_selection))),
                host_setup={**spec['host_setup'], 'apply': False})
    return spec


REHEARSAL_SPECS = {'b-twin-rehearsal': campaign_b_spec('twin', rehearsal=True)}


def _rehearsal_spec(spec):
    """The local rehearsal specification equal to this document, if any."""
    if not isinstance(spec, dict):
        return None
    return next((entry for entry in REHEARSAL_SPECS.values() if _json(entry) == _json(spec)), None)


async def _blocking(function, *args, **kwargs):
    """Join in-flight synchronous I/O before propagating cancellation."""
    task = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as cancelled:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except BaseException:
                break
        try:
            task.result()
        except asyncio.CancelledError:
            # The worker saw the stop flag (for example the campaign mailbox
            # wait) and ended itself; the caller's cancellation is the result.
            raise cancelled
        except BaseException as failure:
            raise BaseExceptionGroup('cancelled while artifact I/O failed', [cancelled, failure])
        raise


async def _joined_waiters(waiters):
    """Fail fast, but join every waiter and its in-flight artifact I/O first."""
    tasks = [asyncio.create_task(waiter) for waiter in waiters]
    try:
        return await asyncio.gather(*tasks)
    except BaseException as first:
        for task in tasks:
            if not task.done():
                task.cancel()
        joined = asyncio.gather(*tasks, return_exceptions=True)
        while not joined.done():
            try:
                await asyncio.shield(joined)
            except asyncio.CancelledError:
                # A repeated caller cancellation must not abandon artifact I/O.
                continue
        failures = []
        for result in joined.result():
            if not isinstance(result, BaseException) or result is first:
                continue
            if isinstance(result, BaseExceptionGroup):
                _, result = result.split(asyncio.CancelledError)
            if result is not None and not isinstance(result, asyncio.CancelledError):
                failures.append(result)
        if failures:
            raise BaseExceptionGroup('phase waiter and peer failures', [first, *failures])
        raise


class _StoreApi:
    def __init__(self, store, bucket):
        self.store, self.bucket = store, bucket

    def objects(self, bucket):
        if bucket != self.bucket:
            raise ValueError('unexpected artifact bucket')
        return self.store


class _ChildFile(campaign.StateFile):
    """Make each child save durable as part of the single parent snapshot."""
    def __init__(self, parent_path, parent, name):
        self.parent_path, self.parent, self.name = parent_path, parent, name

    def persist(self, state):
        self.parent['children'][self.name] = state
        campaign.save(self.parent_path, self.parent)


def _record(path, state, phase):
    state['phase'] = phase
    campaign.save(path, state)


def reservation_seconds(spec):
    hours = spec.get('reservation_hours', 6)
    reviewed_hours = REVIEWED_SPECS.get(spec.get('selection'), {}).get('reservation_hours')
    # Only explicitly reviewed durations may use a fractional hour.
    if type(reviewed_hours) is float and type(hours) is float and hours == reviewed_hours:
        return int(hours * 3600)
    # The five-owner window is a reviewed fractional duration of its own: two and
    # a half hours, the smallest window that holds the 119-cell model of 0.7 min
    # per cell plus the 45 min fleet overhead and the 15 min margin.
    if (type(hours) is float and hours == TWO_TIER_WINDOW_HOURS
            and spec.get('legacy_case_ids') == TWO_TIER_SPEC['legacy_case_ids']):
        return int(hours * 3600)
    if type(hours) is int and reviewed_hours == 1 and hours == 1:
        # One explicitly reviewed one-hour window: the parallel rehearsal.
        return 3600
    if type(hours) is int and hours == 1 and spec.get('selection') in ('fair_store_rerun', 'fair_scaling_queues'):
        # The distributed store cells alone take a fraction of an hour.
        return 3600
    if type(hours) is not int or not 2 <= hours <= 6:
        raise ValueError('reservation_hours must be an integer from 2 to 6')
    return hours * 3600


def reservation_quote(spec, machine, seconds=None):
    duration = reservation_seconds(spec) if seconds is None else seconds
    if type(duration) is not int or duration <= 0:
        raise ValueError('a reservation window must be a positive integer')
    rate = sum(MACHINE_RATE_NANODOLLARS[item] for item in fleet_roles.machine_types(spec, machine))
    compute = (rate * duration * 100 + 3600 * 10**9 - 1) // (3600 * 10**9)
    ceiling = (compute * CEILING_CENTS + COMPUTE_CENTS - 1) // COMPUTE_CENTS
    return duration, compute, ceiling


CAMPAIGN_CAP_WATCH_STOP_USD = 1190.0


def admit_campaign_cap(ceiling_cents, *, value=None,
                       watch_stop_usd=CAMPAIGN_CAP_WATCH_STOP_USD):
    """Refuse a fleet whose ceiling crosses the campaign cap or the watch stop.

    `reserve` compares the run against the weekly limit only, and `budget.json`
    `campaign.spent_usd` is read by `gcp_budget.admit_campaign`, which the
    manual path never calls. This gate is the only place the campaign cap and
    the watch stop are enforced. `value` is the parsed budget document; the
    reviewed file next to this module is read when it is absent.
    """
    if type(ceiling_cents) is not int or ceiling_cents <= 0:
        raise ValueError('a campaign ceiling must be a positive integer')
    if type(watch_stop_usd) not in (int, float) or watch_stop_usd < 0:
        raise ValueError('watch_stop_usd must be a nonnegative USD amount')
    campaign = gcp_budget._campaign(value if value is not None else gcp_budget.load())
    spent = gcp_budget._cents(campaign['spent_usd'])
    cap = gcp_budget._cents(campaign['cap_usd'])
    stop = gcp_budget._cents(watch_stop_usd)
    limit = min(cap, stop)
    total = spent + ceiling_cents
    if total > limit:
        raise ValueError(
            f'campaign cap: ${spent / 100:.2f} spent + ${ceiling_cents / 100:.2f} '
            f'fleet ceiling exceeds ${limit / 100:.2f} '
            f'(cap ${cap / 100:.2f}, watch stop ${stop / 100:.2f})')
    return {'spent_cents': spent, 'ceiling_cents': ceiling_cents, 'total_cents': total,
            'cap_cents': cap, 'watch_stop_cents': stop, 'limit_cents': limit}


def reviewed_window_spec(spec):
    """Normalize only the reviewed reservation window, not the workload."""
    if not isinstance(spec, dict):
        return spec
    seconds = reservation_seconds(spec)
    if 'reservation_hours' not in spec:
        return spec
    if spec.get('hard_deadline_seconds') not in (FLEET_SECONDS, seconds):
        raise ValueError('hard deadline differs from reservation window')
    return {**{key: value for key, value in spec.items() if key != 'reservation_hours'},
            'hard_deadline_seconds': FLEET_SECONDS}


def q0_spec(case_binaries):
    """Bind the fixed workload to the exact sealed binaries for this fleet."""
    selection = q0_campaign.SELECTION
    template = copy.deepcopy(REVIEWED_SPECS[selection])
    jobs = workflow_input.cloud_campaign.make_focused_matrix(selection)
    if len(jobs) != template['job_count'] or _digest(_json(jobs)) != template['matrix_sha256']:
        raise ValueError('Q0 workload differs from the reviewed matrix')
    selected, attribution = q0_campaign.select_cases(jobs, case_binaries)
    return {**template, 'case_binaries': copy.deepcopy(case_binaries),
            'bisect_revisions': attribution, 'job_count': len(selected),
            'max_cases': len(selected), 'matrix_sha256': _digest(_json(selected))}


def q0_quote(spec):
    """Quote the measured historical case-wall model, including P13 fixed reserves."""
    jobs = _reviewed_jobs(spec)
    if spec.get('selection') != q0_campaign.SELECTION:
        raise ValueError('Q0 quote requires the selected Q0 matrix')
    replay = sum(job['case_kind'] == 'mainnet_replay' for job in jobs)
    cases = len(jobs)
    put = cases - replay
    fixed = (qualify.M3_PAIR_SECONDS + PAIR_CLEANUP_SECONDS + PREPARATION_SECONDS
             + EXPORT_RESERVE_SECONDS + CAMPAIGN_MARGIN_SECONDS)
    modeled = put * q0_campaign.PUT_MODEL_SECONDS + replay * q0_campaign.REPLAY_MODEL_SECONDS + fixed
    reservation, compute, ceiling = reservation_quote(spec, spec['machine_type'])
    guard = reservation - q0_campaign.GUARD_MARGIN_SECONDS
    if guard - modeled < q0_campaign.MINIMUM_GUARD_SLACK_SECONDS:
        raise ValueError('Q0 empirical time model lacks required guard slack')
    archive = sum(job['measurement_sizing']['expected_archive_bytes'] for job in jobs)
    if archive > q0_campaign.ARCHIVE_LIMIT_BYTES:
        raise ValueError('Q0 sample archive exceeds reviewed bound')
    return {'cases': cases, 'put_cases': put, 'replay_cases': replay,
            'case_model_seconds': modeled - fixed, 'fixed_reserve_seconds': fixed,
            'model_seconds': modeled, 'reservation_seconds': reservation,
            'guard_seconds': guard, 'guard_slack_seconds': guard - modeled,
            'compute_cents': compute, 'surcharge_cents': ceiling - compute, 'ceiling_cents': ceiling,
            'modeled_archive_bytes': archive}


def _reviewed_jobs(spec):
    if isinstance(spec, dict) and 'rehearsal' in spec:
        raise ValueError('the local rehearsal flag is not admissible in a cloud campaign')
    if (isinstance(spec, dict) and isinstance(spec.get('selection'), str)
            and spec['selection'].startswith('fair_')):
        # The fair campaign owns its fleet documents in fair_campaign; the
        # window fields (reservation and deadline) are the only free ones.
        import fair_campaign
        jobs = fair_campaign.admit_spec(spec)
        if (len(jobs) != spec['job_count']
                or _digest(_json(jobs)) != spec['matrix_sha256']):
            raise ValueError('fair fleet matrix differs from the reviewed specification')
        return jobs
    if isinstance(spec, dict) and spec.get('selection') == Q1_PROFILE:
        raise ValueError('nvmeof_q1 is offline-only until the Q1 workload and guest adapters land; use q1_admit.py')
    if isinstance(spec, dict) and spec.get('selection') == q0_campaign.SELECTION:
        if _json(spec) != _json(q0_spec(spec.get('case_binaries'))):
            raise ValueError('an exact reviewed Q0 specification is required')
        return workflow_input.cloud_campaign.q0_matrix(spec)
    if isinstance(spec, dict) and spec.get('native_twin') is not None:
        if spec.get('selection') in ('campaign_b_twin',
                                     workflow_input.cloud_campaign.CAMPAIGN_B_REHEARSAL_SELECTION,
                                     'campaign_b_w4_paper_native',
                                     'campaign_b_w4_k_twin',
                                     'campaign_b_w4_k_twin_k3'):
            # The campaign-B twin and its rehearsal pin their own reviewed
            # documents; the five-owner twin coupling does not apply.
            reviewed = (REVIEWED_SPECS.get(spec['selection'])
                        if spec['selection'] in REVIEWED_SPECS else _rehearsal_spec(spec))
            if reviewed is None or _json(spec) != _json(reviewed):
                raise ValueError('an exact reviewed campaign-B twin specification is required')
            jobs = workflow_input.cloud_campaign.make_focused_matrix(spec['selection'])
            if (len(jobs) != spec['job_count']
                    or _digest(_json(jobs)) != spec['matrix_sha256']):
                raise ValueError('campaign-B twin matrix differs from the reviewed specification')
            return jobs
        if _json(reviewed_window_spec(spec)) != _json(NATIVE_TWIN_SPEC):
            raise ValueError('an exact reviewed native twin specification is required')
        jobs = workflow_input.cloud_campaign.make_matrix(
            {key: value for key, value in spec.items()
             if key not in ('suite', 'reservation_hours')})
        if (len(jobs) != NATIVE_TWIN_CELLS + len(TWO_TIER_FLOOR_TWIN_CELLS)
                or _digest(_json(jobs)) != NATIVE_TWIN_LAUNCH_SHA256):
            raise ValueError('native twin matrix differs from the reviewed specification')
        return jobs
    # P13 and P16 pin the reservation as part of their exact reviews;
    # historical selections retain the legacy variable-window normalization.
    if not isinstance(spec, dict) or spec.get("selection") not in (
            "nvmeof_p13_write_engine", REDRAIN_AB_SELECTION,
            *workflow_input.cloud_campaign.CAMPAIGN_B_SELECTIONS,
            workflow_input.cloud_campaign.CAMPAIGN_B_REHEARSAL_SELECTION,
            *workflow_input.cloud_campaign.PAPER_SELECTIONS):
        spec = reviewed_window_spec(spec)
    # The sealed package separately admits this evidence and cap, not a matrix edit.
    if isinstance(spec, dict) and 'replay_memory' in spec:
        if not isinstance(spec['replay_memory'], dict) or not spec['replay_memory']:
            raise ValueError('invalid replay_memory policy')
        spec = {key: value for key, value in spec.items() if key != 'replay_memory'}
    if isinstance(spec, dict) and 'machine_type' in spec:
        if spec['machine_type'] not in MACHINE_RATE_NANODOLLARS:
            raise ValueError('unreviewed machine type')
        # A shape pinned by the reviewed selection is part of its exact contract.
        if 'machine_type' not in REVIEWED_SPECS.get(spec.get('selection'), {}):
            spec = {key: value for key, value in spec.items() if key != 'machine_type'}
    if isinstance(spec, dict) and any(_json(spec) == _json(reviewed)
                                     for reviewed in (REVIEWED_SPEC, REVIEWED_CONTRACT_SPEC,
                                                      REVIEWED_CONTRACT_MID_SPEC, TWO_TIER_SPEC,
                                                      PERF_SPEC)):
        jobs = workflow_input.cloud_campaign.make_matrix({k: v for k, v in spec.items() if k != 'suite'})
        if (_json(spec) == _json(TWO_TIER_SPEC)
                and (len(jobs) != TWO_TIER_CELLS or _digest(_json(jobs)) != TWO_TIER_MATRIX_SHA256)):
            raise ValueError('five-owner matrix differs from the reviewed specification')
        if _json(spec) == _json(PERF_SPEC):
            expected = workflow_input.cloud_campaign.PERF_CELL_COUNT
            if len(jobs) != expected or _digest(_json(jobs)) != PERF_MATRIX_SHA256:
                raise ValueError('perf matrix differs from the reviewed specification')
        return jobs
    reviewed = REVIEWED_SPECS.get(spec.get('selection')) if isinstance(spec, dict) else None
    if isinstance(spec, dict) and spec.get('selection') in ('nvmeof_m3_t1', 'nvmeof_m3_t2_2', 'nvmeof_m3_t2_5'):
        reviewed = m3_spec(spec.get('owner_hosts'))
    selected_arms = None
    if reviewed is not None and spec.get("selection") in workflow_input.cloud_campaign.WRITE_ENGINE_SELECTIONS:
        selected_arms = spec.get("arms")
        if selected_arms not in (["file"], ["prewritten"]):
            raise ValueError("write-engine fleets require exactly one file or prewritten arm")
        spec = {**spec, "arms": reviewed["arms"]}
    if reviewed is None or _json(spec) != _json(reviewed):
        raise ValueError('an exact reviewed focused specification is required')
    jobs = workflow_input.cloud_campaign.make_focused_matrix(spec['selection'])
    if spec['selection'] in ('nvmeof_m3_t1', 'nvmeof_m3_t2_2', 'nvmeof_m3_t2_5'):
        jobs = [job for job in jobs if workflow_input.cloud_campaign.job_owner_hosts(job) == spec['owner_hosts']]
    if (len(jobs) != spec['job_count'] or _digest(_json(jobs)) != spec['matrix_sha256']):
        raise ValueError('focused matrix differs from the reviewed specification')
    owners = spec.get('owner_hosts', 5)
    if (type(owners) is not int or owners not in gcp_runtime.owner_host_counts()
            or (spec['selection'] not in ('nvmeof_m3_t1', 'nvmeof_m3_t2_2', 'nvmeof_m3_t2_5')
                and workflow_input.cloud_campaign.selection_owner_hosts(spec['selection']) != owners)
            or any(workflow_input.cloud_campaign.job_owner_hosts(job) > owners for job in jobs)):
        raise ValueError('focused selection and reviewed owner layout disagree')
    if selected_arms is not None:
        jobs = [job for job in jobs if job["arm"] in selected_arms]
        selected_digests = SELECTED_MATRIX_SHA256.get(spec["selection"])
        if selected_digests is not None and _digest(_json(jobs)) != selected_digests[selected_arms[0]]:
            raise ValueError('selected arm differs from the reviewed matrix')
    return jobs


def expected_case_count(spec):
    """Cases the coordinator is asked to run: the reviewed jobs after arm selection,
    not the selection's full job_count."""
    fair = (isinstance(spec.get('selection'), str)
            and spec['selection'].startswith('fair_'))
    if (spec.get('mode') == 'focused' or fair
            or spec.get('selection') in (*workflow_input.cloud_campaign.CAMPAIGN_B_SELECTIONS,
                                         workflow_input.cloud_campaign.CAMPAIGN_B_REHEARSAL_SELECTION,
                                         *workflow_input.cloud_campaign.PAPER_SELECTIONS)):
        # The campaign-B selections pin their reviewed documents without window
        # normalization, exactly as _reviewed_jobs already does for them.
        return len(_reviewed_jobs(spec))
    return len(workflow_input.cloud_campaign.make_matrix(
        {k: v for k, v in reviewed_window_spec(spec).items() if k != 'suite'}))


def pinned_image_receipt(spec, config, base_image=None):
    """Admit a pinned window's full-profile image receipt before any spend.

    Next-fleet windows whose spec names `image_receipt_from` pin the minting
    window's receipt.  They fail closed until the config carries that receipt
    and boots the exact base image; the receipt content is then admitted
    against the sealed package and image at run time.
    """
    source = spec.get('image_receipt_from') if isinstance(spec, dict) else None
    if source is None:
        return None
    if (not isinstance(source, str) or not source.startswith('fair_')
            or not isinstance(config, dict)):
        raise ValueError('pinned image receipt source is invalid')
    pinned = config.get('image_qualification')
    if (not isinstance(pinned, dict)
            or set(pinned) != {'bucket', 'object', 'generation', 'sha256'}):
        raise ValueError(
            f"{spec.get('selection')} requires the pinned full-profile image "
            f"qualification from {source}")
    if pinned.get('bucket') != config.get('bucket'):
        raise ValueError('pinned image receipt bucket differs from the configured bucket')
    if not re.fullmatch(r'runs/bench-[0-9a-f]{16}/qualification/image-receipt\.json',
                        str(pinned.get('object'))):
        raise ValueError('pinned image receipt object is invalid')
    if not re.fullmatch(r'[1-9][0-9]*', str(pinned.get('generation'))):
        raise ValueError('pinned image receipt generation is invalid')
    if (not isinstance(pinned.get('sha256'), str)
            or not re.fullmatch(r'[0-9a-f]{64}', pinned['sha256'])):
        raise ValueError('pinned image receipt sha256 is invalid')
    if config.get('qualification_profile', 'full') != 'full':
        raise ValueError(
            f"{spec.get('selection')} requires the pinned full-profile image "
            f"qualification from {source}")
    if base_image is not None and config.get('image') != base_image:
        raise ValueError(
            f"{spec.get('selection')} requires the pinned full-profile image "
            f"qualification from {source}; image differs from the boot base image")
    return dict(pinned)


def validate_pinned_qualification(qualification, manifest_sha256, image):
    """Require a loaded pinned receipt to bind the package runtime and image."""
    if (not isinstance(qualification, dict)
            or qualification.get('runtime_sha256') != manifest_sha256
            or qualification.get('image') != image):
        raise ValueError(
            'pinned image qualification does not bind the sealed package runtime and image')
    return qualification


def validate_pinned_window_receipt(minted, pinned):
    """Distributed pinned windows mint their own receipt; it must match the pin."""
    if (not isinstance(minted, dict) or not isinstance(pinned, dict)
            or minted.get('image') != pinned.get('image')
            or minted.get('runtime_sha256') != pinned.get('runtime_sha256')):
        raise ValueError(
            'pinned image qualification differs from the minted window receipt')
    return minted


def _check_config(config, spec, surcharge_cents):
    if (config.get('project_id') != 'mysten-research'
            or config.get('bucket') != 'mysten-research-bench-artifacts'
            or config.get('service_account') != campaign.GUEST_SERVICE_ACCOUNT
            or config.get('machine_type', 'z4m-highmem-16') not in MACHINE_RATE_NANODOLLARS
            or type(config.get('max_distance')) is not int
            or config.get('max_distance') not in (1, 2, 3)
            or len(config.get('candidates', [])) != 1
            or config['candidates'][0].get('zone') != 'us-central1-a'):
        raise ValueError('manual campaign requires the reviewed single zonal configuration')
    spread = config.get('spread_domains')
    if spread is not None and (type(spread) is not int or not 2 <= spread <= 8):
        raise ValueError('spread_domains must be 2 to 8 availability domains')
    pinned_image_receipt(spec, config)
    if spec.get('perf_variant') == PERF_SPEC['perf_variant']:
        # The perf plan resolves automatic lanes from the reviewed coordinator
        # machine, so any other machine type would resolve a different count
        # and refuse its own allowance at open.
        coordinator = workflow_input.cloud_campaign.PERF_COORDINATOR_MACHINE
        if (config.get('machine_type', coordinator) != coordinator
                or spec.get('machine_type', coordinator) != coordinator):
            raise ValueError(
                'perf matrix read lanes are budgeted for ' + coordinator
                + '; refuse any other machine type')
    if spec.get('selection') == q0_campaign.SELECTION:
        q0_quote(spec)
    else:
        _reviewed_jobs(spec)
    machine = config.get('machine_type', 'z4m-highmem-16')
    if machine != spec.get('machine_type', 'z4m-highmem-16'):
        raise ValueError('machine type differs from reviewed specification')
    if spec.get('storage_machine_type', machine) not in MACHINE_RATE_NANODOLLARS:
        raise ValueError('unreviewed storage machine type')
    if (spec.get('legacy_case_ids') == TWO_TIER_SPEC['legacy_case_ids']
            and reservation_seconds(spec) != TWO_TIER_WINDOW_HOURS * 3600):
        raise ValueError('five-owner matrix requires the reviewed two-and-a-half-hour window')
    if (spec.get('native_twin') is not None and spec.get('selection') is None
            and reservation_seconds(spec) != NATIVE_TWIN_WINDOW_HOURS * 3600):
        raise ValueError('native twin requires the reviewed four-hour window')
    if (spec.get('perf_variant') == PERF_SPEC['perf_variant']
            and reservation_seconds(spec) != PERF_WINDOW_HOURS * 3600):
        raise ValueError('perf matrix requires the reviewed four-hour window')
    _, compute, ceiling = reservation_quote(spec, machine)
    if type(surcharge_cents) is not int or not 0 <= surcharge_cents <= ceiling - compute:
        raise ValueError('non-compute quote exceeds the selected fleet ceiling')


IMAGE_RECIPE = re.compile(r'(?:^|,)recipe=([0-9a-f]{64})(?:,|$)')


def admit_image_trace(jobs, image_info):
    """Refuse cold-trace jobs on an image baked from a different prepare recipe.

    Storage-node bootstrap requires the boot-time trace ring whenever a job
    requests cold trace (``cloud_controller.requests_cold_trace``). The image
    description records the prepare recipe that baked it, so this admission
    catches an image that predates the recipe adding ``TRACE_BOOT_ARG`` before
    any lease, reservation or VM exists.
    """
    import cloud_controller
    from gcp_image_prepare import TRACE_BOOT_ARG

    requested = [job.get('case_id') for job in jobs
                 if 'backend' in job and cloud_controller.requests_cold_trace(job)]
    if not requested:
        return None
    description = image_info.get('description') if isinstance(image_info, dict) else None
    match = IMAGE_RECIPE.search(description or '')
    recipe = match.group(1) if match else None
    expected = gcp_image.recipe_hashes()['prepare_sha256']
    if recipe != expected:
        raise ValueError(
            'campaign jobs request cold trace (for example ' + requested[0] + ') but the '
            'admitted image recipe ' + (recipe or 'is missing')
            + ' does not match the local prepare recipe ' + expected
            + '; rebuild the image with ' + TRACE_BOOT_ARG + ' or remove the trace cells')
    return recipe


def two_tier_spec():
    """The submitted five-owner specification: the reviewed matrix plus its window."""
    return {**copy.deepcopy(TWO_TIER_SPEC), 'reservation_hours': TWO_TIER_WINDOW_HOURS}


def native_twin_spec():
    """The submitted native twin: the reviewed native matrix plus its window."""
    return {**copy.deepcopy(NATIVE_TWIN_SPEC), 'reservation_hours': NATIVE_TWIN_WINDOW_HOURS}


def perf_spec():
    """The submitted perf specification: the reviewed cells plus their window."""
    return {**copy.deepcopy(PERF_SPEC), 'reservation_hours': PERF_WINDOW_HOURS}


def admit_planned_cap(spec, machine, *, value=None,
                      watch_stop_usd=CAMPAIGN_CAP_WATCH_STOP_USD):
    """The campaign-cap gate of a plan; the native twin carries its five-owner twin.

    The native campaign is bought beside the five-owner fleet it mirrors, so
    both reservations must fit the cap together. Any other plan reserves only
    its own fleet.
    """
    if type(watch_stop_usd) not in (int, float) or watch_stop_usd < 0:
        raise ValueError('watch_stop_usd must be a nonnegative USD amount')
    ceilings = [reservation_quote(spec, machine)[2]]
    fair_selection = (spec.get('selection') if isinstance(spec, dict) else None)
    if (isinstance(spec, dict) and spec.get('native_twin') is not None
            and spec.get('mode') == workflow_input.cloud_campaign.NATIVE_TWIN_MODE
            and not (isinstance(fair_selection, str) and fair_selection.startswith('fair_'))
            and spec.get('selection') not in (
                    *workflow_input.cloud_campaign.CAMPAIGN_B_SELECTIONS,
                    workflow_input.cloud_campaign.CAMPAIGN_B_REHEARSAL_SELECTION,
                    *workflow_input.cloud_campaign.PAPER_SELECTIONS)):
        ceilings.insert(0, reservation_quote(two_tier_spec(), machine)[2])
    campaign = gcp_budget._campaign(value if value is not None else gcp_budget.load())
    spent = gcp_budget._cents(campaign['spent_usd'])
    cap = gcp_budget._cents(campaign['cap_usd'])
    stop = gcp_budget._cents(watch_stop_usd)
    limit = min(cap, stop)
    total = spent + sum(ceilings)
    line = ' + '.join(f'{cents / 100:.2f}' for cents in (spent, *ceilings))
    line += f' = {total / 100:.2f} <= {limit / 100:.2f}'
    if total > limit:
        raise ValueError(
            f'campaign cap: {line} exceeds ${limit / 100:.2f} '
            f'(cap ${cap / 100:.2f}, watch stop ${stop / 100:.2f})')
    return {'spent_cents': spent, 'ceiling_cents': ceilings[-1],
            'ceilings_cents': ceilings, 'total_cents': total,
            'cap_cents': cap, 'watch_stop_cents': stop, 'limit_cents': limit,
            'line': line}


def _window_quote(jobs, duration, cell_minutes, fleet_minutes):
    """The reviewed per-cell time model and the window's spare minutes."""
    minutes = round(len(jobs) * cell_minutes + fleet_minutes, 1)
    spare = round(duration / 60 - minutes, 1)
    return minutes, spare


def dry_run(spec=None, *, machine='z4m-highmem-16'):
    """Plan a reviewed matrix without any cloud client, allocation or write."""
    submitted = two_tier_spec() if spec is None else copy.deepcopy(spec)
    if (isinstance(submitted, dict)
            and isinstance(submitted.get('selection'), str)
            and submitted['selection'].startswith('fair_device_ra_')):
        import device_ra_campaign
        return device_ra_campaign.dry_run(submitted)
    if (isinstance(submitted, dict)
            and isinstance(submitted.get('selection'), str)
            and submitted['selection'].startswith('fair_device_')):
        import device_tier_campaign
        return device_tier_campaign.dry_run(submitted)
    if (isinstance(submitted, dict)
            and isinstance(submitted.get('selection'), str)
            and (submitted['selection'].startswith('fair_nextfleet_')
                 or submitted['selection'].startswith(('fair_sui_restore', 'fair_store_', 'fair_scaling_')))):
        import next_fleet_campaign
        return next_fleet_campaign.dry_run(submitted)
    if (isinstance(submitted, dict)
            and workflow_input.cloud_campaign.is_parallel_selection(
                submitted.get('selection'))):
        import parallel_campaign
        return parallel_campaign.dry_run(submitted)
    if isinstance(submitted, dict) and submitted.get('selection') in (
            *workflow_input.cloud_campaign.CAMPAIGN_B_SELECTIONS,
            workflow_input.cloud_campaign.CAMPAIGN_B_REHEARSAL_SELECTION,
            *workflow_input.cloud_campaign.PAPER_SELECTIONS):
        return campaign_b_dry_run(submitted, machine)
    if isinstance(submitted, dict) and submitted.get('native_twin') is not None:
        return native_twin_dry_run(submitted, machine)
    perf = submitted.get('perf_variant') == PERF_SPEC['perf_variant']
    hours = PERF_WINDOW_HOURS if perf else TWO_TIER_WINDOW_HOURS
    jobs = _reviewed_jobs(submitted)
    duration, compute, ceiling = reservation_quote(submitted, machine)
    if duration != hours * 3600:
        raise ValueError('reviewed reservation window changed')
    if perf:
        minutes, spare = _window_quote(jobs, duration, PERF_CELL_MINUTES,
                                       PERF_FLEET_MINUTES + PERF_DIAGNOSTIC_MINUTES)
    else:
        minutes, spare = _window_quote(jobs, duration, TWO_TIER_CELL_MINUTES,
                                       TWO_TIER_FLEET_MINUTES)
        if spare < TWO_TIER_MARGIN_MINUTES:
            raise ValueError('reviewed cell count does not fit the reservation window with margin')
    if minutes > duration / 60:
        raise ValueError('reviewed cell count does not fit the reservation window')
    return {'cells': len(jobs), 'ids': [job['case_id'] for job in jobs],
            'spec_sha256': _digest(_json(submitted)),
            'matrix_sha256': _digest(_json(jobs)),
            'reservation_hours': duration / 3600, 'reservation_seconds': duration,
            'compute_cents': compute, 'ceiling_cents': ceiling,
            'modeled_minutes': minutes, 'spare_minutes': spare,
            'campaign': admit_planned_cap(submitted, machine)}


def native_twin_dry_run(submitted, machine):
    """Plan the native twin: 68 native cells on one host with the combined gate."""
    jobs = _reviewed_jobs(submitted)
    duration, compute, ceiling = reservation_quote(submitted, machine)
    if duration != NATIVE_TWIN_WINDOW_HOURS * 3600:
        raise ValueError('native twin reservation window changed')
    minutes, spare = _window_quote(jobs, duration, NATIVE_TWIN_CELL_MINUTES,
                                   NATIVE_TWIN_FLEET_MINUTES)
    if spare < NATIVE_TWIN_MARGIN_MINUTES:
        raise ValueError('native twin time model lacks the reviewed window margin')
    plan = {'cells': len(jobs), 'ids': [job['case_id'] for job in jobs],
            'topology': submitted['topology'],
            'spec_sha256': _digest(_json(submitted)),
            'matrix_sha256': _digest(_json(jobs)),
            'reservation_hours': duration / 3600, 'reservation_seconds': duration,
            'compute_cents': compute, 'ceiling_cents': ceiling,
            'modeled_minutes': minutes, 'spare_minutes': spare,
            'campaign': admit_planned_cap(submitted, machine)}
    return plan


CAMPAIGN_B_CELL_MINUTES = 0.7
CAMPAIGN_B_LARGE_CELL_MINUTES = 5.0
CAMPAIGN_B_FLEET_MINUTES = 45


def campaign_b_dry_run(submitted, machine):
    """Plan one campaign-B window: its cells, executed keys and ceiling."""
    jobs = _reviewed_jobs(submitted)
    duration, compute, ceiling = reservation_quote(submitted, machine)
    if duration != submitted['reservation_hours'] * 3600:
        raise ValueError('campaign-B reservation window changed')
    if submitted['selection'] in workflow_input.cloud_campaign.PAPER_SELECTIONS:
        # A paper case is fill-dominated; the per-case minutes come from the
        # job's own parameters at the documented planning rate. The plan reports
        # the estimate and a fits_window flag instead of raising, so the parent
        # reads the hours and fixes the D125/D62 scale point after the rehearsal.
        minutes = round(sum(paper_campaign.dry_run_case_minutes(job) for job in jobs), 1)
        spare = round(duration / 60 - minutes, 1)
        return {'cells': len(jobs), 'ids': [job['case_id'] for job in jobs],
                'selection': submitted['selection'],
                'executed_keys': {job['case_id']: job['keys'] for job in jobs},
                'spec_sha256': _digest(_json(submitted)),
                'matrix_sha256': _digest(_json(jobs)),
                'reservation_hours': duration / 3600, 'reservation_seconds': duration,
                'compute_cents': compute, 'ceiling_cents': ceiling,
                'modeled_minutes': minutes, 'spare_minutes': spare,
                'fits_window': spare >= 0,
                'campaign': admit_planned_cap(submitted, machine)}
    large = submitted['selection'] in ('campaign_b_w2', 'campaign_b_twin',
                                       workflow_input.cloud_campaign.CAMPAIGN_B_REHEARSAL_SELECTION)
    minutes = round(len(jobs) * (CAMPAIGN_B_LARGE_CELL_MINUTES if large else CAMPAIGN_B_CELL_MINUTES)
                    + CAMPAIGN_B_FLEET_MINUTES, 1)
    spare = round(duration / 60 - minutes, 1)
    if minutes > duration / 60:
        raise ValueError('campaign-B cell count does not fit the reservation window')
    return {'cells': len(jobs), 'ids': [job['case_id'] for job in jobs],
            'selection': submitted['selection'],
            'executed_keys': {job['case_id']: job['keys'] for job in jobs},
            'case_limits': {job['case_id']: job['case_limits'] for job in jobs
                            if 'case_limits' in job},
            'spec_sha256': _digest(_json(submitted)),
            'matrix_sha256': _digest(_json(jobs)),
            'reservation_hours': duration / 3600, 'reservation_seconds': duration,
            'compute_cents': compute, 'ceiling_cents': ceiling,
            'modeled_minutes': minutes, 'spare_minutes': spare,
            'campaign': admit_planned_cap(submitted, machine)}


def main(argv=None):
    """Operator entry: a reviewed matrix plan, never a cloud call."""
    import argparse
    parser = argparse.ArgumentParser(description='Check a reviewed campaign matrix.')
    parser.add_argument('--dry-run', action='store_true',
                        help='print the reviewed cells, window and ceiling')
    parser.add_argument('--perf', action='store_true',
                        help='plan the performance-plan matrix instead of the five-owner matrix')
    parser.add_argument('--native-twin', action='store_true',
                        help='plan the native single-host twin of the five-owner matrix')
    parser.add_argument('--campaign-b',
                        choices=('w1', 'w2', 'twin', 'w3', 'w3-rehearsal',
                                 'w4-k', 'w4-k-rehearsal', 'w4-k-twin',
                                 'w4-k-twin-k3', 'w4-paper-native',
                                 'w4-paper-dist', 'w4-paper-rehearsal'),
                        default=None,
                        help='plan one campaign-B window instead of the five-owner matrix')
    parser.add_argument('--fair', action='store_true',
                        help='plan every fair-benchmark fleet, window and cell')
    parser.add_argument('--fair-profile', choices=('cloud', 'cloud-fit', 'parallel'),
                        default='cloud',
                        help='fair plan to price (the approved matrix or its stated cut)')
    parser.add_argument('--fair-spent-usd', type=float, default=None,
                        help='measured spend before the first planned fair window, in USD')
    args = parser.parse_args(argv)
    if not args.dry_run:
        parser.error('the manual campaign only offers an offline --dry-run plan here')
    if args.fair:
        if args.perf or args.native_twin or args.campaign_b:
            parser.error('choose --fair alone')
        spent = args.fair_spent_usd
        if spent is not None and (spent != spent or spent < 0):
            parser.error('--fair-spent-usd must be a nonnegative USD amount')
        import fair_campaign
        document = fair_campaign.plan(
            args.fair_profile,
            spent_cents=0 if spent is None else int(round(spent * 100)))
        print(fair_campaign.format_plan(document))
        print(json.dumps(document, indent=2, sort_keys=True))
        return 0
    if args.perf and args.native_twin:
        parser.error('choose one of --perf and --native-twin')
    if args.campaign_b and (args.perf or args.native_twin):
        parser.error('choose only one of --perf, --native-twin and --campaign-b')
    print(json.dumps(dry_run(campaign_b_spec(args.campaign_b) if args.campaign_b
                             else native_twin_spec() if args.native_twin
                             else perf_spec() if args.perf else None),
                     indent=2, sort_keys=True))
    return 0


def _check_snapshot(source, revision):
    """Compare the full sealed source closure with the actual working tree."""
    package = prepare.cloud_package
    root = prepare.ROOT
    if not re.fullmatch(r'[0-9a-f]{40}', revision):
        raise ValueError('full source revision required')
    head = package.command(['git', 'rev-parse', 'HEAD'], cwd=root)
    branch = package.command(['git', 'branch', '--show-current'], cwd=root)
    dirty = bool(package.command(['git', 'status', '--porcelain', '--untracked-files=normal'], cwd=root))
    required = ('manual_campaign.py', 'gcp_manual_compute.py', 'gcp_manual_image.py',
                'gcp_manual_storage.py', 'gcp_manual_preflight.py', 'gcp_campaign.py',
                'gcp_runtime.py', 'gcp_lease.py', 'gcp_qualify_bootstrap.py', 'gcp_live_qualification.py',
                'qualify_observer_matrix.py')
    names = {'experiments/gcp-rdma/' + name for name in required}
    if (source.get('revision') != revision or head != revision or source.get('branch') != branch
            or type(source.get('dirty')) is not bool or source['dirty'] != dirty
            or not names <= set(source.get('sha256', {}))
            or source['sha256'] != package.inventory(root)):
        raise ValueError('sealed source snapshot differs from the executing checkout')


def _admit_package(package_dir, revision, spec):
    """Admit a truthful clean or dirty snapshot without weakening CI admission."""
    package_dir = Path(package_dir).resolve(strict=True)
    package = prepare.cloud_package
    receipt = json.loads((package_dir / 'package-receipt.json').read_text())
    root = package_dir / 'package'
    verified = package.verify_directory(root)
    if verified.get('spdk') is not None:
        raise ValueError('leased campaigns do not admit SPDK artifacts')
    focused = spec.get('mode') == 'focused'
    expected_profile = 'focused_valkey' if spec.get('selection') == 'valkey_rdma_reads' else 'focused'
    if spec.get('selection') == q0_campaign.SELECTION:
        package.admit_case_binaries(root, spec['case_binaries'])
    if focused and verified.get('build_profile') != expected_profile:
        raise ValueError('focused campaign requires its exact package profile')
    if not focused and verified.get('build_profile') is not None:
        raise ValueError('full campaign cannot use a focused package')
    source = package.admit_source(root)
    _check_snapshot(source, revision)
    fields = ('source_sha256', 'binary_sha256', 'binary_blake2b512', 'manifest_sha256', 'abi')
    if (receipt.get('source_revision') != revision
            or any(receipt.get(field) != verified[field] for field in fields)
            or receipt.get('nvmet_fix') != verified.get('nvmet_fix')):
        raise ValueError('package receipt does not bind the source, binary and ABI')
    if 'replay_memory' in spec:
        gcp_runtime.admit_replay_memory(spec['replay_memory'], _reviewed_jobs(spec), root / 'source',
                                        spec.get('machine_type', 'z4m-highmem-16'))
    archive = root / 'bundle.tar.gz'
    if archive.stat().st_size > 512 * 1024 * 1024 or campaign.file_sha256(archive) != receipt.get('sha256'):
        raise ValueError('runtime archive checksum or size mismatch')
    archive_identity = package.verify_archive(archive, receipt['sha256'])
    if any(archive_identity.get(field) != verified[field] for field in fields):
        raise ValueError('runtime archive differs from qualified package')
    if archive_identity.get('build_profile') != verified.get('build_profile'):
        raise ValueError('runtime archive build profile differs from qualified package')
    proof = receipt.get('qualification', {})
    if (proof.get('engine_sha') != revision or proof.get('binary_sha256') != verified['binary_sha256']
            or proof.get('binary_blake2b512') != verified['binary_blake2b512']):
        raise ValueError('qualification does not bind the sealed executable')
    manifest = json.loads((root / 'manifest.json').read_text())
    if verified.get('build_profile') is None:
        # The standard package boots the `full` guest qualification, which
        # starts Valkey beside the benchmark; refuse a package that lacks them
        # before any lease or VM exists.
        import gcp_qualify_bootstrap
        missing = gcp_qualify_bootstrap.missing_full_profile_files(manifest)
        if missing:
            raise ValueError('standard package lacks full-profile runtime files: '
                             + ', '.join(missing))
    if (spec.get('selection') == 'nvmeof_f9_tools'
            and 'runtime/bin/admission-options' not in manifest.get('files', {})):
        raise ValueError('F9 tools require sealed runtime/bin/admission-options')
    if (workflow_input.cloud_campaign.requires_paper_client(spec.get('selection'))
            and 'runtime/bin/paper-benchmark' not in manifest.get('files', {})):
        raise ValueError('paper windows require sealed runtime/bin/paper-benchmark')
    restore_selection = (isinstance(spec.get('selection'), str)
                         and spec['selection'].startswith('fair_sui_restore'))
    if restore_selection:
        required_tool = ('runtime/bin/sui-tool-native'
                         if spec['selection'] == 'fair_sui_restore_native'
                         else 'runtime/bin/sui-tool')
        if required_tool not in manifest.get('files', {}):
            raise ValueError('Sui restore window requires sealed ' + required_tool)
    package_engine = package.check_sui_tool_engine_metadata(manifest)
    if package_engine is not None:
        if receipt.get('sui_tool_engine') != package_engine:
            raise ValueError('Sui restore package receipt engine metadata differs from manifest')
    elif restore_selection:
        raise ValueError('Sui restore package lacks recorded sui_tool_engine metadata')
    if focused and expected_profile != 'focused_valkey' and (
            'valkey-rdma' in manifest.get('features', [])
            or any(name.startswith('runtime/bin/valkey-') or name == 'runtime/valkey-rdma.json'
                   for name in manifest.get('files', {}))):
        raise ValueError('focused package must not contain Valkey binaries')
    if expected_profile == 'focused_valkey':
        required = {'runtime/bin/valkey-server', 'runtime/bin/valkey-cli',
                    'runtime/bin/valkey-benchmark', 'runtime/valkey-rdma.json'}
        if (manifest.get('features') != package.FOCUSED_VALKEY_FEATURES
                or not required <= set(manifest.get('files', {}))):
            raise ValueError('Valkey read package requires exact features and sealed runtime')
    prepare.admit_selected_features(spec, manifest)
    if 'valkey_rdma' in spec['backends'] and 'valkey-rdma' not in manifest.get('features', []):
        raise ValueError('the selected Valkey RDMA comparison requires its sealed runtime')
    prepare.ci_prepare.admit_qualification(package_dir / 'qualification', proof,
                                           **({'focused': True} if focused else {}))
    _check_snapshot(source, revision)
    receipt['archive_path'] = str(archive.resolve())
    return receipt, source


def _qualify_observer(package_dir, spec):
    """Exercise the admitted package's own matrix and observer without cloud access."""
    script = Path(package_dir).resolve() / 'package/source/experiments/gcp-rdma/qualify_observer_matrix.py'
    result = subprocess.run([sys.executable, '-I', '-B', str(script)], input=json.dumps(spec),
                            capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise ValueError('frozen observer matrix qualification failed: ' + result.stderr.strip())
    proof = json.loads(result.stdout)
    if spec.get('selection') == q0_campaign.SELECTION:
        jobs = _reviewed_jobs(spec)
    else:
        jobs = (workflow_input.cloud_campaign.make_focused_matrix(spec['selection'])
                if spec.get('mode') == 'focused'
                else workflow_input.cloud_campaign.make_matrix(
                    {k: v for k, v in spec.items() if k not in ('suite', 'reservation_hours')}))
    if spec.get('selection') in workflow_input.cloud_campaign.M3_SELECTIONS:
        jobs = [job for job in jobs if workflow_input.cloud_campaign.job_owner_hosts(job) == spec['owner_hosts']]
    digest = hashlib.sha256(json.dumps(jobs, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    if proof.get('planned_cases') != len(jobs) or proof.get('matrix_sha256') != digest:
        raise ValueError('frozen observer qualified a different generated matrix')
    return proof


def offline_preflight(go):
    """Run the controller's local pre-resource admissions for one GO, offline.

    This mirrors run-focused-gcp-campaign.py and the checks manual_campaign.run
    performs before its credentials gate, package upload, lease or reservation:
    budget/qualified package bindings, reviewed matrix, config/quote, package
    admission, and the frozen observer qualification. It never contacts GCP and
    never creates an output directory or resource.
    """
    if isinstance(go, (str, Path)):
        go = json.loads(Path(go).read_text())
    if not isinstance(go, dict) or go.get('execution_status') not in ('DRAFT', 'AUTHORIZED'):
        raise ValueError('offline preflight requires a DRAFT or AUTHORIZED GO')
    if not isinstance(go.get('arguments'), dict):
        raise ValueError('GO requires an arguments object')
    args = copy.deepcopy(go['arguments'])
    for field in ('config', 'output', 'package_dir', 'revision', 'spec',
                  'surcharge_cents', 'base_image', 'base_image_id', 'rdma_device'):
        if field not in args:
            raise ValueError('GO arguments lack ' + field)
    config = copy.deepcopy(args.pop('config'))
    if not isinstance(config, dict) or not isinstance(args['spec'], dict):
        raise ValueError('GO config and spec must be objects')
    spec = args['spec']
    pinned_image_receipt(spec, config, args.get('base_image'))
    revision = args['revision']
    if not re.fullmatch(r'[0-9a-f]{40}', revision):
        raise ValueError('full source revision required')
    package_dir = Path(args['package_dir']).resolve(strict=True)
    watch_stop_usd = go.get('watch_stop_usd', CAMPAIGN_CAP_WATCH_STOP_USD)
    budget_value = (json.loads(Path(go['budget_document']).read_text())
                    if go.get('budget_document') else None)
    if (isinstance(spec.get('selection'), str)
            and spec['selection'].startswith('fair_')):
        import fair_campaign
        receipt = json.loads((package_dir / 'package-receipt.json').read_text())
        budget_value = {'campaign': fair_campaign.admit_window_budget(
            spec, args.get('skip_case_ids', ()), budget_value, watch_stop_usd,
            resume_from=args.get('resume_from'),
            binary_blake2b512=receipt.get('binary_blake2b512'),
            source_tree_sha256=go.get('source_tree_sha256'))}
    if 'rehearsal' in args or 'rehearsal' in spec:
        raise ValueError('the local rehearsal flag is not admissible in a cloud campaign')
    qualified = go.get('qualified_package')
    if not isinstance(qualified, dict):
        raise ValueError('GO requires a qualified_package object')
    receipt, source = _admit_package(package_dir, revision, spec)
    for field in ('source_sha256', 'binary_sha256', 'manifest_sha256', 'sha256'):
        if receipt.get(field) != qualified.get(field):
            raise ValueError('authorized package differs: ' + field)
    if source.get('tree_sha256') != go.get('source_tree_sha256'):
        raise ValueError('authorized source tree differs')
    _check_config(config, spec, args['surcharge_cents'])
    spec = copy.deepcopy(spec)
    reviewed_jobs = _reviewed_jobs(spec)
    workflow_input.cloud_campaign.require_launchable(spec.get('selection'))
    expected_cases = expected_case_count(spec)
    config = dict(config, machine_type=config.get('machine_type', 'z4m-highmem-16'))
    if spec.get('native_twin') is not None:
        pinned = config.get('image_qualification')
        profile = config.get('qualification_profile', 'full')
        if (config.get('image') != args['base_image'] or not isinstance(pinned, dict)
                or set(pinned) != {'bucket', 'object', 'generation', 'sha256'}
                or profile != 'full'):
            raise ValueError('the native twin requires the pinned full-profile image qualification')
    duration, compute, ceiling = reservation_quote(
        spec, config['machine_type'],
        seconds=QUALIFICATION_SECONDS if args.get('qualification_only') else None)
    if spec.get('native_twin') is not None:
        admit_planned_cap(spec, config['machine_type'], watch_stop_usd=watch_stop_usd,
                          value=budget_value)
    else:
        admit_campaign_cap(ceiling, watch_stop_usd=watch_stop_usd, value=budget_value)
    weekly_limit = json.loads(Path(__file__).with_name('budget.json').read_text()).get('weekly_limit_cents')
    if type(weekly_limit) is not int or weekly_limit <= 0:
        raise ValueError('budget.json requires a positive integer weekly_limit_cents')
    if not re.fullmatch(r'[A-Za-z0-9_]+', args['rdma_device']):
        raise ValueError('invalid RDMA device')
    match = re.fullmatch(r'projects/mysten-research/global/images/[a-z0-9-]+', args['base_image'])
    if not match or not re.fullmatch(r'[1-9][0-9]*', str(args['base_image_id'])):
        raise ValueError('exact base image path and numeric ID required')
    if json.loads((package_dir / 'spec.json').read_text()) != spec:
        raise ValueError('package qualification specification differs from campaign')
    receipt, frozen_source = _admit_package(package_dir, revision, spec)
    if (receipt.get('source_revision') != revision
            or not re.fullmatch(r'[0-9a-f]{64}', receipt.get('manifest_sha256', ''))):
        raise ValueError('package source or sealed manifest mismatch')
    spec['hard_deadline_seconds'] = duration
    lifetime_seconds = _fleet_lifetime_seconds(spec, duration)
    startup_now = time.time()
    qualify.admit_fleet_startup(_utc(startup_now + lifetime_seconds),
                               lifetime_seconds, now=startup_now)
    observer_qualification = _qualify_observer(package_dir, spec)
    admit_image_trace(reviewed_jobs, None)
    gcp_runtime._sha(receipt['source_sha256'])
    _check_snapshot(frozen_source, revision)
    return {
        'case_ids': [job['case_id'] for job in reviewed_jobs],
        'expected_cases': expected_cases,
        'observer_qualification': observer_qualification,
        'duration_seconds': duration,
        'lifetime_seconds': lifetime_seconds,
        'ceiling_cents': ceiling,
        'spent_usd': (budget_value.get('campaign', {}).get('spent_usd')
                      if isinstance(budget_value, dict) else None),
        'scope': 'offline local admission; no credentials, lease, reservation, VM or mutation',
    }



def _put_json(store, key, value):
    raw = _json(value)
    meta = store.put(key, raw, content_type='application/json', if_generation_match=0)
    return {'object': key, 'generation': str(meta['generation']), 'sha256': _digest(raw)}


def _stage(store, state, receipt, wheels=None):
    """Stage the same locally admitted source and archive for each child.

    The runtime is written later, after the fleet's numeric IDs and addresses
    are admitted, because the guest bootstrap and the idle guard both validate
    that one document before starting anything.
    """
    prefix = 'runs/' + state['run_id'] + '/'
    package = dict(receipt)
    package['object_key'] = prefix + 'package.tar'
    package['generation'] = campaign.upload_file(store, package['archive_path'], package['sha256'], package['object_key'])
    _put_json(store, prefix + 'package.json', package)
    if wheels is not None:
        entries = []
        for item in wheels:
            if set(item) != {'path', 'sha256'}:
                raise ValueError('wheel requires path and SHA-256')
            path = Path(item['path'])
            if not re.fullmatch(r'(?i:pyyaml)-6\.0\.2-cp3[0-9]+-cp3[0-9]+-manylinux[0-9_a-z.]+_x86_64\.whl', path.name):
                raise ValueError('invalid preparation wheel name')
            key = prefix + 'preparation/' + path.name
            generation = campaign.upload_file(store, path, item['sha256'], key)
            entries.append({'path': path.name, 'sha256': item['sha256'], 'object_key': key, 'generation': generation})
        if not 1 <= len(entries) <= 8 or len({e['path'] for e in entries}) != len(entries):
            raise ValueError('one to eight unique preparation wheels required')
        prep = _put_json(store, prefix + 'preparation.json', {'wheels': entries})
        return package, prep['sha256']
    return package, None


def admit_placement(fleet, placements, *, owners_per_server):
    """Refuse a fleet whose network path would stay inside one physical server.

    The coordinator (the first host) may share no server with an owner, and no
    server may hold more than `owners_per_server` owners (None: any number).
    """
    servers = [placements.get(host['name'], {}).get('physical_host') for host in fleet]
    listing = ', '.join(f"{host['name']}={server}" for host, server in zip(fleet, servers))
    if None in servers:
        raise ValueError('placement refused, a physical host is unknown: ' + listing)
    coordinator, owners = servers[0], servers[1:]
    crowded = owners_per_server is not None and any(
        owners.count(server) > owners_per_server for server in owners)
    if coordinator in owners or crowded:
        raise ValueError('placement refused, hosts share a physical server: ' + listing)


def placement_candidates(selection, host_count):
    """VMs to create before the roles are chosen by physical server."""
    if not isinstance(selection, str) or host_count < 2:
        return host_count
    if selection.startswith('fair_scaling_'):
        return 2 * host_count
    return host_count + 1 if selection.startswith('fair_store_') else host_count


def choose_roles(servers, host_count, owners_per_server):
    """The coordinator and owners among candidates, as names in slot order, or None.

    `servers` maps each candidate to its physical server, in creation order. No
    owner shares the coordinator's server; owners spread one per server first.
    """
    for coordinator, home in servers.items():
        if home is None:
            continue
        for limit in range(1, owners_per_server + 1):
            used, owners = {}, []
            for name, server in servers.items():
                if (server is not None and server != home and used.get(server, 0) < limit
                        and len(owners) < host_count - 1):
                    used[server] = used.get(server, 0) + 1
                    owners.append(name)
            if len(owners) == host_count - 1:
                return [coordinator, *owners]
    return None


def _gate(bucket, state):
    """A VM executes its immutable, identity-bound script only after admission."""
    data = json.dumps({'bucket': bucket, 'run_id': state['run_id'], 'source': state['source_sha256'], 'deadline': state['deadline']}, sort_keys=True)
    return '''#!/bin/bash
set -euo pipefail
exec /usr/bin/python3 - <<'PY'
import datetime, hashlib, json, subprocess, time, urllib.error, urllib.parse, urllib.request
c = json.loads(%r)
end = datetime.datetime.fromisoformat(c['deadline'].replace('Z','+00:00')).timestamp()
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
def meta(path):
    req = urllib.request.Request('http://metadata.google.internal/computeMetadata/v1/' + path, headers={'Metadata-Flavor':'Google'})
    with opener.open(req, timeout=5) as r:
        if r.headers.get('Metadata-Flavor') != 'Google': raise ValueError('metadata flavor')
        return r.read(16384).decode().strip()
if meta('instance/attributes/bench-run') != c['run_id'] or meta('instance/attributes/bench-source') != c['source'] or meta('instance/attributes/bench-expiry') != c['deadline']: raise ValueError('gate metadata mismatch')
name, instance = meta('instance/name'), meta('instance/id')
key = 'runs/' + c['run_id'] + '/qualification/' + name + '/gate.json'
url = 'https://storage.googleapis.com/storage/v1/b/' + urllib.parse.quote(c['bucket'], safe='') + '/o/' + urllib.parse.quote(key, safe='') + '?alt=media'
while time.time() < end:
    token = json.loads(meta('instance/service-accounts/default/token'))['access_token']
    try:
        with opener.open(urllib.request.Request(url, headers={'Authorization':'Bearer ' + token}), timeout=15) as r: raw = r.read(1048577)
        if len(raw) > 1048576: raise ValueError('oversized gate')
        gate = json.loads(raw)
        script = gate.get('script')
        if (gate.get('run_id') != c['run_id'] or gate.get('source_sha256') != c['source'] or gate.get('instance_id') != instance or gate.get('deadline_utc') != c['deadline'] or not isinstance(script, str) or hashlib.sha256(script.encode()).hexdigest() != gate.get('sha256')):
            # An earlier attempt under the same deterministic run id left its
            # gate here. The admitted gate lands seconds after the hosts exist,
            # and this script runs once per boot: aborting would leave a
            # silent, billing host with no worker and no idle guard. Wait for
            # the gate that names this exact instance and deadline.
            time.sleep(1)
            continue
        remaining = int(end - time.time())
        if remaining <= 0: raise TimeoutError('gate expired')
        subprocess.run(['/bin/bash'], input=script.encode(), check=True, timeout=remaining)
        break
    except urllib.error.HTTPError as e:
        if e.code != 404: raise
        time.sleep(1)
else: raise TimeoutError('gate admission missing')
PY
''' % data


async def _wait_status(store, state, name, manifest, *, filename='status.json', host=None):
    deadline = campaign.parse_time(state['deadline']).timestamp()
    failures, backoff = 0, 5
    while time.time() < deadline:
        try:
            return await _wait_status_poll(store, state, name, manifest, filename=filename, host=host)
        except CredentialUnavailable:
            failures += 1
            print(f'credential attempt {failures} failed; re-authenticate gcloud', file=sys.stderr)
            await asyncio.sleep(min(backoff, max(0, deadline - time.time())))
            backoff = min(backoff * 2, 60)
    raise TimeoutError('qualification status missing before deadline')


def _status_probe(function, *args, **kwargs):
    """Return absence inside the I/O task, before cancellation joins it."""
    try:
        return function(*args, **kwargs)
    except ApiError as error:
        if error.status != 404:
            raise
        return None


async def _read_status_object(store, key):
    meta = await _blocking(_status_probe, store.head, key)
    if meta is None:
        return None
    raw = await _blocking(_status_probe, store.get, key, generation=meta['generation'], max_bytes=1024 * 1024)
    if raw is None:
        return None
    return meta, raw


async def _refuse_stalled_coordinator(store, state, fleet):
    """Raise when the coordinator's heartbeat is stale.

    A stalled coordinator host answers nothing, and its owners stop after their
    idle window; this ends the case with the cause long before that.
    """
    import gcp_poweroff
    try:
        config = {'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
                  'fleet': fleet[:1]}
        beat = await _blocking(gcp_poweroff.heartbeat_epoch, config, store)
    except Exception as exc:
        print(f'heartbeat check deferred: {type(exc).__name__}: {exc}', file=sys.stderr, flush=True)
        return
    if beat is not None and time.time() - beat > STALLED_COORDINATOR_SECONDS:
        raise RuntimeError(f'coordinator stalled: no heartbeat for {int(time.time() - beat)} s')


async def _wait_status_poll(store, state, name, manifest, *, filename='status.json', host=None):
    key = 'runs/' + state['run_id'] + '/qualification/' + name + '/' + filename
    while time.time() < campaign.parse_time(state['deadline']).timestamp():
        observed = await _read_status_object(store, key)
        if observed is None:
            failure_key = 'runs/' + state['run_id'] + '/qualification/' + name + '/startup-error.json'
            failure_object = await _read_status_object(store, failure_key)
            if failure_object is not None:
                failure = json.loads(failure_object[1])
                if failure.get('source_sha256') != state['source_sha256'] or failure.get('complete') is not False:
                    raise RuntimeError('startup error identity mismatch')
                raise RuntimeError('qualification startup failed: ' + str(failure.get('error')))
            if filename == 'preparation.json':
                status_object = await _read_status_object(store, key.removesuffix(filename) + 'status.json')
                if status_object is not None:
                    status = json.loads(status_object[1])
                    if status.get('complete') is False:
                        raise RuntimeError('guest preparation failed: ' + str(status.get('error')))
            await asyncio.sleep(1)
            continue
        meta, raw = observed
        value = json.loads(raw)
        if host is not None and (_digest(raw) != meta.get('metadata', {}).get('sha256')
                                 or not re.fullmatch(r'[1-9][0-9]*', str(meta.get('generation', '')))):
            raise ValueError('qualification status checksum or generation mismatch')
        expected = {'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
                    'manifest_sha256': manifest, 'deadline_utc': state['deadline']}
        if host is not None:
            expected.update(instance_name=host['name'], instance_id=str(host['id']))
        if any(value.get(k) != v for k, v in expected.items()) or value.get('complete') is not True:
            raise RuntimeError('qualification failed or status identity mismatch: ' + str(value))
        if host is not None:
            value['_reference'] = {'object': key, 'generation': str(meta['generation']), 'sha256': _digest(raw)}
        return value
    raise TimeoutError('qualification status missing before deadline')


def _evidence(store, bucket, state, name, output):
    key = 'runs/' + state['run_id'] + '/qualification/' + name + '/diagnostic.json'
    meta = store.head(key)
    data = store.get(key, generation=meta['generation'], max_bytes=16 * 1024 * 1024)
    path = Path(output) / (name + '-diagnostic.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return {'file': str(path), 'reference': {'bucket': bucket, 'object': key,
            'generation': str(meta['generation']), 'sha256': _digest(data)}}

def _admit_live_pair(records, hosts, spec, rdma_device, run_id=None):
    if not gcp_runtime.live_mode(spec):
        return
    import gcp_live_qualification
    if len(records) != 2 or len(hosts) != 2 or hosts[0]['name'] == hosts[1]['name']:
        raise ValueError('two distinct admitted qualification guests required')
    coordinator_index = min(range(2), key=lambda i: hosts[i]['name'])
    owner_index = 1 - coordinator_index
    coordinator, owner = hosts[coordinator_index], hosts[owner_index]
    proofs = records[coordinator_index].get('live_nvmeof')
    required = {backend.removeprefix('tidehunter_nvme_') for backend in spec['backends']
                if backend in ('tidehunter_nvme_tcp', 'tidehunter_nvme_rdma')}
    if not isinstance(proofs, dict) or set(proofs) != required:
        raise ValueError('two-host live NVMe qualification proof missing')
    for transport in sorted(required):
        tiers = proofs[transport]
        if not isinstance(tiers, dict) or set(tiers) != {'native'}:
            raise ValueError('live NVMe qualification requires the native durability contract')
        result = tiers['native']
        if not isinstance(result, dict):
            raise ValueError('invalid live NVMe qualification proof')
        remote_config = gcp_live_qualification.admit_prepared_live_client(result)
        address = 'rdma_ip' if transport == 'rdma' else 'internal_ip'
        if transport == 'rdma' and any(
                not isinstance(result.get(key), dict)
                or not isinstance(result[key].get('before'), dict)
                or result[key]['before'].get('device') != rdma_device
                for key in ('coordinator_counters', 'owner_counters')):
            raise ValueError('physical RDMA evidence does not match the admitted device')
        gcp_live_qualification.admit(result.get('proof'), transport, owner[address], coordinator[address],
                                     owner['internal_ip'], result.get('coordinator_counters'),
                                     result.get('owner_counters'), target='kernel', tier='native',
                                     owner_launch=result.get('owner_launch'), owner_receipt=result.get('owner_receipt'),
                                     remote_config=remote_config)



async def _admit_boot_images(compute, state, image):
    """Re-read exact guest-visible boot disks and pin both image path and ID."""
    image_id = str(image.get('id', ''))
    image_path = image.get('path', '')
    if not re.fullmatch(r'[1-9][0-9]*', image_id) or not re.fullmatch(
            r'projects/[a-z0-9-]+/global/images/[a-z0-9-]+', image_path):
        raise ValueError('exact source image identity required')
    if not state.get('instances'):
        raise ValueError('no boot disks to admit')
    for record in state['instances']:
        disk = await compute._describe('disk', record['name'], guest=True)
        source = disk.get('sourceImage', '')
        if (not campaign.owned_disk(disk, state, record)
                or str(disk.get('id', '')) != str(record.get('disk_id', ''))
                or str(disk.get('sourceImageId', '')) != image_id
                or not isinstance(source, str)
                or not (source == image_path or source.endswith('/' + image_path))):
            raise RuntimeError('guest boot disk source image identity mismatch')


def _release_gate(store, state, state_path, host, script):
    gate = {'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
            'instance_id': str(host['id']), 'deadline_utc': state['deadline'],
            'script': script, 'sha256': _digest(script.encode())}
    state.setdefault('gates', {})[host['name']] = {
        'instance_id': str(host['id']), 'sha256': gate['sha256']}
    campaign.save(state_path, state)
    _put_json(store, 'runs/' + state['run_id'] + '/qualification/' + host['name'] + '/gate.json', gate)


def _collect_object(store, meta, target, old, remaining_bytes, *, mutable):
    """Download one exact generation; only named mutable objects may refresh."""
    key = meta['name']
    for _ in range(3):
        if meta.get('name') != key:
            raise ValueError('result object identity mismatch')
        generation = str(meta['generation'])
        digest = meta.get('metadata', {}).get('sha256', '')
        size = int(meta['size'])
        if not re.fullmatch(r'[1-9][0-9]*', generation) or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest):
            raise ValueError('result identity missing')
        if old is not None:
            if old['generation'] == generation:
                if (old['size'], old['sha256']) != (size, digest):
                    raise ValueError('result generation metadata changed')
                return None
            if not mutable or int(generation) <= int(old['generation']):
                raise ValueError('result object changed after collection')
        if size < 0 or size > campaign.MAX_RESULT_OBJECT_BYTES or size > remaining_bytes:
            raise ValueError('result collection bounds exceeded')
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(target.name + '.' + uuid.uuid4().hex + '.part')
        try:
            try:
                store.download(key, temporary, generation=generation, max_bytes=size)
            except ApiError as exc:
                if not mutable or exc.status != 404:
                    raise
                try:
                    meta = store.head(key)
                except ApiError as missing:
                    if missing.status != 404:
                        raise
                    return None
                continue
            if temporary.stat().st_size != size or campaign.file_sha256(temporary) != digest:
                raise ValueError('result size or checksum mismatch')
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
        return {'key': key, 'generation': generation, 'size': size, 'sha256': digest}
    return None


def _collect(store, run_id, output, inventory):
    """Keep every object, with at most eight immutable transfers in flight."""
    prefix = run_id + '/results/'
    total = sum(row['size'] for row in inventory.values())
    pending, reserved, new_objects = [], 0, 0

    def remember(row):
        nonlocal total
        if row is not None:
            old = inventory.get(row['key'])
            total += row['size'] - (old['size'] if old else 0)
            inventory[row['key']] = row

    def drain():
        nonlocal reserved, new_objects
        for future in pending:
            remember(future.result())
        pending.clear()
        reserved, new_objects = 0, 0

    try:
        with ThreadPoolExecutor(max_workers=8) as transfers:
            for meta in store.list(prefix):
                key = meta['name']
                relative = key.removeprefix(prefix)
                parts = relative.split('/')
                if not key.startswith(prefix) or not relative or any(p in ('', '.', '..') for p in parts):
                    raise ValueError('unsafe result object name')
                mutable = (relative in {'startup.json', 'progress.json', 'receipt.json'}
                           or (len(parts) == 3 and parts[0] == 'cases'
                               and parts[2] in ('time-series.json', 'phase-events.json')))
                if mutable or len(pending) == 8:
                    drain()
                old = inventory.get(key)
                if old is None and len(inventory) + new_objects >= campaign.MAX_RESULT_OBJECTS:
                    raise ValueError('result collection bounds exceeded')
                target = Path(output, 'results', *parts)
                remaining = campaign.MAX_RESULT_TOTAL_BYTES - total - reserved + (old['size'] if old else 0)
                if mutable:
                    remember(_collect_object(store, meta, target, old, remaining, mutable=True))
                else:
                    size = int(meta['size'])
                    if size < 0 or size > campaign.MAX_RESULT_OBJECT_BYTES or size > remaining:
                        raise ValueError('result collection bounds exceeded')
                    pending.append(transfers.submit(_collect_object, store, meta, target, old, remaining, mutable=False))
                    reserved += max(0, size - (old['size'] if old else 0))
                    new_objects += old is None
            drain()
    finally:
        # Preserve successful siblings even if listing or another transfer failed.
        for future in pending:
            if future.done() and not future.cancelled() and future.exception() is None:
                remember(future.result())
        Path(output, 'result-inventory.json').write_bytes(_json(list(inventory.values())))


def _restore_inventory(run_id, output):
    path = Path(output, 'result-inventory.json')
    if not path.exists():
        return {}
    rows = json.loads(path.read_bytes())
    if not isinstance(rows, list) or len(rows) > campaign.MAX_RESULT_OBJECTS:
        raise ValueError('invalid saved result inventory')
    inventory = {}
    total = 0
    prefix = run_id + '/results/'
    for row in rows:
        if not isinstance(row, dict) or set(row) != {'key', 'generation', 'size', 'sha256'}:
            raise ValueError('invalid saved result entry')
        key = row['key']
        size = row['size']
        if (not isinstance(key, str) or not key.startswith(prefix) or key in inventory
                or any(part in ('', '.', '..') for part in key[len(prefix):].split('/'))
                or not re.fullmatch(r'[1-9][0-9]*', str(row['generation']))
                or not isinstance(row['sha256'], str) or not re.fullmatch(r'[0-9a-f]{64}', row['sha256'])
                or type(size) is not int or size < 0 or size > campaign.MAX_RESULT_OBJECT_BYTES):
            raise ValueError('invalid saved result identity')
        inventory[key] = row
        total += size
        if total > campaign.MAX_RESULT_TOTAL_BYTES:
            raise ValueError('saved result aggregate exceeds bound')
    return inventory


def _collect_qualification(store, children, output):
    """Export bounded immutable qualification objects, retaining partial inventory."""
    inventory = []
    total = 0
    try:
        for phase in ('fleet', 'pair', 'bake'):
            child = children.get(phase)
            if child is None:
                continue
            prefix = 'runs/' + child['run_id'] + '/qualification/'
            for meta in store.list(prefix):
                key = meta['name']
                relative = key.removeprefix(prefix)
                parts = relative.split('/')
                if not key.startswith(prefix) or not relative or any(p in ('', '.', '..') for p in parts):
                    raise ValueError('unsafe qualification object name')
                generation = str(meta['generation'])
                size = int(meta['size'])
                if (len(inventory) >= 1024 or not re.fullmatch(r'[1-9][0-9]*', generation)
                        or size < 0 or size > 16 * 1024 * 1024 or total + size > 128 * 1024 * 1024):
                    raise ValueError('qualification artifact bounds exceeded')
                expected = meta.get('metadata', {}).get('sha256')
                if not isinstance(expected, str) or not re.fullmatch(r'[0-9a-f]{64}', expected):
                    raise ValueError('qualification object lacks valid SHA256 metadata')
                data = store.get(key, generation=generation, max_bytes=size)
                digest = _digest(data)
                if len(data) != size or digest != expected:
                    raise ValueError('qualification object checksum or size mismatch')
                target = Path(output, 'qualification', child['run_id'], *parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
                inventory.append({'key': key, 'generation': generation, 'size': size,
                                  'sha256': digest, 'sha256_metadata_verified': True})
                total += size
    finally:
        Path(output, 'qualification-inventory.json').write_bytes(_json(inventory))


def _new_child(parent, path, name, lifetime):
    if name in parent['children']:
        raise RuntimeError('automatic retry of a phase is forbidden')
    now = time.time()
    deadline = min(now + lifetime, campaign.parse_time(parent['deadline']).timestamp())
    if deadline <= now + EXPORT_RESERVE_SECONDS and name == 'fleet':
        raise TimeoutError('insufficient fleet and export lifetime')
    child = {'run_id': _run_id(), 'project_id': parent['project_id'],
             'source_sha256': parent['source_sha256'], 'deadline': _utc(deadline),
             'owner_nonce': uuid.uuid4().hex, 'policy': None, 'instances': []}
    if child['run_id'] == parent['run_id'] or any(
            item['run_id'] == child['run_id'] for item in parent['children'].values()):
        raise RuntimeError('run ID collision; refusing automatic replacement')
    parent['children'][name] = child
    campaign.save(path, parent)
    return child, _ChildFile(path, parent, name)


def _cleanup_live_capsules(store, child):
    run_id = child['run_id']
    if not re.fullmatch(r'bench-[0-9a-f]{16}', run_id):
        raise ValueError('invalid pair run identity')
    for transport in ('tcp', 'rdma'):
        key = 'runs/' + run_id + '/private-live-' + transport + '.json'
        try:
            meta = store.head(key)
        except ApiError as exc:
            if exc.status == 404:
                continue
            raise
        generation = str(meta.get('generation', ''))
        if not re.fullmatch(r'[1-9][0-9]*', generation):
            raise ValueError('private capsule has invalid generation')
        raw = store.get(key, generation=generation, max_bytes=1024 * 1024)
        if _digest(raw) != meta.get('metadata', {}).get('sha256'):
            raise ValueError('private capsule checksum mismatch')
        value = json.loads(raw)
        identity = value.get('identity', {})
        if (identity.get('run_id') != run_id or identity.get('source_sha256') != child['source_sha256']
                or identity.get('deadline_utc') != child['deadline']
                or identity.get('manifest_sha256') != child.get('package', {}).get('manifest_sha256')):
            raise ValueError('private capsule identity mismatch')
        store.delete(key, if_generation_match=generation)


def _collect_kernel_logs(config, child, store, output):
    """Fetch every host's kernel log over the worker mailbox before deletion.

    This is the launcher's safety net for a window whose controller did not
    export. It is bounded per host and never raises: a missing host is an
    error row and the teardown proceeds.
    """
    if (store is None or child.get('campaign_submitted') is not True
            or not child.get('instances') or config.get('bucket') is None):
        return None
    import kernel_logs
    fleet = [record.get('fleet') for record in child['instances']]
    if any(not isinstance(item, dict) or 'id' not in item for item in fleet):
        return {'schema_version': 1, 'label': 'launcher', 'hosts': [],
                'counts': {name: 0 for name in kernel_logs.PATTERNS},
                'kernel_errors': False, 'error': 'incomplete fleet inventory'}
    root = '/mnt/tidehunter/' + child['run_id'] + '/package'
    script = root + '/source/experiments/kv-comparison/kernel_logs.py'
    try:
        mailbox = gcp_runtime.RemoteMailbox(
            _StoreApi(store, config['bucket']), config['bucket'], child['run_id'],
            fleet, child['source_sha256'], child['deadline'])
    except Exception as exc:
        return {'schema_version': 1, 'label': 'launcher', 'hosts': [],
                'counts': {name: 0 for name in kernel_logs.PATTERNS},
                'kernel_errors': False,
                'error': type(exc).__name__ + ': ' + str(exc)[:300]}

    def fetch(index):
        operation = 'kernel-log-launcher-%d' % (index + 1)
        try:
            reference = mailbox.submit(index, [gcp_runtime.GUEST_PYTHON, script],
                                       operation_id=operation,
                                       timeout_seconds=KERNEL_LOG_SECONDS + 10, cwd=root)
            receipt = mailbox.wait(reference, timeout_seconds=KERNEL_LOG_SECONDS)
            document = json.loads(receipt['stdout'])
            if (not isinstance(document, dict) or not isinstance(document.get('text'), str)
                    or not isinstance(document.get('counts'), dict)
                    or len(document['text'].encode()) > 1024 * 1024):
                raise ValueError('kernel log document is not bounded')
            return {'host': index + 1, 'document': document}
        except BaseException as exc:
            return {'host': index + 1, 'collected': False,
                    'error': type(exc).__name__ + ': ' + str(exc)[:300]}

    with ThreadPoolExecutor(max_workers=max(1, len(fleet))) as pool:
        rows = list(pool.map(fetch, range(len(fleet))))
    directory = Path(output) / 'kernel-logs'
    directory.mkdir(parents=True, exist_ok=True)
    hosts = []
    for row in rows:
        if 'document' not in row:
            hosts.append(row)
            continue
        document = row.pop('document')
        name = 'launcher-host-%d.json' % row['host']
        (directory / name).write_bytes(_json(document))
        row.update({'collected': document.get('source') is not None,
                    'source': document.get('source'),
                    'bytes': len(document['text'].encode()),
                    'truncated': document.get('truncated') is True,
                    'counts': {key: int(document['counts'].get(key, 0))
                               for key in kernel_logs.PATTERNS},
                    'errors': document.get('errors', []), 'file': name})
        hosts.append(row)
    totals = {name: sum(row.get('counts', {}).get(name, 0) for row in hosts)
              for name in kernel_logs.PATTERNS}
    summary = {'schema_version': 1, 'label': 'launcher',
               'observed_utc': _utc(time.time()), 'hosts': hosts,
               'counts': totals, 'kernel_errors': any(totals.values())}
    (directory / 'launcher-summary.json').write_bytes(_json(summary))
    for leaf, value in [('launcher-summary.json', summary)] + [
            (row['file'], json.loads((directory / row['file']).read_bytes()))
            for row in hosts if 'file' in row]:
        try:
            store.put('runs/' + child['run_id'] + '/results/kernel-logs/' + leaf,
                      _json(value), content_type='application/json')
        except BaseException:
            pass
    child['kernel_logs'] = summary
    return summary


def _record_verified_spend(store, parent, child):
    """Write the measured lifetimes of one verified fleet teardown."""
    instances = child.get('instances')
    if not isinstance(instances, list) or not instances:
        raise ValueError('verified fleet teardown has no instance records')
    host_count = child.get('host_count')
    # Candidates that placement did not choose ran too and cost money.
    instances = instances + child.get('discarded_instances', [])
    limit = child.get('candidate_limit') or host_count
    if type(host_count) is not int or not host_count <= len(instances) <= limit:
        raise ValueError('fleet host count does not match the instance records')
    lifetimes = gcp_budget.verified_lifetimes(instances)
    if lifetimes is None:
        raise ValueError('instance create and delete times are not both verified')
    hosts, host_seconds = lifetimes
    ceiling = (parent.get('budget') or {}).get('ceiling_cents')
    if type(ceiling) is not int or ceiling <= 0:
        raise ValueError('parent budget has no reviewed ceiling')
    return gcp_budget.record_lifetime_spend(
        store, parent['run_id'], 'fleet', host_seconds, hosts, ceiling,
        machine=gcp_budget.lifetime_machine(instances))


async def _cleanup(config, parent, path, store, execute):
    from gcp_manual_compute import Compute
    from gcp_manual_image import cleanup_image
    # A missing or replaced lease never authorizes deletion.
    lease = await _blocking(_lease_owned, store, parent)
    errors = []
    for name in ('fleet', 'pair', 'bake'):
        child = parent['children'].get(name)
        if child is None:
            continue
        child_path = _ChildFile(path, parent, name)
        await _blocking(_lease_owned, store, parent)
        if name in ('fleet', 'pair') and path is not None:
            try:
                await _blocking(_collect_kernel_logs, config, child, store,
                                Path(path.path).parent)
            except BaseException as exc:
                child['kernel_logs'] = {'schema_version': 1, 'label': 'launcher',
                                        'hosts': [], 'counts': {},
                                        'kernel_errors': False,
                                        'error': type(exc).__name__ + ': ' + str(exc)[:300]}
        try:
            await Compute(config, child, child_path, execute).cleanup()
            if name == 'fleet':
                try:
                    child['budget_spend'] = await _blocking(
                        _record_verified_spend, store, parent, child)
                except (ValueError, gcp_api.ApiError) as exc:
                    child['budget_spend_error'] = type(exc).__name__ + ': ' + str(exc)
            if name in ('fleet', 'pair'):
                await _blocking(_lease_owned, store, parent)
                await _blocking(_cleanup_live_capsules, store, child)
        except Exception as exc:
            errors.append(name + ': ' + str(exc))
    bake = parent['children'].get('bake')
    if bake is not None:
        await _blocking(_lease_owned, store, parent)
        try:
            await cleanup_image(config, bake, _ChildFile(path, parent, 'bake'), execute)
        except Exception as exc:
            errors.append('image: ' + str(exc))
    parent['cleanup_errors'] = errors
    parent['cleanup_verified'] = not errors
    await _blocking(campaign.save, path, parent)
    if errors:
        raise RuntimeError('cleanup incomplete: ' + '; '.join(errors))
    await _blocking(gcp_lease.release, store, *lease)


async def _cleanup_joined(config, parent, path, store, execute):
    """Finish teardown despite caller cancellation, then propagate it."""
    task = asyncio.create_task(_cleanup(config, parent, path, store, execute))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as cancelled:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except BaseException:
                break
        try:
            task.result()
        except BaseException as failure:
            raise BaseExceptionGroup('cancelled while cleanup failed', [cancelled, failure])
        raise


async def recover_cleanup(config, *, run_id, state_path, execute, artifacts=None):
    """Recover using a fresh bounded store, without requiring GitHub."""
    if not re.fullmatch(r'bench-[0-9a-f]{16}', run_id):
        raise ValueError('invalid parent run ID')
    artifacts = artifacts or DelegatedArtifacts(config['bucket'], deadline=time.time() + 1800)
    path, parent = await _blocking(campaign.StateFile.recover, state_path, artifacts, run_id)
    if parent.get('run_id') != run_id or parent.get('project_id') != config.get('project_id'):
        raise ValueError('recovered parent identity mismatch')
    if campaign.is_admission_refusal(parent):
        if await _blocking(gcp_lease.read, artifacts, run_id) is not None:
            raise RuntimeError('admission refusal has an unexpected active lease')
        return parent
    if parent.get('cleanup_verified') is True and await _blocking(gcp_lease.read, artifacts, run_id) is None:
        return parent
    await _cleanup_joined(config, parent, path, artifacts, execute)
    return parent


def _terminal_export(store, state, package, *, require_complete=True):
    """Pin the final controller receipt and its durable archive descriptors."""
    prefix = state['run_id'] + '/results/'
    key = prefix + 'receipt.json'
    meta = store.head(key)
    generation = str(meta.get('generation', ''))
    size = int(meta.get('size', -1))
    digest = meta.get('metadata', {}).get('sha256', '')
    if (meta.get('name') != key or not re.fullmatch(r'[1-9][0-9]*', generation)
            or not 0 < size <= 4 * 1024 * 1024
            or not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest)):
        raise ValueError('terminal export receipt identity missing')
    raw = store.get(key, generation=generation, max_bytes=size)
    if len(raw) != size or _digest(raw) != digest:
        raise ValueError('terminal export receipt checksum mismatch')
    receipt = json.loads(raw)
    inventory = receipt.get('inventory') if isinstance(receipt, dict) else None
    if (not isinstance(receipt, dict) or receipt.get('schema_version') != 2
            or receipt.get('status') not in (('completed',) if require_complete else ('completed', 'incomplete'))
            or receipt.get('source_sha256') != state['source_sha256']
            or receipt.get('binary_blake2b512') != package['binary_blake2b512']
            or receipt.get('key') != prefix + 'controller.tar.gz'
            or not isinstance(inventory, dict)
            or set(inventory) != {'key', 'bytes', 'sha256', 'generation'}
            or inventory.get('key') != prefix + 'controller-inventory.json'):
        raise ValueError('terminal controller export provenance mismatch')
    references = {key: {'generation': generation, 'size': size, 'sha256': digest}}
    for descriptor in (receipt, inventory):
        object_key = descriptor['key']
        length, checksum = descriptor.get('bytes'), descriptor.get('sha256')
        if (type(length) is not int or not 0 < length <= campaign.MAX_RESULT_OBJECT_BYTES
                or not isinstance(checksum, str) or not re.fullmatch(r'[0-9a-f]{64}', checksum)):
            raise ValueError('terminal controller export descriptor invalid')
        head = store.head(object_key)
        object_generation = str(head.get('generation', ''))
        if (head.get('name') != object_key or not re.fullmatch(r'[1-9][0-9]*', object_generation)
                or int(head.get('size', -1)) != length
                or head.get('metadata', {}).get('sha256') != checksum
                or (descriptor is inventory and str(descriptor.get('generation')) != object_generation)):
            raise ValueError('terminal controller export is not durably bound')
        references[object_key] = {'generation': object_generation, 'size': length, 'sha256': checksum}
    return references

def _certificate_failure(error):
    pending, seen = [error], set()
    while pending:
        current = pending.pop()
        if not isinstance(current, BaseException) or id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, ssl.SSLCertVerificationError):
            return True
        pending.extend((current.__cause__, current.__context__))
        if isinstance(current, urllib.error.URLError):
            pending.append(current.reason)
    return False



def _admit_nvmet_proof(proof, candidate, host, state):
    """Require the admitted module to be loaded on this exact owned guest."""
    rehearsal = state.get('rehearsal')
    if rehearsal:
        # The rehearsal kernel carries its own patched build. The sealed cloud
        # candidate is still bound into the package receipt, but it cannot be
        # loaded on this kernel, so the proof must name the local srcversion and
        # the driver records the cloud candidate as an explicit gap.
        if not isinstance(proof, dict) or not isinstance(proof.get('loaded'), dict):
            raise ValueError('rehearsal nvmet proof missing')
        loaded = proof['loaded']
        guest = loaded.get('guest', {})
        if (loaded.get('loaded_nvmet', {}).get('srcversion') != rehearsal['nvmet_srcversion']
                or loaded.get('local_module') is not True
                or guest.get('instance_name') != host['name']
                or guest.get('instance_id') != str(host['id'])
                or guest.get('run_id') != state['run_id']
                or guest.get('owner_nonce') != state['owner_nonce']):
            raise ValueError('rehearsal nvmet identity does not match the admitted guest')
        return
    if candidate is None:
        if proof is not None:
            raise ValueError('unrequested nvmet fix proof')
        return
    if not isinstance(proof, dict) or proof.get('candidate') != candidate:
        raise ValueError('nvmet fix candidate proof mismatch')
    loaded = proof.get('loaded', {})
    guest = loaded.get('guest', {})
    if (any(loaded.get(key) != value for key, value in candidate.items())
            or loaded.get('loaded_nvmet') != {'srcversion': candidate['candidate_srcversion'],
                                              'build_id': candidate['candidate_build_id']}
            or guest.get('instance_name') != host['name']
            or guest.get('instance_id') != str(host['id'])
            or guest.get('run_id') != state['run_id']
            or guest.get('owner_nonce') != state['owner_nonce']):
        raise ValueError('nvmet fix loaded identity does not match the admitted guest')


async def _headroom(mailbox, fleet, state, package_root, rdma_device, output):
    """Probe disposable owner targets and always retire all owned resources."""
    program = package_root + '/source/experiments/gcp-rdma/gcp_headroom_probe.py'
    run_id = state['run_id']
    cleanup_timeout = 180

    async def request(index, action, extra):
        argv = [gcp_runtime.GUEST_PYTHON, program, action, '--run-id', run_id, *extra]
        timeout = cleanup_timeout if action == 'cleanup' else 360
        ref = await _blocking(mailbox.submit, index, argv,
                              operation_id='headroom-' + action + '-' + str(index),
                              timeout_seconds=timeout, cwd=package_root)
        receipt = await _blocking(mailbox.wait, ref, timeout_seconds=timeout + 15)
        Path(output, 'headroom-' + action + '-' + str(index) + '.json').write_bytes(_json(receipt))
        return receipt

    error = None
    result = None
    probe_submitted = False
    try:
        created = await _joined_waiters(
            request(index, 'create', ['--owner', str(index), '--address', fleet[index]['rdma_ip'],
                                      '--owners', str(len(fleet) - 1)])
            for index in range(1, len(fleet)))
        if any(item['exit_code'] != 0 for item in created):
            raise RuntimeError('headroom target creation failed; see mailbox receipts')
        probe_submitted = True
        receipt = await request(0, 'probe', ['--addresses', ','.join(host['rdma_ip'] for host in fleet[1:]),
                                             '--device', rdma_device])
        Path(output, 'headroom-probe-receipt.json').write_bytes(_json(receipt))
        result = json.loads(receipt['stdout'])
        cleanup_timeout = max(0, int(result.get('teardown_started_unix', 0) + 180 - time.time()))
        if (receipt['exit_code'] != 0 or result.get('admitted') is not True
                or result.get('cleanup_complete') is not True or result.get('connected', -1) < 135):
            raise RuntimeError('headroom probe did not admit 135 controllers with clean retirement')
    except BaseException as exc:
        error = exc
    if probe_submitted and (not isinstance(result, dict) or result.get('cleanup_complete') is not True):
        raise RuntimeError('probe drain unconfirmed; owner targets retained for VM teardown') from error
    try:
        if cleanup_timeout < 1:
            raise TimeoutError('headroom teardown deadline exhausted')
        cleaned = await _joined_waiters(request(index, 'cleanup', ['--owner', str(index), '--owners', str(len(fleet) - 1)])
                                        for index in range(1, len(fleet)))
        if probe_submitted and time.time() > result['teardown_started_unix'] + 180:
            raise TimeoutError('headroom teardown exceeded 180 seconds')
        if any(item['exit_code'] != 0 or json.loads(item['stdout']).get('clean') is not True for item in cleaned):
            raise RuntimeError('headroom target cleanup unconfirmed; see mailbox receipts')
    except BaseException as cleanup_error:
        if error is not None:
            raise BaseExceptionGroup('headroom probe and cleanup failed', [error, cleanup_error])
        raise
    if error is not None:
        raise error
    return result


def _max_extension_seconds(spec):
    """The reviewed extension allowance carried in a fair window spec."""
    value = spec.get('max_extension_seconds', 0)
    if type(value) is not int or value < 0 or value > 6 * 3600:
        raise ValueError('max_extension_seconds must be an integer from 0 to 6 hours')
    return value


def _fleet_lifetime_seconds(spec, duration):
    """The one configured fleet lifetime used by expiry and guest startup."""
    if spec.get('hard_deadline_seconds') != duration:
        raise ValueError('spec hard deadline differs from reservation duration')
    lifetime = duration + _max_extension_seconds(spec)
    qualify.startup_bound_seconds('fleet', lifetime)
    return lifetime


def _fleet_runtime(config, fleet, package, spec, state):
    """The one admitted runtime document of a qualification fleet.

    The fleet bootstrap waits for this object after the pair phase and starts
    the worker and the idle guard from the copy it writes locally.
    """
    placement = {
        'max_distance': state.get('placement_max_distance', config.get('max_distance')),
        'policy': {'name': state['policy']['name'], 'id': state['policy']['id']}
                   if state.get('policy') else {'name': None, 'id': None},
        'instances': state.get('placement_instances', {}),
    }
    extension_seconds = _max_extension_seconds(spec)
    # The instance expiry and worker lifetime cover reservation + extension up
    # front. The controller's soft deadline starts at the old reservation end
    # (with the campaign margin) and the local deadline file may advance it by
    # at most extension_seconds, never beyond the VM expiry.
    base_deadline = campaign.parse_time(state['deadline']).timestamp() - extension_seconds
    runtime = gcp_runtime.build_runtime_config(
        dict(config, run_id=state['run_id']), fleet, package, spec, state['deadline'],
        run_id=state['run_id'],
        campaign_deadline_utc=_utc(base_deadline - CAMPAIGN_MARGIN_SECONDS),
        placement_policy={'name': state['policy']['name'], 'id': state['policy']['id']},
        placement=placement)
    if state.get('rehearsal') is not None:
        runtime['rehearsal'] = {**state['rehearsal'], 'owner_nonce': state['owner_nonce']}
    return runtime


async def _request_campaign_stop(mailbox, state):
    """Tell the coordinator to stop before its next case; never wait on it."""
    marker = gcp_runtime.RUN_DATA_ROOT + '/' + state['run_id'] + '/results/campaign-stop'
    command = "printf 'operator stop request' > " + marker
    try:
        async with asyncio.timeout(STOP_REQUEST_SECONDS):
            await _blocking(mailbox.submit, 0, ['/bin/sh', '-c', command],
                            operation_id='stop-request', timeout_seconds=60)
    except BaseException:
        # The fleet deletion is the backstop; a lost marker cannot block it.
        pass


async def _await_campaign_stop(mailbox, reference, state, output):
    """Let the guest stop the running case and export before fleet teardown."""
    remaining = campaign.parse_time(state['deadline']).timestamp() - 60 - time.time()
    timeout = int(min(STOP_EXPORT_SECONDS, remaining))
    if timeout <= 0:
        return None
    try:
        terminal = await _blocking(mailbox.wait, reference,
                                   timeout_seconds=timeout, cancel=None)
    except BaseException as exc:
        try:
            Path(output, 'campaign-stop-wait-error.json').write_bytes(_json({
                'error': type(exc).__name__ + ': ' + str(exc)[:512],
                'timeout_seconds': timeout}))
        except Exception:
            pass
        return None
    try:
        Path(output, 'campaign-stop-receipt.json').write_bytes(_json(terminal))
    except Exception:
        pass
    return terminal


async def _suite(store, config, state, path, fleet, package, spec, output, rdma_device,
                 expected_cases=None, shutdown=None):
    runtime = _fleet_runtime(config, fleet, package, spec, state)
    state['runtime_sha256'] = _digest(_json(runtime))
    await _blocking(campaign.save, path, state)
    await _blocking(_put_json, store, 'runs/' + state['run_id'] + '/runtime.json', runtime)
    async with asyncio.timeout(min(WORKER_READY_SECONDS, campaign.coordinator_timeout(
            state['deadline'], EXPORT_RESERVE_SECONDS, dt.datetime.now(dt.timezone.utc)))):
        ready = await _joined_waiters(
            _wait_status(store, state, host['name'], package['manifest_sha256'],
                         filename='worker-ready.json', host=host) for host in fleet)
    for host, item in zip(fleet, ready):
        _admit_nvmet_proof(item.get('nvmet_fix'), package.get('nvmet_fix'), host, state)
    state['worker_readiness'] = [dict(bucket=config['bucket'], **item['_reference']) for item in ready]
    await _blocking(campaign.save, path, state)
    root = runtime['package_root']
    if isinstance(runtime.get('placement'), dict):
        Path(output).mkdir(parents=True, exist_ok=True)
        (Path(output) / 'placement.json').write_text(
            json.dumps(runtime['placement'], indent=2, sort_keys=True) + '\n')
    mailbox = gcp_runtime.RemoteMailbox(_StoreApi(store, config['bucket']), config['bucket'],
                                        state['run_id'], fleet, state['source_sha256'], state['deadline'])
    if spec.get('capture_block_sizes') is True:
        # D1: the real block sizes of every host's NVMe devices, captured once
        # per fleet at readiness and bound into the campaign state and each case
        # receipt.
        import mailbox_exec
        block_sizes = await _blocking(mailbox_exec.capture_block_sizes, mailbox, fleet, output)
        block_key = state['run_id'] + '/block-sizes.json'
        await _blocking(_put_json, store, block_key, block_sizes)
        state['block_sizes'] = {'key': block_key, 'sha256': _digest(_json(block_sizes))}
        await _blocking(campaign.save, path, state)
    if len(fleet) > 2:
        state['headroom_probe'] = await _headroom(mailbox, fleet, state, root, rdma_device, output)
        await _blocking(campaign.save, path, state)
    remaining = campaign.coordinator_timeout(state['deadline'], EXPORT_RESERVE_SECONDS, dt.datetime.now(dt.timezone.utc))
    state['campaign_submitted'] = True
    await _blocking(campaign.save, path, state)
    ref = await _blocking(mailbox.submit, 0, [gcp_runtime.GUEST_PYTHON, root + '/source/experiments/gcp-rdma/gcp_runtime.py',
                                               'execute', '/mnt/tidehunter/' + state['run_id'] + '/runtime.json'],
                          operation_id='campaign', timeout_seconds=remaining, cwd=root)
    while True:
        try:
            timeout = campaign.parse_time(state['deadline']).timestamp() - 60 - time.time()
            if timeout <= 0:
                raise TimeoutError('terminal response missing before deadline; operation outcome unknown')
            terminal = await _blocking(mailbox.wait, ref,
                                       timeout_seconds=min(timeout, HEARTBEAT_CHECK_SECONDS),
                                       cancel=shutdown.cancel if shutdown is not None else None)
            break
        except asyncio.CancelledError:
            await _request_campaign_stop(mailbox, state)
            await _await_campaign_stop(mailbox, ref, state, output)
            raise
        except TimeoutError:
            if time.time() >= campaign.parse_time(state['deadline']).timestamp() - 60:
                raise
            await _refuse_stalled_coordinator(store, state, fleet)
        except subprocess.TimeoutExpired as exc:
            if not isinstance(store, DelegatedArtifacts):
                raise
            expected = [store.executable, 'auth', 'print-access-token',
                        '--impersonate-service-account=' + ACCOUNT,
                        '--project=' + PROJECT, '--quiet']
            if exc.cmd != expected:
                raise
            if time.time() >= campaign.parse_time(state['deadline']).timestamp() - 60:
                raise TimeoutError('terminal response unavailable before deadline; operation outcome unknown') from exc
            # Only this read-side token subprocess timeout is retryable. Keep
            # the immutable request reference and original absolute deadline.
            await asyncio.sleep(0)
        except ApiError as exc:
            cause = exc.__cause__
            if (not isinstance(store, DelegatedArtifacts) or exc.status is not None
                    or not isinstance(cause, (urllib.error.URLError, TimeoutError, ConnectionError))
                    or isinstance(cause, urllib.error.HTTPError) or _certificate_failure(exc)):
                raise
            if time.time() >= campaign.parse_time(state['deadline']).timestamp() - 60:
                raise TimeoutError('terminal response unavailable before deadline; operation outcome unknown') from exc
            # mailbox.wait only observes the already submitted immutable ref.
            await asyncio.sleep(0)
    # The worker publishes its request-bound response only after the process
    # exits. Controller receipts alone can be provisional and are not a signal
    # that the coordinator has stopped writing.
    Path(output, 'campaign-receipt.json').write_bytes(_json(terminal))
    workload_error = None
    result = {}
    fully_complete = False
    if terminal['exit_code'] != 0:
        workload_error = RuntimeError('coordinator failed; see campaign-receipt.json')
    else:
        try:
            # The runtime prints the result as its last line; earlier lines are
            # output of verification subprocesses (for example `verified: true` blocks).
            result = json.loads(terminal['stdout'].strip().splitlines()[-1])
            kv = result.get('kv', {})
            # run() passes the count of the submitted document: it rewrites the
            # window fields of `spec`, which the exact reviewed-spec checks refuse.
            if expected_cases is None:
                expected_cases = expected_case_count(spec)
            failed = kv.get('failed_cases') or []
            skipped = kv.get('skipped_case_ids') or []
            planned_ok = kv.get('planned_cases') == expected_cases
            fully_complete = (kv.get('complete') is True and planned_ok
                              and kv.get('completed_cases') == expected_cases)
            # A continued window tolerates listed failed and skipped cases up
            # to its reviewed failure bound; any other shortfall still raises.
            tolerated = (spec.get('continue_on_case_failure') is True and planned_ok
                         and (kv.get('completed_cases') or 0) + len(failed) + len(skipped) == expected_cases
                         and len(failed) <= spec.get('max_failed_cases', 0))
            if not (fully_complete or tolerated):
                raise RuntimeError('coordinator did not complete the reviewed combined suite')
            profiles = spec.get('valkey_reproduction_profiles', [])
            if profiles:
                native = kv.get('native_valkey_reproduction', {})
                expected = {(profile, transport) for profile in profiles for transport in ('tcp', 'rdma')}
                cases = native.get('cases', [])
                observed = {(case.get('profile'), case.get('transport')) for case in cases}
                if (native.get('complete') is not True or observed != expected or len(cases) != len(expected)
                        or native.get('planned_cases') != len(expected) or native.get('completed_cases') != len(expected)
                        or any(case.get('complete') is not True or case.get('owned_server_stopped') is not True for case in cases)):
                    raise RuntimeError('coordinator did not complete every isolated native Valkey control')
        except Exception as exc:
            workload_error = exc
    try:
        references = await _blocking(_terminal_export, store, state, package,
                                     require_complete=fully_complete and workload_error is None)
        state['terminal_export'] = references
        try:
            await _blocking(campaign.save, path, state)
        except BaseException:
            state.pop('terminal_export', None)
            raise
    except BaseException as export_error:
        if workload_error is not None:
            raise BaseExceptionGroup('workload and terminal export validation failed',
                                     [workload_error, export_error])
        raise
    if workload_error is not None:
        raise workload_error
    await _blocking(_put_json, store, 'runs/' + state['run_id'] + '/poweroff/operator.json',
                    {'schema_version': 1, 'run_id': state['run_id'],
                     'source_sha256': state['source_sha256'], 'action': 'operator_has_taken_over'})
    return terminal


def _lease_owned(store, parent):
    lease, generation = gcp_lease.owned(store, parent)
    if lease.get('token') != parent.get('lease_token'):
        raise RuntimeError('active lease owner token changed')
    return lease, generation


def _start_lease(store, parent, path, *, max_runs=3, ceiling_cents=CEILING_CENTS, quotas=None):
    lease, generation = gcp_lease.acquire(
        store, parent, max_runs=max_runs, ceiling_cents=ceiling_cents, quotas=quotas)
    parent['lease_token'] = lease['token']
    try:
        campaign.save(path, parent)
    except BaseException:
        gcp_lease.release(store, lease, generation)
        parent.pop('lease_token', None)
        raise


def campaign_identity(spec, revision, receipt):
    """Hash of the campaign suite's behaviour bindings."""
    return ledger_module.config_hash(
        spec=ledger_module.sha256_bytes(_json(spec)),
        knobs=dict(mode=spec.get('mode'), suite=spec.get('suite'),
                   owner_hosts=spec.get('owner_hosts'),
                   reservation_hours=spec.get('reservation_hours')),
        engine_rev=revision, sui_rev=revision,
        binary_ids=dict(manifest=receipt.get('manifest_sha256'),
                        source=receipt.get('source_sha256')))


def should_resume(ledger, identity, resume):
    entry = ledger.entries.get(('campaign', 'suite'))
    return bool(resume and entry and entry['status'] == 'passed'
                and entry['config_hash'] == identity)


def output_artifacts(root):
    rows = []
    for path in sorted(Path(root).rglob('*')):
        if path.is_file() and not path.is_symlink():
            rows.append(dict(path=str(path), size=path.stat().st_size,
                             sha256=ledger_module.sha256_file(path)))
    return rows


def publish_ledger(store, ledger, run_id):
    """Write the local ledger, then its generation-preconditioned bucket copy."""
    if isinstance(store, gcs_ledger.ObjectStore):
        return gcs_ledger.save_ledger(store, ledger,
                                      f'runs/{run_id}/campaign-ledger.json')
    return ledger.save()


async def _finish_campaign(config, parent, path, store, execute, output, error):
    """Finish teardown and export despite a signal delivered mid-way."""
    task = asyncio.create_task(
        _finish_campaign_body(config, parent, path, store, execute, output, error))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError as cancelled:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except BaseException:
                break
        try:
            task.result()
        except asyncio.CancelledError:
            raise cancelled
        except BaseException as failure:
            raise BaseExceptionGroup('cancelled while campaign teardown failed',
                                     [cancelled, failure])
        raise


# The operator's login expires at times nobody can tell, and is renewed by hand.
# Export and deletion after a fleet's end wait for it this long.
LOGIN_WAIT_SECONDS = 3600
LOGIN_RETRY_SECONDS = 15


def _login_works():
    """Whether the operator's login gives a token; the token is not kept."""
    try:
        gcp_api.local_token(PROJECT)
    except subprocess.SubprocessError:
        return False
    return True


async def _across_login(what, operation, until, *, works=_login_works,
                        pause=LOGIN_RETRY_SECONDS):
    """Run `operation()`, and once more after each failure that left the login
    dead, until `until`. One attempt at a time; a failure with a working login
    is the operation's own. No `until`: the store needs no login."""
    if not until:
        return await operation()
    while True:
        while not await _blocking(works):
            if time.time() >= until:
                break
            print(f'login expired: {what} waits for a new one', file=sys.stderr, flush=True)
            await asyncio.sleep(pause)
        try:
            return await operation()
        except Exception as error:
            if time.time() >= until or await _blocking(works):
                raise
            print(f'login expired during {what}, which is tried again: {error}'[:500],
                  file=sys.stderr, flush=True)


async def _finish_campaign_body(config, parent, path, store, execute, output, error):
    """Use early teardown only after a terminal, durably bound export."""
    failures = [error] if error is not None else []
    # Only the delegated store reaches the cloud with the operator's login.
    until = time.time() + LOGIN_WAIT_SECONDS if isinstance(store, DelegatedArtifacts) else 0

    def outlive():
        # Offline transfers must not end before the login is back.
        if until:
            store.deadline = max(store.deadline, until + 7200)

    async def cleanup():
        if parent.get('lease_token'):
            try:
                outlive()
                await _across_login(
                    'deletion', lambda: _cleanup_joined(config, parent, path, store, execute), until)
            except BaseException as exc:
                failures.append(exc)

    async def collect():
        outlive()
        try:
            await _across_login(
                'export', lambda: _blocking(_collect_qualification, store, parent['children'], output),
                until)
        except BaseException as exc:
            failures.append(exc)
        if 'fleet' in parent['children']:
            try:
                fleet_state = parent['children']['fleet']
                saved = _restore_inventory(fleet_state['run_id'], output)
                await _across_login(
                    'export', lambda: _blocking(_collect, store, fleet_state['run_id'], output, saved),
                    until)
                for key, expected in fleet_state.get('terminal_export', {}).items():
                    actual = saved.get(key)
                    if actual is None or any(actual[field] != expected[field] for field in ('generation', 'size', 'sha256')):
                        raise ValueError('collected controller export differs from terminal generation')
            except BaseException as exc:
                failures.append(exc)

    durable_terminal = bool(parent['children'].get('fleet', {}).get('terminal_export'))
    if durable_terminal:
        await cleanup()
        if parent.get('cleanup_verified') and isinstance(store, DelegatedArtifacts):
            # Offline transfer grace cannot extend the deleted fleet's expiry.
            store.deadline = max(store.deadline, time.time() + 7200)
        await collect()
    else:
        # Preserve the previous best-effort partial export before terminating an
        # unknown or unverified workload, including failed publication.
        await collect()
        await cleanup()
    if failures:
        raise failures[0] if len(failures) == 1 else BaseExceptionGroup(
            'campaign, cleanup or export failed', failures)


async def run(config, *, package_dir, revision, spec, wheels, base_image,
              base_image_id, rdma_device, output, execute, artifacts=None,
              surcharge_cents, preflight_api=None, ledger_path=None,
              resume=False, qualification_only=False,
              watch_stop_usd=CAMPAIGN_CAP_WATCH_STOP_USD, rehearsal=None, skip_case_ids=(),
              budget_value=None, resume_from=None, shutdown=None):
    """Run one reviewed campaign; never creates a replacement on failure.

    ``execute`` is an async callback accepting gcloud argv without ``gcloud``.
    ``package_dir`` is a previously qualified, exact-checkout snapshot. The
    surcharge quote must cover disks, image, objects, requests and transfers;
    the reservation is an estimate, not a project-wide billing cap.

    One fleet serves both halves: every host boots the fleet qualification
    script, the receipt is admitted, and only then does the same fleet receive
    the campaign request. ``qualification_only`` stops after that admission, so
    a worker change can refresh ``image-receipt.json`` without paying for the
    suite; the fleet is still torn down and the lease released.
    """
    from gcp_manual_compute import Compute, _json_response

    shutdown = shutdown or Shutdown()
    shutdown.install()
    pinned_reference = pinned_image_receipt(spec, config, base_image)
    fair = (isinstance(spec.get('selection'), str)
            and spec['selection'].startswith('fair_'))
    if fair:
        # A fair window never falls back to the campaign-B money: it needs its
        # own budget document, the reviewed 290 stop, and a spend that is not
        # below the plan's cumulative estimate for this exact window.
        import fair_campaign
        receipt = json.loads((Path(package_dir) / 'package-receipt.json').read_text())
        manifest = json.loads((Path(package_dir) / 'package' / 'manifest.json').read_text())
        budget_value = {"campaign": fair_campaign.admit_window_budget(
            spec, skip_case_ids, budget_value, watch_stop_usd,
            resume_from=resume_from,
            binary_blake2b512=receipt.get('binary_blake2b512'),
            source_tree_sha256=manifest.get('source_tree_sha256'))}
    if rehearsal is not None and gcp_api.rehearsal_api() is None:
        # The explicit kwarg bypasses the refusal of a rehearsal key in the
        # spec. Only the local control plane may admit it, so a cloud process
        # without that endpoint cannot start a patched-kernel campaign.
        raise ValueError('a rehearsal run requires ' + gcp_api.REHEARSAL_API)
    skip_case_ids = tuple(skip_case_ids)
    if (any(not isinstance(item, str) or not item for item in skip_case_ids)
            or len(set(skip_case_ids)) != len(skip_case_ids)):
        raise ValueError('skip_case_ids must be distinct nonempty case id strings')
    if rehearsal is None and _rehearsal_spec(spec) is not None:
        # A rehearsal specification is never admissible in a cloud campaign.
        raise ValueError('a rehearsal specification requires the rehearsal flag')
    _check_config(config, spec, surcharge_cents)
    spec = copy.deepcopy(spec)
    # The reviewed jobs are admitted before the window fields below are
    # normalized; the image trace admission uses this exact list.
    reviewed_jobs = _reviewed_jobs(spec)
    workflow_input.cloud_campaign.require_launchable(spec.get('selection'))
    expected_cases = expected_case_count(spec)
    host_count = spec.get('owner_hosts', 5) + 1
    config = dict(config, machine_type=config.get('machine_type', 'z4m-highmem-16'))
    slot_types = fleet_roles.machine_types(spec, config['machine_type'])
    if spec.get('native_twin') is not None:
        # One host cannot mint the two-guest RDMA receipt. The native campaign
        # reuses the full-profile receipt of the exact image it boots; the
        # fleet's boot disks are admitted against that image before any suite.
        # A rehearsal may instead pin its declared rehearsal profile (a pair
        # receipt from the five-owner rehearsal, or the solo declaration), and
        # admission still refuses any profile the cloud cannot produce.
        pinned = config.get('image_qualification')
        profile = config.get('qualification_profile', 'full')
        allowed = {'full'}
        if rehearsal is not None:
            allowed.update({'rehearsal', gcp_image.SOLO_REHEARSAL_PROFILE})
        if (config.get('image') != base_image or not isinstance(pinned, dict)
                or set(pinned) != {'bucket', 'object', 'generation', 'sha256'}
                or profile not in allowed):
            raise ValueError(
                'the native twin requires the pinned full-profile image qualification')
    duration, compute, ceiling = reservation_quote(
        spec, config['machine_type'],
        seconds=QUALIFICATION_SECONDS if qualification_only else None)
    # Campaign cap and watch stop, before any output directory, lease or
    # reservation exists; the wrapper refuses earlier with the same function.
    # The native twin is bought beside the five-owner fleet it mirrors.
    if spec.get('native_twin') is not None:
        cap_gate = admit_planned_cap(spec, config['machine_type'],
                                     watch_stop_usd=watch_stop_usd,
                                     value=budget_value)
    else:
        cap_gate = admit_campaign_cap(ceiling, watch_stop_usd=watch_stop_usd,
                                      value=budget_value)
    # Live sibling fleets reserve their whole ceilings in the atomic lease
    # registry. Admit this fleet only when spent + every live ceiling + this
    # ceiling stays within the same cap/watch-stop limit. Never invent a limit
    # when the admission did not return its admitted budget fields.
    if (not isinstance(cap_gate, dict)
            or type(cap_gate.get('limit_cents')) is not int
            or type(cap_gate.get('spent_cents')) is not int
            or cap_gate['limit_cents'] < cap_gate['spent_cents']):
        raise ValueError('campaign admission did not return an admitted budget limit')
    active_run_limit_cents = cap_gate['limit_cents'] - cap_gate['spent_cents']
    configured_limit = config.get('active_run_limit_cents')
    if configured_limit is not None:
        if type(configured_limit) is not int or configured_limit <= 0:
            raise ValueError('active_run_limit_cents must be a positive integer')
        active_run_limit_cents = min(active_run_limit_cents, configured_limit)
    if active_run_limit_cents < ceiling:
        raise ValueError('campaign cap: remaining budget is below the fleet ceiling')
    weekly_limit = json.loads(Path(__file__).with_name('budget.json').read_text()).get('weekly_limit_cents')
    if type(weekly_limit) is not int or weekly_limit <= 0:
        raise ValueError('budget.json requires a positive integer weekly_limit_cents')
    if not re.fullmatch(r'[A-Za-z0-9_]+', rdma_device):
        raise ValueError('invalid RDMA device')
    match = re.fullmatch(r'projects/mysten-research/global/images/[a-z0-9-]+', base_image)
    if not match or not re.fullmatch(r'[1-9][0-9]*', str(base_image_id)):
        raise ValueError('exact base image path and numeric ID required')
    if json.loads((Path(package_dir) / 'spec.json').read_text()) != spec:
        raise ValueError('package qualification specification differs from campaign')
    receipt, frozen_source = await _blocking(_admit_package, package_dir, revision, spec)
    if receipt.get('source_revision') != revision or not re.fullmatch(r'[0-9a-f]{64}', receipt.get('manifest_sha256', '')):
        raise ValueError('package source or sealed manifest mismatch')
    ledger = ledger_module.Ledger(ledger_path or Path(output) / 'campaign-ledger.json')
    if resume:
        ledger.load()
    identity = campaign_identity(spec, revision, receipt)
    if should_resume(ledger, identity, resume):
        return {'parent_run_id': None, 'resumed': True, 'cell': 'suite',
                'ledger': str(ledger.path)}
    spec['hard_deadline_seconds'] = duration
    observer_qualification = await _blocking(_qualify_observer, package_dir, spec)
    source = receipt['source_sha256']
    gcp_runtime._sha(source)
    out = Path(output)
    # Requalification and the campaign are paid. Both identities must mint a
    # token now; otherwise stop before the output tree or any reservation.
    credentials = await asyncio.to_thread(
        gcp_api.require_paid_credentials, config,
        'requalify' if qualification_only else 'campaign')
    gcp_api.record_credential_receipt(
        out.with_name(out.name + '-credentials-gate.json'), credentials)
    out.mkdir(parents=True, exist_ok=False)
    # Preflight does not make mutations or allocate and can refresh local credentials.
    await asyncio.to_thread(gcp_manual_preflight.permission_preflight, config, api=preflight_api)
    image_info = await gcp_manual_preflight.infrastructure_preflight(
        config, base_image, execute, machine_types=sorted(set(slot_types)))
    if (not isinstance(image_info, dict) or str(image_info.get('id')) != str(base_image_id)
            or image_info.get('status') != 'READY'
            or not str(image_info.get('selfLink', '')).endswith('/' + base_image)):
        raise ValueError('base image numeric ID or READY identity mismatch')
    admit_image_trace(reviewed_jobs, image_info)
    await _blocking(_check_snapshot, frozen_source, revision)
    start = time.time()
    lifetime = _fleet_lifetime_seconds(spec, duration)
    parent = {'run_id': _run_id(), 'project_id': config['project_id'], 'source_sha256': source,
              'deadline': _utc(start + lifetime),
              'children': {}, 'phase': 'initial', 'cleanup_verified': False,
              'budget': {'ceiling_cents': ceiling, 'compute_cents': compute,
                         'non_compute_quote_cents': surcharge_cents, 'weekly_limit_cents': weekly_limit,
                         'reservation_hours': duration / 3600},
              'reservation': {'cents': ceiling, 'region': 'us-central1',
                              **fleet_roles.shape(slot_types)},
              'base_image': {'path': base_image, 'id': str(base_image_id)},
              'package': {'sha256': receipt['sha256'], 'manifest_sha256': receipt['manifest_sha256'],
                          'source_revision': revision, 'source_tree_sha256': frozen_source['tree_sha256'],
                          'source_dirty': frozen_source['dirty']}, 'spec_sha256': _digest(_json(spec)),
              'observer_qualification': observer_qualification,
              'artifact_transport': 'injected' if artifacts is not None else TRANSPORT}
    store = artifacts or DelegatedArtifacts(config['bucket'], deadline=start + lifetime + 1800)
    pinned_qualification = None
    if pinned_reference is not None:
        pinned_image = {'path': base_image, 'id': str(base_image_id)}
        pinned_qualification = await _blocking(
            gcp_image.admit_image, _StoreApi(store, config['bucket']),
            {**config, 'image': base_image,
             'image_qualification': pinned_reference,
             'qualification_profile': 'full'}, image_info)
        validate_pinned_qualification(
            pinned_qualification, receipt['manifest_sha256'], pinned_image)
    path = campaign.StateFile(out / 'state.json', store, parent['run_id'])
    await _blocking(campaign.save, path, parent)
    error = None
    result = None
    entry = None
    try:
        try:
            quotas = await gcp_manual_preflight.quota_preflight(config, execute)
            await _blocking(_start_lease, store, parent, path,
                            max_runs=config.get('max_concurrent_runs', 3),
                            ceiling_cents=active_run_limit_cents, quotas=quotas)
        except BaseException:
            # Every operation above is read-only or lifecycle-state storage.
            # Child creation, package upload, create_policy and create_vm occur
            # only below, after _start_lease returns. No compute resource can
            # exist at this boundary; the recorder also proves no lease exists.
            await _blocking(campaign.record_admission_refusal, store, parent, path)
            raise
        await _blocking(_lease_owned, store, parent)
        await _blocking(_record, path, parent, 'budget')
        report = await _blocking(gcp_budget.reserve, store, parent['run_id'], ceiling, weekly_limit)
        (out / 'budget-report.json').write_bytes(_json(report))

        await _blocking(_record, path, parent, 'fleet')
        fleet_state, fleet_path = await _blocking(_new_child, parent, path, 'fleet', lifetime)
        fleet_state['host_count'] = host_count
        fleet_state['export_reserve_seconds'] = spec.get(
            'export_reserve_seconds', EXPORT_RESERVE_SECONDS)
        if spec.get('native_twin') is not None:
            fleet_state['native_twin'] = True
        if rehearsal is not None:
            fleet_state['rehearsal'] = rehearsal
        package, prep_sha = await _blocking(_stage, store, fleet_state, receipt, wheels)
        fleet_state['package'] = package
        fleet_state['preparation_sha256'] = prep_sha
        await _blocking(campaign.save, fleet_path, fleet_state)
        fleet_compute = Compute(config, fleet_state, fleet_path, execute)
        await _blocking(_lease_owned, store, parent)
        await _blocking(_check_snapshot, frozen_source, revision)
        await fleet_compute.create_policy()
        fleet = []
        gated = _gate(config['bucket'], fleet_state)
        selection = spec.get('selection')
        # A spread policy already puts every VM on hardware of its own.
        role_typed = fleet_roles.mixed(spec, config['machine_type'])
        candidates = (host_count if config.get('spread_domains')
                      else host_count + 1 if role_typed
                      else placement_candidates(selection, host_count))
        if role_typed:
            fleet_compute.config = dict(config, slot_machine_types=fleet_roles.creation_types(
                slot_types, candidates))
        # Scaling compares owner counts, so each owner needs its own server;
        # two store owners may share one, as the receipt then shows.
        owners_per_server = None
        if isinstance(selection, str):
            owners_per_server = (1 if selection.startswith('fair_scaling_')
                                 else 2 if selection.startswith('fair_store_') else None)
        if candidates > host_count:
            fleet_state['candidate_limit'] = candidates
        chosen = None
        for i in range(candidates):
            await _blocking(_lease_owned, store, parent)
            fleet.append(await fleet_compute.create_vm(i, base_image, fleet_state['deadline'], gated))
            if candidates > host_count and len(fleet) >= host_count:
                await fleet_compute.admit_guests()
                placements = fleet_state['placement_instances']
                servers = {host['name']: placements[host['name']]['physical_host']
                           for host in fleet}
                if role_typed:
                    chosen = fleet_roles.choose_roles(
                        servers, {name: fleet_compute.slot_machine(int(name.rsplit('-', 1)[1]))
                                  for name in servers},
                        config['machine_type'], spec['storage_machine_type'],
                        fleet_roles.application_hosts(spec), owners_per_server or 1)
                else:
                    chosen = choose_roles(servers, host_count, owners_per_server)
                if chosen is not None:
                    break
        if candidates > host_count:
            (out / 'placement-candidates.json').write_bytes(_json(fleet_state['placement_instances']))
            if chosen is None:
                raise ValueError('placement refused: no fleet with a lone coordinator among '
                                 f'{len(fleet)} candidates')
            fleet = await fleet_compute.assign_roles(chosen)
        if await fleet_compute.admit_guests() != fleet:
            raise RuntimeError('guest fleet identity changed before admission')
        if len(fleet) > 1 and isinstance(selection, str) and selection.startswith('fair_'):
            placements = fleet_state['placement_instances']
            # Not placement.json: the runtime's placement record takes that name.
            (out / 'placement-admission.json').write_bytes(_json(
                {host['name']: {**placements[host['name']], 'slot': host['index']} for host in fleet}))
            # Before any preparation: a refused fleet is deleted by the cleanup.
            admit_placement(fleet, placements, owners_per_server=owners_per_server)
        image = {'path': base_image, 'id': str(base_image_id)}
        await _admit_boot_images(fleet_compute, fleet_state, image)
        # Image qualification compares two hosts of one machine type, so a
        # role-typed fleet qualifies its first two storage hosts.
        pair_hosts = fleet[1:3] if role_typed else fleet[:2]
        members = ([*pair_hosts, fleet[0], *fleet[3:]] if role_typed else fleet)
        live_transports = ([backend.removeprefix('tidehunter_nvme_') for backend in spec['backends']
                            if backend in ('tidehunter_nvme_tcp', 'tidehunter_nvme_rdma')]
                           if gcp_runtime.live_mode(spec) else [])
        script = qualify.fleet_startup_script(
            config['bucket'], fleet_state['run_id'], source, fleet_state['deadline'],
            receipt['manifest_sha256'], prep_sha, members=members, rdma_device=rdma_device,
            machine_type=config['machine_type'], lifetime_seconds=lifetime,
            live_transports=live_transports,
            **({'qualification_profile': 'focused', 'selection': spec.get('selection')}
               if spec.get('mode') == 'focused' else {}))
        await _blocking(_record, path, parent, 'preparation')
        async with asyncio.timeout(PREPARATION_SECONDS):
            for host in fleet:
                await _blocking(_lease_owned, store, parent)
                await _blocking(_release_gate, store, fleet_state, fleet_path, host, script)
            prepared = await _joined_waiters(
                _wait_status(store, fleet_state, host['name'], receipt['manifest_sha256'],
                             filename='preparation.json', host=host) for host in fleet)
        for host, item in zip(fleet, prepared):
            proof = item.get('proof', {})
            if (proof.get('kind') != 'bake-software-diagnostic'
                    or proof.get('source_sha256') != source
                    or proof.get('manifest_sha256') != receipt['manifest_sha256']
                    or proof.get('preparation_sha256') != prep_sha
                    or proof.get('wheel_sha256') not in {w['sha256'] for w in wheels}):
                raise ValueError('guest preparation proof does not bind admitted software')
            _admit_nvmet_proof(proof.get('nvmet_fix'), receipt.get('nvmet_fix'), host, fleet_state)
        fleet_state['preparation_evidence'] = [dict(bucket=config['bucket'], **item['_reference']) for item in prepared]
        await _blocking(campaign.save, fleet_path, fleet_state)
        await _blocking(_record, path, parent, 'pair')
        # A one-host native fleet has no RDMA peer. Its host runs the software
        # preparation and cleanup only; the image evidence is the pinned
        # full-profile receipt whose image this fleet boots.
        single = spec.get('native_twin') is not None
        if single and host_count != 1:
            raise ValueError('native twin requires its one-host fleet')
        pair_seconds = qualify.M3_PAIR_SECONDS if spec.get("selection") in workflow_input.cloud_campaign.M3_SELECTIONS else PAIR_SECONDS
        async with asyncio.timeout(min(pair_seconds + PAIR_CLEANUP_SECONDS,
                campaign.parse_time(fleet_state['deadline']).timestamp() - time.time() - EXPORT_RESERVE_SECONDS)):
            statuses = await _joined_waiters(
                _wait_status(store, fleet_state, host['name'], receipt['manifest_sha256'], host=host)
                for host in fleet)
            for index, status in enumerate(statuses):
                expected_pair = not single and fleet[index] in pair_hosts
                if (status.get('cleanup_complete') is not True
                        or status.get('pair') is not expected_pair):
                    raise ValueError('guest qualification cleanup proof missing or mismatched')
            evidence = ([] if single else
                        [await _blocking(_evidence, store, config['bucket'], fleet_state,
                                         host['name'], out)
                         for host in pair_hosts])
        fleet_state['cleanup_evidence'] = [dict(bucket=config['bucket'], **item['_reference']) for item in statuses]
        await _blocking(campaign.save, fleet_path, fleet_state)
        if single:
            reference = dict(config['image_qualification'])
            fleet_state['qualification_receipt'] = reference
            await _blocking(campaign.save, fleet_path, fleet_state)
        else:
            records = [json.loads(Path(item['file']).read_bytes()) for item in evidence]
            for index, record in enumerate(records):
                if (record.get('instance_id') != str(pair_hosts[index]['id'])
                        or record.get('peer_instance_id') != str(pair_hosts[1-index]['id'])
                        or record.get('local_rdma') != pair_hosts[index]['rdma_ip']
                        or record.get('peer') != pair_hosts[1-index]['rdma_ip']):
                    raise ValueError('qualification records do not match admitted pair')
            _admit_live_pair(records, pair_hosts, spec, rdma_device, fleet_state['run_id'])
            image_receipt = gcp_image_receipt.make_receipt(
                {'image': image, 'runtime_sha256': receipt['manifest_sha256'],
                 'service_account': config['service_account'], 'evidence': evidence},
                **({'qualification_profile': 'focused'} if spec.get('mode') == 'focused'
                   else {'qualification_profile': 'rehearsal'} if rehearsal is not None else {}))
            if pinned_qualification is not None:
                validate_pinned_window_receipt(image_receipt, pinned_qualification)
            reference = await _blocking(_put_json, store, 'runs/' + fleet_state['run_id'] + '/qualification/image-receipt.json', image_receipt)
            reference['bucket'] = config['bucket']
            fleet_state['qualification_receipt'] = reference
            await _blocking(campaign.save, fleet_path, fleet_state)
            (out / 'image-receipt.json').write_bytes(_json(image_receipt))
        admitted_config = dict(config, image=image['path'], image_qualification=reference,
                               skip_case_ids=list(skip_case_ids))
        if spec.get('mode') == 'focused' and spec.get('native_twin') is None:
            admitted_config['qualification_profile'] = 'focused'
        elif rehearsal is not None:
            # A native twin pins its own receipt, so the profile that admission
            # must verify is the one bound into this configuration, not the
            # five-owner pair profile.
            admitted_config['qualification_profile'] = (
                config['qualification_profile']
                if spec.get('native_twin') is not None
                else 'rehearsal')
        if gcp_runtime.live_mode(spec):
            admitted_config['live_qualification'] = {
                'image': image['path'], 'image_qualification': reference,
                'pair_hosts': [{key: host[key] for key in ('name', 'id', 'zone', 'internal_ip', 'rdma_ip')}
                               for host in pair_hosts],
                'rdma_device': rdma_device, 'service_account': config['service_account']}
        remaining = campaign.parse_time(fleet_state['deadline']).timestamp() - time.time()
        if remaining <= EXPORT_RESERVE_SECONDS:
            raise TimeoutError('fleet deadline expired before qualification admission')
        info = _json_response(await asyncio.wait_for(
            execute(['compute', 'images', 'describe', image['path'].rsplit('/', 1)[-1],
                     '--project=' + config['project_id'], '--quiet', '--format=json']),
            timeout=min(30, remaining - EXPORT_RESERVE_SECONDS)))
        qualification = await _blocking(gcp_image.admit_image, _StoreApi(store, config['bucket']), admitted_config, info)
        if single:
            validate_pinned_qualification(
                qualification, receipt['manifest_sha256'], image)
            (out / 'image-receipt.json').write_bytes(
                _json({key: value for key, value in qualification.items() if key != '_records'}))
        gcp_image.admit_nvme_transports(qualification, spec['backends'],
                                        live=gcp_runtime.live_mode(spec))
        gcp_image.admit_abi(qualification, receipt['abi'])
        if await fleet_compute.admit_guests() != fleet:
            raise RuntimeError('guest fleet identity changed after qualification')
        await _admit_boot_images(fleet_compute, fleet_state, image)
        if qualification_only:
            # The admitted receipt binds this exact image and these recipe
            # hashes; the suite would only add cases.
            await _blocking(_record, path, parent, 'qualified')
        else:
            await _blocking(_record, path, parent, 'suite')

            await _blocking(_lease_owned, store, parent)
            entry = ledger.begin(stage='campaign', cell_id='suite', config_hash=identity,
                                 unit='suite')
            publish_ledger(store, ledger, parent['run_id'])
            result = await _suite(store, admitted_config, fleet_state, fleet_path, fleet, package, spec, out,
                                  rdma_device, expected_cases, shutdown=shutdown)
            await _blocking(_record, path, parent, 'complete')
    except BaseException as exc:
        # The signal is delivered as a task cancellation; cleanup must run
        # before the operator's error reaches the wrapper.
        error = shutdown.interrupt(exc)
    shutdown.disarm()
    stop_error = None
    try:
        await _finish_campaign(config, parent, path, store, execute, out, error)
    except asyncio.CancelledError:
        if shutdown.signum is None:
            raise
        stop_error = CampaignInterrupted(shutdown.signum)
    if stop_error is None and shutdown.signum is not None and error is None:
        # The signal arrived during a normal export; teardown already finished.
        stop_error = CampaignInterrupted(shutdown.signum)
    if stop_error is not None:
        if entry is not None:
            ledger.fail(entry, stop_error)
            publish_ledger(store, ledger, parent['run_id'])
        raise stop_error
    if entry is not None:
        if error is None:
            ledger.mark_passed(entry, output_artifacts(out))
        else:
            ledger.fail(entry, error)
        publish_ledger(store, ledger, parent['run_id'])
    return {'parent_run_id': parent['run_id'], 'children': parent['children'],
            'observer_qualification': observer_qualification,
            'image_qualification': reference, 'terminal': result,
            'qualification_only': qualification_only}


if __name__ == '__main__':
    raise SystemExit(main())
