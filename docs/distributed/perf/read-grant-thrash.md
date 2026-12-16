# Read grant thrash

Base commit: `5f3cf3d9`.

## Problem

A lane keeps 8 file-scope read grants. An owner has 16 owned WAL namespaces.
A read to a namespace that is not the current generation misses the cache,
evicts an idle grant, resolves the live record under the lane client lock and
creates a new `LiveIo` ring. If all 8 grants are busy, the read returns
`NoCapacity` and waits for another read to complete. Each owner request in the
batched measurement pays about one miss and one eviction.

## Evidence

Counters for row `read-batch-k16-c1` from
`/tmp/ra1/read-evidence/read-evidence.json` (case
`DRAD-paper-device-ra-dist-1024-pack-r0-bd8512e9b9f89cdf8991`):

| Counter | Value |
| --- | ---: |
| `grant_hits` | 1,017,505 |
| `grant_misses` | 550,296 |
| `grant_evictions` | 549,976 |
| `lane_inflight_samples` | 1,567,801 |
| `read_rpc_count` | 542,830 |

`lane_inflight_samples = grant_hits + grant_misses`. `read_rpc_count` is
542,830 owner requests (111,729 calls × 4.86 owners). Thus each owner request
pays 1.01 misses and 1.01 evictions, each key pays 0.308 misses, and each
request touches 2.89 file groups.

`grant_misses` and `grant_evictions` increment only in `LiveReadCache`, so these
values cover the read measurement only. Recovery uses its own `LiveIo`
(`tidehunter/src/distributed/tcp/live_recovery.rs:396,531`).
`validation_ns`, `metadata_requests` and `cq_ns` are cumulative through
recovery and are hints only.

Code at `5f3cf3d9`:

- 8 grants per lane and a 16-entry pin table:
  `tidehunter/src/distributed/tcp/live_read.rs:59,64`.
- Non-current generation selects a file grant:
  `tidehunter/src/distributed/tcp/live_read.rs:2014-2062`.
- Eviction requires an idle grant; otherwise the call returns `NoCapacity`:
  `tidehunter/src/distributed/tcp/live_read.rs:1974,2033-2046`.
- The miss calls `resolve_live_records` under the lane client lock:
  `tidehunter/src/distributed/tcp/live_read.rs:2050-2062`.
- Ring creation on a new grant:
  `tidehunter/src/distributed/tcp/live_read.rs:2612`.
- Retirement drops the old grant and tears down its ring.

Cumulative hints [hint only, includes recovery]:
`lock_lane_client_hold_ns=90.5 s`, `control_ns=332.7 s` over
`control_samples=1,954,696` (about 170 µs per RPC). The 3.5 RPC per miss value
is not separable from recovery and lease counters.

Memory bound at `5f3cf3d9`:
`tidehunter/src/distributed/remote_db.rs:851-880` sets
`read_memory_allowance_bytes = 8 lanes × 5 owners × 8 grants × 16 MiB +
64 MiB pending = 5,435,817,984 bytes`. The leased write window bound is 31 at
`tidehunter/src/distributed/remote_db.rs:888-896`.

Phase order confounds this evidence. All plain read rows ran before about 84.7M
writes, and all batched read rows ran after. Grant thrash plus phase-order
contribution is a hypothesis until the A/B row in
[read-row-order-confound.md](read-row-order-confound.md) runs.

A second case is consistent with this mechanism [INFERENCE]. Sources: `/tmp/ra2`,
case `DRAD-paper-device-ra-dist-4096-pack-r0-179c5c433e44e42fd221` (4 KiB,
readahead 4096, write rows before the reads), against `/tmp/dc1`, case
`DVCD-paper-device-dist-4096-pack-r0-47d4f027f92858f7985e` (4 KiB, readahead 0,
no write rows before the reads). The two cases differ in both write rows and
readahead, so the numbers below do not isolate one cause. Readahead itself is
ruled out as the main cause by its own measurements in the list below.

- The four write rows before the reads in ra2 wrote 57,388,682 keys (about
  235 GB). This is 66% of the 87,209,292-key fill if uniform. The write rows
  add one nvmet subsystem per row: 6 subsystems per owner at `read-c16` against
  2 in dc1, and 12 against 6 in the batched read rows. Active values thus span
  more than 8 files per owner.
- `ra2 read-c16` grant miss ratio is 58.8% (712,712 misses over 1,212,989
  lookups, 623,312 evictions). The ratio is 32.5% in dc1 and 35.1% in ra1
  (1 KiB).
- `ra2 read-c16` reaches 74,996 ops/s with p99 524 µs and mean 209 µs.
  `dc1 read-c16` reaches 115,045 ops/s with p99 225 µs and mean 136 µs.
- Client CPU is 348.1 s against 170.1 s (77.4 against 24.6 µs/key). Lane
  workers (`wal-live-read-*`) total about 410 s, about 91% of thread CPU,
  against about 1% in `ra1 read-c16`. `ra2` starts about 5 s before the
  measurement, so its `thread_cpu` is effectively the measurement window.
- Writeback is ruled out. Block-device writes are 1 to 4 ops/s during every
  `read-*` row of ra2 and dc1. At the end of `ra2 read-c16`, per-owner `Dirty`
  is 4 to 12 MB and `Writeback` is 0. Reads stay at about 380k per 5 s bucket
  across the row, with no ramp or tail.
- Readahead is not the cause. At 4 KiB, readahead 4096 uses the same device
  bytes per key (6.16 KB) and half the device ops (0.77 against 1.54 reads per
  key). Its p50 is 151 against 146 µs (a 5 to 12 µs difference, consistent
  with an 8 KiB device read [INFERENCE]). At 1 KiB, readahead 4096 is faster:
  `ra1 read-c16` reaches 148,816 ops/s with p50/p99 117/149 µs against `dc3`
  138,946 ops/s and 120/213 µs.

Inline reads run only when the lane already holds a matching grant
(`tidehunter/src/distributed/tcp/live_read/inline.rs:677-694`; `begin_inline`
returns `InlineBeginError::Grant` on a miss). On a grant miss, the caller falls
back to the lane-worker path
(`tidehunter/src/distributed/remote_db/pending_read/live_inline.rs:297-300`).
That path pays owner control RPCs and grant eviction and ring setup. The
harness does not count the fallback fraction per phase. A fallback share of
about 40% to 50% is [INFERENCE] from the mean, p99 and CPU.

## Impact

Each miss does a synchronous control RPC under the lane client lock, creates a
new ring and drops the old ring. Each `NoCapacity` stops the read until another
read completes. Coordinator CPU per key rises to 48.9 µs to 77.7 µs for batched reads against
17.6 µs for plain reads (see
[batched-read-lane-path.md](batched-read-lane-path.md)). Plain reads also fall
off the inline path when active values span more than 8 files per owner. In
`ra2 read-c16` the mean and p99 rise to 209 µs and 524 µs against 136 µs and
225 µs in `dc1`, and throughput falls to 74,996 against 115,045 ops/s. Doubling
the grant count to 16 would exceed `read_memory_allowance_bytes`.

## Fix

Approved decision 1:

- A subsystem grant covers all WAL namespaces of that owner subsystem.
- Use one ring and one in-flight buffer budget per (lane, owner), shared by all
  subsystem grants of that lane. This is the SPDK poll-group pattern
  (https://spdk.io/doc/nvme_8h.html). The ring stays private to one lane. One
  progress owner owns it.
- Each ring has a sparse fixed-file table. It attaches and detaches one slot at
  a time with `IORING_REGISTER_FILES_UPDATE` while active
  (https://man7.org/linux/man-pages/man7/io_uring_registered_files.7.html).
- The grant capacity is 32 per (lane, owner) and is configurable. Use LRU
  above the capacity. Export a steady-state eviction counter.
- The pin table has 64 entries per lane. 8 lanes × 64 = 512, below the owner
  limit of 1,024 live pins.
- Attach new current files proactively at lane start and at each new
  generation.
- Controller connections stay pooled per (owner, subsystem) and are shared by
  lanes.
- The memory validation charges rings per (lane, owner) plus bounded metadata:
  8 lanes × 5 owners × 16 MiB + 64 MiB pending = 704 MiB. Update the validation
  at `tidehunter/src/distributed/remote_db.rs:851-880`.
- Retirement and pins keep the current safety contract.
- The synchronous resolve stays. With subsystem grants, a miss happens once per
  file per lane. Count the residual misses and their ns per phase to decide
  whether to change this later. The async lane-worker resolve
  (`ResolveLiveRecords` and `OpenLiveExports` off the lane client lock) is
  phase 2. Its estimated size is 600 to 800 lines across `live_control.rs`,
  `live_read.rs`, `live_lane.rs` and fixtures.

## Verification

Use rows `read-batch-k4-c16`, `read-batch-k16-c16`, `read-batch-k64-c16`,
`read-batch-k16-c1` and the post-write `read-c16` row.

Check per-phase `grant_hits`, `grant_misses`, `grant_evictions`,
`live_inline_fallback_grant` and the steady-state eviction counter (expect near
zero steady-state misses and evictions), the residual miss count and miss ns per
phase, `lock_lane_client_hold_ns`, `control_ns` / `control_samples`,
`validation_ns`, `keys_per_second`, `client_cpu_seconds`, `device_counters`,
and a unit test that the memory validation charges rings per (lane, owner) plus
bounded metadata and stays within the allowance.

## Status

Planned. Owner: ReadPath. Branch: `perf/read-path`. PR:
https://github.com/Loris-EPFL/tidehunter-distributed/pull/375.
