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

## Impact

Each miss does a synchronous control RPC under the lane client lock, creates a
new ring and drops the old ring. Each `NoCapacity` stops the read until another
read completes. Coordinator CPU per key rises to 48.9 µs to 77.7 µs against
17.6 µs for plain reads (see
[batched-read-lane-path.md](batched-read-lane-path.md)). Doubling the grant
count to 16 would exceed `read_memory_allowance_bytes`.

## Fix

Approved decision 1:

- One grant per (lane, owner subsystem) covers all WAL namespaces of that owner.
- Attach namespaces lazily.
- Pre-open the live files when a lane starts.
- Each lane keeps its own ring. One progress owner per lane. Rings are never
  shared across lanes.
- Keep read memory at or below the current `read_memory_allowance_bytes`.
  Update the validation at `tidehunter/src/distributed/remote_db.rs:851-880` to
  the new grant count.
- Retirement and pins keep the current safety contract.
- The synchronous resolve stays. With subsystem grants, a miss happens once per
  file per lane. Count the residual misses and their ns per phase to decide
  whether to change this later. The non-blocking lane-worker resolve
  (`ResolveLiveRecords` and `OpenLiveExports` off the lane client lock) is
  deferred. Its estimated size is 600 to 800 lines across `live_control.rs`,
  `live_read.rs`, `live_lane.rs` and fixtures.

## Verification

Use rows `read-batch-k4-c16`, `read-batch-k16-c16`, `read-batch-k64-c16`,
`read-batch-k16-c1` and the post-write `read-c16` row.

Check per-phase `grant_hits`, `grant_misses` and `grant_evictions` (expect near
zero steady-state misses and evictions), the residual miss count and miss ns per
phase, `lock_lane_client_hold_ns`, `control_ns` / `control_samples`,
`validation_ns`, `keys_per_second`, `client_cpu_seconds`, `device_counters`,
and a unit test that the new memory bound does not exceed
`read_memory_allowance_bytes`.

## Status

Planned. Owner: ReadPath. Branch: `perf/read-path`. PR: pending.
