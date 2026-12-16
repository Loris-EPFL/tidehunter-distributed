# Per-group submission syscalls

Base commit: `5f3cf3d9`.

## Problem

One owner read request is split into file groups. Each group calls
`submit_group` and flushes its own `io_uring_enter`. A request that touches
several file groups pays several syscalls. Grant lookup also scans the grant
vector linearly.

## Evidence

Code at `5f3cf3d9`:

- Same-grant ranges merge inside a group:
  `tidehunter/src/distributed/nvmeof/live_io.rs:969-1015`.
- `submit_group` calls `submit_planned_reads_traced`, which calls
  `flush_submissions()` per group:
  `tidehunter/src/distributed/nvmeof/live_io.rs:875-905,1612-1640,1723`.
- Owner request loop submits each group:
  `tidehunter/src/distributed/tcp/live_read.rs:2704-2850`.
- Grant lookup scans `grants`:
  `tidehunter/src/distributed/tcp/live_read.rs:1845,2239,2846,2970`.

Row `read-batch-k16-c1` has 2.89 file groups per owner request and about 1.13
members per group [divide the two values from the counters in
`/tmp/ra1/read-evidence/read-evidence.json`]. Thus a key typically pays its own
submission enter.

`submit_ns=13.2 s` over 2,215,000 samples (6 µs per sample, about 1.24 flushes
per key) is a cumulative hint from `/tmp/ra1/read-evidence/read-evidence.json`.
It includes recovery and is not separable per phase.

## Impact

Each extra group adds one `io_uring_enter`. At 2.89 groups per request this is
up to about 2.9 enters per owner request. It raises system CPU on the lane
threads (lane system time about 320 s in `read-batch-k16-c16`; see
[batched-read-lane-path.md](batched-read-lane-path.md)) and adds latency to the
request.

## Fix

Approved decision 2: submit one `io_uring_enter` per owner request, not per
file group. Look grants up directly instead of with a linear scan.

## Verification

Use rows `read-batch-k4-c16`, `read-batch-k16-c16`, `read-batch-k64-c16`,
`read-batch-k16-c1`. Compare `submit_ns`, `validation_ns`, `thread_cpu` lane
shares, `keys_per_second`, `client_cpu_seconds`, call p50 and p99, and
`device_counters`.

## Status

Planned. Owner: ReadPath. Branch: `perf/read-path`. PR:
https://github.com/Loris-EPFL/tidehunter-distributed/pull/375.
