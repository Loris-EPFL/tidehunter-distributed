# Batched reads use the lane worker path

Base commit: `5f3cf3d9`.

## Problem

`get_many` (`read_many` and `read_many_entries`) always sends the call through
`ReadBatch` to the lane workers. Scalar `get` first tries the caller-inline
path. A batched caller thus pays a thread hop, the lane client mutex and one
submission per file group for each member.

## Evidence

Code at `5f3cf3d9`:

- Scalar read tries the inline path first:
  `tidehunter/src/distributed/hybrid/read.rs:415-460`
  (`fetch` calls `read_inline_before`), and
  `tidehunter/src/distributed/remote_db/pending_read/live_inline.rs:42-260`.
- Batched read always builds a `ReadBatch`:
  `tidehunter/src/distributed/hybrid/read.rs:463-545`
  (`read_many` and `read_many_entries`), and drives it through the lanes at
  `tidehunter/src/distributed/hybrid/read.rs:680-730` (`drain`).
- Lane path takes the lane client mutex:
  `tidehunter/src/distributed/remote_db/pending_read/live_lane.rs:470-520`.
- Per-group submission calls:
  `tidehunter/src/distributed/nvmeof/live_io.rs:875-905`,
  `:1612-1640`.

Rows below come from `/tmp/ra1/paper_result.json`, case
`DRAD-paper-device-ra-dist-1024-pack-r0-bd8512e9b9f89cdf8991`. Throughput is
`keys_per_second`. CPU per key is `client_cpu_seconds × 1000000 / keys`.
Per-key p50 is the call `latency_micros.p50` divided by the batch size.

| Row | keys/s | µs/key CPU | call p50 (µs) | per-key p50 (µs) |
| --- | ---: | ---: | ---: | ---: |
| `read-c16` | 148,816 | 17.6 | 117 | 117 |
| `read-batch-k4-c16` | 89,485 | 77.7 | 689 | 172 |
| `read-batch-k16-c16` | 95,783 | 64.9 | 2,459 | 154 |
| `read-batch-k64-c16` | 100,074 | 48.9 | 9,797 | 153 |
| `read-batch-k16-c1` | 29,794 | 47.1 | 501 | 501 |

Lane thread CPU shows the structural path. `thread_cpu` is a process-lifetime
snapshot near exit, so use it for shares only, not for µs/key:

- `read-c16`: lane threads (`wal-live-read-*`) total about 1.9 s against caller
  threads about 206 s (about 1%).
- `read-batch-k16-c16`: lane threads total about 408 s against caller threads
  about 211 s (about 66%). Lane time is mostly system time (user about 130 s,
  system about 320 s).

Device concurrency is a lower bound [INFERENCE]. Set the device read service
time to 102 µs (QD16 floor: 16 / 157k) or 128 µs (`cq_ns` / `cq_samples`, a
cumulative hint). Compute N = λ × W from the `device_counters` block reads per
60 s:

- `read-c16`: per-owner reads/s 23.5k to 18.7k, N/owner 2.2 to 2.7 (max 3.0).
- `read-batch-k4/k16/k64-c16`: per-owner reads/s 15.7k to 11.3k, N/owner 1.4
  to 1.7 (max 2.0).
- `read-batch-k16-c1`: per-owner reads/s 4.6k to 3.7k, N/owner 0.43 to 0.54.

This is a contrast, not an absolute value. `read-batch-k16-c16` holds 256 keys
in flight and `read-batch-k64-c16` holds 1,024 keys, yet the device has only
about 10 reads across all five owners. For the device to hide that concurrency,
the read latency would need to be 2.5 ms to 10 ms. The plain rows show 113 µs to
117 µs at similar per-owner rates. Block reads per key are 0.71 for plain reads
and 0.67 to 0.72 for batched reads.

These limits do not bind at k ≤ 64: `MAX_REQUEST_MEMBERS=256`
(`tidehunter/src/distributed/remote_db/pending_read.rs:356`), `PAGE_KEYS=256`
(`tidehunter/src/distributed/remote_db.rs:2741`), 16 caller requests per owner
against `owner_flight_slots=51`
(`tidehunter/src/distributed/remote_db/pending_read.rs:2350-2359`), and about
1 MiB to 4 MiB outstanding against the 64 MiB credit.

## Impact

Throughput is 89k to 100k keys/s against 149k keys/s for plain reads. CPU per key
is 48.9 µs to 77.7 µs against 17.6 µs. Per-key p50 latency is 153 µs to 172 µs
against 117 µs. The device is not the limit. The caller pays the lane hop, the
lane lock and the per-group submission.

## Fix

Approved decision 3: when a caller's batch finds the lane free, the caller
drives its own batch inline as progress owner. This uses the same ownership
mechanism as scalar inline reads. This is the cached-hit-only variant: any miss
hands the batch to the lane inbox with no wait. The change is a separate commit
in ReadPath's PR.

## Verification

Use rows `read-batch-k4-c16`, `read-batch-k16-c16`, `read-batch-k64-c16`,
`read-batch-k16-c1` and `read-c16`, with the phase-order control in
[read-row-order-confound.md](read-row-order-confound.md).

Compare `keys_per_second`, `client_cpu_seconds / keys`, per-key p50 and p99,
`thread_cpu` thread shares, `device_counters`, `grant_hits`, `grant_misses`,
`grant_evictions`, `submit_ns` and `lock_lane_client_hold_ns`.

## Status

Planned. Owner: ReadPath. Branch: `perf/read-path`. PR:
https://github.com/Loris-EPFL/tidehunter-distributed/pull/375.
