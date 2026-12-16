# Write window occupancy is caller-bound (not a defect)

Base commit: `5f3cf3d9`.

## Problem

The leased write window bound is 31 frames per owner, but the measured mean
occupancy is 2.0 to 3.805 frames. The open question is whether the owner or the
device limits the window. The answer is no: the caller concurrency limits the
window.

## Evidence

Rows from `/tmp/ra1/paper_result.json` (case
`DRAD-paper-device-ra-dist-1024-pack-r0-bd8512e9b9f89cdf8991`):

| Row | `leased_window_frames_mean` | max | samples |
| --- | ---: | ---: | ---: |
| `write-batch-k4-c16` | 3.805 | 87 | 3,721,416 |
| `write-batch-k16-c16` | 3.077 | 79 | 1,169,449 |
| `write-batch-k64-c16` | 2.714 | 56 | 297,520 |
| `write-batch-k16-c1` | 2.000 | 10 | 443,373 |

`leased_window_frames_mean` is computed by
`benchmarks/paper-benchmark/src/occupancy.rs:52-66` from the engine counters
`leased_slots_in_flight` and `leased_slots_in_flight_samples`. The engine
records one sample per sealed frame after submission
(`tidehunter/src/distributed/tcp/live_client.rs:5224,5333`), with
`leased_flights_in_flight() = slots.len() + packed.inflight.len()`
(`tidehunter/src/distributed/tcp/live_client.rs:3394-3400`). The unit is one
sealed frame on one owner, not a wall-clock tick and not a sum over owners.

Arithmetic [INFERENCE]:

- One batch routes to one owner by `BatchId` hash
  (`tidehunter/src/distributed/remote_db/write_core/write.rs:419`).
- 16 callers over 5 owners gives 3.2 callers per owner. Conditioned on a seal
  on owner o, the expected occupancy is 1 self frame + 15/5 = 3 other callers +
  packed page writes, about 4.0.
- k4 matches about 4.0. k16 and k64 are lower because callers spend more time
  with preparation and publication outside the owner-flight slots.
- `write-batch-k16-c1` mean 2.0 is one frame slot plus one packed page write in
  flight for the one caller. It is not two callers.

The window bound is 31 (`tidehunter/src/distributed/remote_db.rs:888-896`).
The submit gate blocks only at `leased_flights_in_flight() >= 31`
(`tidehunter/src/distributed/remote_db/write_core/worker.rs:333,934`). The
append occupancy gate is 8 groups
(`tidehunter/src/distributed/remote_db/write_core/worker_group.rs:79`). The
mean is 7× to 11× below the bound.

## Impact

The window is unused. Throughput is limited by caller concurrency, not by the
write window, the owner or the device.

## How to fill the window

Use more callers or more than one pipelined batch per caller. The coordinator
window is shared across 5 owners, so reaching 31 flights per owner needs more
than about 155 callers at one batch in flight per caller [INFERENCE: 1 + (C-1)/5
= 31 gives C about 151; use more than 155 for margin].

Do not change the window bound, the position order, prefix-ordered replies or
the lease-cursor failure handling. Those are design changes.

## Fix

None. This is not a defect. Keep the window bound.

## Verification

To show window fill, run `write-batch-k16-c16` with higher caller concurrency
or pipelined batches per caller. Compare `leased_window_frames_mean`,
`leased_window_frames_max`, `leased_slots_in_flight`,
`leased_slots_in_flight_samples`, `keys_per_second`, and p50/p99.

## Status

Not a defect. No code change.
