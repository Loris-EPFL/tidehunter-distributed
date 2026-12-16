# Fixed-timer waits (W4, R5, R3)

Base commit: `5f3cf3d9`.

## Problem

Three paths park on a fixed timer while the device or the completion path can
accept work:

- **W4** (publication room): when the publication inbox has no room, the worker
  calls `thread::park_timeout(200 µs)` before it seals or submits the frame.
- **R5** (read controller pool or pin table full): the read path sets
  `retry_at = now + POOL_RETRY` with `POOL_RETRY = 1 ms` and sleeps until the
  retry time.
- **R3** (inline caller and lane token): an inline caller that finds the lane
  token busy parks up to `INLINE_TOKEN_BUDGET = 1 ms` before it falls back to
  the lane.

## Evidence

Code at `5f3cf3d9`:

- W4: `tidehunter/src/distributed/remote_db/write_core/worker.rs:527-567`
  and `:859` (`park_timeout(Duration::from_micros(200))` when
  `publication_room == 0` or when `completion.reserve` fails).
- R5: `tidehunter/src/distributed/tcp/live_read.rs:76` (`POOL_RETRY`) and
  retry sites `:2089,2111,2232,2393` (also reported at `:1862-1870,2085,2360`).
- R3: `tidehunter/src/distributed/remote_db/pending_read/live_inline.rs:12`
  (`INLINE_TOKEN_BUDGET = 1 ms`) and `:219-251` (`token_deadline`,
  `wait_returned`); exclusive lane admission at
  `tidehunter/src/distributed/remote_db/pending_read.rs:1171-1196`; lane
  fallback retry at `tidehunter/src/distributed/hybrid/read.rs:443,703-720`
  (`INLINE_RETIRE_WAIT = 500 µs`).

Stored rows do not isolate these waits [INFERENCE for the cost]:

- W4 did not trigger in the measured write rows. Mean write-window occupancy is
  2.0 to 3.805 of 31 (see [write-window-occupancy.md](write-window-occupancy.md)).
- R5 is rare in these rows. No counter separates its wait time.
- R3 affects mixed traffic. The pure batched read rows do not use inline
  callers. The mixed row is `mix50-c16` (and `mix50-c8`).

## Impact

A refused call waits for the full timer while the resource can become ready
earlier:

- W4 adds up to 200 µs before seal or submission.
- R5 adds up to 1 ms before a controller or pin retry.
- R3 adds up to 1 ms before the inline caller hands the read to the lane.

The wait can leave the device with no work. Latency and throughput fall under
publication backlog, pin or pool saturation, and mixed inline/lane traffic.

## Fix

Approved decisions 4 and 5:

- W4 and R5: replace the fixed sleeps with event or notification wakeups
  (eventfd, condvar, or unpark from the releasing side). Do not use timers.
- R3: an inline caller that finds the lane token busy hands its read to the
  lane at once, with no timed park.

Adaptive seal stays off (`work_conserving`, `max_wait_us=0`).

## Verification

- W4: a publication-backlog write row (maximise `max_publication_queue_depth`
  or the existing publication depth counter) and `write-batch-k16-c16`; compare
  p50, p99, and the publication wait counter.
- R5: a read row with the pin table or controller pool at its limit; compare
  latency and any retry/sleep count.
- R3: `mix50-c16`; compare p50 and p99, `live_inline_fallback_grant`,
  `lock_lane_client_hold_ns`, and `control_ns`.

## Status

Planned. W4 owner: WriteStall, branch `perf/write-stall`, PR
https://github.com/Loris-EPFL/tidehunter-distributed/pull/371. R5 and R3 owner:
ReadPath, branch `perf/read-path`, PR pending.
