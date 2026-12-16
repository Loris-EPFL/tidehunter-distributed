# Packed-page waits (W2, W3)

Base commit: `5f3cf3d9`.

## Problem

- **W2** (page-flush deferral): a packed page with less than 4 KiB of unwritten
  bytes waits while the frame queue is not empty. It flushes only when more
  frames arrive or when the queue drains.
- **W3** (page-overlap wait): a frame whose bytes fall into a page that an
  in-flight write already covers waits for that write to complete. At most 2
  page writes are in flight (`PACKED_PAGE_INFLIGHT_DEFAULT=2`).

## Evidence

Code at `5f3cf3d9`:

- W2 condition:
  `tidehunter/src/distributed/tcp/live_client.rs:5212-5218`: flush when
  `(queue_empty || unwritten_bytes() >= PACKED_PAGE_BYTES=4096) &&
  can_flush(packed_page_inflight)`. `wait_leased_flights` flushes the open page
  when the queue drains (`tidehunter/src/distributed/tcp/live_client.rs:4339-4341`).
- W3 page-overlap rule:
  `tidehunter/src/distributed/tcp/live_client.rs:890-918` (`flush_range` starts
  a new write at the highest in-flight write end; bytes into a covered page wait
  for that write). `PACKED_PAGE_INFLIGHT_DEFAULT=2` at
  `tidehunter/src/distributed/remote_db.rs:180`.

No stored row isolates W2 or W3. `leased_page*` counters are not in
`/tmp/ra1/paper_result.json`. Row `write-batch-k16-c1` has
`leased_window_frames_mean=2.0` (from `paper_result.json`). This matches one
frame slot plus one packed page write in flight for the single caller, but it
does not isolate a wait [INFERENCE].

Frames of 4 KiB or more (k4, k16, k64 in this case) flush immediately under W2.
Only sub-4 KiB frames can wait for accumulation. The tail is bounded by one
frame interval or by bytes to 4 KiB. W3 costs one page-write service span when
a frame overlaps an in-flight page write.

## Impact

For sub-4 KiB frames and overlapping-page frames, submission waits while the
device can accept the write. The wait adds latency and can leave the device
idle. There is no throughput number until the counters below are measured.

## Fix

Approved decision 6: measure before changing. Add counters (count and total ns)
for page-flush deferral (W2) and page-overlap waits (W3), and export them with
the existing live metrics. Padding is rejected.

## Verification

- Export the W2 count and total ns (`leased_packed_page_deferrals`,
  `leased_packed_page_deferral_ns`), the W3 count and total ns
  (`leased_packed_page_overlap_waits`, `leased_packed_page_overlap_wait_ns`),
  and the existing `leased_page*` metrics.
- Run `write-batch-k16-c16` and a sub-4 KiB row (for example k1 or k4 c16) with
  the new counters.
- Run an A/B on `write-batch-k16-c16` with `queue_empty=true` or a forced flush
  per submission. Compare p50, p99, `leased_pages`, and throughput.

## Status

Planned. Owner: WriteStall. Branch: `perf/write-stall`. PR:
https://github.com/Loris-EPFL/tidehunter-distributed/pull/371.
