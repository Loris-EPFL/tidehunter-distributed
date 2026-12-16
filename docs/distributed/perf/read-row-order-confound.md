# Plain-read row-order confound in the paper harness

Base commit: `5f3cf3d9`.

## Problem

The paper harness runs all plain read rows before the write rows and all
batched read rows after them. Thus a plain-versus-batch comparison also compares
two different WAL ages and grant-cache states.

## Evidence

Phase order in `/tmp/ra1/paper_result.json` (case
`DRAD-paper-device-ra-dist-1024-pack-r0-bd8512e9b9f89cdf8991`):

1. `read-c16`, `read-c8`, `read-c4`, `read-c1`
2. `mix50-c8`, `mix50-c16`
3. `write-batch-k4-c16`, `write-batch-k16-c16`, `write-batch-k64-c16`,
   `write-batch-k16-c1`
4. `read-batch-k4-c16`, `read-batch-k16-c16`, `read-batch-k64-c16`,
   `read-batch-k16-c1`

Write volume:

- `write-batch-k4-c16`: 19,306,452 keys
- `write-batch-k16-c16`: 28,517,712 keys
- `write-batch-k64-c16`: 30,899,264 keys
- Sum of write-batch rows: 78,723,428 keys.
- `mix50-c8` and `mix50-c16`: about 6.0M writes
  (`78,013 × 0.5 × 60 + 121,875 × 0.5 × 60` per the report).
- Total: about 84.7M writes.

Key space is 340,909,090 (`/tmp/ra1/paper-config.json` and
`/tmp/ra1/read-evidence/read-evidence.json`). A uniform rewrite of about 25% of
the keys can move a large share of sampled values to new-generation WAL files.
The fill working set is about 7 to 8 files. A working set above 8 files causes
grant-cache thrash with 8 grant slots (see
[read-grant-thrash.md](read-grant-thrash.md)). The client key layout is
`Uniform` (`client.log`).

If the writes were sequential appends or new keys, the effect on sampled keys
would be small. In that case the confound would not explain the grant thrash.
The confound is thus a hypothesis until the A/B rows below run.

`read-evidence.json` is cumulative from open through qualification. Grant
counters increment only in `LiveReadCache`, so they cover the read rows only,
but they are not bracketed per phase. The per-phase share is unknown.

Case 2 is consistent with the confound [INFERENCE]. Sources: `/tmp/ra2`, case
`DRAD-paper-device-ra-dist-4096-pack-r0-179c5c433e44e42fd221` (4 KiB, readahead
4096, write rows before the reads), against `/tmp/dc1`, case
`DVCD-paper-device-dist-4096-pack-r0-47d4f027f92858f7985e` (4 KiB, readahead 0,
no write rows before the reads). The two cases differ in both write rows and
readahead. Readahead alone is ruled out as the main cause by the readahead
measurements below.

- The four write rows before the reads in ra2 wrote 57,388,682 keys (about
  235 GB). This is 66% of the 87,209,292-key fill if uniform. They add one
  nvmet subsystem per row: 6 subsystems per owner at `read-c16` against 2 in
  dc1, and 12 against 6 in the batched read rows.
- `ra2 read-c16` falls to 74,996 ops/s with p99 524 µs and mean 209 µs against
  `dc1 read-c16` at 115,045 ops/s with p99 225 µs and mean 136 µs.
- The `ra2 read-c16` grant miss ratio is 58.8% (712,712 misses over 1,212,989
  lookups, 623,312 evictions) against 32.5% in dc1.
- Lane workers (`wal-live-read-*`) total about 410 s, about 91% of thread CPU,
  against about 1% in `ra1 read-c16`. `ra2` starts about 5 s before the
  measurement, so its `thread_cpu` is effectively the measurement window.
- Writeback is ruled out: block-device writes are 1 to 4 ops/s during every
  `read-*` row; per-owner `Dirty` is 4 to 12 MB and `Writeback` is 0 at the end
  of `read-c16`; reads stay at about 380k per 5 s bucket with no ramp.
- Readahead is not the cause: at 4 KiB, readahead 4096 uses the same device
  bytes per key (6.16 KB) and half the device ops (0.77 against 1.54 reads per
  key), with p50 151 against 146 µs (about 5 to 12 µs, consistent with an 8 KiB
  device read [INFERENCE]). At 1 KiB, readahead 4096 is faster: `ra1 read-c16`
  reaches 148,816 ops/s with p50/p99 117/149 µs against `dc3` 138,946 ops/s
  and 120/213 µs.

## Impact

The plain-versus-batch gap in
[batched-read-lane-path.md](batched-read-lane-path.md) and the grant thrash in
[read-grant-thrash.md](read-grant-thrash.md) can include a WAL-age effect. Case
2 is consistent with write rows before a read row causing grant thrash, inline
fallback to the lane workers, and a throughput and p99 loss on plain reads
[INFERENCE; ra2 and dc1 also differ in readahead]. The gap cannot be assigned
fully to the lane path until the control rows run. Case 1's 24.8% write share is
smaller than case 2's 66%; its batched-row share remains a hypothesis.

## Fix

Add control rows and per-phase counter brackets to the harness:

- Add a plain `read-c16-post` row between the write batches and the batched
  reads.
- Add a fresh-fill option (`fresh_batched_reads`,
  `parallel_device_fresh_batched_read_workloads()`) for batched read rows.
- Bracket per-phase `grant_hits`, `grant_misses`, `grant_evictions`,
  `lane_cpu_share`, `submit_samples` / `submit_ns`, `read_enters`, `read_io*`
  and the W2/W3 `leased_packed_page_*` fields before and after each paper
  phase. Read-side inline fallback per phase needs a Rust metric export.

## Verification

- Compare `read-c16` against `read-c16-post`. A similar result shows that write
  age does not explain the plain row.
- Compare a fresh-fill `read-batch-k16-c16` against the post-write
  `read-batch-k16-c16`. A lower miss rate on the fresh fill confirms the
  row-order confound.
- Compare the same 4 KiB case with readahead 0 after the same write rows, or
  without the write rows, to isolate the readahead p99 effect. Snapshots of
  `grant_misses` and `grant_evictions` per phase attribute grant thrash to each
  phase. The read-side `live_inline_fallback_grant` snapshot needs a Rust export.

## Status

Planned. Owner: RaCells. Branch: `perf/harness-ext`. PR:
https://github.com/Loris-EPFL/tidehunter-distributed/pull/372.
