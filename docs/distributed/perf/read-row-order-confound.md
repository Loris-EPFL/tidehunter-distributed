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

## Impact

The plain-versus-batch gap in
[batched-read-lane-path.md](batched-read-lane-path.md) and the grant thrash in
[read-grant-thrash.md](read-grant-thrash.md) can include a WAL-age effect. The
gap cannot be assigned fully to the lane path until the control rows run.

## Fix

Add control rows and per-phase counter brackets to the harness:

- Add a plain `read-c16-post` row after the write rows.
- Add a fresh-fill option for a batched read row.
- Bracket per-phase `grant_hits`, `grant_misses`, `grant_evictions`, inline
  fallbacks, lane share and submit counts before and after each paper phase.

## Verification

- Compare `read-c16` against `read-c16-post`. A similar result shows that write
  age does not explain the plain row.
- Compare a fresh-fill `read-batch-k16-c16` against the post-write
  `read-batch-k16-c16`. A lower miss rate on the fresh fill confirms the
  row-order confound.
- Use the per-phase `grant_misses`, `grant_evictions` and fallback counters to
  attribute grant thrash to each phase.

## Status

Planned. Owner: RaCells. Branch: `perf/harness-ext`. PR: pending.
