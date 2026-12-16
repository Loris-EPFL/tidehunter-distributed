# Frame packing: pack versus off, measured

Status: analysis of the completed fair campaign (2026-12-13, 191/191 cells). No
new run. Data: `scratch/W4/fair-cloud/RESULTS.md` (final, read-only), raw cells
listed in §1. Every number below comes from the per-cell receipts, not from a
re-derivation of the report: `pack/pack-pairs.csv` holds the full matrix.
`pack/extract.py` rebuilds `pack/raw.json`; `pack/ids.json` names
the 14 cells; `pack/derive.py` rebuilds `derived.json` and `pack-pairs.csv` from
`raw.json` and each window's `comparison.csv`.

Matched pairs: 14 cells, 7 pairs. Only the `frame_packing` switch differs inside
a pair (`case-summary.json` `job.fair_control_case` and `job.fair_arm`;
`normalized-config.json` `backend.options.external_remote_config.frame_packing`).

## 1. Data used

| pair | window | owners | cells (off / pack) | callers | ops |
|---|---|---|---|---|---|
| Q1 put 64 B c1 | W1 | 1 | `...q1-put-new-s64-c1-o1-r0-5ff9000e…` / `...-pack-r0-ef2fea1e…` | 1 | 1,000,000 |
| Q1 put 1 KiB c1 | W1 | 1 | `...q1-put-new-s1024-c1-o1-r0-91c952f7…` / `...-pack-r0-e5f3b68d…` | 1 | 1,000,000 |
| Q2 put 64 B 10k | W1 | 1 | `...q2-put-new-64-10000-o1-r0-ee0ffa76…` / `...-pack-r0-6dc168f2…` | 8 | 600,000 arrivals |
| Q2 put 64 B 50k | W1 | 1 | `...q2-put-new-64-50000-o1-r0-0c962383…` / `...-pack-r0-47fd649a…` | 8 | 3,000,000 arrivals |
| Q2 put 64 B 100k | W1 | 1 | `...q2-put-new-64-100000-o1-r0-355ba63f…` / `...-pack-r0-5a5cf3dd…` | 8 | 6,000,000 arrivals |
| Q1 put 64 B c1 | W3 | 5 | `...q1-put-new-s64-c1-o5-r0-d1661444…` / `...-pack-r0-f43fd0e2…` | 1 | 1,000,000 |
| Q1 put 1 KiB c1 | W3 | 5 | `...q1-put-new-s1024-c1-o5-r0-f962bad8…` / `...-pack-r0-097c17a4…` | 1 | 1,000,000 |

Raw roots: W1 `th/fc/out11/01-fair_cloudfit_mem_1/salvaged-w1/cases/`; W3
`scratch/W4/fair-cloud/analysis/w3-export/cases/` (the guest export; the raw
`th/fc/out12/03-fair_cloudfit_mem_5/results/cells/` tree holds only runtime
snapshots, no `case-summary.json`).

Numbers not in `pack-pairs.csv`, all from the same cell receipts:
`result/measurement-read-evidence.json` start/end `live_nvmeof.*` (counters),
`device_counters.json` (owner block-device delta), `case-summary.json`
`resource_evidence.observed.processes` (cgroup CPU and memory peak).

Secondary, labelled: the desktop frame-shape run
`scratch/W4/frame-evidence/FRAME-EVIDENCE.md` (revision `abd22565`, one
coordinator and five owner containers, `nvmet-tcp` buffered backing, loop ext4).
It is correctness evidence for the counters and the layouts; it is not a
latency or throughput measurement, and it uses a different block device.

## 2. What the switch changes, in code

`off` (block layout) rounds every frame up to `LIVE_BLOCK_SIZE` = 4,096 B and
writes it at its own block-aligned offset (`group.rs:144-155`,
`frame_len_for_batches`). `pack` (packed layout) writes the exact 8-aligned
frame length (`group.rs:131-142`, `exact_frame_len_for_batches`) back to back,
and uses the 4 KiB page only as the write unit (`group/packed.rs:25-39`:
`PACKED_PAGE_BYTES`, `PACKED_MIN_FRAME_BYTES`, `page_floor`, `page_ceil`).

Three rules make the packed write safe and bounded:

1. **One open page, one writer, page-ordered.** `PackedPages` (`live_client.rs:805-1030`)
   holds the page buffer, its absolute start (`start`), the appended frontier
   (`appended_end`) and the contiguous written frontier (`written_end`).
2. **At most one write of a given page in flight; a new write starts at the
   first page above every in-flight write** (`live_client.rs:890-916`,
   `flush_range`; rationale in `local://ParLeased.md` §17.2). Two in-flight
   writes are therefore disjoint by construction. Distinct pages may overlap,
   bounded by `PACKED_PAGE_INFLIGHT_DEFAULT = 2` (`remote_db.rs:180`); a write is
   counted as overlapped when another write of the extent is still in flight
   (`live_client.rs:4745`, counter help text in `live_metrics.rs`).
3. **Durability gate.** Packed frames are refused at any tier other than
   `native` (`live_client.rs:5170-5175`, "packed frames require the native
   durability tier"). The reason is §16.2 of `local://ParLeased.md`: a rewrite
   reproduces every byte below its fill point, so a page-cache acknowledgement
   is safe; a FUA-per-write tier would put every rewrite on the media.

The flush trigger is a state predicate, not a timer (`live_client.rs:5249-5253`,
`queue_empty` at 5250): flush when `queue_empty` or when the bytes no
submission covers reach `PACKED_PAGE_BYTES`. A drain or extent switch flushes first
(`live_client.rs:4216`, `4958-4966`).

Two measured layout facts follow, and they matter for every number below:

- Exact frame length = **176 B + V**, 8-aligned: 240 B at 64 B, 1,200 B at
  1 KiB (from `frame_encoded_bytes / payload` = 3.75 and 1.172). The block
  layout writes 4,096 B for the same value: 64.0× at 64 B, 4.00× at 1 KiB.
- A 4 KiB page holds 17.07 such frames at 64 B and 3.41 at 1 KiB.

## 3. The matched table

`frame amp` = encoded bytes / accepted value bytes; `lease amp` = leased extent
bytes / accepted value bytes; `dev/value` = owner block-device write bytes /
accepted value bytes; `ns/value` = bytes submitted in page writes (pack only) or
frame writes (off) / accepted value bytes. Padding = `block_padding_share`.

| cell | arm | frame amp | lease amp | padding | dev MiB | dev/value | ns/value | owner peak GiB | leased start GiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 64 B W1 | off | 3.75 | 64.00 | 94.14% | 3,995.2 | 65.46 | 64.00 | 16.00 | 17.0 |
| Q1 64 B W1 | pack | 3.75 | 3.75 | 0% | 237.3 | 3.89 | 67.50 | 1.27 | 0.996 |
| Q1 1 KiB W1 | off | 1.172 | 4.00 | 70.70% | 3,997.3 | 4.09 | 4.00 | 16.00 | 17.0 |
| Q1 1 KiB W1 | pack | 1.172 | 1.172 | 0% | 1,184.8 | 1.21 | 5.16 | 6.28 | 4.98 |
| Q2 10k W1 | off | 3.487 | 19.03 | 81.68% | 717.3 | 19.59 | 19.03 | 7.65 | 6.744 |
| Q2 10k W1 | pack | 3.489 | 3.489 | 0% | 134.4 | 3.67 | 17.24 | 1.19 | 1.019 |
| Q2 50k W1 | off | 3.480 | 17.89 | 80.54% | 3,350.6 | 18.32 | 17.89 | 12.79 | 9.239 |
| Q2 50k W1 | pack | 3.488 | 3.488 | 0% | 659.6 | 3.61 | 14.73 | 2.22 | 1.517 |
| Q2 100k W1 | off | 3.487 | 19.05 | 81.70% | 6,020.9 | 19.49 | 19.05 | 16.00 | 11.839 |
| Q2 100k W1 | pack | 3.492 | 3.492 | 0% | 921.0 | 3.60 | 14.44 | 2.73 | 1.765 |
| Q1 64 B W3 | off | 3.75 | 64.00 | 94.14% | 4,012.7 | 65.74 | 64.00 | 4.29 † | 17.0 |
| Q1 64 B W3 | pack | 3.75 | 3.75 | 0% | 257.3 | 4.22 | 67.50 | 0.27 † | 0.996 |
| Q1 1 KiB W3 | off | 1.172 | 4.00 | 70.70% | 4,014.6 | 4.11 | 4.00 | 4.29 † | 17.0 |
| Q1 1 KiB W3 | pack | 1.172 | 1.172 | 0% | 1,191.6 | 1.22 | 5.16 | 1.27 † | 4.98 |

† `owner peak` is the maximum over the cell's owners, matching `RESULTS.md`.
The five-owner cgroups sum to 21.47 / 1.34 GiB (64 B) and 21.47 / 6.36 GiB
(1 KiB); the per-host `MemoryMax` is 16.00 GiB, so the off arm sits at or near
its own cap and the memory ratios are lower bounds on the layout difference.
`leased start` is `measurement_read_evidence.start.live_nvmeof.leased_bytes`,
the dataset plus warm-up (4,456,456 frames), and it already carries each arm's
layout: the memory and space columns cover preload plus the measurement window,
not the measured writes alone. After the 1,000,000 measured puts: 20.815 GiB off
versus 1.22 / 6.098 GiB pack.

Ratios. Every column is off ÷ pack (above 1 means pack is lower or better)
except `ops/s`, which is pack ÷ off (below 1 means pack is slower):

| cell | lease bytes | SSD bytes | owner peak | leased start | namespace bytes | ops/s (pack÷off) | API p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Q1 64 B W1 | 17.07 | 16.83 | 12.60 | 17.07 | 0.95 | 1.005 | 0.92 |
| Q1 1 KiB W1 | 3.41 | 3.38 | 2.55 | 3.41 | 0.78 | 0.929 | 0.83 |
| Q1 64 B W3 | 17.07 | 15.59 | 15.89 | 17.07 | 0.95 | 0.984 | 0.85 |
| Q1 1 KiB W3 | 3.41 | 3.37 | 3.38 | 3.41 | 0.78 | 0.916 | 0.82 |
| Q2 10k | 5.46 | 5.34 | 6.43 | 6.62 | 1.10 | 1.000 | 0.96 |
| Q2 50k | 5.13 | 5.08 | 5.76 | 6.09 | 1.21 | 1.000 | 0.96 |
| Q2 100k | 5.46 | 5.41 | 5.86 | 6.71 | 1.32 | 0.828 | 0.94 |

`SSD bytes` and `namespace bytes` are per accepted payload byte, not per
planned byte: at 100k the two arms accept 5,060,944 and 4,189,401 of 6,000,000
arrivals, so the raw device-MiB ratio would be 6.54 while the accepted-byte
ratio is 5.41. `namespace bytes` for the off arm is 4,096 B per frame; for pack
it is `leased_page_bytes` per value. At c1 and at 1 KiB pack sends more
namespace bytes than off (ratio below 1); at eight callers it sends fewer
(above 1). The 100k ops/s ratio is 0.828 because pack rejects more, i.e. a
17.2% realized-rate loss.

### 3.1 Values and batches per frame

At c1 both arms carry exactly one batch and one value per frame (histogram
buckets `[1000000,0,…]`; desktop `FRAME-EVIDENCE.md` blocks 1.00 batches/frame).
At the Q2 ladder both arms already carry 3.2-3.6 batches/frame, and pack does
not change it:

| cell | arm | values/frame (= accepted / frames) | batches/frame (histogram) |
|---|---|---:|---:|
| Q2 10k | off | 3.36 | 3.36 |
| Q2 10k | pack | 3.30 | 3.30 |
| Q2 50k | off | 3.58 | 3.58 |
| Q2 50k | pack | 3.32 | 3.32 |
| Q2 100k | off | 3.36 | 3.36 |
| Q2 100k | pack | 3.21 | 3.21 |

**Data defect.** `RESULTS.md` prints `values/frame` 1.26 → 2.27 and 1.10 → 2.23
for these pairs, and its finding "pack effect in open loop is real packing"
rests on that row. Those values come from `frame_members_mean`, which divides
`leased_seal_members` by `leased_seal_samples`. In every pack cell
`leased_seal_samples` is recorded **twice per frame** (1,000,000 frames →
2,000,000 samples in all four c1 pack cells; 181,892 → 363,784 at 10k, exactly
2.0×), while `leased_seal_members` is not scaled the same way (824,037 at 10k,
i.e. 4.53 per frame against 2.27 reported). The histogram buckets and accepted
values per frame agree with each other and disagree with the mean. So the
apparent 1.26 → 2.27 is a sampling-basis artefact, not extra coalescing: pack
does not carry more values per frame. Do not quote `values/frame` for a pack
cell from the report; use this table or the batch histogram, and drop that
sentence from the open-loop finding.

## 4. Page writes and overlapped page writes

Pack-only counters, measurement-window deltas
(`live_client.rs:4755`, `live_metrics.rs:820-830`). `leased_pages` counts page
write **events**; `leased_page_bytes` is the byte range each event submitted, so
`leased_page_bytes / 4096` is the number of pages written.

| cell | page events | pages (4096) | page bytes | pages/frame | ns/value | overlapped writes | overlap of frames | slots in flight, pack / off |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 64 B W1 pack | 1,000,000 | 1,054,647 | 4,319,834,112 | 1.055 | 67.50 | 0 | 0% | 1.5 / 1.0 |
| Q1 1 KiB W1 pack | 1,000,000 | 1,288,985 | 5,279,682,560 | 1.289 | 5.16 | 0 | 0% | 1.5 / 1.0 |
| Q2 10k pack | 129,164 | 161,607 | 661,942,272 | 0.888 | 17.24 | 7,023 | 3.86% | 2.30 / 1.40 |
| Q2 50k pack | 527,345 | 689,564 | 2,824,454,144 | 0.763 | 14.73 | 38,403 | 4.25% | 2.87 / 1.61 |
| Q2 100k pack | 718,212 | 945,367 | 3,872,223,232 | 0.724 | 14.44 | 59,536 | 4.56% | 3.02 / 1.76 |
| Q1 64 B W3 pack | 1,000,000 | 1,054,648 | 4,319,838,208 | 1.055 | 67.50 | 0 | 0% | 1.5 / 1.0 |
| Q1 1 KiB W3 pack | 1,000,000 | 1,288,984 | 5,279,678,464 | 1.289 | 5.16 | 0 | 0% | 1.5 / 1.0 |

The off arm has `leased_pages` = `leased_page_bytes` = 0 by construction: the
block layout submits one 4 KiB frame write per frame and does not use the page
path. Its namespace bytes are therefore exactly 4,096 B per frame:
64.00× payload at c1, 19.05× at 3.36 values/frame.

Three checks close the mechanism:

1. **c1 writes every put.** `queue_empty` is true for every put at one caller in
   flight, so the trigger fires per put. Measured 1.000 page events per frame.
2. **Page geometry.** Each put rewrites the open page from the page start; the
   put that crosses the page boundary writes two pages. Predicted pages per
   event = `(n+1)/n`, `n = floor(4096/frame)`: 18/17 = 1.059 at 64 B and
   4.413/3.413 = 1.293 at 1 KiB. Measured 1.055 and 1.289 (−0.4%, −0.3%).
3. **Overlap needs callers.** Overlap is 0 at c1 (one frame in flight) and
   3.9-4.6% of frames at eight callers. The counter increments only when a page
   write is issued while another page write of the extent is still in flight
   (`live_client.rs:4745`), so that share is bounded by the two-page-write limit.
   `slots in flight` is a window delta of `leased_slots_in_flight` over its own
   sample count, so it counts frames awaiting release, not page writes: pack
   reads 1.5 at c1 (a packed frame's slot outlives its submission until the
   covering page write completes) and 2.3-3.0 at eight callers, above the
   two-write page bound because the two counts are different objects. The
   lifetime peak in `live_nvmeof_peaks` (`max_frame_inflight_lifetime` in the
   CSV, 1 at c1 and 6-8 at Q2) is labelled "lifetime maximum, not a
   measurement-window maximum" by the export and is not used here as a
   bound test.

Desktop cross-check (secondary): `FRAME-EVIDENCE.md` 64 B c1 pack reports
200,000 frames, 200,000 page events and 863,969,280 page bytes = 4,319.85 B per
event, i.e. the same 1.055 pages per event as the GCP cells. The desktop run
confirms the counter semantics; it does not confirm the GCP throughput.

## 5. Latency

| cell | arm | API p50 | API p99 | API p999 | resp p99 | sched p50 | sched p99 |
|---|---|---:|---:|---:|---:|---:|---:|
| Q1 64 B W1 | off | 42.45 | 54.87 | 149.20 | 55.88 | 0.71 | 1.19 |
| Q1 64 B W1 | pack | 42.53 | 59.53 | 156.75 | 60.37 | 0.72 | 1.12 |
| Q1 1 KiB W1 | off | 42.11 | 52.94 | 201.26 | 55.90 | 1.42 | 7.89 |
| Q1 1 KiB W1 | pack | 42.66 | 63.97 | 181.65 | 65.78 | 1.68 | 2.12 |
| Q1 64 B W3 | off | 47.25 | 62.84 | 176.67 | 63.73 | 0.73 | 1.07 |
| Q1 64 B W3 | pack | 47.64 | 73.57 | 157.87 | 74.47 | 0.71 | 1.10 |
| Q1 1 KiB W3 | off | 46.24 | 64.61 | 181.54 | 67.38 | 1.46 | 9.40 |
| Q1 1 KiB W3 | pack | 48.63 | 79.17 | 187.75 | 81.20 | 1.67 | 2.15 |
| Q2 10k | off | 106.03 | 196.51 | 322.57 | 2,019.48 | 1,061 | 1,921 |
| Q2 10k | pack | 113.57 | 204.93 | 292.33 | 1,960.72 | 1,014 | 1,856 |
| Q2 50k | off | 94.29 | 181.83 | 288.40 | 2,115.41 | 1,345 | 1,984 |
| Q2 50k | pack | 110.49 | 190.04 | 271.90 | 2,471.81 | 1,425 | 2,329 |
| Q2 100k | off | 87.81 | 172.31 | 278.28 | 2,968.95 | 1,998 | 2,858 |
| Q2 100k | pack | 107.60 | 182.49 | 266.55 | 3,329.48 | 2,440 | 3,200 |

p50 is unchanged at c1 (+0.07…+2.4 µs, within the 0.4-0.6 µs scheduling spread
plus the 0.5 µs measurement noise of a 1,000,000-sample p50). p99 rises in all
four c1 pairs: +4.7, +11.0, +10.8, +14.6 µs, and the same sign appears at all
three ladder rates (+8.4, +8.2, +10.2 µs). p999 changes sign (156.8 versus
149.2 at W1 64 B; 181.7 versus 201.3 at W1 1 KiB), rests on 1,000 samples, and
is not evidence either way.

Mechanism: the pack path adds, per put, one page-sized submission built from a
freshly allocated copy of the page prefix (`live_client.rs:4731-4735`:
`buffer[local..local+copied].to_vec()` at 4734, `resize` at 4735), and it
transmits 4,320 B instead of 4,096 B at 64 B. The p50 is unchanged because the
page write replaces the frame write one-for-one. [INFERENCE: the tail grows
because the ordering thread does the allocation, the copy and the larger write
on the ack path; a 4 KiB copy is about 1 µs, so it explains only part of the
4.6-14.6 µs delta, and no per-stage counter exists for the packed flush in
these cells to split the rest.]

At the Q2 ladder the difference reaches the response percentiles (+16.9% at 50k,
+12.1% at 100k) because the response clock includes the client hold, and the
pack arm's longer service time lengthens the hold at a fixed arrival rate.

## 6. Throughput and rejections

| cell | arm | ops/s | offered/s | rejected | realized share | CPU µs/op |
|---|---|---:|---:|---:|---:|---:|
| Q1 64 B W1 | off | 21,127.4 | closed | 0 | — | 49.7 |
| Q1 64 B W1 | pack | 21,228.5 | closed | 0 | — | 49.5 |
| Q1 1 KiB W1 | off | 20,909.5 | closed | 0 | — | 49.7 |
| Q1 1 KiB W1 | pack | 19,428.0 | closed | 0 | — | 48.2 |
| Q1 64 B W3 | off | 19,328.9 | closed | 0 | — | 53.8 |
| Q1 64 B W3 | pack | 19,029.2 | closed | 0 | — | 47.0 |
| Q1 1 KiB W3 | off | 19,316.0 | closed | 0 | — | 53.1 |
| Q1 1 KiB W3 | pack | 17,683.2 | closed | 0 | — | 55.0 |
| Q2 10k | off | 9,999.5 | 10,000 | 28 | 99.995% | 46.8 |
| Q2 10k | pack | 9,999.9 | 10,000 | 0 | 100.000% | 44.2 |
| Q2 50k | off | 49,952.7 | 50,000 | 2,758 | 99.908% | 38.8 |
| Q2 50k | pack | 49,935.0 | 50,000 | 3,822 | 99.873% | 39.5 |
| Q2 100k | off | 84,346.2 | 100,000 | 939,056 | 84.349% | 36.5 |
| Q2 100k | pack | 69,820.6 | 100,000 | 1,810,599 | 69.823% | 37.4 |

Rejection rule: an arrival is rejected when the shard already holds
`queue_capacity` = 128 admitted calls (`benchmarks/kv-research/src/config.rs:180`;
`execution.queue_capacity` 128, one shard, eight callers). It is a hard
backpressure count, not a timeout.

- 64 B closed loop: no change (+0.5% W1, −1.6% W3). Not significant (one
  repetition, ±1.6% between the two windows for the same arm).
- 1 KiB closed loop: −7.1% W1 and −8.5% W3. Consistent sign and magnitude. The
  namespace writes 29% more bytes per value (5.16× versus 4.00×), which is the
  only added work; the cell is latency-bound at one caller, so the rate loss is
  smaller than the byte increase.
- 10k: no change. 50k: 0.35 more rejections per thousand arrivals
  (0.092% → 0.127%). 100k, above capacity in both arms: pack rejects 30.2% of
  arrivals against 15.7%, and realizes 69,821/s against 84,346/s (−17.2%). The
  pack arm's longer
  hold (response p99 3,329 versus 2,969 µs) keeps arrivals waiting longer, so
  more of them meet a full queue.

## 7. CPU, owner memory and space

CPU is coordinator plus owner cgroup process CPU over the measurement interval
divided by successful operations (upper bound; includes driver and gate work).

| cell | coord s | owner s | Δ coord µs/op | Δ owner µs/op |
|---|---:|---:|---:|---:|
| Q1 64 B W1 off → pack | 35.09 → 35.70 | 14.63 → 13.78 | +0.61 | −0.85 |
| Q1 1 KiB W1 off → pack | 35.84 → 37.15 | 13.90 → 11.01 | +1.31 | −2.89 |
| Q1 64 B W3 off → pack | 36.47 → 38.11 | 17.34 → 8.93 (5 owners) | +1.64 | −8.41 (−1.68 per owner) |
| Q1 1 KiB W3 off → pack | 36.85 → 38.51 | 16.23 → 16.46 (5 owners) | +1.66 | +0.05 per owner |
| Q2 10k off → pack | 22.86 → 23.23 | 5.24 → 3.32 | +0.62 | −3.20 |
| Q2 50k off → pack | 94.94 → 98.89 | 21.43 → 19.42 | +1.34 | −0.67 |
| Q2 100k off → pack | 145.42 → 131.62 | 39.20 → 25.10 | +2.69 | −1.76 |

Deltas are per successful operation; the 100k row divides by 5,060,944 and
4,189,401 successes, so its seconds are not comparable across arms. `owner s` is
the sum over the cell's owner cgroups; the two W3 rows hold five owners each
(per-owner maximum 3.60 → 1.83 s and 3.30 → 3.33 s).

The coordinator pays the page copy and the larger write (+0.6…+2.7 µs/op in all
seven pairs). The owner pays less in six of seven pairs because it receives
fewer distinct bytes to fault in and write back; the W3 64 B pair shows the
largest owner saving, where each of the five owners drops from 4.29 GiB to
0.27 GiB of peak memory (sum 21.47 GiB to 1.34 GiB).

Owner peak memory is the maximum over the cell's owners: 16.00 GiB off (the
cgroup `MemoryMax`, so the ratio is a lower bound) against
1.27 GiB pack at 64 B and 6.28 GiB at 1 KiB; W3 per owner 4.29 GiB against 0.27
and 1.27 GiB. At Q2 10k/50k/100k: 7.65/12.79/16.00 GiB off against
1.19/2.22/2.73 GiB pack. The off arm touches one 4 KiB page per value, so the
dataset's dirty/metadata footprint fills the 16 GiB service cgroup; the pack arm
keeps the same dataset in 1.0 GiB (64 B) and 4.98 GiB (1 KiB).

Space on disk (leased extent, same dataset of 4,456,456 frames):
17.0 GiB off at both sizes; 0.996 GiB pack at 64 B (17.1×) and 4.98 GiB pack at
1 KiB (3.4×).

## 8. Where the bytes go: the one number that is not obvious

`namespace` bytes (what the coordinator sends to the owner) and `SSD` bytes (what
the owner block device receives) diverge under pack, and they diverge in
opposite directions:

| cell | arm | namespace / value | SSD / value | SSD ÷ namespace |
|---|---|---:|---:|---:|
| Q1 64 B | off | 64.00 | 65.46 | 1.02 |
| Q1 64 B | pack | 67.50 | 3.89 | 0.058 |
| Q1 1 KiB | off | 4.00 | 4.09 | 1.02 |
| Q1 1 KiB | pack | 5.16 | 1.21 | 0.235 |
| Q2 10k | off | 19.03 | 19.59 | 1.03 |
| Q2 10k | pack | 17.24 | 3.67 | 0.213 |
| Q2 50k | off | 17.89 | 18.32 | 1.02 |
| Q2 50k | pack | 14.73 | 3.61 | 0.245 |
| Q2 100k | off | 19.05 | 19.49 | 1.02 |
| Q2 100k | pack | 14.44 | 3.60 | 0.249 |

Mechanism, in order:

1. Exact frames put 17.07 frames in one 4 KiB page at 64 B (3.41 at 1 KiB).
2. The page is rewritten while it fills: 17 times at c1 (n = 17.07). Each
   rewrite is a full 4 KiB write to the owner over NVMe-oF, so the namespace
   sees 4,320 B per value at c1 — **5.5% more** than the block layout's
   4,096 B, and 29% more at 1 KiB.
3. The owner acknowledges from its page cache, so the rewrite chain stays in
   memory. The target filesystem writes each dirty page back **once**, with its
   final content. The SSD therefore receives about one page per 17 frames =
   240 B per value, which is the frame length. Measured SSD ÷ frame bytes is
   1.037 at 64 B and 1.032 at 1 KiB (the residual is the last partial page and
   file metadata).
4. With eight callers the trigger waits for a page's worth of bytes, so page
   events fall below one per frame (0.71 at 10k, 0.55 at 100k) and the namespace
   volume also falls below the block layout's (−9.4% at 10k, −25.9% at 100k).

Consequence for any write-amplification statement:
`local://ParLeased.md` §18 predicts "device WA" as `4096 / U` puts per page
(64× at U=1, 20× at U=16, 8.9× at U=36). The measurement confirms the
**namespace** volume (67.5× at U=1, and 17.2-14.4× at U=3.3) and refutes the
**SSD** volume (3.89× at U=1). The design did not model writeback coalescing in
the owner page cache. The refutation holds only at the `native` (page-cache)
tier, which is exactly the tier where the code allows pack
(`live_client.rs:5170-5175`). At a synchronous tier every rewrite would reach
the media and pack would be worse than off: 67.5× against 64.0× at 64 B.

## 9. What is significant

One repetition per cell. Significance rests on three things, not on a
replicate-based error bar:

1. **Sample count relative to the statistic.** `p50` rests on 1,000,000 samples
   (Q1) or 600,000-6,000,000 arrivals (Q2); `p99` on 10,000-60,000; `p999` on
   1,000-6,000. A 0.5 µs p50 difference is at the resolution of the cell.
2. **Within-cell spread.** The gap between p50 and p99 in the same cell bounds
   what a real tail effect can be. The pack p99 penalty (4.6-14.6 µs) is 4-30×
   the scheduling spread (0.4-1.7 µs) but 10× below the p999-p99 gap.
3. **Consistency of sign across four independent c1 cells and three ladder
   rates.** The device-byte, memory and footprint effects have the same sign
   and a magnitude far above the between-window difference for the same arm
   (device bytes 3.90 versus 3.92 GiB; 0.5%).

| effect | verdict |
|---|---|
| lease/SSD bytes, padding, owner memory, dataset footprint | **large**: 16.8× / 3.4× (SSD), 94-71% of padding removed, 12.6× / 2.5× memory at 1 owner. Not noise. |
| namespace bytes at c1 | **small but real**: +5.5% at 64 B, +29% at 1 KiB. Exact arithmetic from frame length and page geometry; reproduces the measured page counts to 0.4%. |
| namespace bytes at c8 | **real, opposite sign**: −9.4% to −25.9%. |
| API p99 at c1 | **real but small**: +4.6…+14.6 µs, same sign in four pairs; not explained by a per-stage counter. |
| 1 KiB closed-loop throughput | **real**: −7.1% and −8.5% in two windows. |
| 64 B closed-loop throughput | **not significant**: +0.5% / −1.6%, opposite sign across windows. |
| API p999 | **not significant**: sign flips, 1,000 samples. |
| CPU per op | coordinator +0.6…2.7 µs/op consistent; owner change inconsistent across equal pairs (W1 1 KiB −2.9, W3 1 KiB +0.2). Report the coordinator half, not the total. |
| Q2 50k rejections (2,758 → 3,822) | **marginal**: 0.04 percentage points of offered. |
| Q2 100k rejections (939,056 → 1,810,599) | **real**: −17.2% realized rate, same direction as the response p99 rise. |

## 10. Recommendation

Use `pack` when any of these hold:

- **The value is small (below one page) and SSD bytes or space matter.** At 64 B
  and 1 KiB pack takes SSD write amplification from 65.5× / 4.09× to
  3.89× / 1.21× and the dataset from 17.0 GiB to 1.0 / 4.98 GiB. This is the
  only measured lever that removes the 4 KiB block padding.
- **The owner memory cap is the binding resource.** Pack turns a dataset that
  saturates the 16 GiB service cgroup into 1.27 / 6.28 GiB (per owner at one
  owner), and removes the cap-induced read p99 plateau that the unpacked layout
  causes at 64 B-1 KiB.
- **Either the workload is open loop below capacity, or tail latency and 1 KiB
  throughput do not matter.** At eight callers below capacity, pack costs no
  realized rate (10k, 50k) and cuts namespace bytes and SSD bytes at once.

Do not use `pack` when:

- each put already occupies one page or more (8 KiB and above: the block layout
  writes `ceil(len/4096)` blocks once; padding is at most 4 KiB per frame);
- the tier is `synchronous` (the code refuses it; and the page-cache coalescing
  that makes pack cheap is exactly what the tier removes);
- the ledger is saturated (offered rate above capacity): pack raises rejections
  and lowers realized rate (100k: −17.2%);
- the requirement is 1 KiB closed-loop throughput at one caller (−7…−8.5%).

Figure that shows the switch best: one grouped bar chart, y = bytes per value byte
on a log scale, x = {64 B, 1 KiB} × {off, pack}, three series {leased extent,
namespace writes, SSD writes}. It carries the lease 64.00 → 3.75, the SSD
65.46 → 3.89, and the namespace 64.00 → 67.50 crossover in one frame. A
single-panel alternative is SSD against namespace at 64 B, off against pack.
Do not use API p99 (small and noisy) or `values/frame` (corrupted for pack,
§3.1) as the pack figure.

## 11. Still open

1. **Pack at c8+ closed loop.** No cell. Q2 is open loop with eight callers;
   Q5 batch cells ran off only. The closed-loop scaling question (does the
   page write become the per-owner serial stage at 36 callers?) is unanswered.
2. **Pack with 1 KiB in the Q2 ladder.** The ladder is 64 B only.
3. **Pack at two owners.** No cell. Five owners exist at c1 only.
4. **Pack at 8 KiB (the large-frame path, `ParLeased.md` §15.6).** No cell.
5. **Cold-cache device bytes.** The 3.89× SSD figure depends on writeback
   coalescing. No pack cell drops the owner page cache or isolates writeback;
   E8's per-second sampler was not run on these cells.
6. **The flush policy at low caller counts.** `min_frames_per_page` is not
   wired; the trigger is `queue_empty || 4096`. At two to four callers a
   deliberate wait would cut page rewrites and SSD-visible latency, at a p99
   cost. Untested.
7. **The per-flush allocation.** `write_buf = …to_vec(); resize(write_len, 0)`
   (`live_client.rs:4731-4735`) allocates and copies up to 4 KiB on the ordering
   thread for every page write. The p99 penalty is plausibly this and not the
   larger write; no cell separates them. A reusable per-extent page buffer is
   the obvious change, and it needs its own A/B.

## 12. Defects found in the reporting

1. `leased_seal_samples` double-counts for pack (2× frames), which corrupts
   `frame_members_mean` and the `values/frame` column of `RESULTS.md` for every
   pack cell (§3.1). Fix the counter pairing before quoting multi-value frames.
2. `tidehunter_nvmeof_live_leased_page_bytes_total` is documented as "device
   bytes written by packed page writes (write amplification numerator)"
   (`live_prometheus.rs:162-163`). It is the byte range **submitted** to the
   namespace, which at 64 B is 17.3× larger than the SSD delta that
   `device_counters.json` reports. Any write-amplification row must say which
   one it means; the campaign analysis used the SSD delta and the report's
   `device bytes` label is correct, but the counter's own help text invites the
   wrong comparison.
3. `leased_pages` counts page write events, not pages; at c1 one event covers
   1.055 pages. Divide `leased_page_bytes` by 4096 for pages.
