# Leased frame shape evidence

Desktop correctness run of the frame-shape counters. These numbers establish
that the counters move by the frame's real shape and that the two layouts
(block and packed) differ as designed. They are not a latency or throughput
measurement, and the batching shares depend on timing: the GCP campaign must
measure them.

## Route

- Binary: guest-ABI `kv-research`, source revision `abd22565` plus this branch's
  counters, built with `cloud_package.py build --focused` from a source snapshot
  (tree sha256 `fbf1acf93534e246007054b530bc7c602640241304ac5cd85bc3b970666c409b`,
  binary sha256 `968eb1aed221909b36b49015258e29b15a8878643e0602b71001b5f596c686c2`).
- Local live route: one privileged driver container, one coordinator and five
  owner containers, kernel `nvmet-tcp` targets with buffered backing, scoped
  dummy link, loop ext4 at `/var/lib/th-reh/ext4` (688 GiB, 36 GiB used).
- Cells: `put-new` 64 B and 1 KiB at c1 and c16, `put_batch` 32 (1 KiB) at c1,
  closed loop, one owner, native tier. Block layout for all five; the four
  `put-new` cells again with `frame_packing=pack`. Count-bound cells: 200000
  measurement puts (q5: 6250 batches of 32) after 8192 preload keys and the
  cell's warm-up.
- Window: the runner's measurement boundaries; every counter below is the
  start-to-end difference, never a lifetime value. The Prometheus scrape and the
  raw start/end snapshots carry the lifetime values instead.
- Command:

```sh
TH_LOCAL_UNREVIEWED_CELLS=1 TH_SOURCE_REVISION=abd22565a396fda0bb4445921f0edf6bafc8371c \
TH_SOURCE_SHA256=968eb1ae... python3 experiments/kv-comparison/fair_rehearsal.py distributed \
  --root ~/th/fr/frame1 --binary ~/th/fr/frame/out/runtime/bin/kv-research \
  --libs ~/th/fr/frame/out/runtime/lib --tag fr4 --hours 1
```

## Counters

Recorded once per released leased frame, all `Relaxed` evidence counters:

- `leased_frame_encoded_bytes`: exact encoded frame length before block
  rounding (outer header plus the 8-aligned group payload).
- `leased_payload_bytes`: user key and value bytes of the frame's members (a put
  member carries key and value, a delete member its key).
- `leased_frame_member_buckets[11]`: 1, 2, 3-4, 5-8, 9-16, 17-32, 33-64,
  65-128, 129-256, 257-512, >512 members per frame.
- `leased_frame_batch_buckets[6]`: 1, 2, 3-4, 5-8, 9-16, >16 batches per frame.
- `leased_frame_last_block_buckets[9]`: block layout only: exact multiple, then
  1-512, 513-1024, 1025-1536, 1537-2048, 2049-2560, 2561-3072, 3073-3584,
  3585-4095 bytes of the last block. Packed frames keep no such fill.

`leased_bytes` stays the file bytes of released frames (block-rounded in the
block layout, exact in the packed layout); `leased_page_bytes` stays the bytes
submitted in packed page writes to the owner namespace, not the block-device
delta.

## Block layout

| cell | value | c | frames | batches/frame | payload B | encoded B | file B | padding share | file/payload |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| put-new | 64 | 1 | 200000 | 1.000 | 19200000 | 48000000 | 819200000 | 0.9414 | 42.67 |
| put-new | 64 | 16 | 33564 | 5.959 | 19200000 | 44005536 | 137478144 | 0.6799 | 7.160 |
| put-new | 1024 | 1 | 200000 | 1.000 | 211200000 | 240000000 | 819200000 | 0.7070 | 3.879 |
| put-new | 1024 | 16 | 27037 | 7.397 | 211200000 | 235848888 | 307851264 | 0.2339 | 1.4576 |
| put_batch 32 | 1024 | 1 | 6250 | 1.000 | 211200000 | 214400000 | 230400000 | 0.0694 | 1.0909 |

Members per frame (buckets `1,2,3-4,5-8,9-16,17-32,33-64,65-128,129-256,257-512,>512`):

| cell | histogram |
|---|---|
| 64 B c1 | 200000, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 |
| 64 B c16 | 9951, 2582, 3558, 6505, 10968, 0, 0, 0, 0, 0, 0 |
| 1 KiB c1 | 200000, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 |
| 1 KiB c16 | 9307, 2804, 1108, 1769, 12049, 0, 0, 0, 0, 0, 0 |
| put_batch 32 c1 | 0, 0, 0, 0, 0, 6250, 0, 0, 0, 0, 0 |

Batches per frame (buckets `1,2,3-4,5-8,9-16,>16`):

| cell | histogram |
|---|---|
| 64 B c1 | 200000, 0, 0, 0, 0, 0 |
| 64 B c16 | 9951, 2582, 3558, 6505, 10968, 0 |
| 1 KiB c1 | 200000, 0, 0, 0, 0, 0 |
| 1 KiB c16 | 9307, 2804, 1108, 1769, 12049, 0 |
| put_batch 32 c1 | 6250, 0, 0, 0, 0, 0 |

Last-block fill (buckets `exact,1-512,513-1024,1025-1536,1537-2048,2049-2560,2561-3072,3073-3584,3585-4095`):

| cell | histogram |
|---|---|
| 64 B c1 | 0, 200000, 0, 0, 0, 0, 0, 0, 0 |
| 64 B c16 | 0, 12533, 3558, 4887, 3192, 3332, 4860, 1202, 0 |
| 1 KiB c1 | 0, 0, 0, 200000, 0, 0, 0, 0, 0 |
| 1 KiB c16 | 0, 2744, 981, 16565, 937, 3868, 900, 618, 424 |
| put_batch 32 c1 | 0, 0, 0, 6250, 0, 0, 0, 0, 0 |

The one-member, one-batch frames at c1 are the closed loop's single-put frames:
the caller's next put waits for the acknowledgement, so nothing shares the
frame. At c16 the frame shares 2 to 32 batches (5.96 and 7.40 per frame), and
the padding share falls with it. `put_batch 32` packs one complete batch of 32
members into its frame at c1 (member bucket 17-32), while the batch count stays
one per frame.

## Packed layout

64 B `put-new` at c1, `frame_packing=pack`:

| frames | batches/frame | payload B | encoded B | file B | block padding | leased_pages | page bytes B | pages/frame | page bytes/payload | values/page write |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200000 | 1.000 | 19200000 | 48000000 | 48000000 | 0.0000 | 200000 | 863969280 | 1.000 | 44.998 | 1.000 |

The exact-length frame removes the 4 KiB per-frame file padding (file bytes
equal encoded bytes), but each 240-byte frame is followed by a whole-page write
in this closed loop: one page write per frame, `page_bytes/payload = 45.0`, and
94.4% of the submitted page bytes are padding (`(page_bytes - encoded)/page_bytes`).
Packing reduces the file padding that the block layout shows (94.14% to 0) but
not the device amplification on this route.

## Failures

Three of the four packed cells failed on today's code (the strict pack write
path, before the fresh-page overlap change):

| cell | outcome | first failure |
|---|---|---|
| 64 B c16 pack | 21838 of 40960 offered values wrong or errored (53.3%) | measurement start boundary: `leased adoption boundary observed a failed or poisoned live client`; coordinator drain: `stage=leased_adoption: incomplete live frame: outcome unknown; recovery required` |
| 1 KiB c1 pack | 185043 values wrong or errored | measurement end boundary: `leased adoption boundary observed a failed or poisoned live client`; coordinator drain: `stage=live_group: leased queue rebind with writes in flight` |
| 1 KiB c16 pack | 4604 values wrong or errored | dataset preparation: `dataset preparation did not succeed for every key`; coordinator drain: `stage=leased_adoption: incomplete live frame: outcome unknown; recovery required` |

The failures are in the packed write path (lease adoption and queue rebind), not
in the counters: the 64 B c1 packed cell completed 240960 of 240960 operations
with 0 errors and 0 wrong values, and its counts above are self-consistent. The
block-layout cells all completed with 0 errors and 0 wrong values.

The run also needed one harness fix: `qualification_cell` replaces the cell mix
with a read-only probe but kept `put_key_policy=new`, which refuses any read
operation, so any chunk whose first cell is `put-new` failed preflight. The probe
now states `overwrite` for its own preload.

## Export

- Measurement window: `benchmarks/kv-research` boundary evidence, key
  `live_nvmeof.counters` for the two byte sums and
  `live_nvmeof_histograms.buckets` for the three arrays (element-wise deltas).
- Prometheus: `tidehunter_nvmeof_live_leased_frame_encoded_bytes_total`,
  `_leased_payload_bytes_total`, `_leased_frame_members_*_total`,
  `_leased_frame_batches_*_total`, `_leased_frame_last_block_*_total`.
- Campaign exporter: the two sums are admitted in `LIVE_NVMEOF_EXTRA_FIELDS` and
  the write-diagnostic set.
