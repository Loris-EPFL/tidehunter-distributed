# Sui locality — mainnet WAL placement, derived reads, native vs distributed

Read-only research. No engine build, no kernel/nvmet/docker, no cloud, no download. Nothing under
`checkpoint-work/` was modified. Scripts: `scratch/Wave3/locality/{mainnet_v2.py,tables.py,mix.py,
wal_locality2.py}`; outputs `mainnet_v2.json`, `tables.json`, `mix.json`, `private.json`.

**Primary dataset is mainnet**: `checkpoint-work/sui-workload-20261107/primary` — 24 000 contiguous
checkpoints in 12 windows of 2 000, 698 524 transactions, 2 981 550 written objects, every input
reference with its creating checkpoint and age. The private test chain is an appendix (§8).

---

## 0. Answer

With **both page caches on** — native's populated by its own mmap writes, the owner's by its
`buffered_io` writes — the two stacks are **SSD-identical** on the same 24 000 checkpoints: 33.3 MB
of SSD reads each, which is exactly the pre-window object region that neither wrote. The whole
distributed gap is then **wire bytes and round trips**, and the shipped publish-filled coordinator
cache removes 90.7 % of it: **21.5 GB / 4.40 M round trips uncached → 1.86 GB / 0.41 M at 8 MiB →
0.84 GB / 0.19 M at 32 MiB** (§9). A **coordinator block cache remains worthless: 2 hits in 4.40 M
reads at any size**, because the same 4 KiB block is re-read only after ~70 k block-touches. The
only write-path difference is 4 KiB frame rounding, 158 MB of 8.00 GB (1.9 %), 60 MB of it the
8-byte epoch batch. Everything else that looks like amplification (a 16 B value costing 4 KiB, a
1 KiB value straddling two blocks) is **shared with native**, which faults the same page.

---

## 1. What is modelled, and from what

### 1.1 Writes (both layouts)

| DB | members per checkpoint | batch shape |
|---|---:|---|
| store (`live/store/perpetual`) | ~285 | effects+transactions per tx, then executed_effects / executed_to_checkpoint / executed_transaction_digests, then per tx: tombstones, objects (ObjectID-sorted within a tx), events_2 |
| checkpoints (`live/checkpoints`) | 7 | certified_checkpoints, checkpoint_by_digest, watermark, sequence, full_checkpoint_content_v2, checkpoint_content, watermark |
| epoch (`live/store/epoch_0`) | n_tx | `executed_transactions_to_checkpoint`, 8 B each |

One engine batch per (checkpoint, DB), matching Sui's checkpoint writeback (one `WriteBatch::commit`
per checkpoint executor task). Members are packed `12 + key + value` (`BatchShape` §3). Native frame =
the packed bytes, 8-byte aligned, no padding (`config.rs:325`); distributed frame = the same bytes
rounded up to 4 KiB (`group.rs:32`).

### 1.2 Reads (the `mainnet_replay` derivation)

| class | definition | count | store read? |
|---|---|---:|---|
| `obj_store` | one `objects` read per distinct transaction input reference (explicit + effects inputs + readonly/receiving + runtime-loaded, deduped per tx) whose version was created in an **earlier** checkpoint | 2 998 711 | yes |
| `obj_overlay` | same, but the version was created **earlier in the same checkpoint** (the fixture's `overlay` demand; served by the writeback cache) | 1 235 872 | **no** |
| `lookup` | effects + transactions read of the checkpoint's own commit (the executor/RPC-index path; 2 per tx) | 1 397 048 | yes (after commit) |
| `exists` | existence probe for a reference that resolves to no version | 0 in this sample | index only |

Exactly what a real node adds and this derivation does **not** include: package-module reads
(`package_read_count` is null in the fixture's own coverage block), `multi_exists` probes that return
false (no payload), the RPC index catchup beyond the per-checkpoint lookups, and the node's own
caches (object runtime cache, writeback overlay beyond same-checkpoint, signature/digest caches).
The 1.24 M overlay reads are counted but never charged as store I/O — a real node absorbs them in
the writeback cache exactly as modelled.

Object versions the sample cannot place inside its window (archived inputs, ~4 % of references) go
to a **preload** region (one batch, 131 856 members, 51.8 MB); their reads are cold by construction,
same as `preload.bin` in the real replay.

### 1.3 Caveat on two modelled sizes

`full_checkpoint_content_v2` (3 327 MB, 42 % of all write bytes) and `checkpoint_content`
(200 MB) are not in the workload sample; they are the decoded 200-checkpoint means from
`checkpoint-work/mainnet-sizes` (139 056 B and 8 344 B at 29.2 tx/checkpoint) scaled by each
checkpoint's transaction count. **[INFERENCE]** This moves the checkpoint DB's write bytes by a few
per cent, never the read side (those values are read 0–2 times per checkpoint and are 34-block and
2-block members either way).

---

## 2. Writes — native vs distributed, per table and per DB

### 2.1 Where the write bytes are (24 000 checkpoints, value bytes)

| table | members | value bytes | share |
|---|---:|---:|---:|
| `full_checkpoint_content_v2` | 24 000 | 3 327 MB | 41.6 % |
| `objects` | 2 981 550 | 2 113 MB | 26.4 % |
| `effects` | 698 524 | 796 MB | 10.0 % |
| `transactions` | 698 524 | 632 MB | 7.9 % |
| `events_2` | 373 788 | 435 MB | 5.4 % |
| `checkpoint_content` | 24 000 | 200 MB | 2.5 % |
| `executed_effects` (33 B) | 698 524 | 23.1 MB | 0.3 % |
| `certified_checkpoints` + `checkpoint_by_digest` (410 B) | 48 000 | 19.7 MB | 0.2 % |
| `executed_transactions_to_checkpoint` (16 B) | 698 524 | 11.2 MB | 0.1 % |
| `watermarks` (41 B) + `checkpoint_sequence` (8 B) | 72 000 | 2.2 MB | — |

### 2.2 Frame rounding, the only distributed-specific write cost

| DB | native bytes | distributed bytes | ratio | padding |
|---|---:|---:|---:|---:|
| store | 4.350 GB | 4.399 GB | **1.011×** | 49 MB |
| checkpoints | 3.556 GB | 3.605 GB | **1.014×** | 49 MB |
| epoch | 39.4 MB | 99.1 MB | **2.52×** | 59.7 MB |
| preload | 51.8 MB | 51.8 MB | 1.00× | 0 |
| **total** | **8.00 GB** | **8.16 GB** | **1.020×** | **158 MB (1.9 %)** |

Per checkpoint that is 333 KB native vs 340 KB distributed. The store and checkpoint DBs are large
batches (181 KB and 148 KB of payload per checkpoint), so a 4 KiB tail is noise; the **only** visible
padding is the epoch batch — 29 members of 8 B (~1.6 KB native) rounded to 4 096 B, 2.5 KB wasted
per checkpoint, 60 MB over the sample. Native has no equivalent cost. **This is the single
distributed-specific write defect on mainnet, and it is 0.7 % of the write stream.**

### 2.3 Size mix inside a checkpoint batch

| metric | value |
|---|---|
| members per checkpoint batch | p50 170, p90 332, max 1 535 |
| value bytes per batch | p50 132 KB, p90 307 KB, max 3.09 MB |
| batches mixing ≤512 B with ≥4 KiB | **82.9 %** (19 894 / 24 000) |
| objects ≤512 B / 512 B–4 KiB / 4–8 KiB / ≥8 KiB | 1 914 746 / 976 772 / 88 302 / 1 730 |
| sub-4-KiB members that straddle a 4 KiB boundary | **17.9 %** (830 117 / 4 642 246) |
| ≤512 B members sharing a block with a ≥4 KiB member | 407 329 |

So mainnet batches are genuinely mixed (83 % contain both a small and a large value), unlike the
private chain's homogeneous object batches. The large members sit next to small ones: of the 7 740
members ≥8 KiB, 5 914 have a >512 B predecessor and 6 292 a >512 B successor.

**Straddling is not distributed-specific.** A 1 KiB member crossing a 4 KiB boundary costs two
blocks in distributed, and two pages in native (the mmap fault sequence is identical). It is listed
here as a property of the layout, not as a defect.

---

## 3. Reads, cold caches (no cache on either side)

This is the pessimistic case kept for reference: native with an empty page cache, distributed with
`read_cache_bytes = 0`. The fair comparison with both caches populated by writes is §9.

| class | reads | blocks/read | value bytes | distributed bytes | amp | native pages |
|---|---:|---:|---:|---:|---:|---:|
| `obj_store` | 2 998 711 | 1.167 | 1.895 GB | 14.34 GB | **7.57×** | |
| `lookup` | 1 397 048 | 1.252 | 1.428 GB | 7.16 GB | **5.02×** | |
| **store total** | **4 395 759** | **1.194** | **3.323 GB** | **21.51 GB** | **6.47×** | 1 086 642 pages = **4.45 GB** |
| `obj_overlay` (not store I/O) | 1 235 872 | 1.15 | 0.79 GB | — | — | — |

- **Distributed without a cache: 21.5 GB of device reads for 3.32 GB of values, 4.89 KB per read.**
- **Native: 4.45 GB, 1.01 KB per read** — the frames are fetched once through the page cache and
  every later read of a resident page costs 0 device bytes. Ratio **4.83×**.
- The page count is the **union** over both classes: the lookups read the same store-batch frames
  the object reads touch, so their marginal native cost is ~0 and their marginal distributed cost is
  7.16 GB. That is the cleanest statement of what "nothing is kept" costs: **a read of a value that
  native already has in a resident page still costs 4–8 KiB on the wire.**
- Native is not free either: on a miss it copies the whole frame and CRCs it (`wal/mod.rs:578-595`),
  so equal device bytes are not equal CPU. Not modelled here.

---

## 4. Locality: reuse, ages, caches

### 4.1 Read-after-write distance (real ages, from `version_created_checkpoint`)

| age (checkpoints) | 1 | 2 | 3 | 4 | 5–10 | 11–32 | >32 |
|---|---:|---:|---:|---:|---:|---:|---:|
| object store reads | 503 457 | 307 179 | 187 045 | 164 914 | 459 073 | 570 346 | 806 697 |
| share of 3.0 M | 16.8 % | 10.2 % | 6.2 % | 5.5 % | 15.3 % | 19.0 % | 26.9 % |

Plus 1 397 048 lookups at age 0 (the checkpoint reading its own commit). **Structurally nothing is
re-read**: each version is read once; reuse exists only because *other* objects and *other* versions
of the same objects are re-read shortly after being written.

### 4.2 Block reuse does not survive the distance

| metric | `obj_store` | `lookup` |
|---|---:|---:|
| reads | 2 998 711 | 1 397 048 |
| reads whose blocks were all touched by an earlier read (unbounded cache) | 2 477 718 (82.6 %) | 1 034 728 (74.1 %) |
| block-cache hits at 4 MiB / 16 / 64 / 256 MiB | **2 / 2 / 2 / 2** | **2 / 2 / 2 / 2** |

82.6 % of reads *would* be covered by a cache that never evicts, yet a 256 MiB LRU (65 536 blocks)
finds 2. The reuse distance is longer than the whole cache: the 12 windows each touch ~90 k blocks
(≈360 MB of WAL), and a block is re-read only after the sweep has moved past the entire window. This
is the classic sequential-scan LRU pathology, and it is why a block cache cannot substitute for a
value cache here: a 4 KiB block carries one useful value (~632 B), so a block cache needs ~6× the
bytes to hold the same live set, and its eviction order is the wrong one (write order, not read
order).

### 4.3 Value cache, same budget

| cache | 4 MiB | 16 MiB | 64 MiB | 256 MiB |
|---|---:|---:|---:|---:|
| **publish-filled** (what the coordinator ships), `obj_store` | 84.4 % | 92.9 % | 95.2 % | 95.6 % |
| publish-filled, `lookup` | 100 % | 100 % | 100 % | 100 % |
| publish-filled, **all store reads** | **89.4 %** | 95.1 % | 96.8 % | 97.0 % |
| demand-filled (fills only on a read miss), all store reads | 47.9 % | 48.3 % | 48.5 % | 48.4 % |
| block cache, all store reads | 0.00005 % | 0.00005 % | 0.00005 % | 0.00005 % |

The publish-filled cache is the shipped behaviour (the coordinator sees every write and inserts it;
`REPORT.md:166-172` shows the real one bypassing admission for oversize values). At the 8 MiB
default it is between the 4 and 16 MiB columns, i.e. ~92 % of store reads served from RAM — which is
more than native's page cache can promise, because native still pays a page fault and a frame copy
on a first touch.

### 4.4 Distributed with its cache vs native

| | read device bytes | per read |
|---|---:|---:|
| native (page cache kept) | 4.45 GB | 1.01 KB |
| distributed, no cache | 21.5 GB | 4.89 KB |
| distributed, 4 MiB publish-filled value cache (89.4 % hits) | **2.3 GB** | 0.52 KB |
| distributed, 8 MiB default (≈92 %) | ~1.7 GB | 0.39 KB |

So distributed is 4.83× native **without** its cache and **0.4–0.5× native** (i.e. better) **with**
the cache it already has. The cache is not a proposed fix; it is the current default.

---

## 5. What is distributed-specific and what is shared with native

| effect | native | distributed | verdict |
|---|---|---|---|
| 4 KiB frame padding on writes | none (8-byte packed) | 1.020× pooled; 2.52× on the 8 B epoch batch | **distributed-specific**, 158 MB / 1.9 % |
| read of a value in a 4 KiB-granular unit | 1 page fault, page kept | 1+ blocks on the wire, nothing kept | **distributed-specific**; closed by the value cache (§4.4) |
| 16 B value costs 4 KiB of I/O | yes (page) | yes (block) | **shared** — not a defect to fix |
| 1 KiB value straddling into 2 units | yes (2 pages) | yes (2 blocks) | **shared** — 17.9 % of sub-4-KiB members |
| small value sharing a unit with a large one | yes | yes | **shared** |
| first touch of a frame | whole-frame copy + CRC | exact member blocks, zero-copy after DMA | distributed is **cheaper** per byte |

Consequence for the earlier private-chain proposals: **value packing at write time and a smaller
namespace block are not justified** — they optimise effects native has too, and the measured mainnet
read stream is served by the value cache. Per the owner rule, only parity-restoring changes remain.

---

## 6. Recommendation

1. **Do not add a coordinator block cache.** 2 hits in 4.40 M reads at every size from 4 to 256 MiB
   (§4.2); the reuse distance exceeds the window. This is a hard ceiling from the real read stream,
   not a tuning question, and it is the opposite of what the cheap private-chain sensitivity
   suggested (§8.2 explains why that measurement misled).
2. **Keep the publish-filled value cache; 8 MiB is right.** 4 MiB already serves 89.4 % of store
   reads, 16 MiB 95.1 %; the marginal return beyond 16 MiB is 1.7 points for 4× the RAM. No change
   is needed to reach native parity (§4.4).
3. **The only distributed-specific residual is the tiny-batch frame padding** (60 MB of 8.00 GB,
   from the 8-byte epoch batch). Coalescing it with the checkpoint's other batches, or a smaller
   `LIVE_BLOCK_SIZE`, restores native parity on writes. 1.9 % of write bytes, 0.7 % of the stream —
   **owner decision**, not required for parity of reads and not worth a format change on its own.
4. **No mixed-size benchmark cell is needed.** 83 % of mainnet batches already mix ≤512 B with
   ≥4 KiB; the measured distributed/native read ratio (4.83× uncached, 0.4× cached) is set by cache
   behaviour, not by the size mix.

---

## 7. Limits

- 12 windows of 2 000 contiguous checkpoints from 2026-10-07..2026-11-07, not a random sample of
  mainnet time; the windows are separated by ~30 000 checkpoints, so cross-window reuse is zero by
  construction (each window is a closed WAL).
- Reads are the replay's derivation (§1.2), not a node trace: package reads, false existence probes,
  RPC catchup beyond the per-checkpoint lookups and the node's internal caches are excluded. A real
  node would issue **more** small reads (worse for distributed) and serve **more** of them from its
  own caches (better for both).
- `full_checkpoint_content_v2`/`checkpoint_content` sizes are scaled from a 200-checkpoint decode
  (§1.3). They affect write bytes (42 % of the total) but not any read conclusion.
- The native model is "page cache keeps every page" — true for these window sizes (4.45 GB across
  12 independent runs, ~370 MB each) and false for a node running for days; a long run would evict
  and move native closer to distributed.
- Cache numbers are one pass per window with LRU; no admission policy, no TinyLFU/CLOCK variant.
  The block-cache result does not depend on the policy (0 hits is 0 for any policy that evicts).

---

## 8. Appendix — private test chain (not mainnet)

Retained only because it was measured first and it is where the block-vs-value question was asked.
**It is not evidence about mainnet** and its recommendation is superseded by §6.

### 8.1 What it showed

`checkpoint-work/sui-kv-trace-20261107` (1 776 checkpoints, 19 708 tx, 22 030 batches / 238 221
members, 15 899 found reads):

| DB | blocks/read | amp | values per touched block | block cache (all sizes) | value cache |
|---|---:|---:|---:|---:|---:|
| `live/checkpoints` | 1.70 | 1.89× | 1.73 | 54/5 379 (1.0 %) | 25 (demand) |
| `live/store/perpetual` | 1.06 | 21.6× | 18.9 | 4 259/4 487 (94.9 %) | 72 (demand) |
| `live/store/epoch_0` | 1.00 | 272× | 1.0006 | 4 255/6 033 (70.5 %) | 4 254 (demand) |

Write amplification with one batch per 4 KiB frame: `epoch_0` **15.1×** (2.12 MB → 32.0 MB, 54.6 %
single-member batches), `checkpoints` 2.48×, `perpetual` 1.30×.

### 8.2 The packed-layout correction

The 54/5 379 figure is the **one-batch-per-frame** ceiling. If the owner coalesced a checkpoint's
three batches into one frame (8-byte packed), the same replay gives **1 524/5 379 (28.3 %)**
all-blocks-seen and **1 081 (20.1 %)** in a 1 MiB block cache, at the cost of 1.89× → 2.12× read
amplification and 515 → 989 straddling small reads. So on the private chain the block cache is worth
20 %, not 1 %. That is exactly the number that does **not** survive on mainnet: with 4.40 M reads,
the packed layout cannot change the verdict because the reuse *distance* (not the layout) is what
exceeds the cache — and the private chain's 20 % came from reads following writes within a handful
of checkpoints, a pattern mainnet's derivation reproduces only through the value cache, where it is
worth 89 %.

### 8.3 Cache labels used there

`4 341/11 750` in the earlier draft was the **demand-filled** value LRU (fills only on a read miss),
not the shipped cache. The shipped cache is publish-filled; on the private chain that population was
not modelled, so no private-chain claim about the shipped cache is made.

---

## 9. Fair comparison, caches on both sides

### 9.1 Model

Native's WAL is written through mmap, so **every page it writes is resident**; a read is
`Wal::read` of the whole frame and faults only the non-resident pages of that frame. The owner
writes the same WAL through `buffered_io`, so its pages are resident too, and a read arriving over
NVMe-oF faults only the member's 4 KiB blocks. Both are LRU over 4 KiB pages, populated by **writes
and reads**. The coordinator runs the shipped **publish-filled** value cache (8 MiB default, 32 MiB
variant); a hit costs 0 network, a miss is one round trip carrying the member's blocks.

Page-cache budgets: each 2 000-checkpoint window writes **662 MB** of WAL (181 KB of store WAL per
checkpoint), 33 % of object reads are of versions written within the last 3 checkpoints (~0.5 MB)
and 60 % within 10 (~1.8 MB). A 1 GiB cache therefore never evicts, and **4 GiB / 16 GiB /
unbounded are identical**; the result is write-population-bound, not capacity-bound. **[INFERENCE]** for smaller budgets: even 64 MB holds
~350 checkpoints of writes, more than the age distribution reaches, so no read in this workload is
served differently until the cache drops below a few MB.

Pre-window objects (the 33.2 MB preload region, versions created before the window) are **cold on
both sides**: neither wrote them in this run. They are the only SSD traffic below.

### 9.2 Results — same 24 000 checkpoints, same reads

| | native | distributed, no cache | distributed, 8 MiB | distributed, 32 MiB |
|---|---:|---:|---:|---:|
| SSD read bytes | **33.3 MB** | **33.3 MB** | **33.3 MB** | **33.3 MB** |
| wire bytes | 0 | 21.51 GB | **1.86 GB** | **0.84 GB** |
| reads needing a round trip | 0 | 4 395 759 (100 %) | **406 558 (9.2 %)** | **189 399 (4.3 %)** |
| served from coordinator RAM | — | 0 | 3 989 201 (90.7 %) | 4 206 360 (95.7 %) |
| 4 KiB page faults | 8 118 | 8 118 (owner) | 8 118 | 8 118 |

Per table (distributed, 8 MiB coordinator cache):

| table | reads | wire bytes | round trips | hit @8 MiB | hit @32 MiB |
|---|---:|---:|---:|---:|---:|
| `objects` | 2 998 711 | 1.86 GB | 406 558 | 86.4 % | 93.7 % |
| `effects` | 698 524 | 0 | 0 | **100 %** | 100 % |
| `transactions` | 698 524 | 0 | 0 | **100 %** | 100 % |
| pooled | 4 395 759 | 1.86 GB | 406 558 | 90.7 % | 95.7 % |

`effects` and `transactions` are 100 % because the executor reads the checkpoint's *own commit*,
which the coordinator published moments earlier — that is precisely what the publish-filled cache
exists for. `objects` misses are versions older than the cache window plus the cold preload region;
all of them except the preload pages are served by the owner's page cache, i.e. **0 SSD**.

### 9.3 What is distributed-specific

| | native | distributed | distributed-specific? |
|---|---|---|---|
| SSD read bytes | 33.3 MB | 33.3 MB | **no — identical** |
| page faults | 8 118 | 8 118 | no |
| write bytes | 8.00 GB | 8.16 GB | **yes, 158 MB / 1.9 %** (frame rounding; 60 MB is the 8 B epoch batch) |
| wire bytes | 0 | 1.86 GB @8 MiB (0.84 @32) | **yes** |
| network round trips | 0 | 0.41 M @8 MiB (0.19 @32) | **yes** |
| per-byte cost of a miss | page fault + whole-frame copy + CRC | DMA + block read, zero-copy | distributed **cheaper** per byte |

So on this workload native and distributed pay the **same SSD traffic**, and the difference is the
network, already reduced ~10× by the cache that ships. The earlier 4.83× (§3) was the uncached
distributed wire measured against native's *device* bytes — an apples-to-oranges pair, kept only as
the pessimistic bound.

### 9.4 Is a measured local A/B runnable, and what would it need

**Yes, as a smoke test, not as this 24 000-checkpoint result.** The pieces that exist:
`kv-research` already dispatches `workload.kind = "sui_mainnet_replay"` (`src/main.rs:132-151`), the
fixture at `experiments/sui-mainnet/fixture` carries 707 put members, 507 store reads and 116 overlay
demands, and `read_cache_bytes` is the A/B knob the campaign pins to 0
(`experiments/sui-checkpoint/stage3_specs.py:480`). Running it needs:

1. a release build of the workspace (the replay plus the native and tidehunter backends);
2. the fixture (already generated; `experiments/sui-mainnet/generate.py` can build more checkpoints
   from downloaded ones, which is what a multi-checkpoint fixture would need);
3. for the distributed leg, an `nvmet` target over a preallocated WAL file, the owner process and
   the coordinator config — the same local TCP/NVMe-oF loopback the campaign uses
   (`experiments/kv-comparison/fleet_tools.py:262-271`);
4. the read-evidence counters (`completed_read_bytes`, `completed_read_ops`) for wire-byte truth,
   which the campaign already records in `measurement-read-evidence.json`.

What it would **not** settle locally: on one host both legs share the same page cache and SSD, so the
SSD-equality result of §9.2 cannot be re-measured — only the wire bytes and round trips can, and the
shipped fixture is one checkpoint (507 reads), far too small to exercise an 8 MiB cache. The numbers
a local A/B should be checked against are the §9.2 row: **8 MiB → 90.7 % coordinator hit, 406 558
round trips, 1.86 GB wire** on the full 24 000-checkpoint stream.
