# Parallel-regime campaign: priced plan

Status 2026-12-13. Plan only. No resource was created. Read-only gcloud checks
ran (section 7). Code base: the fair campaign tree (`scratch/W4/fair-cloud`,
profile `next`). `fair_campaign.py` is owned by ReplaySizing and is not edited
by this plan.

## 1. Decision

Run three windows and measure the parallel regime as load curves. The
substrate is the **paper-benchmark client**, which already does fill-once and
`--reuse` reopen on both backends and was measured at 150 GB in W4-P (0 failed
cases). Window 3 is a **scale-up native window on one `z4m-highmem-48`**, as
the owner decided.

| # | Fleet | Hosts | Reservation | Cells | Modeled USD | Ceiling USD |
|---:|---|---:|---:|---:|---:|---:|
| R | distributed rehearsal: open/fill/reuse x3 + digest vs native (5M keys; not a 360 GB reopen) | 2 | 1 h | 0 | 2.7 | 8.07 |
| 1 | coordinator + 5 owners, -16 (plus 4 distributed replay cells) | 6 | 4 h | 27 | 75.0 | 96.7 |
| 2 | native, -16 | 1 | 4 h | 31 | 11.9 | 16.1 |
| 3 | native, -48 | 1 | 4 h | 23 | 31.0 | 48.3 |
| | **total** | | | **81** | **120.6** | **169.2** |

Modeled USD = (cell hours + fill hours + 20 s per cell + 190 s per dataset
group + 45 min fleet overhead) x hosts x USD 3.287109973 (at -48:
USD 9.861329919, section 7). The reserve with the measured per-window
surcharge (1.085 distributed, 1.00 native) is about **USD 125.7**, inside
the raised USD 400 stop (= the cap, section 9). All modeled figures carry
the 360 GB reopen inference of section 4 and are labelled [INFERENCE].

Launch order **R → W1 → W3 → W2**: the two-host rehearsal proves the
distributed paper path (open/fill/reuse x3 and the native-vs-distributed
digest) and mints the first receipt; a native fleet never starts before
a distributed window mints the image receipt, and W3 must launch while
the measured spend is low.

## 2. Scale points and memory

One -16 host: 16 vCPU, 122 GB nominal, `MemTotal` 125,178,592 kB = 119.4 GiB
(`RESULTS.md:262`). Usable page cache = 119.4 - 7.4 = 112 GiB.

One -48 host: 48 vCPU, 366 GB (374,784 MiB), 3 bundled local SSDs
(`gcloud compute machine-types describe`, section 7). `MemTotal` about
358 GiB; usable page cache = **350 GiB**. Its 3 local SSDs are 42,000 GiB
(3 x 14,000), enough for 360 GB.

| Item | Value | Rule or source |
|---|---|---|
| Dataset | **360 GB per value size** | 2.95 x 122 GB nominal; 3.0 x 120 GB usable |
| Data:one-host cache | 3.0 | paper 4.0 (1 TB / 256 GB); one step below, same class |
| 1 KiB entries / index | 360 M / 14.4 GB | 40 B per entry, paper §4.2 |
| Index:RAM at 1 KiB | 0.12 | paper 0.14, `gcp-campaign-w4-plan.md` §2.1 |
| 64 KiB entries / index | 5.49 M / 220 MB | index:RAM 0.0018 (paper 0.0024) |
| Native -16 page-cache cap | **112 GiB** | whole usable RAM; holds 0.31, so reads hit SSD |
| Coordinator cap | **112 GiB** | same role as native: index plus the coordinator read cache |
| Owner cap (each) | **80 GiB** | 5 owners hold 72 GB each = 360 GB; 86 GB cap leaves 14 GB for anonymous and flush |
| Native -48 page-cache cap | **350 GiB** | whole usable RAM; holds 360 GB = 335 GiB, so all values are resident |
| Owner value cache, 5 owners | 400 GiB aggregate | > 360 GB, so the combined page cache holds the dataset |

Equal per-role caps: -16 native and coordinator 112 GiB; every owner 80 GiB;
-48 native 350 GiB (its usable RAM). Resource ratios to label on every row:

| Row | vCPU | RAM | vs 6-host cluster | vs one -16 host |
|---|---:|---:|---|---|
| Native -16 | 16 | 122 GB | 0.17x | 1x |
| Distributed, 5 owners | 96 | 732 GB | 1x | 6x |
| Native -48 | 48 | 366 GB | **0.5x** | **3x** |

The distributed fleet has 4.6x the aggregate RAM of the -16 native (512 GiB
against 112 GiB). The -48 holds the whole dataset in RAM; the -16 does not.
Owner scaling (1 vs 5 owners) is **not measured in this campaign**; it comes
from campaign B: 2.2x reads and 1.8x puts at c16 (`GcpCampaignB-report.md`
§2), 2.13x get_many over 1/2/5 owners (`GAPS.md:474-481`), and no replay
dependence on the owner count (26,592 / 26,498 / 26,250, same table).

Dirty bytes stay at the fair default (`dirty_bytes` 2 GiB,
`dirty_background_bytes` 512 MiB, `fair_campaign.py:1291-1299`). Native 64 KiB
puts measured p99 10.7 ms (`scratch/CampaignB/w4-k-cells.md`, `put64k-c8`);
the plan reports p99 and does not change the flush setting.

No cooldown. The fill leaves the dataset in page cache. The -16 arm is a
larger-than-memory row; the -48 arm is an all-resident row. They are separate
labels, never mixed.

## 3. Callers, threads, in-flight check

* Closed loop, one outstanding call per caller: the paper client spawns one OS
  thread per caller (`stress.measure(mixed_threads, ...)`, `main.rs:520-530`).
  The knob is `--mixed-threads` = callers; reads, writes and the 50/50 mix are
  the same phase with `--read-percentage` 100, 0 and 50. Threads are the
  shards; there is no shard array.
* Check per cell with two columns, never by dropping a row:
  **engine_share** = `ops_per_second x mean DB-call latency / callers`
  (the part of one caller's closed loop the engine spent), and **client CPU
  utilisation** = client-host cores busy / vCPU, sampled during the
  measurement. A row is **client_bound** only when client CPU is >= 95%
  busy. `engine_share < 0.5` is labelled **client overhead dominates** (the
  client's key/value derivation and assert sit outside the engine timer),
  never dropped: the same client runs on both backends, so the comparison
  stays valid. p99 <= 10x p50 is still reported. At c256 the caller
  threads share 16 vCPU on the -16 fleets (48 on -48), so c256 on -16 is
  the point most likely to be client-bound.
* Points: **c1, 4, 16, 64, 256**. c36 and c128 are trimmed; each costs
  6 x ~250 s = 0.4 host-h = USD 1.4 on the six-host fleet. Add-back for both,
  1 KiB read only: USD 3.4. The c16/c64 pair brackets the campaign-B knee
  (2.2x reads at c16, `GcpCampaignB-report.md` §2).
* A c1 row exists in every new setup: every fleet and both value sizes.

## 4. Cells and measured cell time

One process per workload; one fill per (backend, value size). Puts overwrite
existing keys (`--overwrite-ratio 1.0`, `configs.rs:227-231`); a put-new arm
would grow the dataset past the scale point, and the W4-K put-new rows already
cover 1 KiB and 64 B. Cell order: all reads first (repetitions adjacent),
then mix50, then puts, lowest caller count first in each group. Every
`--reuse` cell records its reopen span; the reopen is outside the measured
interval. A reopen above 200 s stops the remaining write cells of that
(backend, size) group only (reads already ran); it never fails the window,
and the skipped cells are report rows with a reason.

Measured per-workload spans, W4-P checkpoints (`paper_result.json`):

| Case | Workloads | Phase span at 180 s measured | Overhead |
|---|---:|---|---:|
| native 1 KiB (seal bf4e4f8b) | 13 | 300.1 s read; mean 408 s | **120.1 s** |
| distributed 1 KiB (seal 73219897) | 15 | 279.5-282.6 s read | **~101 s** |
| native 64 B (same seal) | 13 | 505-550 s | 325-370 s (7.7x index) |

The overhead is reopen plus process start plus the 30 s gap. It scales
sublinearly with the index: 100 s for 5.9 GB (150 GB at 1 KiB) and 325 s for
62 GB (150 GB at 64 B), exponent about 0.6. At 14.4 GB (360 GB at 1 KiB) that
gives **166 s distributed / 199 s native** [INFERENCE]. This is one
extrapolation from two sizes with different WAL-tail and map-cache behaviour,
not a measurement. The linear bound is 240 s / 288 s. The **360 GB reopen is
still unmeasured**: the cheap two-host rehearsal fills about 5M keys and
proves open/fill/reuse/close and the digest only, never the 360 GB reopen.
The go/no-go is window 1's own first per-cell reopen record at 360 GB;
window 1 reserves 4.5 h if it exceeds 200 s. Measuring the 360 GB reopen
would need a 360 GB fill, which no cheap window can do.

| Cell kind | Modeled (60 s measured) | Linear bound |
|---|---:|---:|
| Distributed read | 246 s | 320 s |
| Distributed write or mix | 306 s | 380 s |
| Native read (-16 and -48) | 279 s | 348 s |
| Native write or mix (-16 and -48) | 339 s | 408 s |
| Distributed replay | 280 s | 280 s |
| Native replay | 200 s | 200 s |
| Case overhead per (backend, size) | 190 s | 190 s |

The write/mix delta is a bound on the WAL-tail replay: W4-P's worst mix phase
was 650 s against 280 s, because the 1 GiB snapshot cadence left a tail. This
campaign keeps the 128 GiB cadence; neither engine exposes a one-shot
snapshot to the client, so the fill and the write cells end with a WAL tail
of up to about 79 GiB at 360 GB. The +60 s row is only the write-cell tail;
the per-cell reopen measurement (H3) is the real go/no-go.

The -48 arm uses the -16 cell times as a **bound, not a prediction**: the
reopen is index-bound and the index is identical (14.4 GB), but 3x cores and
fully resident data may make both the reopen and the phases faster. The
rehearsal measures the -48 reopen and the -48 read phase separately; the plan
credits neither, so W3 is priced high.

### 4.1 Window 1: coordinator + 5 owners, 6 hosts, 23 cells

| Size | Workload | Callers | Cells |
|---|---|---|---|
| 1 KiB | read | 1, 4, 16, 64, 256 | 5 |
| 1 KiB | put overwrite | 1, 16, 64 | 3 |
| 1 KiB | mix50 | 1, 16, 64 | 3 |
| 1 KiB | read, repetitions 2 and 3 | 16, 64 | 4 |
| 64 KiB | read | 1, 16, 64 | 3 |
| 64 KiB | put | 1, 64 | 2 |
| 64 KiB | mix50 | 1, 16 | 2 |

### 4.2 Window 2: native, one -16 host, 31 cells

The 22 shapes of window 1 (same callers, same mixes, same time bounds) plus the
8 replay cells of section 6. This is the one-host reference for the
distributed arm.

### 4.3 Window 3: native, one -48 host, 22 cells

The same 22 shapes as window 2, no replay. Replay cells are dropped: the
replay driver is cadence-bound (0.91 in flight at native c8, `GAPS.md:389-405`),
so 48 vCPU does not change the measured replay rate, and the replay comparison
is already the -16 native arm against the distributed evidence of section 6.

Labels for this window: 48 vCPU and 366 GB = 0.5x the cluster's cores and RAM,
3x one -16 host, dataset fully resident. Its fill uses the native rates of
section 5; the -48 may be faster and the plan does not credit it.

## 5. Fill time from measured rates

One fill per (window, value size). The dataset does not persist across windows
(local SSD is deleted with the fleet), so each window pays its own fill.

| Fleet | Fill | Measured rate | Source | Time |
|---|---|---|---:|---:|
| 5 owners | 1 KiB, 360 M keys | 118,855 puts/s | paper fill, `GcpCampaignB-report.md` §4 | **3,029 s (50.5 min)** |
| 5 owners | 1 KiB at 36 callers | 209,000 puts/s | rehearsal fill, same report §4 | 1,722 s (28.7 min) |
| 5 owners | 64 KiB, 5.49 M keys | 38,143 puts/s | `w4-k-cells.md` put64k-c8 | 144 s |
| native -16 | 1 KiB | 739,922 puts/s | `GcpCampaignB-report.md` §4 | 487 s |
| native -16 | 64 KiB | 19,135 puts/s | `w4-k-cells.md` | 287 s |
| native -48 | 1 KiB | 739,922 puts/s (bound) | same, not credited for 3x cores | 487 s |
| native -48 | 64 KiB | 19,135 puts/s (bound) | same | 287 s |

The measured paper fills at 150 GB are 195.1 s native (1 KiB) and 1,181.0 s
native (64 B), `paper_result.json`; 360 GB is 2.4x those numbers, consistent
with the table. The fill runs at the measured 12 write threads
(`--write-threads 12`); the 36-caller figure needs a rehearsal, so 50.5 min is
the planning bound and 28.7 min the expectation.

Window 1 spends 56 min on fills and 2.6 h on cells, inside 4 h.

## 6. Sui replay sizing

Trace: one checkpoint, sequence 345683547, 3 databases, 707 batch members,
507 store gets, 3 preload rows (`experiments/sui-mainnet/fixture/manifest.json`).
One repetition costs **710 keys, 1,217 operations and 730,413 B** of key and
value payload (ReplaySizing, PR #341 `fix/replay-sizing`, from the packaged
manifest and window 2 of outR1b).

Finite keys are never reused: the repeat index is part of the key domain
(`manifest.json` `repetition`), and the runner fails the cell rather than wrap
(`replay measurement shorter than required minimum; finite keys are not
reused`, `CAMPAIGN-LOG.md:857-885`, `CAMPAIGN-LOG.md:1733-1760`). Sizing is a
repetition count, not a loop.

Count rule: the count is fixed by the admission ceiling, not by the caller
count. Per repetition the trace costs 1,217 operations, so
`8,000,000 / 1,217 = 6,573` repetitions is the hard maximum at any caller
count; by keys the bound is 11,267, and `max_bytes` 16 GiB never binds (about
23,500 repetitions). The shipped count is **6,144** per cell (1.5x of 4,096):
4,362,240 keys, 7,478,848 operations, 4.49 GB. A higher caller count shortens
the wall clock of the same work; it does not change the count.

Gate rule: two numbers. A cell must satisfy
`measurement_elapsed_seconds >= 2 x gate`, and the gate is at most half the
measurement. After PR #341 the profile gate is **10 s distributed and 2 s
native**; the 60 s `replay_seconds` value is not the cloud replay gate.
Measured anchors at 4,096 repetitions: 14.531 s distributed depth 4 with 8
callers, 36.5 s distributed depth 1 with 8 callers, 11.259 s native depth 1
with 8 callers (2.7489 ms per repetition). At 6,144 repetitions that is
21.8 s distributed k4-c8 against a 20 s bound, and 16.9 s native against a
4 s bound. For callers above 8 the same count is kept and the profile sets the
gate to at most half the measured elapsed of that shape; the receipt must show
both numbers. No key or byte limit changes.

Replay cells: depth k4 and k16, callers c8, 16, 32, 64, native on window 2
(8 cells) and the distributed arm k4/k16 at c8/c64 on window 1 (4 cells).
The owner's USD 400 stop carries both arms. The distributed Sui evidence
still cites the campaign-B k1-c8 cell (56,405 ops/s, 2.10 in flight,
`GAPS.md:389-405`). In-flight is reported, not forced.

## 7. Framings and the -48 checks

* **Scale-out.** Native 1 host (-16) against coordinator + 5 owners (6 hosts),
  same host type. Columns: throughput, per host, per USD
  (throughput x 3600 / (hosts x host rate)). Distributed must deliver 6x native
  to win per dollar.
* **Scale-up, equal resources.** Native on one -48 host: 0.5x the cluster's
  96 vCPU / 732 GB, 3x one -16 host, all 360 GB resident. This replaces the
  equal-total-resources framing of the earlier draft.
* Read-only checks, 2026-12-13:

```
gcloud compute machine-types describe z4m-highmem-48 --zone=us-central1-a
  48 vCPU, 374,784 MiB, bundledLocalSsds NVMe partitionCount 3
  "Storage Optimized VM: 48 vCPUs, 366 GB RAM, 3 Local SSDs"
gcloud compute machine-types list --filter='zone:us-central1-a AND name~z4m'
  -16 122 GB/16, -32 244 GB/32, -48 366 GB/48, -192 1488 GB/192
gcloud compute regions describe us-central1
  CPUS 5000 (usage 4), INSTANCES 24000, LOCAL_SSD effectively unlimited
```

Price: the campaign's own table prices -16 at 3,287,109,973 nanodollars per
host-hour and -32 at exactly 2x (`gcp_campaign.py:107`). The same rule gives
**-48 = 9,861,329,919 nanodollars/h (USD 9.861329919) [INFERENCE, linear in
vCPU]**; only the -32 = 2x step is read from the table. The table has no -48
entry and `budget.json` `fair.nanodollars_per_host_hour` is a single rate; both
must gain the -48 rate or the route under-prices the window 3x.
Local SSD: 3 devices x 14,000 GiB = 42,000 GiB, enough for 360 GB.
Image and placement: the boot image is machine-independent; the compact
placement policy (`maxDistance 1`) is zone-level and machine-independent
(`gcp_campaign.py:605-618`). The qualification pair protocol checks the
instance machine type against `LOCAL_SSD_COUNTS` and runs on the fleet's own
machine type (`gcp_qualify_bootstrap.py:177,571`), so window 3 runs its own
first-two-host qualification on -48. Verify that the image receipt binding is
machine-independent; if not, window 3 mints its own receipt (USD 0.85-1).
Decision: run it. It is the only equal-resource framing the budget can reach.

## 8. Repetitions and crossover rule

One repetition per point. Three repetitions at **pre-declared** crossover
shapes, not after a first pass:

| Shape | Why pre-declared |
|---|---|
| read 1 KiB, c16 | campaign B measured distributed/native 0.94x at 32-thread paper rows and 2.2x owner scaling at c16 |
| read 1 KiB, c64 | the high-caller knee of the 1 KiB curve; the Sui-relevant size |
| 64 KiB read c16 | the size where owner page caches change the ratio (2x on 64 KiB puts, `w4-k-cells.md`) |

The first two shapes carry repetitions 2 and 3 in windows 1, 2 and 3 (4 extra
cells per window, 12 total). The 64 KiB shape runs once at c16, and its
ordinary points c1, c64 and c256 stay: the owner kept every rank. A pre-declared rule keeps every window closed: no launch depends
on the first pass's numbers. The three-repetition cells are adjacent processes
with the same `--reuse` path, so the spread is reopen noise plus engine noise;
the report separates them.

## 9. Budget, gates, drop order

Owner decision: the fair stop is **USD 400**, equal to the cap; every drop
rank is kept (`PARALLEL_DROPPED_RANKS = ()`), including the 64 KiB c256
read, the 64 KiB mix50 at c1 and the 1 KiB repetitions, and the distributed
replay arm (4 cells) is added back. The reviewed `budget.json` states
`fair.spent_usd` = 158.65; the operator passes the measured spend to
`plan('parallel', spent_cents=...)`, and every gate uses it. Modeled
**USD 120.6** [INFERENCE]; 81 cells in 20 harness cases.

At the requested measured spend of **USD 276** the gates are:

| Step | Fleet | Reservation | Ceiling | Spend before | Gate | Spend after |
|---|---:|---:|---:|---:|---:|---:|
| R | 2 hosts | 1 h | 8.07 | 276.0 | 284.1 | 278.7 |
| 1 | 6 hosts | 4 h | 96.7 | 278.7 | 375.4 | 353.8 |
| 3 | 1 host -48 | 4 h | 48.3 | 353.8 | **402.1** | 384.7 |
| 2 | 1 host -16 | 4 h | 16.1 | 384.7 | **400.8** | 396.7 |

**USD 276 does not fit**: window 3 refuses the spend at 402.1, 2.1 over the
stop, and window 2 would also cross. The last spend that fits is **USD
273.91**, where window 3's gate is exactly 400.0. The fitting spend by drop
set is: all ranks **273.91** (81 cells), rank 1 **275.37** (78), ranks 1+2
**277.16** (75), ranks 1+2+3 **282.99** (63).

| Rank | Drop | Saving USD | Cost to the result |
|---:|---|---:|---|
| 1 | 64 KiB c256 read in all three windows | 2.4 | curve stops at c64 for 64 KiB |
| 2 | 64 KiB mix50 at c1 in all three windows | 2.9 | Mix starts at c16 for 64 KiB |
| 3 | Repetitions 2-3 (1 KiB read c16/c64) | 9.45 | One run per point; spread unmeasured |
| 4 | Window 3 entirely | 29.8 | No scale-up framing; section 7 becomes a check only |

At emission the operator sets `--parallel-dropped-ranks` from the measured
spend: none at or below **273.91**; rank 1 at or below **275.37**; ranks 1,2
at or below **277.16**; ranks 1,2,3 above that. The owner's configuration
keeps all ranks when the spend allows it. At the budget.json spend of 158.65 all gates
fit with wide margin. If the rehearsal reopen exceeds 200 s, window 1 reserves
4.5 h: its ceiling becomes 108.8, its gate at 276 rises to 387.5, and window
3's gate is unchanged (still 402.1). Reserving window 3 at 3 h would need a
2.77 h model that only a faster -48 reopen can justify; the plan does not
count on it.

## 10. Harness and profile code needed

| # | Item | Files | Verification |
|---:|---|---|---|
| H1 | Paper client on the cloud: second cargo build, stage `runtime/bin/paper-benchmark`, selection plus runner module, dispatch, `REVIEWED_SPECS`; `transport` in `prepare_tide` options | `cloud_package.build`, `cloud_controller.py`, `cloud_campaign.py`, `manual_campaign.py` | dry run; open/fill/close rehearsal |
| H2 | Fill and reuse binding: one case per (backend, size); fill `--write-threads 12`; each workload `--reuse`, `--snapshot-written-bytes 137438953472` (128 GiB, the W4-P proven value: a 1 GiB cadence is about 360 snapshots of a 14.4 GB index and the measured 1.7 h stall), `--mixed-threads` = callers, `--read-percentage` 100/50/0, `--overwrite-ratio 1.0` for write arms, `--mixed-duration-secs 60`, a 30 s process gap between workloads (the client's pause flag delays inside one process) | campaign runner | 3 open/close cycles; fill receipt; per-cell reopen |
| H3 | Reopen evidence and go/no-go: window 1's first per-cell reopen at 360 GB; the two-host rehearsal proves the lifecycle and digest only (5M keys, not 360 GB); per-workload open span; **mean latency**, engine share and client CPU in the phase record | runner, report | reopen <= 200 s stops the remaining write cells of that (backend, size) group; window 1 reserves 4.5 h if its reopen exceeds 200 s |
| H4 | Fill-rate trace checkpointed every 60 s (the W4-P 128 B gap) | controller telemetry | fill artifact in the rehearsal |
| H5 | Replay sizing: 6,144 repetitions at every caller count, gate 10 s / 2 s, gate lowered to half the measured elapsed for c16-c64 | `fair_campaign.py` (ReplaySizing, PR #341) | receipt shows `elapsed >= 2 x gate` |
| H6 | **Second machine type in one campaign**: `LOCAL_SSD_COUNTS['z4m-highmem-48'] = 3` (`gcp_runtime.py:23`); machine admission set `{16,32,48}` (`gcp_campaign.py:79`); rate table entry 3x (`gcp_campaign.py:107`); `budget.json` `fair.nanodollars_per_host_hour` per machine; `gcp_campaign.py:861-862` host count parameterized (today hard-coded 6); fleet machine per fleet in `fair_campaign` (`FLEET_MACHINE` is one constant); host_setup cap 350 GiB for the -48 window | the five files named | dry run prices 6/1/1 hosts at 3.287/3.287/9.861 |
| H7 | Window specs: three fleets with 4/4/4 h reservations and the caps of section 2; selections in `REVIEWED_SPECS` | `fair_campaign.py`, `manual_campaign.py` | `plan("parallel")` returns the ceilings of section 1 |
| H8 | Report columns: throughput, per host, per USD, engine share, client CPU utilisation, verdict, reopen time, fill rate, owner diskstats hit ratio | analysis | rehearsal report |
| H9 | kv-research alternative: writable prepared dataset, per-cell reopen binding, no preload rows | `cloud_controller.py`, `fair_campaign.py` | **not in the baseline**: USD 17.8 more plus new code, and the sealed-route reopen model charges 3,897 s per cell at 360 M keys |

## 11. Risks

| # | Risk | Effect | Mitigation |
|---:|---|---|---|
| 1 | Reopen at 360 GB is unmeasured: 166 s estimate, 240 s linear bound | the bound adds USD 21 | H3 go/no-go before window 1; reserve 4.5 h if > 200 s; rank 3 |
| 2 | 1 KiB distributed fill is 28.7-50.5 min | 0.9 h of the 4 h window; USD 16.4 | planning bound 50.5 min; if rate < 90k/s, drop c256 and 64 KiB put |
| 3 | Data does not persist between windows | each window refills (56 / 13 / 13 min) | accepted; the fill is priced (USD 26.1) |
| 4 | WAL tail after a write phase: the 128 GiB cadence leaves about 85 GB of fill tail at 360 GB, and the native rehearsal measured the WAL-tail replay at about 1.0-1.4 s per GB (reopens 1.6 -> 3.2 -> 5.7 s over three 3 s mix50 cycles). A 60 s 1 KiB write cell adds about 30 GB [INFERENCE: scales the cached rehearsal rate, not a 360 GB measurement], so the cumulative reopen of the 1 KiB group could reach 250-370 s | a cell after a put pays the reopen; the tightest go/no-go is the group | no engine snapshot trigger; the 200 s bound stops the remaining write cells of that (backend, size) group only, and the skipped cells are reported. The 5.7 s rehearsal cannot size the 200 s bound; the 360 GB reopen is the go/no-go |
| 5 | -48 price is a 3x linear estimate | the route under-prices the window if the table is not extended | H6 adds the rate; the dry run must quote 9.861/h |
| 6 | -48 receipt and qualification are unproven | window 3 refuses or mints its own receipt | H6 verifies the receipt binding; USD 1 spare |
| 7 | Gate margin is 3.8 USD on window 2 | a costlier window 3 blocks window 2 | order W3 before W2; rank 2 (2.75) restores margin |
| 8 | c256 thread count on a 16 vCPU host | client CPU >= 95% busy makes the row client_bound; engine_share < 0.5 is labelled client overhead dominates and kept | check in section 3; -48 has 48 vCPU for the same point |
| 9 | Replay at 4,096 repetitions beats its gate | the cell fails before measurement | 6,144 per PR #341; gate = min(profile gate, elapsed/2) |
| 10 | Owner 80 GiB page cache + anonymous in 119.4 GiB | hugepage read-back fails | fall back to 72 GiB (>= 67 GiB per owner) |

## 12. Verification done offline

* Machine -48: `gcloud compute machine-types describe z4m-highmem-48
  --zone=us-central1-a` (2026-12-13): 48 vCPU, 374,784 MiB, 3 bundled NVMe
  local SSDs, "366 GB RAM, 3 Local SSDs"; list shows -16/-32/-48/-192 and the
  region quota CPUS 5000.
* Price: `gcp_campaign.py:107` (`{'z4m-highmem-16': 3287109973,
  'z4m-highmem-32': 6574219945}`) and `budget.json`
  `fair.nanodollars_per_host_hour`; the -48 rate is 3x by the table's rule.
* Local SSD counts: `gcp_runtime.py:23` `LOCAL_SSD_COUNTS` has -16:1 and -32:2
  only; -48 needs 3. Lease maths (`gcp_lease.py:90-91`) already yields 3 SSDs
  and 42,000 GiB from `cpus // 16`.
* Measured per-workload spans and fills: `paper_result.json` in
  `~/th/seal/seal-bf4e4f8b/launch-b-w4-paper-native-A` (native 1 KiB and 64 B)
  and `~/th/seal/seal-73219897/launch-b-w4-paper-dist-K1` (distributed 1 KiB):
  13 workloads, read span 300.1 s native / 279.5-282.6 s distributed at 180 s
  measured; fill 195.1 s at 1 KiB and 1,181.0 s at 64 B for 150 GB.
* Paper client knobs: `configs.rs:158-163` (`mixed_threads`, `write_threads`),
  `configs.rs:227-231` (`overwrite_ratio`), `configs.rs:589` (snapshot
  cadence), `main.rs:459-530` (write phase skipped under `reuse`).
* Replay numbers: ReplaySizing on PR #341 (`fix/replay-sizing`), 710 keys /
  1,217 operations / 730,413 B per repetition; anchors 14.531 / 36.5 / 11.259 s
  at 4,096 repetitions.
* No code ran, no fleet exists, no GO was emitted. H1-H9 are work items, not
  changes made by this plan.
