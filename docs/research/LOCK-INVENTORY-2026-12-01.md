# Lock inventory of the distributed hot paths (2026-12-01)

Status: **measured (LOCAL, 2026-12-02)**. Source: lock-profile run
`scratch/Wave3/gate/lockprof/` (report `lockprof/lockprof.md`, data `lockprof/lockprof.json`),
binary `arm-lockprof-lab` (integration snapshot `364c29e7`, sha256 `f0da9500…`), laptop,
5 owners on nvmet loopback, single arm, 22 cells x 2 repetitions, all passed. Values below
are the median of the two repetitions unless the row names one cell. LOCAL numbers rank the
locks; they are not fleet numbers.

**Metric used for decisions: wait ns per operation** (total wait on the lock / operations),
compared with the mean operation latency (mean in-flight / rate). Hold share (corrected
report: hold sum estimated as mean sampled hold x acquisitions, divided by the window and by
the instance count where it is known) confirms the ranking: point reads c16 1 KiB lane driver
47 % and flight registry 34 % of each instance's window; c36 flight registry 70 %, lane driver
60 %. The Sui write gate is held (shared) for 97-99 % of the write window with no waiter.
Hold times in the table are means per sampled acquisition.

Scope: every lock, condvar, park point and single-thread stage on the distributed
TideHunter hot paths (`put`, `put_batch`, `get`, `get_many`, `exists`, iterator), plus the
native single-host locks those paths pass through. Line anchors refer to `tidehunter/src/`
at the integration tree of 2026-12-01. Full audit in the appendix.

**Origin labels.** Every row states where the lock comes from:

- **DIST** — added by distributed TideHunter. The lock is in `tidehunter/src/distributed/`
  and single-host TideHunter does not take it. Fix it when it is a bottleneck.
- **NATIVE** — a single-host TideHunter lock (outside `tidehunter/src/distributed/`).
  Distributed code also takes it. Parity rule: measure it, do not fix it for distributed
  alone.

## How to decide

- A lock is a **bottleneck** when, at 16 or 36 callers, its wait time per operation is a
  measurable share (more than about 5 %) of the mean operation latency.
- **Keep** a lock when it is cold, control-only, already sharded and uncontended, or a
  parity lock that native has too (per-cell index locks).
- **Fix** following the design order: share nothing > actor with a bounded channel >
  lock-free > sharded locks > single lock.
- Report each decision with the cell ids and counters that support it.

## Decision table

| # | Path | Lock / serial point (file:line) | Origin | Counter (LockMetrics) | Measured | Decision | Planned fix / owner |
|---|---|---|---|---|---|---|---|
| 1 | write | publisher `Mutex<PublisherState>` (`write_core/core.rs:226`) | **DIST** | `publisher_publication_*` (existing) | 2 Dec LOCAL write-c16-64: hold 5.6 µs, wait 10.7 µs per acquisition, 48.8 % contended; publisher wait 16.4 µs per put = 10 % of the 157.7 µs mean put latency (c36: 35.3 µs per put, 11 %) | **remove** | publication actor (Option C S1, OptC1) |
| 2 | write | `floor_changed` condvar visibility wait (`core.rs:578-660`) | **DIST** | `wait_readable_*`, `publisher_other_*` (existing) | 2 Dec LOCAL: `wait_readable` 48.3 µs per put at write-c16-64 (31 % of latency), 121.3 µs at c36 | **remove** | atomic floor (F1b, merged) + eventcount (OptC1); the remaining wait is the frame cycle (row 3) |
| 3 | write | one owner worker cycle: submit → harvest → publish → submit (`worker.rs`) | **DIST** | frame rate, `max_leased_in_flight` | 30 Nov: 78.3 µs/frame, 1.4 frames in flight per owner | **fix** | F1a (merged), Option C S2-S6 |
| 4 | read | lane `driver: Mutex<ReactorLane>`, held across `io_uring_enter` (`remote_db/pending_read.rs:1312`; `live_inline.rs:215/465/592`) | **DIST** | `lock_lane_driver_*` | read-c16-1024: 3.75 acq/op, 10.2 % contended, 20.4 µs wait per contended acquisition, mean hold 5.4 µs; **7.7 µs per op = 12 % of latency** (c16, all sizes 11-12 %); c36 17.0 µs per op = 11 %; 0 at c1 | **fix (bottleneck #2 on reads)** | no syscall under the lock: SQ push and CQ drain under the lock, `io_uring_enter` outside it |
| 5 | read | per-owner `flights: Mutex<FlightRegistry>` (`pending_read.rs:859`; `live_inline.rs:76/330`; lane route `pending_read.rs:2634` held across inbox `try_send`) | **DIST** | `lock_flight_registry_*` | read-c16-1024: 2.0 acq/op, 21.8 % contended, 33.1 µs wait per contended acquisition, mean hold 3.7 µs; **14.4 µs per op = 22 % of latency** (c16, all sizes 17-23 %); **c36: 78 µs per op = 50 %** (37.4 % contended, 101 µs per contended wait); getmany32: 77 µs per call = 8 %; 0 at c1 | **fix (bottleneck #1 on reads)** | position-hash stripes for the coalescing index, atomic slot credit, nothing held across `try_send` |
| 6 | read | `InlineFlight.signal` mutex + condvar (`tcp/live_read/inline.rs:456-457`, `wait_until_from:547`) | **DIST** | `lock_inline_signal_*` | read-c16-1024: 1.55 acq/op, 0.0 % contended, hold 0.6 µs; wait ≤ 1.5 ns per op | **keep** | — |
| 7 | read+write | index row shards `ShardedMutex<Row>` (`large_table.rs:166`; read `get_checkpoint:868`); distributed publish takes it from `distributed/hybrid/table.rs:1141` | **NATIVE** (single-host per-cell row locks) | `lock_index_row_*`, `large_table_contention` | reads c16: 1.0 acq/op, 1.3 % contended, ≤ 0.1 µs per op (≤ 0.1 %); writes c16-64: 2.0 acq/op, 1.0 % contended; getmany32: 12.6 µs per call = 1 % | **keep** (parity) | — |
| 8 | read | `BatchSignal.wait_lock` / `FlightSignal.wait_lock` (`pending_read.rs:717/733`) | **DIST** | `lock_batch_signal_*`, `lock_flight_signal_*` | getmany32-c16-1024: batch_signal 14.1 acq/call, 3.3 % contended, 119 µs per contended wait, **55 µs per call = 6 % of latency**; flight_signal 0 % contended, 16-39 ns per call; point reads: 0 | batch_signal: **fix (get_many only)**; flight_signal: **keep** | batch readiness through the existing atomic `flight_ready` array plus a per-batch park word; lower priority than rows 4-5 |
| 9 | read | `lane.client: Mutex<Client>` per lane turn (`pending_read.rs:1309`; `live_lane.rs:377-425`) | **DIST** | `lock_lane_client_*` | getmany32: 7.1 acq/call, 0.0 % contended (mean hold 35 µs, one lane thread per lane); point reads: 0 wait | **keep** | — |
| 10 | write | `Sequencer Slot.data` / `Admission.budget` / `stats` / `OwnerQueue.order` (`write_core/sequencer.rs:58`, `remote_db/concurrent.rs:90`, `write_core/core.rs:234`, `write_core/owner_queue.rs:33`) | **DIST** | `lock_sequencer_slot_*`, `lock_admission_*`, `lock_owner_queue_*` | write-c16-64: sequencer_slot 10 acq/put, 8.9 % contended, 3.4 µs per put (2 %); owner_queue 3.7 acq/put, 3.5 % contended, 0.4 µs (0.3 %); admission 3.7 acq/put, 4.6 % contended, 0.3 µs (0.2 %); mixed-c16: sequencer_slot 3.9 µs per op (3 %); stats: removed, not measured | stats: **remove** (atomics); sequencer_slot, admission, owner_queue: **keep** (re-measure after Option C raises the put rate) | stats atomics (OptC1) |
| 11 | read+write | Sui `writes: RwLock<()>` (`distributed/sui.rs:499`) | **DIST** (Sui adapter of the distributed backend) | `lock_sui_write_gate_*` | writes: 1 shared acq/put held for the whole remote commit (160-200 µs), 0 % contended, 0 wait (no exclusive holder in these cells) | **keep** | re-check when flush/evict (exclusive) runs during load (Sui TPS runs) |
| 12 | read | `inline_wakers[slot]`, `lanes: RwLock<Vec<Lane>>` (`pending_read.rs:852/1672`), coordinator `ReadCache` shard (`remote_db/read_cache.rs:907`), decode pool (`hybrid/decode_pool.rs:322`) | **DIST** | `lock_inline_waker_*`, `lock_lanes_*`, `ShardLockStats`, `decode_pool_queue_wait_ns` | read-c16-1024: inline_waker 2 acq/op, 0 % contended, hold 66 ns; lanes 2 acq/op, 0 % contended, hold 168 ns; decode pool queue wait 0; read cache disabled (0 acq) | **keep** | — |
| — | write | leased writer park, one frame in flight per owner (`tcp/live_client.rs:128-146`) | **DIST** | `leased_worker_wait_*` (existing) | 30 Nov: 14.1 % of parks hit the 1 ms clamp (64 KiB) | **fix** | Option C (multiple frames in flight) |
| — | cold | `Client` mutex, `PartitionLog.state`/`persistence` (`storage.rs`), `Frontier` (`durability/frontier.rs`), nvmeof pool/registry, `owner_events`, `CutLatches` (`hybrid/loader.rs`) | **DIST** | none | cold/control-only | **keep** | — |

### Result summary (LOCAL)

| Rank | Lock | Origin | Wait per op, share of latency | Decision |
|---|---|---|---|---|
| 1 | flight registry (row 5) | DIST | 22 % at 16 callers, 50 % at 36 callers (point reads) | fix |
| 2 | lane driver (row 4) | DIST | 11-12 % (point reads, 16 and 36 callers) | fix |
| 3 | publisher mutex (row 1) | DIST | 10-11 % (puts) | remove (OptC1) |
| 4 | batch signal (row 8) | DIST | 6 % (`get_many` only) | fix, after rows 4-5 |
| 5 | sequencer slot (row 10) | DIST | 2-3 % (puts, mixed) | keep, re-measure after Option C |
| — | all others | DIST / NATIVE | ≤ 1 % | keep |

At one caller every lock wait is 0: single-caller latency (13.5-30 µs) is not lock-bound.

## Native single-host locks (reference)

Locks that single-host TideHunter takes on its own hot paths. They are the baseline for
the parity rule: distributed code must not be blamed for, or fixed against, these.

| Lock (file:line) | Origin | Native role | Taken by distributed hot paths? | Counter |
|---|---|---|---|---|
| `rows: ShardedMutex<Row>` (`large_table.rs:166`) | **NATIVE** | per-cell index row; one lock per key read and per mutation | yes (row 7: hybrid index reads and publish inserts) | `lock_index_row_*`, `large_table_contention` |
| `cell_index: RwLock<BTreeSet<..>>` (`large_table.rs:174`) | **NATIVE** | cell enumeration for prefix keyspaces; write lock taken inside the row lock | only for those keyspace types | none |
| `PositionCache` shards `RwLock<Shard>` + fill `Mutex<FillState>` (`position_cache.rs:114/149`) | **NATIVE** | decompressed-batch cache and index blob cache | only when `index_blob_cache_bytes` is set: the hybrid loader uses the native `IndexBlobCache` (`distributed/hybrid/config.rs:26-28`); disabled in the campaigns; the remote value path uses the distributed `ReadCache` (row 12) | native prom metrics |
| `IndexBlobCache.retired: Mutex<RetiredPositions>` (`index_blob_cache.rs:116`) | **NATIVE** | retired blob offsets during index swaps | same condition as the line above | `index_blob_cache_contention` |
| WAL tracker per-allocation guard `Arc<Mutex<()>>` (`wal/tracker.rs:168`) | **NATIVE** | held from WAL allocation until the index insert; tracker thread blocks on it | the distributed build adds `allocated_external` (`wal/tracker.rs:264`, called from `wal/mod.rs:180`), which releases through a channel instead of this mutex | none |
| `control_region_store: Mutex` (`db.rs:78`) | **NATIVE** | control region snapshots | cold | none |

Lock order to preserve until sections are split: `driver` before `client`
(`pending_read.rs:1416-1419`); read admission `registry` then `lanes.read`; write
publication `publisher` then hybrid row shard.

## Appendix: full audit (LockAudit, 2026-12-01)


**Scope.** Locks and serialising single-thread stages on the distributed TideHunter hot paths (`put`, `put_batch`, `get`, `get_many`, `exists`, iterator) that the single-host engine does not have, plus the native-parity stages those operations pass through. Read-only: no repository file was written, no build/test/bench run. All line anchors are `scratch/Wave3/wt/tidehunter/src/…`.

**Evidence base.** `local://WriteCaveats.md` §F1/F1d (per-frame counter deltas from `receipt.json` window blocks of `final-2026-11-30e/five-owner-driver`), `local://ReadCaveats.md` §2/§4/§5 (raw `samples.csv` + `measurement-read-evidence.json`), `local://Big64.md`, `checkpoint-work/cluster-campaign-2026-11-25/results/ANALYSIS-2026-11-30.md` §7.1, `tidehunter-sharded-wal/docs/research/supervisor-brief-v4/data/new-campaign-cells.json`, and `local://PubActor.md` §11 for the already-designed write items.

**One structural caveat up front.** The read path has *no exported lock counters*. `live_inline_reap_contentions`, `admission_parks/wakes`, `decode_pool_queue_wait_ns` exist in `ReadDiagnostics` but are absent from every exported surface (ANALYSIS §7.1; the collector exports only `read_profile_live_inline*` and `lane_inflight_*`). The write path has three (`publisher_*_wait_ns`, `_hold_ns`, `_contended`). Therefore read-path rows below say "not instrumented" unless a non-lock proxy exists; their ranking is by hold-span × acquisitions/op × whether the section spans a syscall, and is labelled `[INFERENCE]`.

---

### 0. Ranked summary (overall expected impact)

| # | Path | Point | Why it ranks here | Measured? |
|---|---|---|---|---|
| 1 | write | `publisher: Mutex<PublisherState>` + `floor_changed` (`write_core/core.rs:226-227`) | 42 % of the 64 B window held, 7.78 µs wait, 47 % contended; every put also takes it to test visibility | **Yes** |
| 2 | read | lane `driver: Mutex<ReactorLane>` (`pending_read.rs:1312`) | every inline read takes it 2-3+ times; the leader holds it **across `io_uring_enter`** (submit 3.7-4.0 µs, reap 6.8-7.1 µs at 17 blocks); all reads of one lane serialise | no (hold spans a measured syscall) |
| 3 | read | per-owner `flights: Mutex<FlightRegistry>` (`pending_read.rs:859`) | 1-2 acquisitions per read, held across hash + slot scan + entry reserve + insert (+ lane inbox `try_send`); every read of an owner takes the same mutex | no |
| 4 | write | owner worker single-thread cycle (`worker.rs:272-273` before `:619`) | one thread does submit→harvest→publish→next submit; 78.3 µs/frame at 64 B, publication inside the cycle | **Yes** (frame rate) |
| 5 | write | global published-prefix wait on `floor_changed` (`core.rs:578-660`) | ≈21 µs/put at 64 B after 10.16 µs of publisher acquisition; 31.97/36.01 µs total `wait_readable` | **Yes** |
| 6 | read | `InlineFlight.signal: Mutex<()>` + condvar (`tcp/live_read/inline.rs:456-457`, `wait_until_from:547`) | every follower parks here; wake notifies under it; `reap_contentions` counted in-engine but not exported | no |
| 7 | read+write | hybrid index row shards `rows: ShardedMutex<Row>` (`large_table.rs:166`, `get_checkpoint:868`, insert `table.rs:1141`) | 1 lock/key on read, 1/mutation on publish while the publisher mutex is held (~2.2 µs of the hold `[INFERENCE]`) | prom histogram `large_table_contention`, **not** in the JSON export |
| 8 | read | `BatchSignal.wait_lock` + `FlightSignal.wait_lock` (`pending_read.rs:717`, `733`) | lane-fallback batches only (13-25 % of reads): 1-3 locks per wave + per-flight subscribe/finish | no |
| 9 | read | `lane.client: Mutex<Client>` (`pending_read.rs:1309`, `live_lane.rs:377`) | held across all submissions + poll of a lane turn; inline route deliberately avoids it | no |
| 10 | write | `sequencer Slot.data` / `Admission.budget` / `stats` / `OwnerQueue.order` | 2-3 + 2-3 + 2 + 1 per put; short, but per-slot/global cache lines | no (except publisher) |
| 11 | read+write | Sui `writes: RwLock<()>` (`sui.rs:499`) | shared acquisition per remote batch commit, exclusive for flush/evict — one global lock word for the whole DB | Sui `write_gate_wait` Stage |
| 12 | read | `inline_wakers[slot]`, `lanes: RwLock<Vec<Lane>>`, `ReadCache` shard, decode pool | 2 / 2 / 0-3 / 0-1 acquisitions, all short or per-slot/sharded; cache disabled in the campaign | cache: `ShardLockStats` (API only) |

---

### 1. Write path (`put`, `put_batch`)

| lock / serialisation point | file:line | protects | native equivalent | acq/op | measured hold / wait / contention | critical path | fix direction |
|---|---|---|---|---|---|---|---|
| `PublisherState` mutex | `write_core/core.rs:226`; taken `publisher.rs:227`, `stall.rs:27/48` | publication order, receipt ring, floor advance, hybrid insert, `notify_all` | **none** (native `Db::write` inserts on the caller thread; no global prefix) | 1 per publication (~1/1.5 puts) + 1 forced per put for visibility | **hold 5.62 µs, wait 7.78 µs, 47 % contended, 42 % of window** (64 B); 5.58 / 5.62 / 39 % / 34 % (8 KiB); c1 hold 3.4-3.6 µs | **yes** | actor + bounded queue + atomic watermark (PubActor F1c/F1b; already designed) |
| `floor_changed` condvar | `core.rs:227`; wait `core.rs:584-607` | published-prefix visibility predicate | **none** | 1 park per acknowledged put | ≈21 µs/put residual at 64 B `[INFERENCE]`; total `wait_readable` 31.97/36.01 µs | **yes** | per-owner floor shard + lock-free watermark (PubActor §11 `FloorShard`) |
| `stats: Mutex<CoreStats>` | `core.rs:234`; `write.rs:193`, `:825` | plain counters (`storage_wait_ns`, `authority_admit_ns`) | **none** (native counters are atomics) | 2 | not split out | no | atomics (PubActor S4) |
| `Admission.budget` | `concurrent.rs:90` | global request/byte/slot/per-partition ledger | **partial** — native WAL admission, no cross-owner budget | 2-3 | sub-µs holds, not instrumented | yes (flow control) | shard per owner; per-owner cut |
| `Sequencer Slot.data` | `sequencer.rs:58`; lock `:118`, outcome `:540/:708/:765` | per-generation payload/outcome hand-off + condvar predicate | **none** | 2-3 | not instrumented; per-slot (ring capacity) | yes for the caller that waits its own batch | keep (already sharded by slot); move outcome to atomic+park word |
| `OwnerQueue.order` | `owner_queue.rs:33` | one owner stream's increasing versions | **none** | 1 per owner per frame | not instrumented | throughput | one atomic per owner (single writer already) |
| `InFlight` shard | `inflight.rs:36` | operation-id probe/retire | partial | 2 | not instrumented | no | fine (sharded `parallelism*8`) |
| `DependencyRegistry` shards | `dependencies.rs:7` | per-key predecessors | partial (native conflict lookup) | 3 (register/lookup/remove) | not instrumented | yes (ordering) | fine; leaf, ascending order |
| `hybrid.insert_published` row shard | `table.rs:1141` → `large_table.rs:1126/1146` | per-cell index + pending-dirty flag | **parity** — same `ShardedMutex<Row>` as native | 1 per mutation | prom `large_table_contention` (µs histogram, contended only), not in export; ~2.2 µs of publisher hold attributed `[INFERENCE]` | yes (inside publisher section) | inserter pool / per-owner dispatch (PubActor §10); widen cells |
| `OwnerQueue` / `ReceiptIndex` shard | `receipts.rs:45` | retry probe / receipt ring | partial | 1 push (+1 probe) | not instrumented | no | fine |
| owner worker single thread | `worker.rs:272-273` (`progress_leased_flights`→`release_leased_replies`) then `:619` submit | submit / harvest / publish order | **none** (no remote frame cycle) | 1 frame cycle per frame | 78.3 µs/frame per owner at 64 B, 12,764 frames/s; frame latency 43.7 µs | **yes** | submit next READY before releasing receipts (F1a); then actor (F1c) |
| leased writer park (+1 writer/owner) | `live_client.rs:128-146` clamp, `:2624` record | single in-flight leased frame per owner | **none** | 1 park per frame | 1,061/7,526 parks hit the 1 ms clamp (14.1 %) at 64 KiB; `max_leased_in_flight` 7-8 (13 at 8 KiB) | **yes** | *known item* — do not re-analyse |
| Sui `writes: RwLock<()>` | `sui.rs:499`, `write_gate:896`, `shared_write_gate:899`, commit `:2092/:2110` | DB-wide write/control exclusion; remote commits take it **shared**, flush/evict exclusive | **none** (adapter) | 1 shared per remote batch commit; 1 exclusive per flush/evict | Sui `write_gate_wait` Stage; no value in these campaigns | shared path: cache-line only; exclusive: full stop | remove for the remote backend (backend kind is immutable); keep only for a two-tier switch |
| `PartitionLog.state` / `persistence` | `storage.rs:654`, `:670`; append `:2712` | owner WAL append / barrier serialisation | **partial** — native WAL tracker | 1 + 1 per appended group | **not on the live NVMe-oF path** (`append_group_impl` refuses live mode, `storage.rs:2711-2716`); no counter on the live route | only legacy/native WAL route | keep; live route already bypasses it |
| `Frontier` mutex + 5 condvars | `durability/frontier.rs:277-288` | owner WAL append/sync frontier | partial | per appended group | not instrumented; not the live route | no (durable-tier only) | out of scope here |
| `nvmeof` pool / registry admission | `live_pool.rs:302-305`, `live_connect/registry.rs:68` | controller pool, connect admission | **none** | 0 per op | cold control path | no | fine |
| `owner_events` buffer | `owner_events.rs:88` | diagnostic ring | **none** | 0 (disabled: capacity 0) | n/a | no | fine |

**Known items (designed elsewhere, listed only):** global publisher mutex + `floor_changed` (WriteCaveats F1/F1b/F1c, PubActor §11-12); admission budget mutex and stats mutex on put (PubActor §11: 2-3 and 2 acquisitions); one leased writer per owner (`tcp/live_client.rs`).

---

### 2. Read path — scalar `get` (inline route, 79.5 % of reads at 8 KiB)

Acquisition counts are for one successful inline read at 8 KiB (route split: inline 6,506 / fallback_grant 1,665 / coalesced 21 / busy 0 per 8,192).

| lock / serialisation point | file:line | protects | native equivalent | acq/op | measured hold / wait / contention | critical path | fix direction |
|---|---|---|---|---|---|---|---|
| per-owner `flights: Mutex<FlightRegistry>` | decl `pending_read.rs:859`; `live_inline.rs:76` (find+slot+reserve), `:330` (retire), `:254` error path | coalescing (position→flight), slot credit, index entries; one registry per owner, callers of different owners never share | **none** | **2** (1 guard covers find/available_slot/reserve/insert; 1 at retirement) | not instrumented | **yes** — every read of an owner | shard by position hash (CAS-per-slot open addressing) → lock-free registry; coalescing only needs per-position atomic claim |
| lane `driver: Mutex<ReactorLane>` | decl `pending_read.rs:1312`; `live_inline.rs:215` (submit), `:465` (each wait-loop iteration: claim leader / progress), `:592` (finish) | the lane's `LiveReadCache`: grants, `LiveIo` rings, in-flight map, leader token — **all lock-free by ownership** | **none** | **≥3** (submit + ≥1 reap + finish; +1 per wake iteration) | not instrumented; **hold spans `io_uring_enter`**: submit 3.7-4.0 µs (1 block) / 6.8-7.1 µs (17 blocks), reap pass is another enter | **yes** — worst read critical section | one ring per flight or per-lane SQ with atomic tail (share nothing); completions per flight via eventfd, reaper as the lane actor only |
| `lanes: RwLock<Vec<Lane>>` | decl `pending_read.rs:1672`; `live_inline.rs:65`, `:118` | lane list per owner | **none** | 2 read acquisitions | not instrumented; never write-locked after open | marginal | publish `Box<[Lane]>` immutably after open (share nothing); control mutations on a separate path |
| `inline_wakers[slot]: Mutex<Weak<InlineFlight>>` | decl `pending_read.rs:852`; `live_inline.rs:292`, `:329` | poison/wake channel to the slot's flight | **none** | 2 | not instrumented; per-slot, not per-owner | marginal | one `AtomicPtr`/`ArcSwap` per slot (already one flight per slot) |
| `InlineFlight.signal` + `changed` | `tcp/live_read/inline.rs:456-457`; `wait_until_from:547-548`, `wake:512`, `complete:485` | follower park + delivery predicate (leader role handed off under the driver lock) | **none** | followers 1 wait + wakes notify under it; leader 0 | `live_inline_reap_contentions` exists in-engine, **not exported** (ANALYSIS §7.1 A3) | **yes** when not leader | futex word per flight / eventfd; drop the condvar and the shared `Mutex<()>` |
| `InlineFlight.result: Mutex<Option<Result>>` | inline.rs:455; `complete:482`, `take:516` | terminal result hand-off | **none** | 2 (write + take) | not instrumented | yes | `OnceLock`/atomic pointer swap (result written once) |
| `FlightCompletion.result` | `pending_read.rs:1288-1290`; `:1185` write | per-flight result for batch consumers | **none** | 1 write (`:1185`) + 1-2 reads (`:1809/:1824`) | not instrumented | no (inline route bypasses it) | atomic once-cell |
| `lane.client: Mutex<Client>` | decl `pending_read.rs:1309` | transport session state (verbs/grant/timers) | **none** (no network client) | **0 on inline** (counters captured at build, `live_inline.rs:212-214`) | n/a on this route | no | keep; already avoided |
| hybrid index row shard | `large_table.rs:166`; `get_checkpoint:868` → `row:1128` | cell index + value LRU + pending overlay | **parity** — native `LargeTable` | **1** per key resolve | prom `large_table_contention` (contended acquisitions only); absent from JSON export | **yes** per key | keep (already sharded); raise `num_mutexes` only if the histogram says so |
| coordinator `ReadCache` shard | `read_cache.rs:907` (ShardMutex), `get:1003` | value cache LRU shard | partial — native `index_blob_cache` uses the same mechanism | 1 hit; 3 on miss (get + preflight `:1024` + insert `:1065`) | `ShardLockStats{acquisitions,contended,wait_ns,hold_ns}` per shard, **API only** (`remote_db.rs:2331`), not prom; **cache disabled in every campaign cell** (`coordinator_cache_bytes = 0`) → 0 acquisitions | yes when enabled | already sharded; export `ShardLockStats` before enabling |
| `CutLatches.state` | `hybrid/loader.rs:220`; `pin:249` | held checkpoint cut | parity (checkpoint) | 1 per checkpoint/iterator view, 0 per point read | n/a (cold) | no | fine |

**Pipeline of one inline read, for the record:** `lanes.read` → `registry.lock` (find/slot/reserve) → `lanes.read` (select) → `admission.reserve` (atomics) → `driver.lock` (`begin_inline` = submit enter) → drop → `waker[slot].lock` → wait loop (`driver.lock` per iteration: leader `inline_progress` reap, or follower `flight.changed`) → `driver.lock` (`finish_inline`) → `waker[slot].lock` → `registry.lock` (clear slot) → `retire_flight_and_notify` (`FlightSignal.wait_lock`). That is **≥6 mutex acquisitions on ≥3 distinct hot locks per read**, all per-owner.

---

### 3. Read path — lane fallback, `get_many`, `read_many`, `exists`, iterator

| lock / serialisation point | file:line | protects | native equivalent | acq/op | measured hold / wait / contention | critical path | fix direction |
|---|---|---|---|---|---|---|---|
| per-owner `flights` (lane route) | `pending_read.rs:2634` | `find_lane` + slot reserve + insert + inbox offer, **one guard held across the offer** | **none** | 1 per admitted wave (a 32-key page can be >1 wave/owner: 10,225-10,363 requests for 8,192 calls) | not instrumented | **yes** | same as §2; do not hold the registry across `try_send` |
| lane inbox `sync_channel(max_requests)` | `pending_read.rs:1418-1428`; `offer:1432`; `try_send` + eventfd wake | bounded producer→lane handoff | **none** | 1 `try_send` + 1 eventfd write per wave; full → reactor parks it | `live_lane_full`, `live_lane_depth_max` counters (engine; `lane_inflight_operations_max` 3-25 exported) | yes | **this is the right pattern** (actor + bounded channel); keep and use it as the template for §2 |
| `BatchSignal.wait_lock` + `changed` | `pending_read.rs:717-719`; `finish_one:613` | batch readiness predicate | **none** | 1 lock per `finish_one` (per completed request) | not instrumented (`admission_parks/wakes` exist, unexported) | **yes** | per-request futex; readiness is already `flight_ready[slot].is_ready()` atomics |
| `FlightSignal.wait_lock` + `changed` | `pending_read.rs:733-735`; `subscribe:788`, `retire_into:753`, `wait_until:773` | per-flight retirement + batch subscription list; the mutex is the no-lost-wake point | **none** | 1 subscribe + 1 wait + 1 retire per flight | not instrumented | **yes** | split the subscriber list from the predicate: atomic `ready` + futex; subscribers in a lock-free MPSC |
| `lane.client` (lane worker turn) | `live_lane.rs:377`, held to `:425` | all `cache.submit` + one `cache.poll` of a turn | **none** | 1 per lane turn (not per read) | not instrumented | yes, once per turn | split read submission (needs only SQEs) from control (drain/evict) — control actor |
| `LiveIo` (io_uring) | `nvmeof/live_io.rs:256-301` | no lock: ring, pools, maps are **owned by whoever holds driver/client**; buffers return via `mpsc::sync_channel` `:340` | **none** | 0 locks | `submit` enter 3.7-4.0 µs, SQE 0.5-0.6 µs, CQE 32.4-33.6 µs (1 block) | yes (under the driver lock) | good model: share nothing; extend it to completions (per-flight eventfd) |
| `decode_pool` (pages ≥ threshold) | `hybrid/decode_pool.rs:322-327`; `decode:176`; queue `:145` | per-batch parts, first panic, park word; bounded per-worker queue | partial — native decompress single-flight | 1 wait + 1 `parts` per pooled batch; producer blocks when a worker queue is full | `queue_wait_ns` counter (`:324`, `:381`), not exported; `worth_pooling` gate `:104` | yes for large pages | already actor + bounded channel; replace `parts` Vec<Mutex> with per-part atomics |
| `ReadCache` shard (read_many) | `read_cache.rs:1003/1024/1065` | resident value per identity | partial | 1 per key on hit, 3 on miss+fill | as §2 (disabled in campaign) | yes when enabled | as §2 |
| iterator: per-key row shard + `ReadBatch` | `sui/iter.rs:39`; `large_table.rs:868`; `read_many_entries` `read.rs:512` | one row lock per key; pages of ≤256 | parity | 1 row lock/key + per-page wave locks | not instrumented | yes | batch the index walk to one row lock per cell (native already can) |
| `exists` | `remote_db.rs:2016-2046` | index-only (1 row lock); no owner RTT unless reduced key | parity | 1 row lock (+1 `read_value` for reduced keyspaces) | not instrumented | yes | fine — this is the cheapest read |

---

### 4. Counter inventory (what can actually be quoted)

| counter | scope | present in campaign export? | value |
|---|---|---|---|
| `publisher_publication_{acquisitions,wait_ns,hold_ns,contended}` | per publication | **yes** (`receipt.json` window delta) | 5.62 µs hold, 7.78 µs wait, 47 % (64 B); 5.58/5.62/39 % (8 KiB) |
| `publisher_other_*` | per put visibility test | **yes** | 4,097 acq/cell, 10.16 µs wait, 0.17 µs hold (64 B) |
| `wait_readable_ns` / `_samples` | per put ack | **yes** | 31.97 µs (64 B), 36.01 µs (8 KiB) |
| `leased_worker_wait_timeouts/waits` | leased writer park | **yes** | 1,061/7,526 = 14.1 % (64 KiB) |
| `adoption_queue_wait_ns`, `extent_switch_samples` | owner adoption | **yes** | 5.634 ms / 100 % deferred (64 KiB) |
| `read_profile_live_inline*`, `lane_inflight_operations_max` | route partition | **yes** | inline 6,506; fallback_grant 1,665; coalesced 21; busy 0 |
| `live_inline_reap_contentions`, `live_inline_reap_handoffs` | inline leader contention | **no** (engine-only) | — |
| `admission_parks/wakes`, `admission_retry_*` | read admission | **no** | — |
| `decode_pool_queue_wait_ns`, `decode_pool_batches` | read_many pages | **no** | — |
| `large_table_contention{ks}` (prom histogram, µs, contended only) | hybrid/native row shards | not in the JSON cells; prom scrape is cell-cumulative | — |
| `index_blob_cache_contention`, `index_blob_cache_wait_mcs` | index blob cache | prom only; cache disabled by config | — |
| `ShardLockStats` per `ReadCache` shard | coordinator cache | API only (`remote_db.rs:2331`), never scraped | — |
| Sui `write_gate_wait` | adapter gate | Sui stats only; not in these cells | — |
| `read_io_inline` | inline route I/O | **absent from the campaign binary** (added after rev `188840a0`) | — |

---

### 5. Fix directions, in the required design order

**Share nothing**
1. **Lane driver** → give each inline flight its own SQE and completion eventfd, and keep the grant `LiveIo` ring submission lock-free (atomic SQ tail). The reap that needs `io_uring_enter` becomes the lane actor's job; a caller never holds the driver to make progress. This removes the only lock whose hold spans a syscall on the read path (§2, rank 2).
2. **`lanes` and `inline_wakers`** → freeze the lane vector at open (`Box<[Lane]>`) and store each slot's flight in an `ArcSwap`/`AtomicPtr`. Removes 4 global (per-owner) lock words per read.
3. **`InlineFlight.result` / `FlightCompletion.result`** → once-cells; no mutex.
4. **Sui `writes`** → remove for an immutable remote backend; keep a gate only where a genuine two-tier barrier exists.
5. **`OwnerQueue.order`** → single-writer atomic (no mutex).

**Actor + bounded channel**
6. **Publisher** → per-owner publisher actor with a bounded receipt queue and an atomic watermark (PubActor F1c/F1b); removes rank 1 and the §1 owner-worker ordering cost.
7. **`FlightSignal`/`BatchSignal`** → a per-flight completion actor (one futex/eventfd per flight) so waiters never take a shared predicate mutex; batch readiness is already an atomic array.
8. **Hybrid insert** → inserter pool fed by a bounded channel off the publication section (PubActor §10), so the row-shard lock is never inside the publisher hold.
9. **Decode pool** already is this pattern — keep it, and make the reader-side `parts` array atomic.

**Lock-free**
10. **Per-owner flight registry** → open-addressed table keyed by position with CAS on the slot (claim once for coalescing), and a per-owner free-slot bitmap. This is the natural next step after sharding and removes rank 3.
11. **`sequencer` outcome** → atomic outcome word + park word instead of `Slot.data`; the slot ring already shards the contention.

**Sharded locks**
12. **Flight registry interim** → N stripes selected by position hash (1 stripe per inline read) if the lock-free table is deferred.
13. **`Admission.budget`** → per-owner budget shards with a global overflow counter (PubActor §11 "sharding it per owner is a separate, measurable change").
14. **Hybrid rows** → only raise `num_mutexes` when `large_table_contention` is exported and shows it.

**Single lock (leave)**
15. `Client` mutex, `PartitionLog.state`/`persistence`, nvmeof pool/registry, `owner_events`, `CutLatches`: cold, control-only, or already bypassed on the live route. No change.

**Ordering rule observed:** live processing takes `driver` before `client` (`pending_read.rs:1416-1419`); read admission takes `registry` then `lanes.read`; the write publisher section takes `publisher` then the hybrid row shard. Any refactor must preserve these orders until the sections are split.

---

### 6. Instrumentation gap (prerequisite for accepting any fix)

The campaign cannot rank read-path locks because the exporter does not request the counters the binary already keeps. Minimum addition to the read-evidence export:

- `live_inline_reap_contentions`, `live_inline_reap_handoffs` (leader contention — the direct evidence for ranks 2 and 6).
- `admission_parks`, `admission_wakes`, `admission_retry_owner_bytes`, `admission_retry_flight`, `admission_retry_lane` (rank 3: registry/lane admission pressure).
- `decode_pool_queue_wait_ns`, `decode_pool_batches` / `decode_inline_batches`.
- `read_profile_inline_ns`, `read_profile_nvme_flight_ns` (per-route latency; `read_io_inline` is already absent from the campaign binary).
- `read_cache_shard_stats().shards[*].locks` (`ShardLockStats`) — needed before any campaign enables `coordinator_cache_bytes`.
- `large_table_contention` (sum/count) from the same scrape.

Without these, any claim that a read-path lock costs throughput is `[INFERENCE]`; only the write path has measured lock evidence today.