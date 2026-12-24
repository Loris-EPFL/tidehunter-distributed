# Rust concurrency crates for distributed TideHunter: integrate or not (2026-12-02)

**Question.** Which Rust lock-free primitives, channels, wakeup mechanisms, allocators and
concurrency-testing crates should distributed TideHunter reuse, and which should it refuse?

**Scope.** `scratch/Wave3/wt` (branch `perf/wave3`, toolchain pin `1.90`) plus the in-progress
Option C tree `scratch/Wave3/optc-witness`. Read-only: no repository file was edited.
Companion to `docs/research/LOCK-FREE-SURVEY-2026-12-02.md` (kernel/SPDK designs; it rejected
`scc`/`papaya`/`dashmap`/`flurry` for the registry). This note does not repeat that analysis; it
answers the crate question and corrects four stale facts in it (§7).

---

## 0. Verdict in one screen

| Decision | Crate | Why |
|---|---|---|
| **Add (dev only)** | `shuttle 0.9.10` | Only tested crate that models **`Arc`/`Weak` + bounded `sync_channel`/`try_send`** — the exact registry and receipt types. Runs from a plain `#[test]`, no `RUSTFLAGS`. Apache-2.0. |
| **Do not add** | `loom` | Cannot model `Weak` (no `downgrade`) or `sync_channel`; `generator ^0.8.1` now resolves to a **rustc 1.95** requirement. Viable only with a pin and a reduced model. Keep as fallback (§6.3). |
| **Do not add** | `crossbeam-channel`, `flume`, `kanal`, `crossbeam-queue`, `thingbuf`, `rtrb`, `ringbuf`, `concurrent-queue`, `async-channel` | `std::sync::mpsc` **is** the crossbeam array channel (Rust 1.67, PR 93563). Measured `try_send`/`try_recv` is identical. The one measurable difference (pre-park spin) is a 10-line in-tree pattern this repo **already uses** (`LEASED_WAIT_SPIN_CHUNK`). |
| **Do not add** | `scc`, `papaya`, `dashmap`, `flurry`, `left-right`, `evmap` | Allocating maps with deferred reclamation; the registry is a fixed slot array with `Arc`/`Weak` as its reclamation epoch. No fit, not a maintenance question. |
| **Do not add** | `slab`, `sharded-slab` | Not concurrent (`slab`) or allocating/per-insert (`sharded-slab`, built for `tracing`). Slots are already fixed arrays. |
| **Do not add** | `seize`, `haphazard`, `crossbeam-epoch`, `triomphe` | Hazard pointers/epoch replace a refcount the design **needs** (`Weak` = free-slot test). `triomphe` has no `Weak`. No measured refcount contention. |
| **Do not add** | `portable-atomic`, `atomic_float`, `bumpalo`, `aligned-vec`, `bitmaps`, `bitvec` | Target is x86-64/aarch64 Linux only; one `AtomicU64` word covers the default slots; `aligned-vec` works but removes no cost (§4.6). |
| **Do not add now** | `parking_lot_core`, `event-listener`, `atomic-wait`, `rustix` | Eventcount gate is uncontended (`Mutex<()>` + `Condvar`, 3 instructions). Keep as measured fallbacks in this order: `rustix::thread::futex` → `parking_lot_core::park`. |
| **No new crate** | `io-uring` | `0.7.14` **already has** `unsafe fn submission_shared(&self)`; the single-owner token is expressible without `UnsafeCell`. Other io_uring crates are stale or async-only. |
| **Use more** | `arc-swap 1.7.1` (already direct) | `ArcSwapOption` for `inline_wakers[slot]`, with an explicit `swap(None)` on release (see §4.2 caveat). |

---

## 1. Evidence levels and limits

- **[M-local]** = micro-benchmark run for this note on the workstation, Rust 1.90.0, `--release`,
  codegen-units 1 + thin LTO, single run, one socket. These rank candidates; they are not fleet
  numbers and not Sui-checkpoint numbers.
- **[S]** = read from the crate source at the cited revision.
- **[C]** = crates.io / RUSTSEC metadata fetched 2026-12-02.
- **[E]** = already measured in this repository (cited file:line).
- **[I]** = inference.

No repository test, build or benchmark was run. The micro-benchmarks live in `/tmp` and are
reproduced in §8.3.

---

## 2. Candidate table

`lock` = present in `scratch/Wave3/wt/Cargo.lock`; `direct` = in `tidehunter/Cargo.toml`.
RUSTSEC = advisory state of the **latest** version (advisory IDs are for older versions unless
stated).

| Crate | License | Latest (date) | Repo activity | Unsafe | RUSTSEC | MSRV | Runtime deps | In lock | Alloc on hot path | Verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| `crossbeam-channel` | MIT/Apache-2.0 | 0.5.17 (2026-09-05) | active (2026-12-01) | low, audited | 2025-0024 fixed ≥0.5.15 | 1.60 | `crossbeam-utils` (in lock) | no | no (bounded) | **no** (§4.3) |
| `crossbeam-queue` | MIT/Apache-2.0 | 0.3.14 (2026-09-05) | active | low | 2022-0021 fixed ≥0.2.3 | 1.60 | `crossbeam-utils` | no | no (prealloc) | **no** (§4.3) |
| `crossbeam-utils` | MIT/Apache-2.0 | 0.8.23 (2026-09-05) | active | low | 2022-0041 fixed ≥0.8.7 | 1.60 | — | **0.8.21** (via `rayon`→`crossbeam-deque`) | no | **no** (pattern in tree) |
| `crossbeam-epoch` | MIT/Apache-2.0 | 0.9.21 (2026-09-05) | active | medium | **2026-0204** fixed ≥0.9.20 | 1.61 | `crossbeam-utils` | **0.9.18 affected** | no | **no**; bump lock (§7.4) |
| `flume` | Apache-2.0/MIT | 0.12.0 (2025-12-08) | active | low | none | — | `spin` (+opt) | no | bounded: no | **no** (§4.3) |
| `kanal` | MIT | 0.1.1 (2025-03-23) | active | low | none | — | `lock_api` | no | bounded: no | **no** (§4.3) |
| `rtrb` | MIT/Apache-2.0 | 0.4.1 (2026-10-25) | active | medium | 2026-0274 fixed ≥0.4.0 | 1.38 | none | no | no | **no** (§4.5) |
| `ringbuf` | MIT/Apache-2.0 | 0.6.0 (2026-10-30) | active | medium | 2026-0293 fixed ≥0.5.2 | — | none | no | no | **no** (§4.5) |
| `thingbuf` | MIT | 0.1.6 (2024-04-18) | **stale** (2024-06) | medium | none | 1.57 | none | no | no | **no** |
| `concurrent-queue` | Apache-2.0/MIT | 2.5.0 (2024-04-26) | low | medium | none | 1.60 | none | no | no | **no** |
| `async-channel` | Apache-2.0/MIT | 2.5.0 (2025-07-06) | active | medium | none | 1.60 | `event-listener` | no | no | **no** (sync design) |
| `event-listener` | Apache-2.0/MIT | 5.4.2 (2026-07-27) | active | medium, loom-tested | 2026-0221 fixed ≥5.4.2 | 1.60 | `pin-project-lite` | 5.4.2 via `redis`→`async-lock`, **benchmark only** | **lazy heap on first use** | **no** (§4.4) |
| `parking_lot_core` | MIT/Apache-2.0 | 0.9.12 (2025-10-03); 0.10.0 needs **1.95** | active | high | none | 1.71 | `cfg-if`,`libc`,`smallvec` | **0.9.12** (via parking_lot) | no | **defer** (§4.4) |
| `rustix` (futex) | Apache-2.0/MIT | 1.1.6 (2026-10-27) | active | low (safe wrapper) | none | 1.65 | `linux-raw-sys`, `bitflags` | **1.0.7** (tempfile, dev) | no | **defer** (§4.4) |
| `atomic-wait` | **BSD-2-Clause** | 1.1.0 (2023-01-02) | low | low | none | — | none | no | no | **no** (no timeout) |
| `aligned-vec` | MIT | 0.6.4 (2025-03-15) | active | medium | none | — | none | no | no | **no** (§4.6) |
| `sharded-slab` | MIT | 0.1.7 (2023-10-04) | low | medium | none | 1.42 | `lazy_static` | no | **yes, per insert** | **no** |
| `slab` | MIT | 0.4.12 (2026-01-31) | active | low | 2025-0047 (0.4.10 only) | 1.51 | none | **0.4.9** | yes | **no** (not Sync) |
| `loom` | MIT | 0.7.3 (2026-11-08) | active | n/a (dev) | none | 1.73 declared; **1.95 effective** unless pinned | `generator`,`tracing*` | no | n/a | **fallback** (§6) |
| `shuttle` | Apache-2.0 | 0.9.10 (2026-11-05) | active | n/a (dev) | none | builds on 1.90 (verified) | 31 dev crates | no | n/a | **add (dev)** (§6) |
| `dashmap` | MIT | 7.0.0-rc2 (2026-05-17) | active | medium | 2022-0002 fixed ≥5.1.0 | 1.65 | `crossbeam-utils`,`hashbrown` | 6.2.1 via `scylla`, benchmark only | **yes** | **no** (§4.1) |
| `scc` | Apache-2.0 | 3.9.3 (2026-11-23) | **active on Codeberg** | high, epoch | 2026-0205 fixed ≥3.8.4 | 1.85 | `sdd` | no | **yes** | **no** (§4.1, corrects §7.1) |
| `papaya` | MIT | 0.2.5 (2026-08-21) | active | high, hazard ptr | none | 1.72 | `seize` | no | **yes** | **no** |
| `flurry` | MIT/Apache-2.0 | 0.5.2 (2024-11-19) | active | high, epoch | none | — | `crossbeam-epoch` | no | **yes** | **no** |
| `left-right`/`evmap` | MIT/Apache-2.0 | 0.11.8 / 11.0.0 | active | medium | none | — | — | no | write-rare only | **no** |
| `seize` | MIT | 0.5.1 (2025-09-13) | low | high, hazard ptr | none | 1.72 | none | no | no | **no** |
| `haphazard` | Apache-2.0 | 0.1.8 (2023-12-17) | low | high | none | 1.60 | — | no | no | **no** |
| `triomphe` | MIT/Apache-2.0 | 0.1.17 (2026-10-10) | active | medium | none | 1.85 | none | no | no | **no** (**no `Weak`**) |
| `arc-swap` | MIT/Apache-2.0 | 1.9.5 (2026-11-09) | active | medium, miri CI | 2020-0091 old | — | none | **1.7.1 direct** | guard alloc-free | **use more** |
| `portable-atomic` | Apache-2.0/MIT | 1.15.0 (2026-08-09) | active | low | none | 1.34 | none | 1.13.1 | no | **no** (x86-64/aarch64 only) |
| `atomic_float` | Apache/MIT/Unlicense | 1.1.0 (2024-08-31) | low | low | none | 1.60 | none | no | no | **no** |
| `bumpalo` | MIT/Apache-2.0 | 3.20.4 (2026-11-13) | active | medium | 2020-0006/2022-0078 old | 1.71 | none | 3.19.1 (transitive) | arena | **no** |
| `bitmaps` | **MPL-2.0** | 3.2.1 (2024-02-01) | stale | low | none | — | none | no | no | **no** (license, ≤64 bits) |
| `io-uring` | MIT/Apache-2.0 | 0.7.17 (2026-11-30) | active | high, reviewed | none | 1.63 | `libc` | **0.7.14 pinned** | no | **keep** (§4.8) |

Toolchain check: `rustc 1.90.0` (workspace `rust-toolchain.toml`). `parking_lot_core 0.10.0` and
`generator 0.8.13` declare a **1.95** floor, and `bit-set 0.11.1` declares 1.85; do not let a
`cargo update` drift the lock past 1.90. The 0.10.0 parking_lot bump in particular would break
the build if a future `parking_lot` release raises its requirement.

---

## 3. What the code actually needs (verified sites)

| # | Site | Current primitive | file:line (current tree) | Requirement |
|---|---|---|---|---|
| 1 | read registry | `Mutex<FlightRegistry>` per owner: buckets + entry chain + free list + slot scan | `remote_db/pending_read.rs:865` (decl), `:188` `available_slot`, `:297` `reserve_entries` | O(1) claim, bounded memory, no park on the read path; coalescing is best-effort |
| 2 | slot liveness | `Weak<ReadFlight>::strong_count() == 0` | `:188`, `:297` | reclamation epoch **is** the refcount |
| 3 | inline waker | `Mutex<Weak<InlineFlight>>` per slot | `:858` | publish/lookup one pointer |
| 4 | lane inbox (producer) | `mpsc::SyncSender::try_send` + eventfd wake | `:1352`, `offer` `:1358` | never block |
| 5 | lane worker wait | `Receiver::recv_timeout` | `live_lane.rs:110` (`wait_one`), idle call `:295-310` | wake ≤ a few µs |
| 6 | publication actor receipts | `sync_channel` per owner, `try_send`; actor drains `try_recv` after `ppoll(eventfd)` | design `local://PubActor.md` §4.2 | never block under `Client` |
| 7 | floor / eventcount | *planned*: 16 shards `Mutex<()> + Condvar`, `next: AtomicU64` | `local://PubActor.md` §4.1, I5 | no lost wakeup, cheap when covered |
| 8 | committer | `sync_channel(64)`, consumer blocks in `recv()` | `optc-witness/.../committer.rs:167`, `:265` | wake on the ack path |
| 9 | copy-lane DMA pool | `Mutex<PoolState>` free list of over-allocated aligned `Vec<u8>` | `nvmeof/live_io/buffers.rs:69`, `Buffer::new` `:10` | leaf lock, no I/O or alloc inside |
| 10 | sequencer slots | `ProbedMutex<SlotData>` + `Condvar` per slot | `write_core/sequencer.rs:57-63` | outcome hand-off |
| 11 | index rows | `ShardedMutex<Row>` (parking_lot, per-shard probe) | `primitives/sharded_mutex.rs:8` | keep |
| 12 | stats / lock counters | atomics + 16 per-thread shards | `lock_metrics.rs:154-197` | already right |

Measured context from the repository (do not re-derive): registry wait 22 % of latency at c16,
50 % at c36; lane driver 11-12 %; publisher 10-11 %; batch signal 6 % (`get_many` only)
(`docs/research/LOCK-INVENTORY-2026-12-01.md`). A park-to-wake pair costs **3.79 µs p50 /
41 µs p90** on this host class (`distributed/tcp/live_client.rs:115-121`, [E]).

---

## 4. Per-site recommendation

### 4.1 Read registry — in-tree atomics, no crate

**Recommendation: in-tree.** `[AtomicU64; slots.div_ceil(64)]` free bitmap per owner
(`fetch_or` claim with `trailing_zeros`, bounded retry), slot-keyed `AtomicU64` fingerprint
table published *after* the position vector with `Release`, verified against the flight under
`Acquire`, and the existing `Weak` as the free-slot test. This is the shape the companion
survey validated against sbitmap/blk-mq; the crate question is only whether a library does it
better.

It does not:

- `scc::HashIndex`/`HashMap` — per-bucket RW locks plus `sdd` epoch reclamation; allocates on
  insert and grows. Rejects on allocation and on a second reclamation crate, not on
  maintenance (see §7.1).
- `papaya` — `seize` hazard-pointer pin per operation, allocating growth; the guard is an extra
  per-read cost the bitmap does not pay.
- `dashmap` — sharded `RwLock<HashMap>`; every lookup still takes a blocking write/read lock and
  the insert allocates. It is in the lock only through the `scylla` dev path, so it is not even
  compiled into `tidehunter` today.
- `flurry`/`crossbeam-epoch` — epoch GC for a structure whose lifetime is already `Arc`/`Weak`.
- `slab`/`sharded-slab` — `slab` is not `Sync`; `sharded-slab` allocates an entry per insert and
  its shard index is a thread-local, not a read-derived key. Neither gives a bounded
  preallocated slot array.
- `bitmaps` — MPL-2.0 (outside the accepted pair) and unnecessary: the default
  `max_pending_reads = 256` over 5 owners is **51 slots** (`remote_db.rs:226`,
  `pending_read.rs:2045`), one word. Only a deployment with <4 owners needs two words.

Bitmap sizing must be an **array**, not one `AtomicU64`: `owner_flight_slots` is derived, and
2 owners give 128 slots. `[I]` a two-word array costs one extra `fetch_or` only when word 0 is
full.

Expected gain: removes the O(slots + chain) hold and the blocking acquire; the companion survey
predicts hold 3.7→<1 µs and the c36 growth to disappear. **No crate, no `unsafe`.**

### 4.2 `inline_wakers[slot]` — `arc-swap` (already direct)

`ArcSwapOption<InlineFlight>` removes a lock word and a write on the hot line, but it stores
**`Arc`, not `Weak`**. If the slot keeps a strong ref, `strong_count() == 0` is never true and the
free-slot scan breaks. Use it only with an explicit `swap(None)` on release and make the free
predicate `slot.load().is_none()`. Measured today: 2 acquisitions/read, 0 % contended, 66 ns
hold. `[I]` gain ≈ 0.1 µs/read; treat as cleanup, not a bottleneck fix.

### 4.3 Lane inbox, reactor, actor — keep `std::sync::mpsc`

**Fact:** since Rust 1.67 the standard library's `mpsc` *is* crossbeam-channel's array
implementation — PR rust-lang/rust#93563, "Merge crossbeam-channel into `std::sync::mpsc`"
(merged 2022-11-13). `library/std/src/sync/mpsc.rs:392` defines
`pub struct SyncSender<T> { inner: mpmc::Sender<T> }`, and `mpmc/array.rs` is the
Vyukov-stamped bounded ring with `CachePadded` head/tail. `[S]`

Measured fast path, same thread, capacity 64 `[M-local]`:

| primitive | ns/op (try_send+try_recv) |
|---|---|
| `std::sync::mpsc::sync_channel` | 20.6 |
| `crossbeam_channel::bounded` | 21.0 |
| `flume::bounded` | 30.0 |
| `kanal::bounded` | 18.1 |
| `rtrb` push/pop | 3.1 |
| `crossbeam_queue::ArrayQueue` push/pop | 25.4 |
| `parking_lot::Mutex<VecDeque>` push/pop | 33.6 |

So for the **producer** side (`try_send`) no channel crate wins anything that matters. The actor
receipt path is `try_send` + `ppoll(eventfd)` and drains with `try_recv`; `std` is correct and
already the template (`LOCK-INVENTORY` §3 calls the lane inbox "the right pattern").

Reject `crossbeam-queue`: 8 ns/op better than `Mutex<VecDeque>`, but it cannot block with a
deadline, so the control inbox would still need a park — strictly more code.

### 4.4 Wakeups — the one real finding: `recv_timeout` parks without a pre-park spin

`std`'s `Receiver::recv` calls `start_recv` once and then registers and parks; it has **no**
spin loop (`library/std/src/sync/mpmc/array.rs:375-420`). `crossbeam-channel`'s `recv` wraps its
own `start_recv` in a `Backoff` loop first (`crossbeam-channel/src/flavors/array.rs:415-460`),
and `Backoff` is `SPIN_LIMIT = 6` (127 `spin_loop`s) then yields to `YIELD_LIMIT = 10`
(`crossbeam-utils/src/backoff.rs:5-6`, `:206`). Measured round-trip through one channel, two
threads, capacity 1 `[M-local]`:

| producer delay before send | `std` p50 | `crossbeam` p50 | `std` p99 | `crossbeam` p99 |
|---|---|---|---|---|
| 0 ns | 4086 ns | **445 ns** | 7619 | 603 |
| 1 µs | 4505 ns | **598 ns** | 6418 | 1012 |
| 5 µs | 4264 ns | **907 ns** | 6306 | 3757 |
| 20 µs | 4780 ns | 3382 ns | 13138 | 7072 |

`flume` (5.2 µs) and `kanal` (5.4 µs) park like `std` here: flume's optional `spin` feature is
its internal wait-lock (a spinlock instead of a mutex), and kanal's `spin_cond` backoff is its
mutex acquisition; neither rechecks the queue before parking. `[S]` `[M-local]`

This is the same 3.79 µs cost the repository already documented (`live_client.rs:115-121`), and
the repository already has the fix as a **pattern**:

```rust
// distributed/tcp/live_client.rs:2699 — spin_leased_completion
if spins == LEASED_WAIT_SPIN_CHUNK { if started.elapsed() >= budget { return false } spins = 0; }
spins += 1;
std::hint::spin_loop();
```

**Recommendation: do not add `crossbeam-channel`; port this pattern into the channel waits.**
Concretely, in `LaneInbox::wait_one` (`live_lane.rs:110`): `try_recv` in a bounded spin
(reuse `LEASED_WAIT_SPIN_CHUNK = 64`, budget ≈ 1 µs — crossbeam's 127 spins is the proven
shape), then `recv_timeout(remaining)`. Same for `CommitCommitter`'s `jobs.recv()`
(`committer.rs:265`).

Why this matters at #5 and #8:

- The idle lane worker calls `wait_one(IDLE_GRANT_RELEASE)` whenever nothing is queued and
  nothing is in flight (`live_lane.rs:295-310`). A read that takes the lane route while the
  worker is idle therefore pays the park. At c1 the API mean is 13.5-30 µs, so 4 µs is 13-30 %
  of that read `[I from E + S]`.
- The committer is woken per release batch and its first `recv()` is on the ack path
  (`committer.rs:265`); 3.5 µs saved per batch against a ~78 µs frame is ~4 % `[I]`.
- CPU cost is bounded: ~127 spins (~0.3 µs) per wait, only when the waiter is about to sleep.
  Do **not** use the full 4 µs budget on a 1 s idle wait.

`crossbeam-channel` remains the fallback if the in-tree loop measures worse; it is a single new
crate whose only dependency (`crossbeam-utils 0.8.21`) is already in the lock, MIT/Apache-2.0,
and patched for RUSTSEC-2025-0024. State that reason in the manifest if it is ever added.

### 4.5 Floor eventcount — keep the mutex gate; futex only if measured

The designed gate (`local://PubActor.md` I5) is `Mutex<()>` + `Condvar` per 16 shards, taken
once per advance pass (1-3 shards per burst), with the predicate re-checked under the gate. That
is the correct no-lost-wakeup protocol and its cost is tens of ns per burst. No crate:

- `event-listener 5.4.2` — safe and loom-tested, but `Event::new()` allocates its `Arc<Inner>`
  lazily on first use, `listen()` inserts into an intrusive list under an internal spinlock, and
  `notify` walks it (`src/lib.rs:132-150`, module docs at `:78`). It moves the lock inside and
  adds a list; it does not remove a lock.
- `atomic-wait 1.1.0` — safe futex wrapper but **no timeout** (only `wait`/`wake_one`/`wake_all`),
  BSD-2-Clause, last release 2023. Every read-side wait in this codebase has a deadline.
- `std::sync::atomic::AtomicU32::wait` — still nightly-only in 1.90 (verified in the 1.90 std
  docs); cannot be used.
- `parking_lot_core::park` (0.9.12, already compiled) — address-keyed, `validate` runs under the
  queue lock, `Option<Instant>` timeout: exactly the value-checked park. It is `unsafe` (key must
  be an address you control; `validate` must not panic), so AGENTS.md requires an explicit reason.
- `rustix::thread::futex::wait(&AtomicU32, expected, Option<&Timespec>)` (1.0.7 already in the
  lock as a dev transitive) — same semantics, **safe**, needs features `thread` + `time`, and
  would put rustix into the release graph for the first time.

Order if the gate ever measures: (1) rustix futex (safe), (2) `parking_lot_core::park` (unsafe,
documented), (3) leave it. Do not add either now. `[I]` the gate is ~3 uncontended locks per
drain pass; at 1.55 publications/frame that is tens of ns per frame.

### 4.6 Copy lanes / `WritePool` — keep the leaf mutex; reject `aligned-vec`

`WritePool` holds `Mutex<PoolState>` with a `Vec<Buffer>` free list. The documentation already
states the invariants that make it safe: leaf lock, no I/O or allocation inside, capacity
reserved before dropping the guard. Nothing here needs a lock-free queue: a DMA buffer pool is
LIFO by nature and the critical section is a `Vec` pop/push.

`aligned-vec 0.6.4` *can* do runtime alignment (`RuntimeAlign`, `with_capacity(align, capacity)`,
verified in the 0.6.4 source), so the usual "type-level only" objection is wrong. It is still not
worth a crate: `Buffer::new` over-allocates `len + alignment - 1` and offsets `start`, which is
correct (verified pointer math, `buffers.rs:10-18`) and wastes ≤ `alignment - 1` bytes per
buffer — 4 KiB × 31 slots on a 64 KiB-frame pool ≈ 124 KiB per queue. No measurable cost.

Reject `bumpalo` (arena, no per-buffer free), `sharded-slab` (see §4.1).

### 4.7 Sequencer / admission / owner queue — no crate

`ProbedMutex<SlotData>` + `Condvar` per slot (`sequencer.rs:57-63`) measured 3.4 µs/put (2 %);
`Admission.budget` 0.3 µs/put; `OwnerQueue.order` 0.4 µs/put. The planned improvements are
in-tree (atomic outcome word + park word; per-owner budget shard; single-writer atomic for
`order`) and are already owned by OptC1. A crate adds nothing; `event-listener` per slot would
add an allocation per wait for a 2 % cost.

### 4.8 io_uring — no new crate; the escape hatch is already in 0.7.14

The binding constraint from the companion survey stands: one thread must own SQE push and CQ
pop. What the survey did not record is that the pinned crate **already exposes a shared-reference
entry point**:

```rust
// io-uring-0.7.14/src/lib.rs:286-294
/// # Safety
/// No other [`SubmissionQueue`]s may exist when calling this function.
pub unsafe fn submission_shared(&self) -> SubmissionQueue<'_, S>
```

and `Submitter::submit(&self)` is already shareable. So a lane can hold `Arc<IoUring>` plus a
single-owner token and create the SQ under the token; no `UnsafeCell<IoUring>` wrapper and no
`&mut` unlock is needed. `completion_shared` exists with the analogous contract. This is
`unsafe`, but it is the crate's own documented contract, not a new abstraction.

Other io_uring crates do not help: `tokio-uring 0.5.0` (2024-05) is an async runtime wrapper and
serialises submission internally; `iou 0.3.3` (2020) and `uring 0.1.0` (2020) are abandoned;
`rustix::io_uring` (1.1.6) is a syscall wrapper that does not manage the SQ/CQ rings. Keep
`=0.7.14` (reviewed, pinned, source hash in the manifest comment).

---

## 5. Integrate / do-not-integrate, by owner slice

| Slice | Change | Crate | Expected gain | Risk |
|---|---|---|---|---|
| **Read-lock fix (registry)** | atomic bitmap array + slot-keyed fingerprint + `Weak` free test | none | removes the 22 %/50 % registry lock (companion survey's estimate) | coalescing becomes best-effort |
| **Read-lock fix** | `inline_wakers` → `ArcSwapOption` with explicit `swap(None)` | `arc-swap` (direct) | ~0.1 µs/read, one lock word | free predicate must change; §4.2 |
| **Read path (lane)** | pre-park spin in `LaneInbox::wait_one` (reuse `LEASED_WAIT_SPIN_CHUNK`) | none | 3.5 µs off cold-lane wake; 13-25 % of reads | CPU ~0.3 µs per idle wait; must not spin on the 1 s idle timeout |
| **Publication actor** | keep per-owner `sync_channel` + `eventfd` + `try_recv` drain; 16-shard gate | none | as designed | none new |
| **Committer** | pre-park spin before `jobs.recv()`; keep `sync_channel(64)` | none | ~3.5 µs per batch start | low; measure ack latency |
| **Copy lanes / pool** | keep `Mutex<PoolState>`; keep manual alignment | none | — | — |
| **Tests** | `shuttle` dev-dependency for bitmap/fingerprint/floor/committer | `shuttle` (new, dev) | finds ABA/lost-wakeup classes the seeded crash model cannot | 31 dev deps; state must be per-iteration |
| **io_uring** | `submission_shared` under the lane-owner token when the driver splits | none | removes the `UnsafeCell` need | `unsafe` contract; one SQ at a time |
| **Supply chain** | `cargo update -p crossbeam-epoch` (0.9.18 → ≥0.9.20) | none | clears RUSTSEC-2026-0204 | lockfile-only |
| Read registry, maps | `scc`/`papaya`/`dashmap`/`flurry` | — | none | allocating, epoch/hazard, no bounded slot array |
| Channels | `crossbeam-channel`/`flume`/`kanal`/`thingbuf`/`rtrb`/`ringbuf` | — | ~0 on the measured fast path | new deps, no requirement met |
| Wakeups | `event-listener`/`atomic-wait`/`parking_lot_core` | — | none now | alloc/lock/no-timeout/unsafe |
| Buffers | `aligned-vec`/`bumpalo` | — | none | cosmetic |

---

## 6. Concurrency testing: add `shuttle`, keep `loom` as fallback

### 6.1 Why something is needed

The existing `model_check_*` tests are **seeded, process-level** histories against real loopback
owners (`remote_db/model_check_tests.rs:1-10`); they explore crash points and admission orders,
not thread interleavings. No `loom`/`shuttle` exists anywhere in the tree, and CI has no miri
job (`.github/workflows/rust-tests.yaml`; `cargo miri` is not installed for any toolchain here).
The new registry bitmap/fingerprint table, the floor eventcount and the committer hand-off are
exactly the code where a lost wakeup or an ABA compiles and passes every existing test.

### 6.2 Recommendation: `shuttle 0.9.10` (dev-dependency)

Verified on this host with rustc 1.90.0: a plain `#[test]` containing
`shuttle::check_random(|| { ... }, 50)` compiles and runs, and the closure can use
`shuttle::sync::Arc`, `Weak::downgrade/upgrade`, `mpsc::sync_channel(1)`, `try_send`, `try_recv`
and `atomic::AtomicUsize`. Apache-2.0, active (2026-11-28), `check_dfs`/`check_random`/`check_pct`
and seed replay are available. `[C]`, `[S]`

Why it wins over loom for *this* code:

1. loom's `Arc` has **no `downgrade`/`Weak`** (`loom-0.7.3/src/sync/arc.rs` exposes only
   `strong_count`), and its `mpsc` has only unbounded `channel`/`send` — no `sync_channel`, no
   `try_send`. The registry's free-slot test *is* `Weak::strong_count == 0`, and the receipt
   channel *is* a bounded `try_send`. Modelled in loom, both must be replaced by synthetic
   stand-ins, which weakens exactly the properties under test.
2. loom's conventional entry point is `RUSTFLAGS="--cfg loom"`, which recompiles the dependency
   graph under an unknown cfg (needs `check-cfg` in the manifest and interacts with crates that
   have their own `cfg(loom)` branches, e.g. `event-listener`). shuttle needs a Cargo feature at
   most.

**Structure (a tiny model crate, so the feature cannot leak into other tests):**

Cargo does not allow optional dev-dependencies, and a `cfg`/feature that swaps sync types inside
`tidehunter` would change every other unit test in the same build. Put the lock-free core in one
small workspace crate that has no `io_uring`/`parking_lot` dependency:

```toml
# tidehunter-sync-core/Cargo.toml — new, ~300 lines, no runtime deps
[dependencies]
shuttle = { version = "=0.9.10", optional = true }
[features]
shuttle = ["dep:shuttle"]

# tidehunter/Cargo.toml
[dependencies]
tidehunter-sync-core = { path = "../tidehunter-sync-core" }
```

```rust
// tidehunter-sync-core/src/lib.rs
#[cfg(feature = "shuttle")]
pub use shuttle::sync::{Arc, Weak, atomic::{AtomicU64, AtomicUsize, Ordering}};
#[cfg(not(feature = "shuttle"))]
pub use std::sync::{Arc, Weak, atomic::{AtomicU64, AtomicUsize, Ordering}};
```

`cargo test -p tidehunter-sync-core --features shuttle` builds only that crate and its model
deps; `tidehunter`'s release and test builds use `std` types and never see `shuttle`. Keep the
core free of `parking_lot`, `io_uring` and `std::sync::mpsc`; the floor gate becomes
`std::sync::Mutex` there (a leaf, 3 instructions — no measurable loss). Shape the API as
`slot bitmap + keys[slot] + ready[slot]` with the flight payload behind a type parameter, so the
test can instantiate a 2-slot/2-thread model.

If a new crate is unacceptable, the fallback is a hand-mirrored model in the test file with a
comment linking it to the production module; it is cheaper to write and will drift.

**Cost:** one tiny workspace crate plus 31 dev-only crates (incl. `corosensei`, `bitvec`); one
`#[ignore]`d long sweep plus a short CI run (`check_dfs` with `Config::max_steps`, or
`check_random` at ~1-5 k iterations). No release-binary impact.

**Test hygiene that matters here:**
- Construct all state **inside** the closure; shuttle re-runs it in one process, so any
  `static`/`OnceLock`/global counter leaks across iterations.
- Spawn through `shuttle::thread::spawn`.
- Prefer `check_dfs` (bounded systematic) for a 2-slot registry; `check_random` for the committer.
- Assert the *invariants* (no two owners of one slot; `keys[slot] != 0` implies the flight's
  position matches; floor is monotone; a waiter that observed `covers == false` either parks or
  re-observes `true`), not a fixed output trace.

### 6.3 If loom is preferred

Pin the transitive floor, or it will not build on 1.90:

```toml
[dev-dependencies]
loom = "=0.7.3"
generator = "=0.8.1"   # 0.8.13 declares rustc 1.95
```

Verified: `loom 0.7.3` + `generator 0.8.1` builds and runs `loom::model` on rustc 1.90.0.
Without the pin, `cargo` resolves `generator 0.8.13` and fails with "requires rustc 1.95".
Use loom only for the pure-atomic core (bitmap claim/release, keys publish/verify, a
generation-counter stand-in for `Weak`), where its exhaustive exploration is strictly stronger
than shuttle's sampling. `[M-local]`, `[S]`

### 6.4 Miri

Do not gate on it. It is not installed, CI has no job, and the hot paths are `io_uring`,
`epoll` and `mmap` — Miri cannot execute them. If the pure modules are extracted, a one-off
`cargo +nightly miri test -p tidehunter-sync-core` (or the same on a small standalone crate)
is a cheap extra check on the atomics, not a substitute for shuttle/loom.

---

## 7. Corrections to the existing survey (verified 2026-12-02)

1. **`scc` is not unmaintained.** `LOCK-FREE-SURVEY-2026-12-02.md` §2.3 says the repo "moved to
   Codeberg and [is] unmaintained there". The Codeberg API reports the repo updated
   **2026-11-23** and crates.io shows **3.9.3 released 2026-11-23** (Apache-2.0, MSRV 1.85).
   The rejection still holds, but on fit (allocating, epoch reclamation, per-bucket RW locks),
   not on maintenance.
2. **The io_uring crate already provides the shared-reference SQ accessor.** `0.7.14` has
   `unsafe fn submission_shared(&self)` with the contract "no other SubmissionQueue may exist"
   (`lib.rs:286-294`), plus `completion_shared`. The survey's "not expressible with this crate
   without an `UnsafeCell<IoUring>` + token" is too strong: the token plus `submission_shared`
   is enough, at the cost of one `unsafe` call whose invariant the lane owner already enforces.
3. **`dashmap` is only a benchmark dependency; `event-listener` is, too — through a different
   path.** `Cargo.lock` shows `dashmap 6.2.1` under `scylla 1.9.0`, and `event-listener 5.4.2`
   under `redis 1.8.0 → async-lock`; both `scylla` and `redis` are optional features of
   `benchmarks/kv-research`, not dependencies of `tidehunter`. Neither is compiled into the
   database in a normal build. (The survey states this for `dashmap`; it is also true for
   `event-listener`, by a different chain.)
4. **`crossbeam-epoch 0.9.18` is advisory-affected** (RUSTSEC-2026-0204, NULL deref in
   `fmt::Pointer`; patched 0.9.20). It reaches the build through `rayon → crossbeam-deque`.
   `cargo update -p crossbeam-epoch` is a lockfile-only fix. The advisory is not a data-path
   bug, so it is hygiene, not a blocker.

---

## 8. Minimal validation experiments

### 8.1 E-WAKE: pre-park spin on the lane worker (highest value, no dependency)

- Change: `LaneInbox::wait_one` spins `try_recv` with `LEASED_WAIT_SPIN_CHUNK` (64) and a
  ~1 µs budget before `recv_timeout`. One constant pair, ~10 lines.
- Cells: `read-c1-{1024,65536}`, `read-c16-1024`, `getmany32-c16-1024`.
- Success: c1 p50 falls by ≥ 2 µs with `lane_inflight` unchanged; c16/c36 must not regress (the
  worker is rarely idle there, so no gain is expected); `read_profile_live_inline_*` split
  unchanged; no rise in `live_lane_full`.
- Correctness: `lane_tests::*` and the shutdown drain tests pass unchanged; the spin must exit on
  `stopped`/`failed` on the next iteration.
- Rollback: remove the loop; no data-format impact.

### 8.2 E-COMMIT: same spin before `jobs.recv()`

- Cells: write-c16-64 and the 8 KiB cell (two batches per frame).
- Success: `publisher`-to-ack path (or the new committer stage counters) improves by ≥ 2 µs per
  batch; no change to `syncs` per frame (coalescing must not regress).
- Correctness: the committer tests that force `Full`, shutdown timeout and sync failure pass.

### 8.3 Channel micro-benchmark (reproducible)

`/tmp/chanbench`, `cargo +1.90.0 run --release`, Rust 1.90.0, one socket:

- Fast path: 200 k iterations of `try_send(1)` + `try_recv()` on a 64-slot bounded channel,
  same thread. Results in §4.3.
- RTT: two threads, capacity 1, `N = 20 k` round trips, optional busy-spin delay before each
  send, sorted p50/p99. Results in §4.4.
- Run it three times and compare medians before quoting; one run is enough to rank, not to
  decide a 1 % change.

### 8.4 E-REG: shuttle model of the registry

- Two slots, two threads, operations: claim, publish key, lookup/verify, release, reuse.
- Invariants: no double claim; a lookup that upgrades a slot either matches the exact position or
  retries; a released slot is never observed with a live key.
- Success: `check_dfs` with `max_steps = 50` passes; inject a deliberate missing `Release` on
  `keys[slot]` and confirm the model **fails** (a test that cannot fail is not a test).

---

## 9. Open questions and cheapest resolution

- **Is the idle-lane wake actually on the measured path?** The trace already emits
  `live_worker_dequeued`; compare its timestamp to the `offer` timestamp in one c1 run. One
  trace, no code change. `[I]` until then.
- **Does `owner_flight_slots` ever exceed 64 in a real deployment?** It is `max_pending_reads /
  owners`, floor 1; with `max_pending_reads = 256` and `owners ≤ 4` it is 64 (one word), with
  `owners = 2` it is 128. The bitmap must be an array; a config assertion or a two-word default
  closes it.
- **Does `crossbeam-channel` beat the in-tree spin on this host?** Run the same E-WAKE cell with
  each; the crate wins only if its 127-spin/4-yield budget is better tuned than ours. `[I]` no.
- **Is the floor gate ever contended?** Add one contended counter around `advance`; if it stays
  0, no futex work is justified.

---

## 10. Sources

Primary sources fetched 2026-12-02:

- Rust std mpsc is crossbeam: PR https://github.com/rust-lang/rust/pull/93563;
  `library/std/src/sync/mpsc.rs` (`SyncSender { inner: mpmc::Sender }`) and
  `library/std/src/sync/mpmc/array.rs` at tag `1.90.0`.
- crossbeam-channel 0.5.17: `src/flavors/array.rs` (`recv` Backoff loop, `try_send`),
  `src/channel.rs` (`recv_timeout`, `recv_deadline`, `Send`/`Sync` impls);
  https://github.com/crossbeam-rs/crossbeam
- crossbeam-utils 0.8.23: `src/backoff.rs` (`SPIN_LIMIT = 6`, `YIELD_LIMIT = 10`).
- io-uring 0.7.14: `src/lib.rs:286-294` (`submission_shared`, `completion_shared`);
  https://github.com/tokio-rs/io-uring
- parking_lot_core 0.9.12: `src/parking_lot.rs:577-598` (`park` contract, `validate` under the
  queue lock).
- rustix 1.0.7/1.1.6: `src/thread/futex.rs:57` (`wait(uaddr, expected, Option<&Timespec>)`),
  `:86` (`wake`).
- loom 0.7.3: `src/sync/arc.rs` (no `Weak`), `Cargo.toml` (`generator = "0.8.1"`);
  https://github.com/tokio-rs/loom
- shuttle 0.9.10: `shuttle::sync::{Arc, Weak, mpsc::sync_channel, atomic}` and
  `check_dfs`/`check_random`/`Config`; https://github.com/awslabs/shuttle
- event-listener 5.4.2: `src/lib.rs:132-150` (lazy `Arc<Inner>`, intrusive list),
  `:1096-1160` (wait/park), `:78` (spinlock note).
- RUSTSEC advisory DB: `crates/{crossbeam-channel,crossbeam-epoch,event-listener,rtrb,ringbuf,scc,slab,dashmap}/…`
  (2025-0024, 2026-0204, 2026-0221, 2026-0274, 2026-0293, 2026-0205, 2025-0047, 2022-0002).
- crates.io API for every version/license/MSRV/date in §2; GitHub/Codeberg repo activity for
  maintenance; Codeberg API for `scc`.

Repository evidence:
- `tidehunter/src/distributed/remote_db/pending_read.rs:188,297,858,865,1319,1352`
- `tidehunter/src/distributed/remote_db/pending_read/live_lane.rs:110,295-310`
- `tidehunter/src/distributed/tcp/live_client.rs:115-147,2699` (spin budget, park cost)
- `tidehunter/src/distributed/nvmeof/live_io/buffers.rs:10-18,69`
- `scratch/Wave3/optc-witness/tidehunter/src/distributed/tcp/live_client/committer.rs:167,265`
- `docs/research/LOCK-INVENTORY-2026-12-01.md`, `docs/research/LOCK-FREE-SURVEY-2026-12-02.md`
