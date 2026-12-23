# tidehunter-sync-core

The lock-free synchronisation cores of TideHunter's distributed read path, with
`shuttle` models. The crate is internal (`publish = false`) and its only
consumer is `tidehunter`.

## Why a separate crate

Cargo cannot make a dev-dependency optional, and a feature that swaps
synchronisation types inside `tidehunter` would change every other unit test in
the same build. A tiny crate owns the swap instead:

- built normally (what `tidehunter` links), it selects `std::sync` atomics;
- built with `--features shuttle`, it selects shuttle's instrumented atomics and
  compiles the models.

`tidehunter` depends on it without the feature, so neither shuttle nor its 31
dev-only crates reach a release binary. The arrangement and the required
`shuttle 0.9.10` release are the outcome of the crate survey
(`docs/research/RUST-CRATE-SURVEY-2026-12-02.md`, sections 4 and 6). `shuttle`
is Apache-2.0; it is enabled only by model tests.

`--features loom` selects [Loom](https://docs.rs/loom/0.7.3/loom/) types
instead. Loom 0.7.3 (MIT, `tokio-rs/loom`) is pinned, off by default, enabled
only by model tests, and excluded together with `shuttle` by a
`compile_error!`; a release build with it fails to compile.

## Layout

- `src/slots.rs`: `SlotCredit` (atomic free-slot bitmap, bounded wait-free
  claim, `fetch_or` release) and `FingerprintTable` (Release key publish,
  Acquire probe, exact-position verifier). Moved verbatim from
  `tidehunter/src/distributed/remote_db/pending_read/slots.rs`; the logic and
  orderings are unchanged, the items became `pub` for the consumer and gained
  documentation and lint attributes.
- `src/slots/tests.rs`: the original unit and stress coverage, run without the
  feature.
- `src/slots/model_tests.rs`: the shuttle models, run with `--features shuttle`.
- `src/floor.rs`: `PublishedFloor`, the exclusive contiguous publication
  watermark with the 16-shard eventcount. Moved from
  `tidehunter/src/distributed/remote_db/write_core/floor.rs`; the engine module
  is now a re-export, so the protocol and its orderings are unchanged.
- `src/floor/tests.rs` and `src/floor/model_tests.rs`: the original protocol
  coverage (without the feature) and the shuttle models.
- `src/range_flag.rs`: `RangeFlag`, which lets a publication skip the
  fresh-range barrier mutex while no range drop is pending. The engine's
  `write_core/range.rs` raises it before a range draws its sequence.
- `src/range_flag/model_tests.rs`: the shuttle models.
- `src/owed.rs`: `Owed`, a sharded count of items that one thread starts and
  another finishes; the publisher's stop waits on it for handoffs.
  `src/owed/tests.rs` (also under Miri), `src/owed/model_tests.rs` (shuttle)
  and `src/owed/loom_tests.rs`.

## Models

`cargo test -p tidehunter-sync-core --features shuttle` (seconds):

- `SlotCredit`: two claimers never hold one slot at once, the claim count never
  exceeds capacity, every slot returns after the storm, and a recycled slot is
  seen with the previous owner's payload cleared.
- `FingerprintTable`: a key is never visible before its slot's flight position,
  a lookup survives an equal-hash entry in the same window, and a retired
  position is not found through a surviving key.
- `PublishedFloor`: a crossing wakes the waiter that parked first, a returned
  cover was published before the waiter returned, the watermark never
  decreases, and a failure notification reaches every parked waiter (including
  one that registers in the failure window).
- Injected bug: `Publication::KeyThenFlight` inverts the production
  publication order (key before flight).
  `fingerprint_publish_order_bug_is_detected` fails under `check_dfs` as
  designed. `fingerprint_relaxed_publish_is_invisible_to_the_model` keeps the
  production order but weakens the key store to `Relaxed`; it passes, showing
  that the model cannot see the weakened ordering.
- Injected bug: `UnguardedNotify` reads the floor's waiter count outside the
  gate, the registration race the production protocol excludes;
  `floor_unguarded_waiter_count_is_detected` deadlocks under `check_dfs` as
  designed.
- `Owed`: an item that stays owed is never counted as zero while others start
  and finish. Injected bug: the starts summed before the finishes.
- `RangeFlag`: no sequence above an unresolved range applies before it.
  Injected bug: `Raise::AfterDraw` raises the flag after the range drew its
  sequence; `a_flag_raised_after_the_draw_is_detected` fails under `check_dfs`
  as designed.

`slot_core_long_random_sweep` is `#[ignore]`d; run it before changing a claim,
release or publish ordering. The floor models are exhaustive only over their
small two-thread shapes; the multi-waiter failure and queue models use seeded
random schedules.

### Ordering limit of the model

Shuttle executes every atomic operation as `SeqCst` (`shuttle-std 0.1.5`,
`sync/atomic/mod.rs`: "Shuttle models *all* atomic operations as if they were
using SeqCst"). A weakened publish (`FingerprintTable::publish_relaxed`, kept
behind the feature only to record this) is therefore indistinguishable from the
production `Release` store and no schedule exposes the difference. The models
check the publication *order* and the protocol invariants, not the
`Release`/`Acquire` pairing itself.

## Loom models

`cargo test -p tidehunter-sync-core --features loom`. Loom explores the C11
orderings, so these models fail when an ordering that carries the proof is
weakened. Each model has two threads and at most three preemptions, and a
negative control that weakens one ordering to `Relaxed`:

- `FingerprintTable`: the key's `Release` store and `Acquire` load publish the
  slot's flight (`slots/loom_tests.rs`).
- `PublishedFloor`: a waiter is woken by the crossing that covers it, and the
  cover's `Release` store publishes what lies below it (`floor/loom_tests.rs`).
  Loom's `Condvar::wait_timeout` never times out, so a lost wake-up is a
  deadlock.
- `RangeFlag`: a publication above a range applies only after the range's clear
  (`range_flag/loom_tests.rs`).
- `DirtyFlag`: a `take` that sees a mark sees what the producer staged before
  it (`pending/loom_tests.rs`).

`RetireGate` and `RingPool` have no Loom model. Their proofs rest on `SeqCst`
accesses, and Loom treats those as `AcqRel` (only `fence(SeqCst)` is modelled:
Loom README, "Unsupported features"). For `RetireGate`, whose accesses are all
`SeqCst`, Loom's failure is a false alarm. `RingPool` has a real gap in the
C++20 model: the rescan in `checkout_until` uses a compare-exchange with an
`Acquire` failure ordering, so a waiter may miss a slot that `release` freed
and park until its deadline. x86-64 and `AArch64` code does not allow it. No
model here sees it: shuttle runs every atomic as `SeqCst`.

`CommitFlag` and `SlotCredit` have no Loom model yet.

## Next models

No new model is planned here. The read registry (slots) and the publication
floor are the lock-free coordination points of the write and read paths; the
remaining engine state is behind an owning actor or a cold-path lock and is
covered by the engine's seeded process-level model checks.
