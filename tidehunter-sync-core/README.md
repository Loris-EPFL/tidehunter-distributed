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
- `src/committer.rs`: the group-commit coordination moved out of
  `tidehunter/src/distributed/tcp/live_client/committer.rs`: the bounded
  hand-off, the batch loop, the per-epoch last-synced map, the sticky failure
  and the bounded shutdown. The flush is a caller closure, so the engine keeps
  its ledger I/O and its completion descriptor and the model runs without a
  file.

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
- `GroupCommit`: a record is never visible before its flush returned, a flush
  failure is sticky and visible to every observer, and a full bounded queue
  returns the record for a retry instead of losing it.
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
- Injected bug: the committer's publish-before-flush order makes
  `committer_early_ack_is_detected` fail under `check_dfs` as designed.

`slot_core_long_random_sweep` is `#[ignore]`d; run it before changing a claim,
release or publish ordering. The floor and committer models are exhaustive only
over their small two-thread shapes; the multi-waiter failure and queue models
use seeded random schedules.

### Ordering limit of the model

Shuttle executes every atomic operation as `SeqCst` (`shuttle-std 0.1.5`,
`sync/atomic/mod.rs`: "Shuttle models *all* atomic operations as if they were
using SeqCst"). A weakened publish (`FingerprintTable::publish_relaxed`, kept
behind the feature only to record this) is therefore indistinguishable from the
production `Release` store and no schedule exposes the difference. The models
check the publication *order* and the protocol invariants, not the
`Release`/`Acquire` pairing itself.

## Next models

No new model is planned here. The read registry (slots), the publication floor
and the group committer are the lock-free coordination points of the write and
read paths; the remaining engine state is behind an owning actor or a cold-path
lock and is covered by the engine's seeded process-level model checks.
