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

## Models

`cargo test -p tidehunter-sync-core --features shuttle` (seconds):

- `SlotCredit`: two claimers never hold one slot at once, the claim count never
  exceeds capacity, every slot returns after the storm, and a recycled slot is
  seen with the previous owner's payload cleared.
- `FingerprintTable`: a key is never visible before its slot's flight position,
  a lookup survives an equal-hash entry in the same window, and a retired
  position is not found through a surviving key.
- Injected bug: `Publication::KeyThenFlight` inverts the production
  publication order (key before flight).
  `fingerprint_publish_order_bug_is_detected` fails under `check_dfs` as
  designed. `fingerprint_relaxed_publish_is_invisible_to_the_model` keeps the
  production order but weakens the key store to `Relaxed`; it passes, showing
  that the model cannot see the weakened ordering.

`slot_core_long_random_sweep` is `#[ignore]`d; run it before changing a claim,
release or publish ordering.

### Ordering limit of the model

Shuttle executes every atomic operation as `SeqCst` (`shuttle-std 0.1.5`,
`sync/atomic/mod.rs`: "Shuttle models *all* atomic operations as if they were
using SeqCst"). A weakened publish (`FingerprintTable::publish_relaxed`, kept
behind the feature only to record this) is therefore indistinguishable from the
production `Release` store and no schedule exposes the difference. The models
check the publication *order* and the protocol invariants, not the
`Release`/`Acquire` pairing itself.

## Next models

No code for these is present yet.

- **Group committer coordination** (`tidehunter/.../tcp/live_client/committer.rs`):
  bounded hand-off, batch drain, one sync per batch, last-synced publish,
  sticky failure, shutdown drain. Blocked on the committer becoming a settled
  opt-in path and on its owner agreeing to the core extraction.
- **Publication floor and sharded eventcount** (`write_core/floor.rs`): the
  no-lost-wakeup model; starts when OptC1's floor lands.
