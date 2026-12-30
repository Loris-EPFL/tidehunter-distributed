# tidehunter-sync-core

The synchronisation cores of TideHunter's distributed engine: the small
lock-free or lock-guarded state machines on its write and read paths, kept apart
from I/O and metrics so that model checkers can explore them. The crate is
internal (`publish = false`); `tidehunter` is its only consumer.

## Why a separate crate

Cargo cannot make a dev-dependency optional, and a feature that swaps the
synchronisation types inside `tidehunter` would change every other test of the
same build. This crate owns the swap instead:

- built normally, as `tidehunter` links it, it uses the `std::sync` types;
- with `--features shuttle` it uses [Shuttle](https://docs.rs/shuttle)'s types
  and compiles the Shuttle models;
- with `--features loom` it uses [Loom](https://docs.rs/loom)'s types and
  compiles the Loom models.

The two features exclude each other, and `loom` is refused in a release build.
Neither reaches a release binary of `tidehunter`. The `observation` feature
compiles the publication floor's counters for `tidehunter`'s tests; without it
nothing writes them.

## Modules

| Module | What it decides |
|---|---|
| `admission` | How many block bytes and ring slots the reads in flight hold, with a reserve per storage node. |
| `ledger` | What the writes in flight hold, in total and per storage node, and when a caller must serve the queue of waiters. |
| `floor` | The watermark below which every batch is published, and the parking of callers that wait for it. |
| `pending` | When a batch staged in the pending table becomes visible to readers. |
| `range_flag` | Whether a publication must wait for an unresolved range drop. |
| `read` | When a retiring file may be released under readers, the checkout of private I/O rings and the count of calls in progress. |
| `wake` | How a producer wakes a parked worker without a lost wake-up. |
| `cache_line` | Padding that keeps two writers off one cache line. |

Each module's documentation states its protocol and why each ordering is what it
is.

## Running the checks

```sh
cargo test -p tidehunter-sync-core                     # unit tests with real threads
cargo test -p tidehunter-sync-core --features shuttle  # Shuttle models
cargo test -p tidehunter-sync-core --features loom     # Loom models
cargo +nightly miri test -p tidehunter-sync-core       # undefined behaviour, data races, weak memory
```

Most models come with a negative control: a variant with one deliberate bug
(a reordered step, a skipped re-check, one ordering weakened to `Relaxed`) that
the model must detect, or the test fails.

## What each tool can and cannot show

- **Shuttle** explores thread schedules but runs every atomic operation as
  `SeqCst`. It checks the order of the steps and the protocol's invariants, not
  whether an ordering is strong enough.
- **Loom** explores the C11 orderings, so a model fails when an ordering that
  carries the argument is weakened. It treats `SeqCst` accesses as `AcqRel`
  (only `fence(SeqCst)` is modelled), so it cannot check the handshakes that
  rest on a single total order. Loom models cover `floor`, `pending`,
  `range_flag` and the unsaturated checkout of `read`.
- **Miri** runs the unit tests and reports data races and weak-memory outcomes
  that it happens to sample.

One known gap: the rescan in `read::RingPool::checkout_until` claims a slot with
compare-exchange operations, which the C++20 model lets miss a concurrent
release unless both orderings are `SeqCst`; they are, and no model here would
notice a weakening.
