//! Shuttle models of the slot credit and the position-fingerprint table.
//!
//! Every model constructs its state inside the checked closure (shuttle re-runs
//! the closure in one process, so a captured `static` would leak between
//! executions), spawns through `shuttle::thread`, and asserts an invariant
//! rather than a fixed history.
//!
//! `shuttle` executes every atomic operation as `SeqCst` (`shuttle-std
//! 0.1.5`, `sync/atomic/mod.rs`), so a weakened `Release`/`Acquire` pair cannot
//! be distinguished from the production ordering. The injected bug is
//! therefore a publication-order inversion, which the scheduler does expose:
//! the key becomes visible while the slot's flight still reads as empty.

use super::{FingerprintTable, SlotCredit};
use crate::sync::{AtomicU64, Ordering};
use shuttle::sync::Arc;
use shuttle::thread;

/// Join without `unwrap`: shuttle's join error is `Box<dyn Any + Send>`, which
/// is not `Debug`, so `unwrap`/`expect` cannot format it. A panicking model
/// thread still fails the test.
fn join<T>(handle: shuttle::thread::JoinHandle<T>) -> T {
    match handle.join() {
        Ok(value) => value,
        // Re-raise the thread's own panic so its assertion message survives.
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// Random iterations that keep the whole model suite inside a few seconds.
const CI_ITERATIONS: usize = 200;
/// Exhaustive bound for the two-thread models; the reachable state is tiny.
const DFS_ITERATIONS: usize = 10_000;
/// Fixed seeds keep a CI run reproducible (TST-6); shuttle prints the schedule
/// of a failing iteration for replay.
const SEED_CLAIM: u64 = 0x5eed_0001;
const SEED_RECYCLE: u64 = 0x5eed_0002;
const SEED_PUBLISH: u64 = 0x5eed_0003;
const SEED_REUSE: u64 = 0x5eed_0004;

/// Both claimers run their whole claim/release burst on two slots.
fn two_claimers() {
    let credit = Arc::new(SlotCredit::new(2));
    let held = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::with_capacity(2);
    for _ in 0..2 {
        let credit = Arc::clone(&credit);
        let held = Arc::clone(&held);
        workers.push(thread::spawn(move || {
            for _ in 0..2 {
                let Some(slot) = credit.claim([], |_| true).slot else {
                    continue;
                };
                let previous = held.fetch_or(1u64 << slot, Ordering::AcqRel);
                assert_eq!(
                    previous & (1u64 << slot),
                    0,
                    "slot {slot} is held by two claimers"
                );
                held.fetch_and(!(1u64 << slot), Ordering::AcqRel);
                credit.release(slot);
            }
        }));
    }
    for worker in workers {
        join(worker);
    }
    let first = credit.claim([], |_| true).slot;
    let second = credit.claim([], |_| true).slot;
    assert!(
        first.is_some() && second.is_some() && first != second,
        "every slot returns after the storm: {first:?}, {second:?}"
    );
}

/// One slot is recycled between two owners; a claimant must see the previous
/// owner's token cleared, and only the released slot comes back.
fn one_slot_recycled() {
    let credit = Arc::new(SlotCredit::new(1));
    let token = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::with_capacity(2);
    for owner in 1..=2u64 {
        let credit = Arc::clone(&credit);
        let token = Arc::clone(&token);
        workers.push(thread::spawn(move || {
            for _ in 0..2 {
                let Some(slot) = credit.claim([], |_| true).slot else {
                    continue;
                };
                assert_eq!(
                    token.load(Ordering::Acquire),
                    0,
                    "owner {owner} claimed slot {slot} while the previous owner's token was \
                     still visible"
                );
                token.store(owner, Ordering::Release);
                token.store(0, Ordering::Release);
                credit.release(slot);
            }
        }));
    }
    for worker in workers {
        join(worker);
    }
    let slot = credit.claim([], |_| true).slot;
    assert_eq!(slot, Some(0), "the released slot is claimable again");
}

/// The publication sequences under test.
#[derive(Clone, Copy)]
enum Publication {
    /// The production order: the flight payload (here a position word) is
    /// visible before the key.
    FlightThenKey,
    /// The injected bug: the key is published before the slot's flight is set,
    /// so a lookup can match the key and read an empty slot. This mirrors the
    /// handshake `pending_read::FlightRegistry::insert` must keep.
    KeyThenFlight,
    /// The production order with only the key's `Release` weakened to
    /// `Relaxed`: the ordering difference shuttle cannot model.
    RelaxedFlightThenKey,
}

fn publish(table: &FingerprintTable, position: &AtomicU64, order: Publication) {
    match order {
        Publication::FlightThenKey => {
            position.store(1, Ordering::Release);
            table.publish(0, 7);
        }
        Publication::KeyThenFlight => {
            table.publish(0, 7);
            position.store(1, Ordering::Release);
        }
        Publication::RelaxedFlightThenKey => {
            position.store(1, Ordering::Release);
            table.publish_relaxed(0, 7);
        }
    }
}

fn publication_model(order: Publication) {
    let table = Arc::new(FingerprintTable::new(1));
    let position = Arc::new(AtomicU64::new(0));
    let writer = {
        let table = Arc::clone(&table);
        let position = Arc::clone(&position);
        thread::spawn(move || publish(&table, &position, order))
    };
    let reader = {
        let table = Arc::clone(&table);
        let position = Arc::clone(&position);
        thread::spawn(move || {
            table
                .find(7, |_| Some(position.load(Ordering::Acquire)))
                .value
        })
    };
    join(writer);
    let observed = join(reader);
    if let Some(value) = observed {
        assert_ne!(
            value, 0,
            "a published key exposed a slot whose flight was not yet set"
        );
    }
}

fn publication_invariant_holds() {
    publication_model(Publication::FlightThenKey);
}

fn publication_bug_is_reachable() {
    publication_model(Publication::KeyThenFlight);
}

/// A weakened key store still satisfies the invariant in the model, because
/// shuttle executes every atomic as `SeqCst`. The program order is identical to
/// the passing production model; only the key's ordering differs. Kept as
/// executable evidence of the model's blind spot: the ordering claim rests on
/// the documented `Release`/`Acquire` pairing, not on this run.
fn relaxed_publication_is_invisible() {
    publication_model(Publication::RelaxedFlightThenKey);
}

/// Two slots share one key hash. A lookup for `A` must pass over the equal-key
/// `B` entry and return only `A`; once `A` retires, the same lookup is a miss.
fn equal_hash_reuse() {
    const A: u64 = 11;
    const B: u64 = 22;
    const KEY: u64 = 7;
    let table = Arc::new(FingerprintTable::new(2));
    let slots = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
    // `KEY % 2 == 1`, so the window starts at slot 1 (A) and wraps to slot 0
    // (B). Both entries carry the same key, as a hash collision does.
    slots[1].store(A, Ordering::Release);
    table.publish(1, KEY);
    slots[0].store(B, Ordering::Release);
    table.publish(0, KEY);
    let lookup = {
        let table = Arc::clone(&table);
        let slots = Arc::clone(&slots);
        thread::spawn(move || {
            let find = |local: usize| {
                let seen = slots[local].load(Ordering::Acquire);
                (seen == A).then_some(seen)
            };
            table.find(KEY, find).value
        })
    };
    let retire = {
        let table = Arc::clone(&table);
        let slots = Arc::clone(&slots);
        thread::spawn(move || {
            slots[1].store(0, Ordering::Release);
            table.clear(1);
        })
    };
    let _ = join(lookup);
    join(retire);
    let after = table
        .find(KEY, |local| {
            let seen = slots[local].load(Ordering::Acquire);
            (seen == A).then_some(seen)
        })
        .value;
    assert_eq!(
        after, None,
        "a retired position must not be found through the surviving key"
    );
}

#[test]
fn slot_credit_gives_a_slot_to_one_claimant() {
    shuttle::check_random_with_seed(two_claimers, SEED_CLAIM, CI_ITERATIONS);
    shuttle::check_dfs(two_claimers, Some(DFS_ITERATIONS));
}

#[test]
fn slot_reuse_sees_the_previous_owner_clear() {
    shuttle::check_random_with_seed(one_slot_recycled, SEED_RECYCLE, CI_ITERATIONS);
    shuttle::check_dfs(one_slot_recycled, Some(DFS_ITERATIONS));
}

#[test]
fn fingerprint_key_waits_for_the_flight() {
    shuttle::check_random_with_seed(publication_invariant_holds, SEED_PUBLISH, CI_ITERATIONS);
    shuttle::check_dfs(publication_invariant_holds, Some(DFS_ITERATIONS));
}

/// The injected-ordering model fails as designed: the scheduler reaches the
/// window between the key publish and the flight publish.
#[test]
#[should_panic(expected = "a published key exposed a slot whose flight was not yet set")]
fn fingerprint_publish_order_bug_is_detected() {
    shuttle::check_dfs(publication_bug_is_reachable, Some(DFS_ITERATIONS));
}

/// Documents the blind spot: the weakened publish that the model cannot see.
#[test]
fn fingerprint_relaxed_publish_is_invisible_to_the_model() {
    shuttle::check_dfs(relaxed_publication_is_invisible, Some(DFS_ITERATIONS));
}

#[test]
fn fingerprint_equal_hash_reuse_stays_exact() {
    shuttle::check_random_with_seed(equal_hash_reuse, SEED_REUSE, CI_ITERATIONS);
}

/// A longer random sweep; run before changing the claim, release or publish
/// orderings.
#[test]
#[ignore = "long sweep; run before changing the slot core"]
fn slot_core_long_random_sweep() {
    shuttle::check_random_with_seed(two_claimers, SEED_CLAIM, 5_000);
    shuttle::check_random_with_seed(one_slot_recycled, SEED_RECYCLE, 5_000);
    shuttle::check_random_with_seed(publication_invariant_holds, SEED_PUBLISH, 5_000);
    shuttle::check_random_with_seed(equal_hash_reuse, SEED_REUSE, 2_000);
}
