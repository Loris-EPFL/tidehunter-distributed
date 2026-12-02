//! Unit coverage of the shuttle-ready slot core: credit bounds, readiness
//! gating, fingerprint publish/find/clear and probe-window coverage.

use super::*;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;

/// Every slot is claimable once, and a release makes exactly that slot
/// claimable again.
#[test]
fn credit_claims_each_slot_once_and_releases_it() {
    let credit = SlotCredit::new(4);
    let mut claimed = Vec::new();
    for _ in 0..4 {
        let outcome = credit.claim([], |_| true);
        assert!(
            !outcome.contended,
            "a single-threaded claim cannot lose a compare-and-swap"
        );
        claimed.push(outcome.slot.expect("a free slot is claimable"));
    }
    claimed.sort_unstable();
    assert_eq!(claimed, vec![0, 1, 2, 3], "all four slots are distinct");
    assert_eq!(
        credit.claim([], |_| true).slot,
        None,
        "a fully claimed owner refuses the next claim"
    );
    credit.release(2);
    assert_eq!(
        credit.claim([], |_| true).slot,
        Some(2),
        "the released slot is the one that returns"
    );
}

/// A slot whose previous signal has not retired is skipped, not waited for,
/// and another free slot is used instead.
#[test]
fn credit_skips_a_slot_whose_signal_has_not_retired() {
    let credit = SlotCredit::new(2);
    let outcome = credit.claim([0], |local| local != 0);
    assert_eq!(
        outcome.slot,
        Some(1),
        "the preferred slot is skipped when it is not ready"
    );
}

/// The credit never exceeds its slot count under concurrent claim/release.
#[test]
fn credit_never_exceeds_the_limit_under_concurrent_reserve_release() {
    const SLOTS: usize = 8;
    const THREADS: usize = 8;
    const ROUNDS: usize = 2_000;
    let credit = Arc::new(SlotCredit::new(SLOTS));
    let live = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(THREADS));
    let mut handles = Vec::new();
    for _ in 0..THREADS {
        let credit = Arc::clone(&credit);
        let live = Arc::clone(&live);
        let peak = Arc::clone(&peak);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for _ in 0..ROUNDS {
                let Some(slot) = credit.claim([], |_| true).slot else {
                    continue;
                };
                let now = live.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(now, Ordering::AcqRel);
                assert!(
                    now <= SLOTS,
                    "concurrent claims exceeded the slot limit: {now} > {SLOTS}"
                );
                live.fetch_sub(1, Ordering::AcqRel);
                credit.release(slot);
            }
        }));
    }
    for handle in handles {
        handle.join().expect("a claim thread does not panic");
    }
    assert!(live.load(Ordering::Acquire) == 0, "every claim is released");
    assert!(
        peak.load(Ordering::Acquire) > 1,
        "the stress actually observed concurrent claims"
    );
    // Every slot returns once the storm stops.
    let mut reclaimed = 0;
    while credit.claim([], |_| true).slot.is_some() {
        reclaimed += 1;
    }
    assert_eq!(reclaimed, SLOTS, "all credit comes back after the storm");
}

/// A published key is found in its window, a verifier refusal continues the
/// probe, and a cleared slot is a miss.
#[test]
fn fingerprints_publish_find_and_clear() {
    let table = FingerprintTable::new(16);
    let key = 0x1234_5678_9abc_def1u64;
    let slot = table.window_start(key);
    table.publish(slot, key);
    assert_eq!(table.key(slot), key, "the slot holds the published key");
    assert!(
        table.in_window(key, slot),
        "the published slot is in the window"
    );
    let found = table.find(key, |local| (local == slot).then_some(7u32));
    assert_eq!(found.value, Some(7), "the verifier's value is returned");
    assert_eq!(found.misses, 0, "the first probed slot matched");

    let refused = table.find(key, |_| None::<u32>);
    assert_eq!(
        refused.value, None,
        "a refused match continues the window without a value"
    );

    table.clear(slot);
    let cleared = table.find(key, |_| Some(1u32));
    assert_eq!(cleared.value, None, "a cleared slot is not found");
    assert!(
        cleared.misses >= 1,
        "the cleared slot counts as a probe miss"
    );
}

/// A key whose window is full of other keys is a miss, never an error.
#[test]
fn a_full_window_is_a_miss() {
    let table = FingerprintTable::new(PROBES);
    let key = 42u64;
    let start = table.window_start(key);
    for offset in 0..PROBES {
        let local = (start + offset) % PROBES;
        table.publish(local, key.wrapping_add(offset as u64 + 1));
    }
    let outcome = table.find(key, |_| Some(1u32));
    assert_eq!(outcome.value, None, "a full window is a coalescing miss");
    assert_eq!(outcome.misses as usize, PROBES, "every probed slot missed");
}
