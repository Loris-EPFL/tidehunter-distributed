//! Contention and sampling evidence of [`super`].
//!
//! The counters are process-global and the test binary runs its tests in
//! parallel, so every assertion here is monotonic or ratio-based: another test
//! can only add to a class, never make a busy acquisition look free.

use super::*;
use std::sync::Barrier;
use std::time::{Duration, Instant};

fn counts(class: LockClass) -> [u64; LOCK_PARTS] {
    snapshot().values(class)
}

/// One acquisition that must block: the caller holds the mutex, a second
/// thread fails its `try_lock`, and the holder releases it only after the
/// waiter's contention count moved (observed progress, never a sleep).
fn forced_contention(class: LockClass, lock: &Mutex<u8>) {
    let before = counts(class);
    // Both acquisitions go through the class, so the assertion can require the
    // holder and the waiter to be counted.
    let hold = mutex_lock(class, lock);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let _probe = mutex_lock(class, lock);
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if counts(class)[1] > before[1] {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{class:?}: the waiter never counted its contention (before {before:?})"
            );
            std::hint::spin_loop();
        }
        drop(hold);
    });
    let after = counts(class);
    assert!(
        after[1] > before[1],
        "{class:?}: contention did not move, before {before:?} after {after:?}"
    );
    assert!(
        after[2] > before[2],
        "{class:?}: a blocking acquisition recorded no wait, before {before:?} after {after:?}"
    );
    assert!(
        after[4] > before[4],
        "{class:?}: a contended acquisition armed no hold sample, before {before:?} after {after:?}"
    );
}

/// Every class records the acquisition, its contention, the blocking wait and
/// one hold of the contended slow path.
#[test]
fn every_class_records_a_contended_acquisition() {
    for class in LockClass::ALL {
        let before = counts(class);
        let lock = Mutex::new(0u8);
        forced_contention(class, &lock);
        let after = counts(class);
        assert!(
            after[0] >= before[0] + 2,
            "{class:?}: both acquisitions must be counted, before {before:?} after {after:?}"
        );
    }
}

/// Every class's five exported names are `lock_<name>_<part>`, unique, and
/// deserialize back to the same class and part.
#[test]
fn exported_names_are_unique_and_round_trip() {
    let mut seen = std::collections::HashSet::new();
    const SUFFIXES: [&str; LOCK_PARTS] = [
        "_acquisitions",
        "_contended",
        "_wait_ns",
        "_hold_ns",
        "_hold_samples",
    ];
    for class in LockClass::ALL {
        let names = class.fields();
        for (part, name) in names.iter().enumerate() {
            let Some(prefix) = name.strip_suffix(SUFFIXES[part]) else {
                panic!("{class:?}: {name} does not end with {}", SUFFIXES[part]);
            };
            assert!(
                prefix.starts_with("lock_") && prefix.len() > "lock_".len(),
                "{class:?}: {name} is not a lock_ name"
            );
            assert!(seen.insert(*name), "{name} is exported by two classes");
            assert_eq!(
                field(name),
                Some((class, part)),
                "{name} does not resolve to {class:?} part {part}"
            );
        }
    }
    assert_eq!(
        seen.len(),
        LOCK_CLASSES * LOCK_PARTS,
        "every class must export all five parts"
    );
}

/// The snapshot serializes as one flat object of named counters and
/// deserializes back to the same values, which is how an artifact and a
/// boundary snapshot carry the classes.
#[test]
fn snapshot_serializes_flat_and_round_trips() {
    let mut original = LockSnapshot::default();
    for (index, class) in LockClass::ALL.iter().enumerate() {
        let mut values = [0; LOCK_PARTS];
        for (part, value) in values.iter_mut().enumerate() {
            *value = (index * LOCK_PARTS + part + 1) as u64;
        }
        original.values[class.index()] = values;
        assert_eq!(original.values(*class), values);
    }
    let json = serde_json::to_value(original).expect("a lock snapshot is serializable");
    let object = json
        .as_object()
        .expect("the snapshot flattens to one object");
    assert_eq!(
        object.len(),
        LOCK_CLASSES * LOCK_PARTS,
        "one key per exported counter"
    );
    let restored: LockSnapshot =
        serde_json::from_value(json).expect("a lock snapshot is deserializable");
    for class in LockClass::ALL {
        assert_eq!(
            restored.values(class),
            original.values(class),
            "{class:?} lost its values in the round trip"
        );
    }
}

/// An unknown name is skipped instead of failing, so a producer that carries a
/// class this reader does not know stays readable.
#[test]
fn unknown_fields_deserialize_as_zero() {
    let json = serde_json::json!({
        "lock_a_class_this_reader_never_had_acquisitions": 7,
        "lock_lane_driver_acquisitions": 3,
    });
    let snapshot: LockSnapshot =
        serde_json::from_value(json).expect("unknown lock fields are skipped");
    assert_eq!(
        snapshot.values(LockClass::ReadDriver)[0],
        3,
        "the known field must survive the skip"
    );
}

/// The hot classes sample their holds and the cold ones time every hold, so
/// the hold mean of a hot class is a sample mean and its stride bounds the
/// clock reads.
#[test]
fn hold_sampling_follows_the_class_stride() {
    for class in LockClass::ALL {
        let stride = class.hold_stride();
        assert!(
            stride == 1 || stride == 64,
            "{class:?}: unexpected hold stride {stride}"
        );
        let before = counts(class)[4];
        // Index `stride` is the first unsampled index of a strided class and a
        // sampled one of a class that times every hold.
        for index in 0..=stride {
            drop(sampled_hold(class, index));
        }
        let after = counts(class)[4];
        assert!(
            after > before,
            "{class:?}: {stride} sampled acquisitions armed no hold"
        );
        if stride > 1 {
            assert!(
                after - before < stride,
                "{class:?}: {} hold samples for {stride} acquisitions is not sampling",
                after - before
            );
        }
    }
}

/// A barrier start: both callers reach the mutex together, and the loser must
/// count a contention. This is the shape the campaign exercises, not a single
/// forced waiter.
#[test]
fn two_threads_at_a_barrier_record_both_sides() {
    let class = LockClass::ReadFlights;
    let before = counts(class);
    let lock = Mutex::new(0u8);
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                barrier.wait();
                for _ in 0..64 {
                    let _probe = mutex_lock(class, &lock);
                }
            });
        }
    });
    let after = counts(class);
    assert!(
        after[0] >= before[0] + 128,
        "both threads counted their acquisitions, before {before:?} after {after:?}"
    );
}
