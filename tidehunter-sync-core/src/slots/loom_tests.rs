//! Loom model of the fingerprint publication.
//!
//! The production flight pointer is an `ArcSwapWeak` published before the key.
//! The model stands it with a `Relaxed` word, so only the key's `Release` store
//! and `Acquire` load can carry it to the reader.

use super::FingerprintTable;
use crate::sync::{Arc, AtomicU64, Ordering};
use loom::model::Builder;
use loom::thread;

const PREEMPTIONS: usize = 3;

fn publication(weaken: bool) {
    let mut model = Builder::new();
    model.preemption_bound = Some(PREEMPTIONS);
    model.check(move || {
        let table = Arc::new(FingerprintTable::new(1));
        let flight = Arc::new(AtomicU64::new(0));
        let writer = {
            let table = Arc::clone(&table);
            let flight = Arc::clone(&flight);
            thread::spawn(move || {
                // Relaxed: the key's ordering alone must publish it.
                flight.store(1, Ordering::Relaxed);
                if weaken {
                    table.publish_relaxed(0, 7);
                } else {
                    table.publish(0, 7);
                }
            })
        };
        let seen = table
            .find(7, |_| Some(flight.load(Ordering::Relaxed)))
            .value;
        if let Some(flight) = seen {
            assert_ne!(flight, 0, "a published key exposed an unset flight");
        }
        writer.join().ok();
    });
}

#[test]
fn loom_fingerprint_key_publishes_the_flight() {
    publication(false);
}

#[test]
#[should_panic(expected = "a published key exposed an unset flight")]
fn loom_relaxed_fingerprint_publish_is_detected() {
    publication(true);
}
