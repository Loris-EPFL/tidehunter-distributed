//! The inline flight's condition lock, charged to `LockClass::ReadInlineSignal`.

use super::*;
use crate::lock_metrics::{self, LockClass};

/// A wake that finds the signal lock busy is the follower-contention case: it
/// counts the contention and its wait. The holder releases only after the
/// waiter's contention counter moved (observed progress, never a sleep).
#[test]
fn a_busy_signal_lock_records_a_contended_wake() {
    let class = LockClass::ReadInlineSignal;
    let flight = InlineFlight::new(
        INLINE_REQUEST_BASE,
        Instant::now() + Duration::from_secs(30),
        None,
        1,
        smallvec::smallvec![],
    );
    let before = lock_metrics::snapshot().values(class);
    let hold = lock_metrics::mutex_lock(class, &flight.signal);
    std::thread::scope(|scope| {
        scope.spawn(|| flight.wake());
        let bound = Instant::now() + Duration::from_secs(30);
        while lock_metrics::snapshot().values(class)[1] == before[1] {
            assert!(
                Instant::now() < bound,
                "the waker never counted its contention, before {before:?}"
            );
            std::hint::spin_loop();
        }
        drop(hold);
    });
    let after = lock_metrics::snapshot().values(class);
    assert!(
        after[1] > before[1],
        "a blocked waker recorded no contention, before {before:?} after {after:?}"
    );
    assert!(
        after[2] > before[2],
        "a blocked waker recorded no wait, before {before:?} after {after:?}"
    );
}
